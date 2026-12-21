import asyncio
import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

import pyarrow.parquet as pq

from hub import Hub
from storage import TRADE_KEYS, Store, partition, publish


def event(number=1, coin='ETH', stream='trades', at=1700000000000000000):
    return {'event_id': f'test:{number}', 'session': 'test', 'sequence': number,
            'coin': coin, 'stream': stream, 'exchange_ms': at // 1000000,
            'received_ns': at, 'monotonic_ns': number, 'historical': False,
            'payload': json.dumps({'channel': 'trades', 'data': [{'coin': coin, 'time': at // 1000000,
                                  'tid': number, 'px': '100.01', 'sz': '1.00001', 'side': 'B'}]})}


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.store = Store(self.root, reserve_bytes=0, rotate_seconds=.2)

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def test_one_writer(self):
        with self.assertRaises(BlockingIOError):
            Store(self.root)

    def test_replay_reads_spool_before_first_parquet_partition(self):
        from hub import replay_partition
        row = event(at=time.time_ns())
        (self.store.spool / 'pending.sealed').write_text(json.dumps(row) + '\n')
        relative = partition(self.root, row).relative_to(self.root).as_posix()
        self.assertFalse((self.root / relative).exists())
        minute = row['received_ns'] // 60_000_000_000 * 60_000_000_000
        self.assertIn(row['event_id'], replay_partition(self.root, relative, minute))

    def test_failed_writer_cannot_mark_shutdown_clean(self):
        self.store.started = True
        self.store.spool_error = 'injected write failure'
        with self.assertRaisesRegex(RuntimeError, 'Writer failed'):
            self.store.close()
        self.assertFalse((self.root / 'capture-session.json').exists())
        self.store.started = False

    def test_restart_restores_pending_trade_keys_without_waiting_for_parquet(self):
        row = event(at=time.time_ns())
        spool = self.store.spool / 'pending.sealed'
        spool.write_text(json.dumps(row) + '\n')
        with patch.object(self.store, 'archive', side_effect=AssertionError('must be asynchronous')):
            self.store.recover(publish_pending=False)
        self.assertEqual(self.store.trade_keys['ETH'], [[row['exchange_ms'], 1]])
        self.assertTrue(spool.exists())

    def test_remember_rows_dedupes_and_caps_trade_keys(self):
        at = time.time_ns()
        rows = [event(n, at=at + n * 1000000) for n in range(1, TRADE_KEYS + 6)]
        self.store.remember_rows(rows + rows[-3:])  # repeats must not grow the list
        keys = self.store.trade_keys['ETH']
        self.assertEqual(len(keys), TRADE_KEYS)
        self.assertEqual(keys[-1], [rows[-1]['exchange_ms'], TRADE_KEYS + 5])
        self.assertEqual(keys[0], [rows[5]['exchange_ms'], 6])
        mirror = self.store.trade_seen['ETH']
        self.store.remember_rows([rows[0]])  # evicted long ago, so it is new again
        self.assertIs(self.store.trade_seen['ETH'], mirror)  # built once, not per row
        self.assertEqual(self.store.trade_keys['ETH'][-1], [rows[0]['exchange_ms'], 1])
        self.assertEqual(len(self.store.trade_keys['ETH']), TRADE_KEYS)
        self.assertGreater(TRADE_KEYS, 30 * 10)  # >> Hyperliquid's 30-trade replay on resubscribe

    def test_other_venue_store_uses_its_own_trade_key(self):
        # A non-Hyperliquid venue hub gets its own Store root and trade identity; a payload the
        # Hyperliquid parser cannot read must not break it, and trade_key=None disables dedupe.
        row = dict(event(at=time.time_ns()), payload=json.dumps({'type': 'trade', 'id': 'x7', 'ts': 5}))
        with tempfile.TemporaryDirectory() as other:
            venue = Store(other, reserve_bytes=0, trade_key=lambda r: (json.loads(r['payload'])['ts'], 'x7'))
            venue.remember_rows([row, row])
            self.assertEqual(venue.trade_keys['ETH'], [[5, 'x7']])
            venue.close()
        with tempfile.TemporaryDirectory() as other:
            venue = Store(other, reserve_bytes=0, trade_key=None)
            venue.remember_rows([row])
            self.assertEqual(venue.trade_keys, {})
            venue.close()

    def test_clean_capture_shutdown_can_leave_durable_parquet_work(self):
        self.store.started = True
        writer, publisher = Mock(), Mock()
        writer.is_alive.return_value = False
        publisher.is_alive.return_value = True
        self.store.threads = [writer, publisher]
        self.store.close()
        self.assertTrue(json.loads((self.root / 'capture-session.json').read_text())['clean'])
        self.assertFalse(self.store.owner.closed)
        self.store.threads = []
        self.store.started = False

    def test_publication_failure_retry_and_conflict(self):
        path = self.root / 'x.parquet'
        with patch('storage.os.replace', side_effect=PermissionError('denied')):
            with self.assertRaises(PermissionError):
                publish(path, [event()])
        self.assertFalse(path.exists())
        publish(path, [event()])
        publish(path, [event()])
        self.assertEqual(pq.read_table(path).num_rows, 1)
        with self.assertRaises(ValueError):
            publish(path, [event(2)])

    def test_archive_publishes_every_partition_and_keeps_wal_on_failure(self):
        at = time.time_ns()
        rows = [event(n, coin=f'C{n % 40}', at=at + n) for n in range(1, 161)]  # 40 partitions
        wal = self.store.spool / 'many.sealed'
        wal.write_text(''.join(json.dumps(r) + '\n' for r in rows))
        with patch('storage.publish', side_effect=OSError('injected')):
            with self.assertRaises(OSError):
                self.store.archive(wal)
        self.assertTrue(wal.exists())
        self.store.archive(wal)
        self.assertFalse(wal.exists())
        files = list((self.root / 'events').rglob('*.parquet'))
        self.assertEqual(len(files), 40)
        self.assertEqual(sum(pq.read_table(p).num_rows for p in files), 160)

    def test_transiently_missing_sealed_file_keeps_capture_healthy(self):
        # 2026-11-29: a just-renamed .sealed read as missing once and the hub dropped its feeds for 2 h.
        wal = self.store.spool / 'fresh.sealed'
        wal.write_text(json.dumps(event(at=time.time_ns())) + '\n')
        real, calls = self.store.archive, []
        def flaky(path):
            calls.append(path)
            if len(calls) == 1:
                raise FileNotFoundError(2, 'No such file or directory', str(path))
            real(path)
        with patch.object(self.store, 'archive', flaky):
            self.store.drain()
            self.assertTrue(self.store.healthy)
            self.assertTrue(wal.exists())
            self.store.drain()
        self.assertFalse(wal.exists())

    def test_failed_drain_does_not_stop_maintenance_and_next_drain_clears_it(self):
        wal = self.store.spool / 'later.sealed'
        wal.write_text(json.dumps(event(at=time.time_ns())) + '\n')
        old = event(2, at=time.time_ns() - 7200 * 10**9)
        directory = partition(self.root, old)
        publish(directory / 'a.parquet', [old])
        publish(directory / 'b.parquet', [event(3, at=old['received_ns'])])
        self.store.started = True
        with patch.object(self.store, 'archive', side_effect=OSError('injected')):
            self.store.maintenance()
        self.assertFalse(self.store.healthy)
        self.assertEqual(len(list(directory.glob('*.parquet'))), 1)  # the walk went on
        self.store.drain()
        self.assertTrue(self.store.healthy)
        self.assertFalse(wal.exists())
        self.store.started = False

    def test_corrupt_compaction_preserves_all_sources(self):
        row = event(at=time.time_ns() - 7200 * 10**9)
        directory = partition(self.root, row)
        publish(directory / 'a.parquet', [row])
        (directory / 'b.parquet').write_bytes(b'broken')
        good = partition(self.root, event(2, coin='BTC', at=row['received_ns']))
        publish(good / 'a.parquet', [event(2, coin='BTC', at=row['received_ns'])])
        publish(good / 'b.parquet', [event(3, coin='BTC', at=row['received_ns'])])
        self.store.maintenance()  # one bad partition must not stop the pass or flip health
        self.assertEqual(sorted(p.name for p in directory.iterdir()), ['a.parquet', 'b.parquet'])
        self.assertEqual(len(list(good.glob('*.parquet'))), 1)
        self.assertIn('1 partition(s) skipped', self.store.maintenance_error)
        self.assertTrue(self.store.healthy)
        self.assertIsNone(self.store.archive_error)

    def test_compaction_overlap_deduplicates_idempotently(self):
        row = event(at=time.time_ns() - 7200 * 10**9)
        directory = partition(self.root, row)
        publish(directory / 'a.parquet', [row])
        publish(directory / 'b.parquet', [row])
        self.store.maintenance()
        self.store.maintenance()
        files = list(directory.glob('*.parquet'))
        self.assertEqual(len(files), 1)
        self.assertEqual(pq.read_table(files[0]).num_rows, 1)

    def test_recover_torn_tail_and_retry_archive(self):
        row = event(at=time.time_ns())
        wal = self.store.spool / 'test.wal'
        wal.write_bytes((json.dumps(row) + '\n{"partial":').encode())
        self.store.recover()
        self.assertTrue(wal.with_suffix('.incomplete').exists())
        self.assertEqual(len(self.store.recovery_gaps), 1)
        self.assertEqual(sum(pq.read_table(p).num_rows for p in self.root.rglob('*.parquet')), 1)

    def test_disk_full_retains_batch_then_recovers(self):
        self.store.reserve = 10
        capacity = [0]
        self.store.free_bytes = lambda: capacity[0]
        self.store.start()
        self.store.submit(event(at=time.time_ns()))
        time.sleep(1.3)
        self.assertFalse(self.store.healthy)
        self.assertGreater(self.store.pending_bytes, 0)
        capacity[0] = 100
        deadline = time.monotonic() + 5
        while self.store.watermark is None and time.monotonic() < deadline:
            time.sleep(.1)
        self.assertEqual(self.store.watermark, 'test:1')
        self.assertEqual(self.store.pending_bytes, 0)

    def test_queue_overflow_is_explicit(self):
        self.store.max_pending = 1
        with self.assertRaises(BufferError):
            self.store.submit(event())
        self.assertFalse(self.store.healthy)
        self.assertEqual(self.store.pending_bytes, 0)

    def test_ninety_day_retention_leaves_spool(self):
        old = event(at=time.time_ns() - 92 * 86400 * 10**9)
        new = event(2, at=time.time_ns() - 89 * 86400 * 10**9)
        publish(partition(self.root, old) / 'old.parquet', [old])
        publish(partition(self.root, new) / 'new.parquet', [new])
        evidence = self.store.spool / 'evidence.incomplete'
        evidence.write_bytes(b'preserve')
        self.store.maintenance()
        self.assertFalse((partition(self.root, old) / 'old.parquet').exists())
        self.assertTrue((partition(self.root, new) / 'new.parquet').exists())
        self.assertTrue(evidence.exists())


class HubTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = Store(self.tmp.name, reserve_bytes=0)
        self.hub = Hub(self.tmp.name, {'coins': ['ETH']}, self.store)

    async def asyncTearDown(self):
        self.store.close()
        self.tmp.cleanup()

    async def test_registration_shares_both_modes(self):
        await self.hub.register('a', ['ETH', 'PAXG'])
        await self.hub.register('b', ['ETH'])
        for mode in ('fast', 'slow'):
            subs = self.hub.subscriptions(mode)
            self.assertEqual(sum(s['coin'] == 'ETH' and s['type'] == 'l2Book' for s in subs), 1)
        self.assertEqual(len(self.hub.subscriptions('slow')), 2)
        self.assertEqual(len(self.hub.subscriptions('fast')), 8)

    async def test_expiry_resets_reconnect_delay_but_short_failures_back_off(self):
        delays = []
        async def sleep(seconds):
            if seconds == 20:  # keepalive
                await self.hub.stop.wait()
                return
            delays.append(seconds)
            if len(delays) == 4:
                self.hub.stop.set()

        with patch('hub.websockets.connect') as connect, patch('hub.time') as clock, \
                patch('hub.asyncio.sleep', sleep), patch.object(self.hub, 'subscriptions', return_value=[]), \
                patch.object(self.hub, 'invalidate'), patch.object(self.hub, '_retry_warning'):
            clock.monotonic.side_effect = [0, 1, 2, 3, 4, 10804, 10805, 10806]
            connect.return_value.__aenter__.return_value.recv.side_effect = ConnectionError('expired')
            await self.hub.follow('fast')
        self.assertEqual(delays, [1, 2, 1, 2])

    async def test_retry_warnings_are_bounded_per_source_and_reset_on_recovery(self):
        with patch('hub.time.monotonic') as clock, patch('hub.LOG') as log:
            clock.return_value = 0
            self.hub._retry_warning('fast feed', OSError('DNS failure'))
            clock.return_value = 1
            self.hub._retry_warning('fast feed', TimeoutError())
            self.hub._retry_warning('slow feed', OSError('DNS failure'))
            clock.return_value = 299
            self.hub._retry_warning('fast feed', OSError('DNS failure'))
            self.assertEqual(log.warning.call_count, 2)
            clock.return_value = 300
            self.hub._retry_warning('fast feed', TimeoutError())
            self.assertEqual(log.warning.call_count, 3)
            self.assertIsInstance(log.warning.call_args.args[2], TimeoutError)
            self.assertEqual(log.warning.call_args.args[3], 4)
            self.hub._retry_recovered('fast feed')
            log.info.assert_called_once_with('%s recovered after %d failed attempts', 'fast feed', 4)
            self.assertIn('slow feed', self.hub.retry_logs)
            self.hub._retry_warning('fast feed', OSError('New outage'))
            self.assertEqual(log.warning.call_count, 4)

    async def test_retry_recovery_requires_fresh_confirmed_books(self):
        self.hub.retry_logs['fast feed'] = (0, 1)
        self.hub.connected['fast'] = True
        self.hub.acks.add(('ETH', 'l2_fast'))
        async def finish_poll(seconds):
            self.hub.stop.set()
        with patch('hub.asyncio.sleep', side_effect=finish_poll), patch('hub.LOG') as log:
            await self.hub.status_loop()
            log.info.assert_not_called()  # A socket and acknowledgement alone aren't recovery.
            self.hub.stop.clear()
            book = {'channel': 'l2Book', 'data': {'coin': 'ETH', 'time': int(time.time() * 1000),
                    'levels': [[{'px': '100', 'sz': '1'}], [{'px': '101', 'sz': '1'}]]}}
            self.hub.ingest('fast', json.dumps(book))
            await self.hub.status_loop()
            log.info.assert_called_once_with('%s recovered after %d failed attempts', 'fast feed', 1)
        self.assertNotIn('fast feed', self.hub.retry_logs)

    async def test_book_requests_keep_a_reserve_that_background_requests_cannot_take(self):
        self.hub.info_uses.append((time.monotonic(), 50))  # 50 + 45 fits 120, but not the background share of 80
        with patch('hub.info', return_value={}):
            await asyncio.wait_for(self.hub.public_info({'type': 'l2Book', 'coin': 'ETH'}), 1)
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(self.hub.public_info({'type': 'fundingHistory', 'coin': 'ETH'}), .2)

    async def test_empty_timeout_message_still_marks_metadata_unhealthy(self):
        async def failed_request(payload):
            self.hub.stop.set()
            raise TimeoutError()
        with patch.object(self.hub, 'public_info', side_effect=failed_request), patch('hub.LOG'):
            await self.hub.metadata_loop()
        self.assertEqual(self.hub.health()['metadata_error'], 'TimeoutError')

    async def test_overflow_gap_survives_until_storage_recovers(self):
        self.store.max_pending = 1
        await self.hub.invalidate('fast', 'injected write failure')
        self.assertEqual(len(self.hub.pending_gaps), 1)
        self.store.max_pending = 64 << 20
        self.store.spool_error = None
        self.hub.drain_gaps()
        row, _ = self.store.queue.get_nowait()
        self.assertEqual(json.loads(row['payload'])['data']['reason'], 'injected write failure')
        self.assertEqual(len(self.hub.pending_gaps), 0)

    async def test_screener_rotation_keeps_continuous_archive_bounded(self):
        self.hub.config['continuous_collection'] = True
        await self.hub.register('screener', ['PAXG'])
        await self.hub.register('screener', ['HYPE'])
        self.assertEqual(self.hub.coins, {'ETH', 'PAXG', 'HYPE'})
        restored = Hub(self.tmp.name, self.hub.config, self.store)
        self.assertEqual(restored.coins, self.hub.coins)
        before = (Path(self.tmp.name) / 'registry.json').read_bytes()
        with self.assertRaisesRegex(ValueError, 'budget exceeded'):
            await self.hub.register('screener', [f'MARKET{i}' for i in range(161)])
        self.assertEqual((Path(self.tmp.name) / 'registry.json').read_bytes(), before)
        self.assertEqual(self.hub.coins, restored.coins)

    async def test_five_level_slow_book_stays_slow(self):
        book = {'channel': 'l2Book', 'data': {'coin': 'ETH', 'time': 1000,
                'levels': [[{'px': '100', 'sz': '1', 'n': 1}], [{'px': '101', 'sz': '2', 'n': 1}]]}}
        self.hub.ingest('fast', json.dumps(book))
        self.hub.ingest('slow', json.dumps(book))
        self.assertEqual(self.hub.latest['ETH', 'l2_fast']['_hub']['stream'], 'l2_fast')
        self.assertEqual(self.hub.latest['ETH', 'l2_slow']['_hub']['stream'], 'l2_slow')
        await self.hub.invalidate('slow', 'test')
        self.assertIn(('ETH', 'l2_fast'), self.hub.latest)
        self.assertNotIn(('ETH', 'l2_slow'), self.hub.latest)

    async def test_spot_context_channel_maps_to_requested_context_stream(self):
        await self.hub.register('spot-test', ['@107'])
        self.hub.ingest('fast', json.dumps({'channel': 'activeSpotAssetCtx',
                         'data': {'coin': '@107', 'ctx': {'markPx': '20.1', 'midPx': '20.0'}}}))
        saved = self.hub.latest['@107', 'activeAssetCtx']
        self.assertEqual(saved['channel'], 'activeSpotAssetCtx')
        self.assertEqual(saved['_hub']['stream'], 'activeAssetCtx')

    async def test_reconnect_trade_replay_is_not_counted_twice(self):
        packet = json.dumps({'channel': 'trades', 'data': [{'coin': 'ETH', 'time': 999,
                             'tid': 123, 'side': 'B', 'px': '100.01', 'sz': '1.00001'}]})
        self.hub.ingest('fast', packet)
        await self.hub.invalidate('fast', 'reconnect')
        self.hub.ingest('fast', packet)
        self.assertEqual(self.hub.counters['duplicates'], 1)
        self.assertEqual(self.hub.counters['historical'], 1)

    async def test_restart_restores_durable_trade_keys(self):
        row = event(at=time.time_ns())
        path = self.store.spool / 'restart.sealed'
        path.write_text(json.dumps(row) + '\n')
        self.store.archive(path)
        from collections import OrderedDict
        self.hub.seen = {coin: OrderedDict((tuple(key), None) for key in keys)
                         for coin, keys in self.store.trade_keys.items()}
        self.hub.ingest('fast', row['payload'])
        self.assertEqual(self.hub.counters['duplicates'], 1)

    async def test_archive_reference_returns_the_exact_live_payload(self):
        from hub import replay_partition
        packet = {'channel': 'bbo', 'data': {'coin': 'ETH', 'time': 123,
                  'bbo': [{'px': '100.01', 'sz': '123456789.25'}, {'px': '101', 'sz': '2'}]}}
        self.hub.ingest('fast', json.dumps(packet))
        row, _ = self.store.queue.get_nowait()
        path = self.store.spool / 'reference.sealed'
        path.write_text(json.dumps(row) + '\n')
        self.store.archive(path)
        live = self.hub.latest['ETH', 'bbo']
        minute = row['received_ns'] // 60_000_000_000 * 60_000_000_000
        replay = replay_partition(self.store.root, live['_hub']['partition'], minute)
        self.assertEqual(json.loads(replay[row['event_id']]), live)

    async def test_native_projection_preserves_depth_precision_and_clock(self):
        from hl_reader import load
        row = event(at=time.time_ns(), stream='l2_slow')
        row['payload'] = json.dumps({'channel': 'l2Book', 'data': {'coin': 'ETH', 'time': row['exchange_ms'],
               'levels': [[{'px': '100.01', 'sz': '123456789.25', 'n': 2}], [{'px': '100.02', 'sz': '2', 'n': 1}]]}})
        publish(partition(self.store.root, row) / 'x.parquet', [row])
        loaded = load(self.store.root, 'ETH', 'orderbooks_slow')
        self.assertEqual(loaded[0]['bid_size_0'], 123456789.25)
        self.assertEqual(loaded[0]['exchange_timestamp'], row['exchange_ms'])
        self.assertIsNone(loaded[0]['bid_price_1'])
        columns = ['timestamp', 'exchange_timestamp', 'bid_price_0', 'ask_size_0']
        selected = load(self.store.root, 'ETH', 'orderbooks_slow', columns=columns)
        self.assertEqual(selected, [{key: loaded[0][key] for key in columns}])
        self.assertEqual(load(self.store.root, 'ETH', 'orderbooks'), [])

    async def test_slow_consumer_does_not_block_capture(self):
        class Client:
            closed = False
            async def close(self, *args):
                self.closed = True
        client = Client()
        self.hub.clients[client] = {'subscriptions': {('ETH', 'bbo')}, 'queue': asyncio.Queue(maxsize=1)}
        self.hub.broadcast('ETH', 'bbo', {})
        self.hub.broadcast('ETH', 'bbo', {})
        self.hub.broadcast('ETH', 'bbo', {})  # already dropped: not counted or closed again
        await asyncio.sleep(0)
        self.assertTrue(client.closed)
        self.assertNotIn(client, self.hub.clients)
        self.assertEqual(self.hub.counters['slow_clients'], 1)

    async def test_real_local_transport_keeps_modes_and_signals_disconnect(self):
        import websockets
        async with websockets.serve(self.hub.client, '127.0.0.1', 0) as server:
            port = server.sockets[0].getsockname()[1]
            async with websockets.connect(f'ws://127.0.0.1:{port}/ws?consumer=transport-check') as ws:
                await ws.send(json.dumps({'method': 'subscribe', 'subscription': {'type': 'l2Book', 'coin': 'ETH', 'fast': True}}))
                self.assertEqual(json.loads(await ws.recv())['channel'], 'subscriptionResponse')
                book = {'channel': 'l2Book', 'data': {'coin': 'ETH', 'time': 1000,
                    'levels': [[{'px': '100', 'sz': '1'}], [{'px': '101', 'sz': '1'}]]}}
                self.hub.ingest('slow', json.dumps(book))
                self.hub.ingest('fast', json.dumps(book))
                message = json.loads(await asyncio.wait_for(ws.recv(), 2))
                self.assertEqual(message['_hub']['stream'], 'l2_fast')
                self.assertEqual(message['data']['time'], 1000)
                await self.hub.invalidate('fast', 'fault injection')
                with self.assertRaises(websockets.ConnectionClosed):
                    await ws.recv()


if __name__ == '__main__':
    unittest.main()
