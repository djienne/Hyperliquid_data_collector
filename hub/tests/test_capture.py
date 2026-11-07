import asyncio
import json
import os
from pathlib import Path
import tempfile
import threading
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

    def test_corrupt_compaction_preserves_all_sources(self):
        row = event(at=time.time_ns() - 7200 * 10**9)
        directory = partition(self.root, row)
        publish(directory / 'a.parquet', [row])
        (directory / 'b.parquet').write_bytes(b'broken')
        with self.assertRaises(Exception):
            self.store.maintenance()
        self.assertEqual(sorted(p.name for p in directory.iterdir()), ['a.parquet', 'b.parquet'])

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
        loop = asyncio.get_running_loop()  # as in Hub.run(); delivery needs store.start()
        self.store.on_durable = lambda batch: loop.call_soon_threadsafe(self.hub.deliver, batch)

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

    async def test_overflow_gap_survives_until_storage_recovers(self):
        self.store.max_pending = 1
        await self.hub.invalidate('fast', 'injected write failure')
        self.assertEqual(len(self.hub.pending_gaps), 1)
        self.store.max_pending = 64 << 20
        self.store.spool_error = None
        self.hub.drain_gaps()
        row = self.store.queue.get_nowait()[0]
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
        row = self.store.queue.get_nowait()[0]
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

    async def test_frame_is_broadcast_only_after_its_fsync(self):
        frames = asyncio.Queue()
        self.hub.clients[object()] = {'subscriptions': {('ETH', 'bbo')}, 'queue': frames}
        self.store.start()
        entered, release, fsync = threading.Event(), threading.Event(), os.fsync
        def held_fsync(fd):
            if threading.current_thread().name == 'spool':
                entered.set()
                release.wait(5)
            fsync(fd)
        with patch('storage.os.fsync', side_effect=held_fsync):
            self.hub.ingest('fast', json.dumps({'channel': 'bbo', 'data': {'coin': 'ETH', 'time': 1,
                            'bbo': [{'px': '100', 'sz': '1'}, {'px': '101', 'sz': '1'}]}}))
            self.assertTrue(await asyncio.to_thread(entered.wait, 2))  # WAL written, fsync pending
            await asyncio.sleep(.2)
            self.assertTrue(frames.empty())
            self.assertIsNone(self.store.watermark)
            release.set()
            frame = json.loads(await asyncio.wait_for(frames.get(), 2))
        self.assertEqual(frame['_hub']['event_id'], self.store.watermark)
        self.assertEqual(self.hub.delivered, frame['_hub']['sequence'])

    async def test_real_local_transport_keeps_modes_and_signals_disconnect(self):
        import websockets
        self.store.start()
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
