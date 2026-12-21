"""Credential-free Hyperliquid public feed: one owner, two L2 modes, many readers."""
import asyncio
from collections import OrderedDict, deque
from http import HTTPStatus
import json
import logging
import math
import os
from pathlib import Path
import signal
import threading
import time
from urllib.parse import parse_qs, urlsplit
from urllib.request import Request, urlopen

import websockets

from storage import TRADE_KEYS, Store, atomic_json, coin_key, partition

LOG = logging.getLogger('hl-hub')
UPSTREAM = 'wss://api.hyperliquid.xyz/ws'
INFO = 'https://api.hyperliquid.xyz/info'
CHANNELS = ('bbo', 'trades', 'activeAssetCtx')


def stream_key(sub):
    kind = sub['type']
    if kind == 'l2Book':
        return 'l2_fast' if sub.get('fast', False) else 'l2_slow'
    if kind not in CHANNELS:
        raise ValueError('Only public books, trades and asset contexts are supported')
    return kind


def valid_coin(coin):
    import re
    if not isinstance(coin, str) or coin in ('.', '..') or not re.fullmatch(r'[A-Za-z0-9@][A-Za-z0-9_@:.\-/]{0,79}', coin):
        raise ValueError('Invalid public instrument')
    return coin


def info(payload):
    req = Request(INFO, json.dumps(payload).encode(), {'Content-Type': 'application/json'})
    with urlopen(req, timeout=10) as response:
        return json.load(response)


# Received-clock span of the complete lines already read from each spool file,
# keyed by path minus suffix so a .wal keeps its parsed prefix when renamed .sealed. A file
# whose span misses the requested minute is not read again: re-reading the whole
# ~35 MB spool on every request (~0.2-0.3 s) made a consumer's multi-day recovery
# take ~40 h. Valid because the spool only appends (a failed append is rolled back
# and retried with identical bytes). Spans come from the rows themselves, not file
# names, since historical and queued rows can predate the file.
SPOOL_SPANS = {}
SPOOL_LOCK = threading.Lock()


def spool_span(spool):
    key = spool.with_suffix('')
    offset, low, high = SPOOL_SPANS.get(key, (0, None, None))
    with spool.open('rb') as handle:
        handle.seek(offset)
        tail = handle.read()
    tail = tail[:tail.rfind(b'\n') + 1]
    for line in tail.splitlines():
        at = json.loads(line)['received_ns']
        low, high = (at, at) if low is None else (min(low, at), max(high, at))
    SPOOL_SPANS[key] = offset + len(tail), low, high
    return low, high


def replay_partition(root, relative, minute_ns):
    import pyarrow.parquet as pq
    from storage import unique_rows
    path = (Path(root) / relative).resolve()
    if not path.is_relative_to((Path(root) / 'events').resolve()):
        raise ValueError('Archive partition unavailable or expired')
    rows = []
    for part in sorted(path.glob('*.parquet')):
        # Filter in Arrow: converting the whole hour to Python rows per minute cost ~60x.
        rows.extend(pq.read_table(part, filters=[('received_ns', '>=', minute_ns),
                                                 ('received_ns', '<', minute_ns + 60_000_000_000)]).to_pylist())
    # Recovery of a just-stopped consumer may need the synced minute still in
    # the temporary spool. Ignore a partial final line, never invent its payload.
    with SPOOL_LOCK:
        spools = [p for p in sorted((Path(root) / 'spool').glob('*')) if p.suffix in ('.wal', '.sealed')]
        for key in set(SPOOL_SPANS) - {p.with_suffix('') for p in spools}:
            del SPOOL_SPANS[key]  # archived
        relevant = []
        for spool in spools:
            try:
                low, high = spool_span(spool)
            except FileNotFoundError:
                continue
            if low is not None and low < minute_ns + 60_000_000_000 and high >= minute_ns:
                relevant.append(spool)
    for spool in relevant:
        try:
            raw = spool.read_bytes()
        except FileNotFoundError:
            continue
        for line in raw[:raw.rfind(b'\n') + 1].splitlines():
            row = json.loads(line)
            if (minute_ns <= row['received_ns'] < minute_ns + 60_000_000_000 and
                    str(partition(root, row).relative_to(root)).replace('\\', '/') == relative):
                rows.append(row)
    result = {}
    for row in unique_rows(rows):
        packet = json.loads(row['payload'])
        packet['_hub'] = {k: row[k] for k in ('event_id', 'session', 'sequence', 'stream',
                                            'received_ns', 'monotonic_ns', 'historical')}
        packet['_hub']['partition'] = relative
        result[row['event_id']] = json.dumps(packet, separators=(',', ':'))
    return result


class Hub:
    def __init__(self, root, config, store=None):
        self.root = Path(root)
        self.config = config
        self.store = store or Store(root, int(config.get('reserve_bytes', 30_000_000_000)))
        registry = self.root / 'registry.json'
        self.registry = json.loads(registry.read_text()) if registry.exists() else {}
        for owner, coins in config.get('consumers', {}).items():
            self.registry.setdefault(owner, coins)
        self.registry['fixed'] = list(config['coins'])
        self.coins = set().union(*map(set, self.registry.values()))
        for coin in self.coins:
            valid_coin(coin)
        self.clients = {}
        self.latest = {}
        self.acks = set()
        self.generation = {'fast': 0, 'slow': 0}
        self.connected = {'fast': False, 'slow': False}
        self.changed = {'fast': asyncio.Event(), 'slow': asyncio.Event()}
        self.seen = {}
        self.first_book = {}
        self.sequence = 0
        self.stop = asyncio.Event()
        self.requests = {}
        self.metadata_error = None
        self.last_funding = {}
        self.market_last = {}
        self.counters = {'received': 0, 'duplicates': 0, 'historical': 0, 'slow_clients': 0}
        self.send_lock = asyncio.Lock()
        self.registry_lock = asyncio.Lock()
        self.last_send = 0.
        self.info_lock = asyncio.Lock()
        self.info_uses = deque()
        self.failed = False
        self.pending_gaps = deque()
        self.retry_logs = {}

    def _retry_warning(self, source, error):
        # Health updates and gap recording remain unthrottled.
        now = time.monotonic()
        last, attempts = self.retry_logs.get(source, (None, 0))
        attempts += 1
        if last is None or now - last >= 300:
            LOG.warning('%s: %r (failed attempts: %d; repeated warnings at most every 5 minutes)',
                        source, error, attempts)
            last = now
        self.retry_logs[source] = (last, attempts)

    def _retry_recovered(self, source):
        previous = self.retry_logs.pop(source, None)
        if previous is not None:
            LOG.info('%s recovered after %d failed attempts', source, previous[1])

    async def public_info(self, payload):
        # Shared public-data allocation comes from the fleet policy.
        weight = 2 if payload['type'] == 'l2Book' else (45 if payload['type'] == 'fundingHistory' else 20)
        budget = self.config.get('rest_weight_per_minute', 120)
        # Background metadata/funding leaves 40 weight/min to /book, which a client waits on: the hourly funding
        # loop alone (~99 coins x 45) otherwise holds the window for ~50 min, books wait past the 10 s handshake
        # timeout and the paper bot's fills fail. Ponytail: 40 = 20 books/min, sized for today's demand (~16 per
        # 2 min); if book consumers outgrow it, serve /book from the live slow-feed book cache instead.
        limit = budget if payload['type'] == 'l2Book' else budget - 40
        while True:
            async with self.info_lock:
                now = time.monotonic()
                while self.info_uses and now - self.info_uses[0][0] >= 60:
                    self.info_uses.popleft()
                if sum(cost for _, cost in self.info_uses) + weight <= limit:
                    self.info_uses.append((now, weight))
                    break
                delay = max(.01, 60 - (now - self.info_uses[0][0]))
            # A large metadata request must not hold the lock while a small book
            # request could still fit in the remaining allocation.
            await asyncio.sleep(delay)
        return await asyncio.to_thread(info, payload)

    async def register(self, owner, coins, additive=False):
        async with self.registry_lock:
            await self._register(owner, coins, additive)

    async def _register(self, owner, coins, additive):
        if not owner or len(owner) > 200:
            raise ValueError('Consumer identity required')
        coins = {valid_coin(c) for c in coins}
        if additive:
            coins.update(self.registry.get(owner, []))
        if sorted(coins) == self.registry.get(owner):
            return
        candidate = dict(self.registry, **{owner: sorted(coins)})
        if self.config.get('continuous_collection', False):
            # A daily screener rotation must not punch holes in research history.
            # Bounded by the subscription budget below; retire markets explicitly
            # in the stored archive registry with capture stopped when it fills.
            candidate['archive'] = sorted(self.coins | coins)
        union = set().union(*map(set, candidate.values()))
        # Reserve 200 subscriptions for the rest of the fleet's private streams.
        if len(union) * 5 > 800:
            raise ValueError('Central subscription budget exceeded')
        await asyncio.to_thread(atomic_json, self.root / 'registry.json', candidate)
        self.registry = candidate
        if union != self.coins:
            self.coins = union
            for event in self.changed.values():
                event.set()

    async def paced_send(self, ws, message):
        # At most 1500 messages/minute across both sockets, leaving fleet headroom.
        # The current 490 subscriptions restore in ~20s after an upstream restart.
        async with self.send_lock:
            await asyncio.sleep(max(0, self.last_send + .04 - time.monotonic()))
            await asyncio.wait_for(ws.send(json.dumps(message)), 5)
            self.last_send = time.monotonic()

    def subscriptions(self, mode):
        result = []
        # Restore the existing collectors first; a large screener universe must
        # not keep calibration feeds waiting through the whole paced startup.
        ordered = list(dict.fromkeys(list(self.config['coins']) + sorted(self.coins)))
        for coin in ordered:
            result.append({'type': 'l2Book', 'coin': coin, 'fast': mode == 'fast'})
            if mode == 'fast':
                result.extend({'type': kind, 'coin': coin} for kind in CHANNELS)
        return result

    def capture(self, coin, stream, packet, exchange_ms=None, historical=False, clocks=None):
        self.sequence += 1
        now, monotonic = clocks or (time.time_ns(), time.monotonic_ns())
        row = {'event_id': f'{self.store.session}:{self.sequence}', 'session': self.store.session,
               'sequence': self.sequence, 'coin': coin, 'stream': stream,
               'exchange_ms': exchange_ms, 'received_ns': now, 'monotonic_ns': monotonic,
               'historical': historical, 'payload': json.dumps(packet, separators=(',', ':'), allow_nan=False)}
        self.store.submit(row)
        enriched = dict(packet, _hub={k: row[k] for k in
                        ('event_id', 'session', 'sequence', 'stream', 'received_ns', 'monotonic_ns', 'historical')})
        enriched['_hub']['partition'] = str(partition(self.root, row).relative_to(self.root)).replace('\\', '/')
        self.counters['received'] += 1
        return enriched

    def broadcast(self, coin, stream, packet):
        text = json.dumps(packet, separators=(',', ':'))
        for ws, client in list(self.clients.items()):
            if (coin, stream) not in client['subscriptions']:
                continue
            try:
                client['queue'].put_nowait(text)
            except asyncio.QueueFull:
                # Drop it from fan-out at once: until its handler exits, every later message used
                # to count it again and spawn another close() task.
                self.clients.pop(ws, None)
                self.counters['slow_clients'] += 1
                LOG.warning('Closing slow consumer %s (queue full)', client.get('owner'))
                asyncio.create_task(ws.close(1013, 'market data gap: slow consumer'))

    def ingest(self, mode, raw):
        clocks = time.time_ns(), time.monotonic_ns()
        packet = json.loads(raw)
        channel, data = packet.get('channel'), packet.get('data')
        if channel == 'subscriptionResponse':
            sub = data['subscription']
            self.acks.add((sub['coin'], stream_key(sub)))
            return
        if channel in ('pong', None):
            return
        if channel == 'error':
            raise ValueError(f'Upstream subscription error: {data}')
        if channel == 'trades':
            if mode != 'fast':
                raise ValueError('Trade received on slow-book connection')
            for trade in data:
                coin = trade['coin']
                if coin not in self.coins:
                    continue
                if trade.get('tid') is None or trade['side'] not in ('A', 'B'):
                    raise ValueError('Trade has invalid ID or aggressor')
                if not all(math.isfinite(float(trade[k])) and float(trade[k]) > 0 for k in ('px', 'sz')):
                    raise ValueError('Invalid trade price/size')
                key = (int(trade['time']), int(trade['tid']))
                seen = self.seen.setdefault(coin, OrderedDict())
                if key in seen:
                    self.counters['duplicates'] += 1
                    continue
                historical = key[0] <= self.first_book.get(coin, float('inf'))
                event = self.capture(coin, 'trades', {'channel': channel, 'data': [trade]}, key[0], historical, clocks)
                seen[key] = None
                # Initial recent-trade batches are 30 trades. Durable checkpoints restore this
                # bounded tail; readers also deduplicate by (coin,time,tid).
                while len(seen) > TRADE_KEYS:
                    seen.popitem(last=False)
                self.counters['historical'] += int(historical)
                self.broadcast(coin, 'trades', event)
            return
        if channel not in ('l2Book', 'bbo', 'activeAssetCtx', 'activeSpotAssetCtx'):
            LOG.warning('Unexpected upstream channel: %s', channel)
            return
        coin = data['coin']
        if coin not in self.coins:
            return
        stream = 'l2_' + mode if channel == 'l2Book' else ('activeAssetCtx' if channel == 'activeSpotAssetCtx' else channel)
        stamp = data.get('time')
        if stamp and channel in ('l2Book', 'bbo'):
            self.first_book.setdefault(coin, stamp)
        if channel == 'l2Book':
            for levels in data['levels']:
                if len(levels) > (5 if mode == 'fast' else 20):
                    raise ValueError('Book mode/depth mismatch')
                if any(not all(math.isfinite(float(l[k])) and float(l[k]) > 0 for k in ('px', 'sz')) for l in levels):
                    raise ValueError('Invalid visible book level')
        event = self.capture(coin, stream, packet, stamp, clocks=clocks)
        self.latest[coin, stream] = event
        self.broadcast(coin, stream, event)

    async def invalidate(self, mode, reason):
        self.connected[mode] = False
        streams = {'l2_slow'} if mode == 'slow' else {'l2_fast', *CHANNELS}
        self.acks = {k for k in self.acks if k[1] not in streams}
        self.latest = {k: v for k, v in self.latest.items() if k[1] not in streams}
        if mode == 'fast':
            self.first_book.clear()
        self.pending_gaps.append({'channel': 'hubStatus', 'data': {
            'mode': mode, 'reason': reason, 'gap_started_ns': time.time_ns()}})
        try:
            self.drain_gaps()
        except Exception:
            LOG.exception('Gap publication pending storage recovery; recording is incomplete')
        # Closing preserves existing consumer disconnect/invalidation paths. No stale cache.
        await asyncio.gather(*(ws.close(1012, 'upstream gap: ' + reason[:80]) for ws, c in list(self.clients.items())
                               if any(s in streams for _, s in c['subscriptions'])), return_exceptions=True)

    def drain_gaps(self):
        while self.pending_gaps and self.store.healthy:
            self.capture('_system', 'gaps', self.pending_gaps[0])
            self.pending_gaps.popleft()

    async def follow(self, mode):
        backoff = 1
        while not self.stop.is_set():
            if not self.store.healthy:
                await asyncio.sleep(1)
                continue
            self.changed[mode].clear()
            started = None
            tasks = []
            try:
                async with websockets.connect(UPSTREAM, ping_interval=None, open_timeout=10,
                                              close_timeout=5, max_queue=1024) as ws:
                    self.generation[mode] += 1
                    self.connected[mode] = True
                    started = time.monotonic()
                    async def subscribe():
                        for sub in self.subscriptions(mode):
                            await self.paced_send(ws, {'method': 'subscribe', 'subscription': sub})
                    async def keepalive():
                        while True:
                            await asyncio.sleep(20)
                            await self.paced_send(ws, {'method': 'ping'})
                    async def receive():
                        while self.store.healthy:
                            raw = await asyncio.wait_for(ws.recv(), 30)
                            self.ingest(mode, raw)
                        s = self.store  # name the cause so an episode can be diagnosed from the log
                        raise OSError('Recording unhealthy: ' + (s.spool_error or s.archive_error or 'dead thread '
                                      + ','.join(t.name for t in s.threads if not t.is_alive())))
                    tasks = [asyncio.create_task(f()) for f in (subscribe, keepalive, receive)]
                    tasks += [asyncio.create_task(self.changed[mode].wait()), asyncio.create_task(self.stop.wait())]
                    # Subscription completion isn't a session failure.
                    await tasks[0]
                    done, _ = await asyncio.wait(tasks[1:], return_when=asyncio.FIRST_COMPLETED)
                    for task in done:
                        task.result()
            except Exception as exc:
                self._retry_warning(f'{mode} feed', exc)
            finally:
                # A healthy multi-hour connection also ends via recv() raising
                # on expiry. Only consecutive short failures should compound.
                if started is not None and time.monotonic() - started > 60:
                    backoff = 1
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                await self.invalidate(mode, 'connection ended')
            await asyncio.sleep(backoff)
            backoff = min(30, backoff * 2)

    async def client(self, ws, path):
        query = parse_qs(urlsplit(path).query)
        owner = query.get('consumer', ['anonymous'])[0]
        client = {'owner': owner, 'subscriptions': set(), 'queue': asyncio.Queue(maxsize=2048)}
        self.clients[ws] = client
        async def send():
            while True:
                await asyncio.wait_for(ws.send(await client['queue'].get()), 5)
        sender = asyncio.create_task(send())
        try:
            async for raw in ws:
                msg = json.loads(raw)
                if msg.get('method') == 'ping':
                    await ws.send(json.dumps({'channel': 'pong'}))
                    continue
                if msg.get('method') == 'register':
                    await self.register(owner, msg['coins'])
                    await ws.send(json.dumps({'channel': 'hubStatus', 'data': {'registered': sorted(self.registry[owner])}}))
                    continue
                if msg.get('method') not in ('subscribe', 'unsubscribe'):
                    raise ValueError('Only public subscriptions are accepted')
                sub = msg['subscription']
                coin, stream = valid_coin(sub['coin']), stream_key(sub)
                if sub.get('nSigFigs') is not None or sub.get('mantissa') is not None:
                    raise ValueError('Shared WebSocket books use full precision')
                if msg['method'] == 'unsubscribe':
                    client['subscriptions'].discard((coin, stream))
                    continue
                await self.register(owner, [coin], additive=True)
                client['subscriptions'].add((coin, stream))
                await ws.send(json.dumps({'channel': 'subscriptionResponse', 'data': msg}))
                previous = self.latest.get((coin, stream))
                if previous is not None and self.store.healthy:
                    await ws.send(json.dumps(previous))
        except (ValueError, KeyError, TypeError) as exc:
            await ws.close(1008, str(exc)[:120])
        except websockets.ConnectionClosed:
            pass
        finally:
            self.clients.pop(ws, None)
            sender.cancel()
            await asyncio.gather(sender, return_exceptions=True)

    def health(self):
        now = time.time_ns()
        streams = {}
        for coin in sorted(self.coins):
            state = {}
            for stream, max_age in (('l2_fast', 10), ('l2_slow', 30), ('activeAssetCtx', 30)):
                event = self.latest.get((coin, stream))
                age = (now - event['_hub']['received_ns']) / 1e9 if event else None
                state[stream] = {'age_seconds': age, 'subscribed': (coin, stream) in self.acks,
                                 'fresh': age is not None and age <= max_age}
            streams[coin] = state
        return {'schema_version': 1, 'timestamp_ns': now, 'session': self.store.session,
                'connected': self.connected, 'generation': self.generation,
                'storage': self.store.status(), 'instruments': streams,
                'subscription_count': len(self.acks), 'clients': len(self.clients),
                'consumers': [{'name': c.get('owner', 'anonymous'), 'subscriptions': len(c['subscriptions'])}
                              for c in self.clients.values()],
                'counters': self.counters, 'metadata_error': self.metadata_error}

    async def snapshot(self, coin, options):
        if not self.store.healthy:
            raise OSError('Recording unavailable')
        await self.register('snapshot', [coin], additive=True)
        payload = dict(options, type='l2Book', coin=coin)
        key = json.dumps(payload, sort_keys=True)
        async def request():
            result = await self.public_info(payload)
            self.capture(coin, 'l2_rest', {'channel': 'l2Book', 'data': result}, result.get('time'))
            return result
        if key not in self.requests:
            self.requests[key] = asyncio.create_task(request())
        task = self.requests[key]
        try:
            return await asyncio.shield(task)
        finally:
            if task.done():
                self.requests.pop(key, None)

    async def http(self, path, headers):
        url = urlsplit(path)
        if url.path == '/ws':
            return None
        try:
            if url.path == '/health':
                data = self.health()
            elif url.path == '/book':
                q = parse_qs(url.query)
                opts = {k: int(q[k][0]) for k in ('nSigFigs', 'mantissa') if k in q}
                data = await self.snapshot(valid_coin(q['coin'][0]), opts)
            elif url.path == '/events':
                q = parse_qs(url.query)
                data = await asyncio.to_thread(replay_partition, self.root, q['partition'][0], int(q['minute_ns'][0]))
            else:
                return HTTPStatus.NOT_FOUND, [], b'Not found\n'
            return HTTPStatus.OK, [('Content-Type', 'application/json')], json.dumps(data).encode()
        except Exception as exc:
            return HTTPStatus.SERVICE_UNAVAILABLE, [('Content-Type', 'application/json')], json.dumps({'error': str(exc)}).encode()

    async def status_loop(self):
        sampled = 0.
        while not self.stop.is_set():
            try:
                self.drain_gaps()
                health = self.health()
                for mode in ('fast', 'slow'):
                    if (self.store.healthy and health['connected'][mode] and health['instruments'] and
                            all(streams['l2_' + mode]['fresh'] and streams['l2_' + mode]['subscribed']
                                for streams in health['instruments'].values())):
                        self._retry_recovered(f'{mode} feed')
                await asyncio.to_thread(atomic_json, self.root / 'health.json', health)
                if self.store.healthy and time.monotonic() - sampled >= 60:
                    self.capture('_system', 'health', {'channel': 'hubHealth', 'data': self.health()})
                    sampled = time.monotonic()
            except Exception:
                LOG.exception('Health file publication failed; HTTP health remains available')
            if not self.store.healthy and not self.failed:
                self.failed = True
                await self.invalidate('fast', 'recording failure')
                await self.invalidate('slow', 'recording failure')
            self.failed = not self.store.healthy
            await asyncio.sleep(5)

    async def metadata_loop(self):
        while not self.stop.is_set():
            try:
                markets = []
                # Preserve instrument definitions for every used namespace. These
                # catalogs do not subscribe to any unused market's tick streams.
                for dex in ['', *sorted({c.split(':')[0] for c in self.coins if ':' in c})]:
                    metadata = await self.public_info({'type': 'meta', 'dex': dex})
                    self.capture('_system', 'metadata', {'channel': 'metadata', 'data': {'dex': dex, 'raw': metadata}})
                    markets.extend(metadata['universe'])
                spot = await self.public_info({'type': 'spotMeta'})
                self.capture('_system', 'spot_metadata', {'channel': 'spotMetadata', 'data': spot})
                now = time.time()
                for market in markets:
                    coin = market['name']
                    if coin not in self.coins:
                        continue
                    decimals = market['szDecimals']
                    item = {'symbol': f'{coin}/USDC:USDC',
                            'timestamp': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(now)),
                            'sz_decimals': decimals, 'maker_fee': .00015 if ':' not in coin else None,
                            'taker_fee': .00045 if ':' not in coin else None,
                            'min_amount': 10. ** -decimals, 'min_notional': 10,
                            'fee_source': 'public_native_base_tier' if ':' not in coin else 'account_and_builder_dependent', 'raw': market}
                    self.capture(coin, 'metadata', {'channel': 'metadata', 'data': item})
                    await asyncio.to_thread(atomic_json, self.root / f'market_{coin_key(coin)}.json', item)
                    # Dated copies only when the definition changed (the hourly parquet 'metadata'
                    # stream already records every poll); otherwise ~2400 identical files a day.
                    body = {k: v for k, v in item.items() if k != 'timestamp'}
                    if self.market_last.get(coin) != body:
                        await asyncio.to_thread(atomic_json, self.root / f'market_{coin_key(coin)}' / f'{int(now)}.json', item)
                        self.market_last[coin] = body
                    since = self.last_funding.get(coin, int((now - 86400) * 1000))
                    rows = await self.public_info({'type': 'fundingHistory', 'coin': coin, 'startTime': since})
                    for row in sorted(rows, key=lambda r: r['time']):
                        stamp = int(row['time'])
                        if stamp < since:
                            continue
                        self.capture(coin, 'funding', {'channel': 'funding', 'data': row}, stamp, True)
                        self.last_funding[coin] = stamp + 1
                self.metadata_error = None
                self._retry_recovered('Metadata/funding')
            except Exception as exc:
                self.metadata_error = str(exc) or type(exc).__name__
                self._retry_warning('Metadata/funding', exc)
            try:
                await asyncio.wait_for(self.stop.wait(), 60 if self.metadata_error else 3600)
            except asyncio.TimeoutError:
                pass

    async def run(self):
        await asyncio.to_thread(self.store.start)
        import hashlib
        manifest = {'schema_version': 1, 'session': self.store.session, 'config': self.config,
                    'started_ns': self.store.started_ns, 'retention_days': 90,
                    'clocks': {'exchange_ms': 'venue UTC milliseconds when provided',
                               'received_ns': 'collector UTC nanoseconds',
                               'monotonic_ns': 'collector host monotonic nanoseconds'},
                    'sources': {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                                for p in Path(__file__).parent.glob('*.py')}}
        await asyncio.to_thread(atomic_json, self.root / f'manifest-{self.store.session}.json', manifest)
        self.seen = {coin: OrderedDict((tuple(key), None) for key in keys)
                     for coin, keys in self.store.trade_keys.items()}
        self.last_funding = dict(self.store.funding_times)
        for sig in (signal.SIGTERM, signal.SIGINT):
            asyncio.get_running_loop().add_signal_handler(sig, self.stop.set)
        async with websockets.serve(self.client, '0.0.0.0', 8766, process_request=self.http,
                                    ping_interval=20, max_size=1 << 20):
            tasks = [asyncio.create_task(f) for f in (self.follow('fast'), self.follow('slow'),
                                                     self.status_loop(), self.metadata_loop())]
            await self.stop.wait()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.to_thread(self.store.close)


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    # websockets logs every connection open/close and each /health probe ("rejected (200 OK)") at INFO.
    logging.getLogger('websockets').setLevel(logging.WARNING)
    config = json.loads(Path(os.getenv('HUB_CONFIG', '/app/hub.json')).read_text())
    if os.getenv('HUB_RATE_POLICY'):
        policy = json.loads(Path(os.environ['HUB_RATE_POLICY']).read_text())
        config['rest_weight_per_minute'] = policy['public_data']['hyperliquid-data-hub']['rest_weight_per_minute']
    asyncio.run(Hub(os.getenv('HUB_DATA', '/data'), config).run())
