"""One writer, recoverable JSONL spool, immutable Parquet batches and 90-day retention."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import logging
import os
from pathlib import Path
import queue
import shutil
import threading
import time
import uuid

import pyarrow as pa
import pyarrow.parquet as pq

SCHEMA = pa.schema([
    ('event_id', pa.string()), ('session', pa.string()), ('sequence', pa.int64()),
    ('coin', pa.string()), ('stream', pa.string()), ('exchange_ms', pa.int64()),
    ('received_ns', pa.int64()), ('monotonic_ns', pa.int64()),
    ('historical', pa.bool_()), ('payload', pa.string()),
])
# Trade keys kept per coin to drop re-sent trades. Hyperliquid replays the last 30 trades on
# every (re)subscribe (BTC/HYPE/ETH/ZEC/PAXG, measured 2026-10-09). The old 10000 cap held ~1M
# keys three times over (~400 MB of the hub's 1 GiB) and a 32 MB checkpoint rewritten each minute.
TRADE_KEYS = 500
LOG = logging.getLogger('hl-hub')

# Archiving builds and frees ~25k row dicts and Arrow tables a minute; glibc keeps the freed
# pages unless asked. With ARROW_DEFAULT_MEMORY_POOL=system (compose), trimming after each
# pass held RSS ~280 MB below the default mimalloc pool and flat (offline replay, 2026-10-09).
try:
    import ctypes
    malloc_trim = ctypes.CDLL('libc.so.6').malloc_trim
except (OSError, AttributeError):  # not glibc
    malloc_trim = lambda pad: 0


def sync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + '.tmp')
    with tmp.open('w', encoding='utf-8') as handle:
        json.dump(value, handle, allow_nan=False, separators=(',', ':'))
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)
    sync_dir(str(path.parent))


def hl_trade_key(row):
    """Hyperliquid trade identity: (time, tid) of the single trade in a hub `trades` row."""
    trade = json.loads(row['payload'])['data'][0]
    return int(trade['time']), int(trade['tid'])


def coin_key(coin):
    # Keep exact exchange identities, including spot @indices and builder namespaces.
    from urllib.parse import quote
    return quote(coin, safe='@_-')


def partition(root, row):
    hour = time.strftime('%Y-%m-%d/%H', time.gmtime(row['received_ns'] / 1e9))
    return Path(root) / 'events' / coin_key(row['coin']) / row['stream'] / hour


def publish(path, rows):
    """Idempotent publication: a retry cannot replace a different committed batch."""
    table = pa.Table.from_pylist(rows, schema=SCHEMA)
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        if not pq.ParquetFile(path).read().equals(table):
            raise ValueError(f'Conflicting committed batch: {path}')
        return
    tmp = path.with_suffix('.tmp')
    pq.write_table(table, tmp, compression='zstd', compression_level=6)
    with tmp.open('rb') as handle:
        os.fsync(handle.fileno())
    if not pq.ParquetFile(tmp).read().equals(table):
        raise ValueError(f'Publication verification failed: {tmp}')
    os.replace(tmp, path)
    sync_dir(str(path.parent))


def unique_rows(rows):
    unique = {}
    for row in rows:
        old = unique.setdefault(row['event_id'], row)
        if old != row:
            raise ValueError(f'Conflicting event: {row["event_id"]}')
    return sorted(unique.values(), key=lambda r: (r['received_ns'], r['session'], r['sequence']))


class Store:
    """Venue-neutral writer: one Store root per venue (the partition path has no venue level).
    `trade_key(row) -> (time, id) | None` identifies a `trades` row for replay dedupe; the
    default parses Hyperliquid payloads, other venue hubs pass their own (None = no dedupe)."""
    def __init__(self, root, reserve_bytes=30_000_000_000, max_pending_bytes=64 << 20,
                 rotate_seconds=60, free_bytes=None, trade_key=hl_trade_key):
        self.trade_key = trade_key
        self.root = Path(root)
        self.spool = self.root / 'spool'
        self.spool.mkdir(parents=True, exist_ok=True)
        # Docker/Linux flock is held for the whole process; test on the real bind mount.
        import fcntl
        self.owner = (self.root / 'writer.lock').open('a')
        try:
            fcntl.flock(self.owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except Exception:
            self.owner.close()
            raise
        self.reserve = reserve_bytes
        self.free_bytes = free_bytes or (lambda: shutil.disk_usage(self.root).free)
        self.max_pending = max_pending_bytes
        self.pending_bytes = 0
        self.queue = queue.Queue()
        self.lock = threading.Lock()
        self.stopping = threading.Event()
        self.spool_error = self.archive_error = self.maintenance_error = None
        self.watermark = None
        self.archive_watermark = None
        self.recovery_gaps = []
        self.rotate_seconds = rotate_seconds
        self.threads = []
        # 4 threads: ~3.5x serial on the bind mount (8 gave 5x) with fewer malloc arenas.
        self.pool = ThreadPoolExecutor(4, thread_name_prefix='publish')
        self.session = uuid.uuid4().hex
        self.last_maintenance = 0
        self.started_ns = time.time_ns()
        self.started = False
        checkpoint = self.root / 'trade-keys.json'
        self.trade_keys = json.loads(checkpoint.read_text()) if checkpoint.exists() else {}
        self.trade_keys = {coin: keys[-TRADE_KEYS:] for coin, keys in self.trade_keys.items()}
        self.trade_seen = {}
        funding = self.root / 'funding-times.json'
        self.funding_times = json.loads(funding.read_text()) if funding.exists() else {}

    @property
    def healthy(self):
        alive = not self.started or self.stopping.is_set() or all(t.is_alive() for t in self.threads)
        return alive and not (self.spool_error or self.archive_error)

    def submit(self, row):
        encoded = (json.dumps(row, separators=(',', ':'), allow_nan=False) + '\n').encode()
        with self.lock:
            if self.pending_bytes + len(encoded) > self.max_pending:
                self.spool_error = 'Pending capture capacity exhausted; ingestion stopped'
                raise BufferError(self.spool_error)
            self.pending_bytes += len(encoded)
        self.queue.put((row, encoded))

    def recover(self, publish_pending=True):
        # A .wal can be left by an unclean exit. Complete lines are recoverable;
        # keep the original file as evidence if its last line is torn.
        for path in sorted(self.spool.glob('*.wal')):
            raw = path.read_bytes()
            end = raw.rfind(b'\n') + 1
            if end != len(raw):
                evidence = path.with_suffix('.incomplete')
                os.replace(path, evidence)
                if end:
                    with path.with_suffix('.sealed').open('wb') as out:
                        out.write(raw[:end]); out.flush(); os.fsync(out.fileno())
                self.recovery_gaps.append({'file': evidence.name, 'reason': 'unclean spool tail'})
            else:
                os.replace(path, path.with_suffix('.sealed'))
        for path in sorted(self.spool.glob('*.sealed')):
            if publish_pending:
                self.archive(path)
            else:
                # Restore deduplication before reconnecting, but let the archive
                # worker publish the backlog without delaying public capture.
                with path.open(encoding='utf-8') as handle:
                    self.remember_rows(json.loads(line) for line in handle)
        if self.recovery_gaps:
            atomic_json(self.root / f'recovery-{self.session}.json', self.recovery_gaps)

    def start(self):
        marker = self.root / 'capture-session.json'
        if marker.exists():
            previous = json.loads(marker.read_text())
            if not previous.get('clean'):
                self.recovery_gaps.append({'reason': 'unclean session; uncommitted tail unavailable', 'previous': previous})
        self.recover(publish_pending=False)
        atomic_json(marker, {'session': self.session, 'started_ns': self.started_ns, 'clean': False})
        self.threads = [threading.Thread(target=self.write_loop, name='spool', daemon=True),
                        threading.Thread(target=self.archive_loop, name='parquet', daemon=True)]
        for thread in self.threads:
            thread.start()
        self.started = True

    def write_loop(self):
        # Never append mode: writes go to an offset this thread tracks itself. On the Docker
        # Desktop bind mount, an append-mode write can land early, on top of an earlier fsynced
        # batch, while another thread keeps opening and reading the file (/events reads the
        # active WAL); tests/stress_spool_append.py reproduces that with a bare file. The spool
        # tears of 2026-11-21 and 2026-12-04 had this layout and happened during replays.
        def open_wal():
            wal = self.spool / f'{time.time_ns()}-{self.session}.wal'
            return wal, os.open(wal, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)

        fd = None
        offset = 0
        opened = synced = time.monotonic()
        batch = []
        try:
            path, fd = open_wal()
            while not self.stopping.is_set() or batch or not self.queue.empty():
                try:
                    batch.append(self.queue.get(timeout=0.05))
                except queue.Empty:
                    pass
                now = time.monotonic()
                # Frames are broadcast before this fsync (latency first), so an unclean VM kill
                # loses at most ~50 ms of frames consumers already saw (was ~1 s). fsync on the
                # /data bind mount costs ~1 ms, so 20/s is cheap. Zero loss would need publish-
                # after-fsync: tried 2026-11-07, +6 ms p50 / +27 ms p99 from GIL handoffs; reverted.
                if batch and (now - synced >= 0.05 or self.stopping.is_set()):
                    try:
                        if self.free_bytes() < self.reserve:
                            raise OSError('Free-space reserve reached')
                        data = b''.join(item[1] for item in batch)
                        done = 0
                        while done < len(data):
                            done += os.pwrite(fd, data[done:], offset + done)
                        os.fsync(fd)
                        offset += len(data)
                        self.watermark = batch[-1][0]['event_id']
                        with self.lock:
                            self.pending_bytes -= len(data)
                        batch.clear()
                        self.spool_error = None
                        synced = now
                    except Exception as exc:
                        self.spool_error = str(exc)
                        # Roll back a partial append before retrying the same bytes.
                        try:
                            os.ftruncate(fd, offset)
                        except Exception:
                            return  # pending memory and original spool remain; health stays failed
                        time.sleep(1)
                        continue
                if now - opened >= self.rotate_seconds and not batch:
                    os.close(fd)
                    fd = None
                    os.replace(path, path.with_suffix('.sealed'))
                    sync_dir(str(self.spool))
                    path, fd = open_wal()
                    offset = 0
                    opened = now
            os.close(fd)
            fd = None
            os.replace(path, path.with_suffix('.sealed'))
            sync_dir(str(self.spool))
        except Exception as exc:
            self.spool_error = str(exc)
        finally:
            if fd is not None:
                os.close(fd)

    def archive(self, path):
        rows = [json.loads(line) for line in path.read_text(encoding='utf-8').splitlines()]
        groups = {}
        for row in rows:
            groups.setdefault(partition(self.root, row), []).append(row)
        # ~450 tiny parquet files per WAL minute, each write+fsync+readback on a bind mount: I/O
        # bound and GIL-free in pyarrow/fsync, so threads give ~5x (bench 42 s -> 8 s, 2026-10-02).
        # map() re-raises the first failure; the sealed WAL stays and publish() is idempotent per path.
        list(self.pool.map(lambda item: publish(item[0] / f'{path.stem}.parquet', item[1]), groups.items()))
        self.remember_rows(rows)
        if any(row['stream'] == 'trades' for row in rows):
            atomic_json(self.root / 'trade-keys.json', self.trade_keys)
        if any(row['stream'] == 'funding' for row in rows):
            atomic_json(self.root / 'funding-times.json', self.funding_times)
        if rows:
            self.archive_watermark = rows[-1]['event_id']
        path.unlink()
        sync_dir(str(self.spool))

    def remember_rows(self, rows):
        for row in rows:
            if row['stream'] == 'trades':
                key = self.trade_key(row) if self.trade_key else None
                if key is None:
                    continue
                keys = self.trade_keys.setdefault(row['coin'], [])
                # A set mirror keeps the membership test O(1) (a list scan was ~50% of the
                # hub's CPU at the old 10000 cap, py-spy 2026-10-02).
                seen = self.trade_seen.get(row['coin'])
                if seen is None:  # built once per coin; setdefault would rebuild it on every row
                    seen = self.trade_seen[row['coin']] = {tuple(k) for k in keys}
                key = tuple(key)
                if key not in seen:
                    keys.append(list(key))
                    seen.add(key)
                    if len(keys) > TRADE_KEYS:
                        seen.difference_update(map(tuple, keys[:-TRADE_KEYS]))
                        del keys[:-TRADE_KEYS]
            elif row['stream'] == 'funding':
                self.funding_times[row['coin']] = max(self.funding_times.get(row['coin'], 0), row['exchange_ms'] + 1)

    def maintenance(self, now=None):
        now = time.time() if now is None else now
        failed = []
        for directory in (self.root / 'events').glob('*/*/*/*'):
            if self.stopping.is_set():
                return
            # An hour of compaction across the fleet must not delay new publication
            # for minutes. Drain sealed batches between individual partitions.
            if self.started:
                self.drain()
            if not directory.is_dir():
                continue
            # A failure here only skips this partition until the next pass: sources are unlinked
            # only after publish(target) succeeds and re-runs dedupe. Raising instead flipped the
            # whole hub unhealthy until a full ~100 min walk.
            try:
                from datetime import datetime, timezone
                hour = datetime.strptime(directory.parent.name + directory.name, '%Y-%m-%d%H').replace(tzinfo=timezone.utc).timestamp()
                paths = sorted(directory.glob('*.parquet'))
                if hour + 3600 < now - 90 * 86400:
                    # Only committed canonical partitions are eligible; never spool/evidence.
                    for path in paths:
                        path.unlink()
                    continue
                if hour + 3600 >= now or len(paths) < 2:
                    continue
                rows = unique_rows([r for p in paths for r in pq.ParquetFile(p).read().to_pylist()])
                digest = hashlib.sha256('\n'.join(r['event_id'] for r in rows).encode()).hexdigest()[:24]
                target = directory / f'compact-{digest}.parquet'
                publish(target, rows)
                for path in paths:
                    if path != target:
                        path.unlink()
                sync_dir(str(directory))
            except Exception as exc:
                failed.append(f'{directory.relative_to(self.root)}: {exc!r}')
                LOG.warning('Compaction skipped %s', failed[-1])
        self.maintenance_error = f'{len(failed)} partition(s) skipped; last {failed[-1]}' if failed else None

    def drain(self):
        """Publish every sealed WAL; health follows the latest drain, not a whole maintenance walk.

        On the Docker Desktop bind mount a just-renamed .sealed once read as missing (ENOENT 0.3 s
        after its rename, archived normally a pass later; 2026-11-29 13:15). The error was held
        until the ~100 min walk finished, so the hub dropped its feeds for 2 h. Such a file is
        retried next pass; any other failure is unhealthy until a later drain succeeds."""
        worked = False
        for path in sorted(self.spool.glob('*.sealed')):
            if self.stopping.is_set():
                return worked
            try:
                self.archive(path)
            except FileNotFoundError as exc:
                if exc.filename != str(path):
                    self.archive_error = str(exc)
                    return worked
                LOG.warning('Sealed spool %s unreadable; retrying next pass', path.name)
                continue
            except Exception as exc:
                self.archive_error = str(exc)
                return worked
            worked = True
        self.archive_error = None
        return worked

    def archive_loop(self):
        while not self.stopping.wait(1):
            try:
                if self.free_bytes() < self.reserve:
                    raise OSError('Free-space reserve reached')
                worked = self.drain()
                if time.time() - self.last_maintenance > 300:
                    self.maintenance()
                    self.last_maintenance = time.time()
                    worked = True
                if worked:
                    malloc_trim(0)
            except Exception as exc:
                self.archive_error = str(exc)

    def status(self):
        return {'healthy': self.healthy, 'spool_error': self.spool_error,
                'archive_error': self.archive_error, 'maintenance_error': self.maintenance_error,
                'pending_bytes': self.pending_bytes,
                'durable_event': self.watermark, 'published_event': self.archive_watermark,
                'free_bytes': self.free_bytes(), 'reserve_bytes': self.reserve,
                'started_ns': self.started_ns, 'recovery_gaps': self.recovery_gaps}

    def close(self):
        self.stopping.set()
        for thread in self.threads:
            thread.join(timeout=15)
        if self.threads and self.threads[0].is_alive():
            raise RuntimeError('Writer could not drain; uncommitted interval must remain marked incomplete')
        if self.started and (self.pending_bytes or self.spool_error):
            raise RuntimeError('Writer failed; uncommitted interval must remain marked incomplete')
        # A sealed, fsynced WAL is already durable. Publishing it is restartable
        # work and must not consume the container's shutdown grace period.
        if not self.started:
            for path in sorted(self.spool.glob('*.sealed')):
                self.archive(path)
        if self.started:
            atomic_json(self.root / 'capture-session.json', {'session': self.session, 'clean': True,
                        'durable_event': self.watermark, 'closed_ns': time.time_ns()})
        # A slow Parquet publication may still be finishing. Capture is clean
        # once the spool thread drained; its sealed WAL makes publication retryable.
        # Keep ownership until that thread (which holds self) or the process exits.
        if not any(t.is_alive() for t in self.threads):
            self.pool.shutdown(wait=False)
            self.owner.close()
