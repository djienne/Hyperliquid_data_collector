"""Stress check for the spool writer on a real Docker Desktop bind mount. Not a unit test.

Finding (2026-12-04): when other threads keep opening and reading a file that is being written
in append mode on the bind mount, an appended batch sometimes lands at an earlier end-of-file and
overwrites a batch that was already fsynced. Nothing reports an error. The hub spool tears of
2026-11-21 and 2026-12-04 had exactly this layout and happened while a replay was reading
/events, which reads the active WAL on every request.

Modes:
  append  raw file in 'ab' mode, as write_loop wrote before the fix, one write every 10 ms
  pwrite  raw file, the writer keeps its own offset (the fix, in isolation)
  store   the real Store.write_loop from storage.py (about 20 writes/s)

Measured 2026-12-04, 420 s per run, 26 000-31 000 writes per run:
  append, 4 readers: lost batches in 4 of 5 runs (11, 2, 2, 0, 1)
  append, 0 readers: 0 in 3 runs
  pwrite, 4 readers: 0 in 4 runs
  store, 4 readers, 900 s: 0 with the fixed writer, and also 0 with the old append writer. At the
  hub's write rate this test is too weak to show the fault, so the raw modes carry the evidence.

Run from HYPERLIQUID_DATA, on an empty scratch folder of the same drive (never on data/hub):
  docker run --rm --cpus 1 --network none -v <scratch>:/t -v ./hub:/app:ro --entrypoint python \
      hyperliquid-data-hub:local /app/tests/stress_spool_append.py <mode> <seconds> <readers>
It prints one JSON line; "n_breaks" and "unparseable_lines" must be 0.
"""
import json
import os
import sys
import threading
import time
from pathlib import Path

mode, secs, readers = sys.argv[1], float(sys.argv[2]), int(sys.argv[3])
ROOT = Path('/t/stress-data')
SPOOL = ROOT / 'spool'
SPOOL.mkdir(parents=True, exist_ok=True)
assert not any(SPOOL.iterdir()), f'{SPOOL} must be empty'
stop = threading.Event()
stats = {'writes': 0, 'reads': 0}
payload = 'x' * 380


def rows(first, count):
    return [{'event_id': f'stress:{s}', 'sequence': s, 'received_ns': time.time_ns(), 'payload': payload}
            for s in range(first, first + count)]


def raw_writer():
    seq, n = 1, 0

    def open_wal():
        path = SPOOL / f'{n:05d}.wal'
        return path, (path.open('ab') if mode == 'append' else os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL))

    path, out = open_wal()
    offset, opened = 0, time.monotonic()
    while not stop.is_set():
        count = 40 + seq % 40
        data = b''.join((json.dumps(r) + '\n').encode() for r in rows(seq, count))
        seq += count
        if mode == 'append':
            out.write(data); out.flush(); os.fsync(out.fileno())
        else:
            done = 0
            while done < len(data):
                done += os.pwrite(out, data[done:], offset + done)
            os.fsync(out)
            offset += len(data)
        stats['writes'] += 1
        if time.monotonic() - opened >= 20:
            out.close() if mode == 'append' else os.close(out)
            os.replace(path, path.with_suffix('.sealed'))
            n += 1
            path, out = open_wal()
            offset, opened = 0, time.monotonic()
        time.sleep(0.01)
    out.close() if mode == 'append' else os.close(out)
    os.replace(path, path.with_suffix('.sealed'))


def store_writer():
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from storage import Store
    store = Store(ROOT, reserve_bytes=0, rotate_seconds=20)
    loop = threading.Thread(target=store.write_loop)
    loop.start()
    seq = 1
    while not stop.is_set():
        count = 40 + seq % 40
        for row in rows(seq, count):
            store.submit(row)
        seq += count
        stats['writes'] += 1
        time.sleep(0.01)
    store.stopping.set()
    loop.join()
    assert store.spool_error is None, store.spool_error


def reader():
    # What hub.py spool_span does on every /events request.
    spans = {}
    while not stop.is_set():
        for spool in sorted(SPOOL.glob('*')):
            key = spool.with_suffix('')
            try:
                with spool.open('rb') as handle:
                    handle.seek(spans.get(key, 0))
                    tail = handle.read()
                spans[key] = spans.get(key, 0) + tail.rfind(b'\n') + 1
                stats['reads'] += 1
            except OSError:
                pass  # renamed between the listing and the open


threads = [threading.Thread(target=store_writer if mode == 'store' else raw_writer)]
threads += [threading.Thread(target=reader) for _ in range(readers)]
for t in threads:
    t.start()
time.sleep(secs)
stop.set()
for t in threads:
    t.join()

bad, breaks, last, total = 0, [], 0, 0
for path in sorted(SPOOL.glob('*.sealed')):
    for line in path.read_bytes().split(b'\n')[:-1]:
        try:
            s = json.loads(line)['sequence']
        except ValueError:
            bad += 1
            continue
        total += 1
        if s != last + 1:
            breaks.append((path.name, last, s))
        last = s
    path.unlink()
print(json.dumps({'mode': mode, 'seconds': secs, 'readers': readers, **stats, 'rows': total,
                  'unparseable_lines': bad, 'n_breaks': len(breaks), 'first_breaks': breaks[:5]}))
sys.exit(1 if bad or breaks else 0)
