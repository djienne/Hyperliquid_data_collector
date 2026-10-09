"""Read-only capture audit and measured local relay latency. Run through Compose."""
import argparse
import asyncio
from datetime import datetime, timezone
import json
from pathlib import Path
import statistics
import time
from urllib.request import urlopen

import pyarrow.parquet as pq
import websockets

# User-approved archive acceptance tolerance (2026-10-09); live freshness is separate.
MAX_BOOK_GAP_SECONDS = 30 * 60


async def probe(origin, seconds):
    samples = []
    started = time.monotonic_ns()
    url = origin.replace('http', 'ws', 1) + '/ws?consumer=acceptance-probe'
    async with websockets.connect(url, ping_interval=20) as ws:
        for fast in (True, False):
            await ws.send(json.dumps({'method': 'subscribe', 'subscription': {'type': 'l2Book', 'coin': 'ETH', 'fast': fast}}))
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            try:
                packet = json.loads(await asyncio.wait_for(ws.recv(), max(.01, end - time.monotonic())))
            except asyncio.TimeoutError:
                break
            stamp = packet.get('_hub', {}).get('monotonic_ns')
            if stamp is not None and stamp >= started:  # don't count cached startup books as relay delay
                samples.append((time.monotonic_ns() - stamp) / 1e6)
    samples.sort()
    p99 = samples[min(len(samples) - 1, int(len(samples) * .99))] if samples else None
    return {'samples': len(samples), 'p50_ms': statistics.median(samples) if samples else None,
            'p99_ms': p99,
            'max_ms': max(samples) if samples else None,
            'passed': len(samples) >= 50 and p99 < 10}


def day_tables(directory, columns):
    for hour in sorted(directory.glob('*')):
        # Compaction publishes then removes inputs. Never accept a partial scan.
        for attempt in range(3):
            paths = sorted(hour.glob('*.parquet'))
            try:
                tables = [pq.ParquetFile(path).read(columns=columns) for path in paths]
                if paths == sorted(hour.glob('*.parquet')):
                    break
            except FileNotFoundError:
                pass
        else:
            raise RuntimeError(f'Archive partition changed repeatedly: {hour}')
        yield from tables


def full_day(root, date, health):
    start = datetime.strptime(date, '%Y-%m-%d').replace(tzinfo=timezone.utc).timestamp()
    end = start + 86400
    if time.time() < end + 120:
        return {'passed': False, 'reason': 'UTC day and publication grace have not finished'}
    from storage import coin_key
    # Today's screener universe is not evidence of yesterday's subscriptions.
    # Conservatively require a whole day for every coin declared at any point
    # that day; an intraday addition may still fail until its first full day.
    coins, health_stamps = set(), []
    for table in day_tables(root / 'events' / '_system' / 'health' / date, ['received_ns', 'payload']):
        for row in table.to_pylist():
            coins.update(json.loads(row['payload'])['data']['instruments'])
            health_stamps.append(row['received_ns'] / 1e9)
    health_stamps.sort()
    health_gap = max(b - a for a, b in zip([start] + health_stamps, health_stamps + [end]))
    if not coins or health_gap > MAX_BOOK_GAP_SECONDS:
        return {'date': date, 'passed': False, 'reason': 'Historical subscription evidence missing or gapped',
                'health_max_gap_seconds': health_gap}
    results, total_bytes = [], 0
    for coin in sorted(coins):
        for stream in ('l2_fast', 'l2_slow', 'bbo', 'trades'):
            stamps, ids = [], set()
            duplicate = 0
            for table in day_tables(root / 'events' / coin_key(coin) / stream / date, ['received_ns', 'event_id']):
                for stamp, event_id in zip(table['received_ns'].to_pylist(), table['event_id'].to_pylist()):
                    if event_id in ids:
                        duplicate += 1
                        continue
                    ids.add(event_id); stamps.append(stamp / 1e9)
            stamps.sort()
            gaps = [b - a for a, b in zip([start] + stamps, stamps + [end])]
            # No trading is a valid observation on an illiquid market. Periodic
            # L2 feeds, unlike BBO and trades, must demonstrate continuous coverage.
            passed = duplicate == 0 and (stream not in ('l2_fast', 'l2_slow') or max(gaps) <= MAX_BOOK_GAP_SECONDS)
            results.append({'coin': coin, 'stream': stream, 'events': len(ids),
                            'max_gap_seconds': max(gaps), 'duplicate_event_ids': duplicate, 'passed': passed})
    # Include context, metadata, control evidence and gaps in disk budgeting.
    total_bytes = sum(p.stat().st_size for p in (root / 'events').glob(f'*/*/{date}/*/*.parquet'))
    projected = int(total_bytes * 90 * 1.5)  # 50% allowance for a busier market
    available = health['storage']['free_bytes'] - health['storage']['reserve_bytes']
    return {'date': date, 'passed': bool(results) and all(r['passed'] for r in results) and projected <= available,
            'universe_source': 'archived health; full day required for every declared instrument',
            'instrument_count': len(coins), 'health_max_gap_seconds': health_gap,
            'max_book_gap_seconds': MAX_BOOK_GAP_SECONDS,
            'daily_bytes': total_bytes, 'projected_90d_bytes_with_headroom': projected,
            'available_above_reserve': available, 'streams': results}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--origin', default='http://127.0.0.1:8766')
    parser.add_argument('--root', type=Path, default=Path('/data'))
    parser.add_argument('--probe-seconds', type=int, default=0)
    parser.add_argument('--full-day')
    args = parser.parse_args()
    with urlopen(args.origin + '/health', timeout=10) as response:
        health = json.load(response)
    ready = (bool(health['instruments']) and health['storage']['healthy']
             and health['subscription_count'] == 5 * len(health['instruments'])
             and all(health['connected'].values()) and not health.get('metadata_error')
             and all(s['fresh'] and s['subscribed'] for c in health['instruments'].values() for s in c.values()))
    result = {'ready': ready, 'health': health}
    if args.probe_seconds:
        result['latency'] = asyncio.run(probe(args.origin, args.probe_seconds))
    if args.full_day:
        result['day'] = full_day(args.root, args.full_day, health)
    print(json.dumps(result, indent=2))
    if not ready or any(not result[k]['passed'] for k in ('latency', 'day') if k in result):
        raise SystemExit(1)


if __name__ == '__main__':
    main()
