"""Read canonical events and project legacy research columns without copying datasets."""
from datetime import datetime, timezone
import json
from pathlib import Path
from urllib.parse import quote

import pyarrow.parquet as pq

STREAMS = {'orderbooks': 'l2_fast', 'orderbooks_slow': 'l2_slow', 'prices': 'bbo',
           'trades': 'trades', 'contexts': 'activeAssetCtx', 'asset_ctx': 'activeAssetCtx',
           'funding': 'funding'}


def files(root, coin, stream, start_ms=None, end_ms=None):
    base = Path(root) / 'events' / quote(coin, safe='@_-') / stream
    for directory in sorted(base.glob('*/*')):
        hour = datetime.strptime(directory.parent.name + directory.name, '%Y-%m-%d%H').replace(tzinfo=timezone.utc).timestamp() * 1000
        if start_ms is not None and hour + 3600000 < start_ms:
            continue
        if end_ms is not None and hour > end_ms:
            continue
        yield from sorted(directory.glob('*.parquet'))


def events(root, coin, stream, start_ms=None, end_ms=None):
    seen = set()
    for path in files(root, coin, stream, start_ms, end_ms):
        try:
            table = pq.ParquetFile(path).read()
        except FileNotFoundError:
            # A compactor may remove a path after enumeration; retry the partition.
            for replacement in sorted(path.parent.glob('compact-*.parquet')):
                for row in pq.ParquetFile(replacement).read().to_pylist():
                    if row['event_id'] not in seen:
                        seen.add(row['event_id']); yield row
            continue
        for row in table.to_pylist():
            if row['event_id'] in seen:
                continue
            seen.add(row['event_id'])
            yield row


def project(row, kind, depth=20):
    data = json.loads(row['payload'])['data']
    base = {'timestamp': row['received_ns'] / 1e9, 'exchange_timestamp': row['exchange_ms'],
            'symbol': row['coin'], 'event_id': row['event_id']}
    if kind in ('orderbooks', 'orderbooks_slow'):
        out = dict(base)
        for side, levels in zip(('bid', 'ask'), data['levels']):
            for i in range(depth):
                out[f'{side}_price_{i}'] = float(levels[i]['px']) if i < len(levels) else None
                out[f'{side}_size_{i}'] = float(levels[i]['sz']) if i < len(levels) else None
        yield out
    elif kind == 'prices':
        for side, level in zip(('bid', 'ask'), data['bbo']):
            if level is not None:
                yield dict(base, price=float(level['px']), size=float(level['sz']), side=side)
    elif kind == 'trades':
        for t in data:
            yield dict(base, price=float(t['px']), size=float(t['sz']),
                       side='buy' if t['side'] == 'B' else 'sell', trade_id=str(t['tid']),
                       exchange_timestamp=int(t['time']))
    elif kind in ('contexts', 'asset_ctx'):
        ctx = data['ctx']
        yield dict(base, funding_rate=float(ctx['funding']) if 'funding' in ctx else None,
                   mark_price=float(ctx['markPx']), oracle_price=float(ctx['oraclePx']) if 'oraclePx' in ctx else None)
    elif kind == 'funding':
        yield dict(base, funding_rate=float(data['fundingRate']), mark_price=None)


def load(root, coin, kind, start_ms=None, end_ms=None, columns=None):
    depth = 20
    if columns is not None and kind in ('orderbooks', 'orderbooks_slow'):
        depth = min(20, 1 + max((int(c.rsplit('_', 1)[1]) for c in columns
                               if c.startswith(('bid_price_', 'ask_price_', 'bid_size_', 'ask_size_'))), default=-1))
    rows = [out for event in events(root, coin, STREAMS[kind], start_ms, end_ms) for out in project(event, kind, depth)]
    rows.sort(key=lambda row: row['timestamp'])
    # Earliest receipt is the only defensible availability time for replayed trades.
    if kind == 'trades':
        seen, unique = set(), []
        for row in rows:
            key = row['symbol'], row['exchange_timestamp'], row['trade_id']
            if key not in seen:
                seen.add(key); unique.append(row)
        rows = unique
    if columns is not None:
        selected = set(columns)
        rows = [{k: v for k, v in row.items() if k in selected} for row in rows]
    return rows
