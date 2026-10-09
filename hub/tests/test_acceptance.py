"""The allowed archive gap is inclusive; absent streams and duplicates still fail."""
from datetime import datetime, timezone
from pathlib import Path
import json
import tempfile
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from verify import full_day


class AcceptanceTests(unittest.TestCase):
    def test_thirty_minute_boundary_and_missing_data(self):
        date = '2026-01-01'
        start_ns = int(datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp()) * 10**9
        health = {'instruments': {'ETH': {}},
                  'storage': {'free_bytes': 10**12, 'reserve_bytes': 30 * 10**9}}
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            history = root / 'events' / '_system' / 'health' / date / '00' / 'sample.parquet'
            history.parent.mkdir(parents=True)
            historical = pa.table({
                'received_ns': [start_ns + offset * 10**9 for offset in range(0, 86400, 1800)],
                'payload': [json.dumps({'data': {'instruments': {'ETH': {}}}})] * 48,
            })
            pq.write_table(historical, history)
            for stream in ('l2_fast', 'l2_slow'):
                for hour in range(24):
                    path = root / 'events' / 'ETH' / stream / date / f'{hour:02}' / 'sample.parquet'
                    path.parent.mkdir(parents=True)
                    pq.write_table(pa.table({
                        'received_ns': [start_ns + (hour * 3600 + offset) * 10**9 for offset in (0, 1800)],
                        'event_id': [f'{stream}:{hour}:{offset}' for offset in (0, 1800)],
                    }), path)
            result = full_day(root, date, health)
            self.assertTrue(result['passed'])
            self.assertEqual(result['max_book_gap_seconds'], 1800)
            path = root / 'events' / 'ETH' / 'l2_fast' / date / '00' / 'sample.parquet'
            table = pq.read_table(path).to_pydict()
            table['received_ns'][1] += 1_000_000  # 1800.001 seconds
            pq.write_table(pa.table(table), path)
            self.assertFalse(full_day(root, date, health)['passed'])
            table['received_ns'][1] -= 1_000_000
            table['event_id'][1] = table['event_id'][0]
            pq.write_table(pa.table(table), path)
            self.assertFalse(full_day(root, date, health)['passed'])
            table['event_id'][1] = 'l2_fast:0:1800'
            pq.write_table(pa.table(table), path)
            self.assertTrue(full_day(root, date, health)['passed'])
            health['instruments']['ABSENT'] = {}
            # A market added today cannot invalidate an earlier capture day.
            self.assertTrue(full_day(root, date, health)['passed'])
            changed = historical.to_pydict()
            changed['payload'][0] = json.dumps({'data': {'instruments': {'ETH': {}, 'ABSENT': {}}}})
            pq.write_table(pa.table(changed), history)
            self.assertFalse(full_day(root, date, health)['passed'])
            # Missing historical registry evidence must not silently shrink scope.
            history.unlink()
            self.assertFalse(full_day(root, date, health)['passed'])
