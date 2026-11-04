"""Archive replay finds spool rows through appends and sealing, and stops
re-reading spool files for minutes they cannot contain."""
import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from hub import replay_partition
from storage import partition
from test_capture import event


class SpoolReplayTests(unittest.TestCase):
    def test_cached_spans_follow_appends_and_sealing(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'spool').mkdir()
            now = time.time_ns() // 60_000_000_000 * 60_000_000_000
            first, later = event(1, at=now), event(2, at=now + 1_000_000_000)
            wal = root / 'spool' / '1-test.wal'
            wal.write_text(json.dumps(first) + '\n')
            relative = partition(root, first).relative_to(root).as_posix()
            self.assertEqual(set(replay_partition(root, relative, now)), {'test:1'})
            with wal.open('a') as handle:  # appended after the span was cached
                handle.write(json.dumps(later) + '\n{"partial')
            self.assertEqual(set(replay_partition(root, relative, now)), {'test:1', 'test:2'})
            wal.rename(wal.with_suffix('.sealed'))
            self.assertEqual(set(replay_partition(root, relative, now)), {'test:1', 'test:2'})
            week_ago = now - 7 * 86_400_000_000_000
            with patch.object(Path, 'read_bytes', side_effect=AssertionError('spool re-read')):
                self.assertEqual(replay_partition(root, relative, week_ago), {})


if __name__ == '__main__':
    unittest.main()
