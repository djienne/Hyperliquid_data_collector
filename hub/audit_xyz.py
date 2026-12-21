"""List ambiguous padded minutes on flagged completed days. Inputs are read-only."""
import csv
import json
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq


def evidence(symbol, day, flagged):
    seconds = Path("/seconds") / symbol / (day + ".parquet")
    traded = set()
    if seconds.exists():
        rows = pq.ParquetFile(seconds).read(columns=["coin", "timestamp", "trade_count"])
        for row in rows.to_pylist():
            if row["coin"] != "xyz:" + symbol:
                raise ValueError(f"wrong symbol in {seconds}")
            if row["trade_count"]:
                traded.add(int(row["timestamp"].timestamp()) // 60)
        return "1s archive", traded
    root = Path("/data/events") / ("xyz%3A" + symbol) / "trades"
    if not (root / day).is_dir():
        return "unavailable", traded
    # Partitions are by receipt time (storage.partition). A trade late in an hour
    # can arrive in the next one, possibly the next UTC day; filter by exchange time.
    parts = {datetime.fromtimestamp(m*60 + lag, timezone.utc).strftime("%Y-%m-%d/%H")
             for m in flagged for lag in (0, 120)}
    for part in sorted(parts):
        for path in (root / part).glob("*.parquet"):
            table = pq.ParquetFile(path).read(columns=["historical", "payload"])
            for event in table.to_pylist():
                if not event["historical"]:
                    for t in json.loads(event["payload"])["data"]:
                        if t["coin"] == "xyz:" + symbol:
                            traded.add(int(t["time"]) // 60000)
    return "hub sample", traded


def audit(symbol, out):
    seen = False
    days = count = conflicts = 0
    today = datetime.now(timezone.utc).date().isoformat()
    files = sorted((Path("/minutes") / symbol).glob("????-??-??.npy"))
    if not files:
        raise ValueError(f"no candles for {symbol}")
    for path in files:
        if path.stem >= today:
            continue
        a = np.load(path, allow_pickle=False)
        start = int(datetime.fromisoformat(path.stem).replace(tzinfo=timezone.utc).timestamp())
        if len(a) != 1440 or not np.array_equal(a["ts"], start*1000 + np.arange(1440)*60000):
            raise ValueError(f"unexpected minute timestamps in {path}")
        o, h, l, c, v = (a[k] for k in ("o", "h", "l", "c", "bv"))
        if not (np.isfinite([o,h,l,c,v]).all() and (v >= 0).all()
                and (h >= np.maximum(o,c)).all() and (l <= np.minimum(o,c)).all()):
            raise ValueError(f"invalid OHLCV in {path}")
        mask = (v == 0) & (o == h) & (h == l) & (l == c)
        if not seen:
            if mask.all():
                continue
            mask[:np.argmax(~mask)] = False
            seen = True
        if mask.sum() <= 30:
            continue
        flagged = set(map(int, a["ts"][mask] // 60000))
        source, traded = evidence(symbol, path.stem, flagged)
        for m in sorted(flagged):
            out.writerow([symbol, datetime.fromtimestamp(m*60, timezone.utc).isoformat(),
                          source, "trade observed" if m in traded else "unverified"])
        days += 1
        count += len(flagged)
        conflicts += len(flagged & traded)
    print(symbol, "days", days, "suspect minutes", count, "with trade evidence", conflicts, flush=True)


if __name__ == "__main__":
    report = Path("/checks/xyz_minutes.csv")
    with report.with_suffix(".tmp").open("w", newline="") as f:
        out = csv.writer(f)
        out.writerow(["symbol", "minute_utc", "cross_check", "status"])
        for symbol in ("NVDA", "SP500"):
            audit(symbol, out)
    report.with_suffix(".tmp").replace(report)
