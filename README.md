# Shared Hyperliquid market data

`hub/` owns the public WebSocket feeds used by the local research bots. It collects
each used instrument once per stream: **fast L2 (up to 5 levels), slow L2 (up to
20), BBO, trades and asset context**. Separate upstream connections identify the
book modes; responses do not identify the requested mode. Instrument definitions
and settled funding are also archived. Coverage includes native perps, spot and
HIP-3. No credentials or orders.

The collection list is stable: `continuous_collection` retains previously selected
markets in the persisted `archive` registration when a screener rotates its list.
On 2026-10-09 this was seeded with all 130 previously captured instruments. New
registrations can add markets, but removing one from a bot no longer stops its
history. The existing limit is 160 instruments / 800 subscriptions; exceeding it
fails explicitly. Delisted or unwanted markets must be retired deliberately from
both `hub.json` and `data/hub/registry.json` with capture stopped. Old gaps remain.

## Operations

```powershell
docker compose up -d --build hub
docker compose logs --tail 50 hub
docker compose -f compose.hub.yml exec -T hub python verify.py --probe-seconds 35
docker compose -f compose.hub.yml run --rm --no-deps hub-check
docker compose run --rm --no-deps xyz-audit
```

The offline XYZ audit writes `data/hub-checks/xyz_minutes.csv`. For each
completed NVDA or SP500 day with over 30 flat, zero-volume minutes after
listing, it reports their UTC timestamps and checks the local one-second
archive or available hub trades. A matching trade contradicts the stored
candle. An unverified minute may be quiet or missing. Treat those intervals
as uncertain during historical analysis. The audit leaves candles untouched.

Default Compose includes `compose.hub.yml`, so fleet startup starts the hub before
consumers. Its network is `hyperliquid-market-data`; host access is restricted to
`127.0.0.1:8766`. CPU and REST allocations are in the central `../HELPERS/`
policies. Builds and checks run through Compose.

| Consumer | Shared public input | History |
|---|---|---|
| CASHCAT grid | `HL_PUBLIC_WS`, `cashcat-grid` | Rust cj-data projects canonical payloads into existing calibration/replay parsers |
| Avellaneda paper | Parameter service reads the canonical archive | Shared Python hl_reader projects only the columns requested by the estimator |
| XEMM screener | `HL_PUBLIC_WS`, `xemm-screener` | Derived opportunity windows; header labels consumer arrival timing |
| XEMM HYPE-HL / HYPE-LH paper | `HL_PUBLIC_WS`, `xemm-hl` / `xemm-lh` | Existing simulation state and journals retained |
| Bellman spot paper | `HL_PUBLIC_WS`, `bellman-spot` | Format-6 journals reference central events; HL_ARCHIVE_HTTP hydrates replay |
| Delta-neutral paper | `HL_PUBLIC_HTTP`; WS and public L2 fallback use hub | Existing paper ledger retained |

Private connections and order routes retain their behavior. Armed live tools
are not started by migration. Bellman's separately armed live observer still
uses its own mixed public/account connection; it is not a running collector.
The XEMM Aster/Lighter recorder collects other venues and remains independent.

## Archive contract

Data: `data/hub/events/<URL-encoded coin>/<stream>/<UTC date>/<hour>/`.
Parquet rows contain a stable event_id (session:sequence), exact native payload,
exchange milliseconds when supplied, collector UTC/monotonic nanoseconds, and a
historical-trade flag. Nanosecond storage resolution does not imply nanosecond
clock accuracy. Consumers retain their own arrival clocks.

New canonical data has **90-day retention**, with a **30 GB free-space reserve on
C:**. Retention fills forward; it cannot recreate missing historical books.
Capacity acceptance projects a completed UTC day's volume over 90 days with 50%
headroom. If it does not fit, acceptance fails; retention is never silently
shortened. At the reserve, capture stops visibly.

- Live: `ws://hyperliquid-data-hub:8766/ws?consumer=<name>` accepts native public
  subscribe/unsubscribe/ping. `method=register, coins=[...]` replaces a consumer's
  instrument declaration. Native frames carry an additional `_hub` reference and
  original clocks. Cached books retain their clocks. No direct-feed fallback.
- History: mount `data/hub` read-only. `hub/hl_reader.py` projects legacy research
  columns in memory, including separate `orderbooks_slow`. Rust cj-data similarly
  accepts a canonical root. No permanent compatibility dataset is written.
- Replay: `/events?partition=...&minute_ns=...` resolves Parquet and pending spool.
  Bellman fails explicitly on unavailable/expired references. Preserve referenced
  partitions before 90 days if longer replay is needed. Old full-payload journals
  still replay normally.
- `/health` and `data/hub/health.json` expose stream freshness, acknowledgements,
  generations, writer errors, pending bytes and durable/published watermarks.
  `/book` coalesces public REST L2 requests within the shared fleet allocation and
  archives the result.

## Writes and gaps

One process holds the writer lock. A bounded queue feeds a temporary WAL, normally
fsynced once per second. Immediate live delivery may precede this watermark:
abrupt power loss can lose that uncommitted tail. Unclean-session markers record
the uncertainty. Complete WAL lines survive restart; torn tails remain evidence.

Failed appends retain their batch. Reserve exhaustion, writer failure, queue
overflow or upstream disconnect invalidates the feed. Slow clients disconnect
instead of silently losing frames. Sealed WAL files remain until deterministic
Parquet outputs and checkpoints are durably published. Publication uses fsync,
readback validation and atomic rename; retry is idempotent. Compaction validates
every input and output before deleting sources. Readers deduplicate the brief
overlap of compacted output and sources.

Gaps are archived under `_system/gaps`; health samples and source/session manifests
preserve provenance. BBO or trades can legitimately be quiet; both periodic book
streams determine continuous coverage. Later snapshots cannot backfill missing
books, and reconnect history is not new trade flow.

## Acceptance status

**2026-10-02:** all targeted paper WebSocket inputs use the hub. Discovery currently
selects 98 instruments / 490 subscriptions. A 35-second local probe passed with
p99 **2.41 ms** (72 samples). A real 45-second Bellman format-6 recording passed
`replay --verify`. These are engineering checks, not trading-performance evidence.

**2026-10-09:** archive acceptance permits individual fast/slow book gaps of up to
**30 minutes (1,800 seconds), inclusive**, as approved by the user. This tolerance
is recorded in each new daily audit. Live-feed freshness and the other checks
retain their existing limits; absent data and duplicate event IDs still fail.

The daily auditor uses the instrument declarations archived on the day being
checked, not today's list. Every instrument declared that day must conservatively
pass the entire day. Missing historical declarations fail the check. On October 6,
all **91 instruments / 182 book streams** passed: worst gap **56.25 seconds**, no
duplicate event IDs. Later additions are not evidence of missing earlier capture.
October 8 still has real connectivity gaps above the approved 30-minute limit.

**Archive cutover completed 2026-10-09.** CASHCAT and Avellaneda now mount
`data/hub` read-only. Both real calibrators passed; Avellaneda required a reader
fix to honor its top-of-book column selection within its 512 MB limit. The four
legacy tick writers are stopped and excluded from default startup by profiles.
The grid resumed its existing 22-account run; no paper state or history was reset.
Evidence is in `data/acceptance-2026-10-06/` and
`data/centralization-complete.json`.

The storage inventory at cutover measured **17.28 GB** in the canonical archive
and **4.29 GB** across the now-frozen `eth_mm`, `xyz_l2` and Avellaneda paper
archives. These older datasets are retained as historical evidence, not copied
into new paths. Junctions are aliases, not extra copies. Candles and derived bot
journals remain separate products. `inventory.py` flags a retired writer if it
is accidentally restarted.

```powershell
# Read-only: refuses an unfinished UTC day.
.\Finalize-Centralization.ps1 -Date 2026-10-02 -CheckOnly
# Wait for full-day coverage/capacity/latency and both actual calibrators.
.\Finalize-Centralization.ps1 -Watch
```

The finalizer changes default reader mounts only after all checks pass, restarts
only the paper grid/parameter service, stops four bridges and puts them behind
`legacy-archive` profiles. It backs up Compose files and writes
`data/centralization-complete.json`. It never deletes old data or resets accounts.
Failures are recorded in `data/acceptance-<date>/` and
`data/centralization-pending.txt`. The watcher tries each completed day after
00:05 UTC; restart it after a host reboot if cutover remains pending.

## Existing candles and historical data

HYPE one-minute candles (12-hour polling) and xyz SP500/NVDA candles (6-hour polling)
remain here: they are a different product from the tick archive. The xyz candle
service builds from sibling passivbot_SP500; retired MM bridges build from
sibling Cartea scripts. Hub source and its image build live here; deployment also
mounts the fleet rate policy. Initialize the candle submodule
with `git submodule update --init` after cloning.

| Existing junction | Historical target |
|---|---|
| Cartea-Jaimungal_MARKET_MAKING_FREQTRADE/scripts/HL_data | data/eth_mm |
| passivbot_Hyperliquid_SP500/l2_collector/data | data/xyz_l2 |
| passivbot_Hyperliquid_SP500/caches/ohlcv/hyperliquid/1m | data/xyz_ohlcv_1m |
| hyperliquid_ohlcv_collector/data | data/hype_ohlcv_1m |

Do not replace junctions with ordinary folders. `inventory.py` reports active
writers and retained junctions; use `verify.py` for hub health. Old S3/Hydromancer sources remain
disabled after the AWS account closed. Their missing history cannot be recovered
through the public candle tail.
