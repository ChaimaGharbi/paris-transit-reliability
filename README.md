# Paris Transit Reliability

**How reliable is public transport in Paris?** This project collects the real-time state of the whole Île-de-France network every 2 minutes (SIRI Lite, from the PRIM API) and turns it into delay and cancellation metrics per line and per hour of the day.

> **Status:** running end to end since 2026-12-02. Bronze since 2026-10-15, silver and gold rebuilt for every day since then, all unattended on one free server. Next: line names from GTFS, data quality checks, then delay prediction and streaming.

## Result: worst lines by p90 delay

![Worst lines by p90 delay, Nov 24 to 26 (Paris)](docs/images/top15_p90.png)

p90 delay = 1 call in 10 is later than this. Computed from every measured stop call of 3 weekdays (Paris time), lines with at least 500 measured calls. Line names come next (GTFS join); for now the chart shows IDFM line ids.

**Checked before publishing:** the worst line (C01821, p90 33 min over 6,738 calls) was tested for data problems: late calls come from many different journeys (22 to 33 per 5-minute band), there is no spike at exactly 60 min (no time zone bug), and its predictions were fresh (last seen ~2 min after departure). Only ~2% of its late calls look suspicious (stale predictions), too few to move the p90.

## How it runs

```mermaid
sequenceDiagram
    participant PRIM as PRIM API (SIRI Lite)
    participant P as poller (every 2 min)
    participant B as bronze (raw, 7 days)
    participant A as archive (daily 02:30 UTC)
    participant S as silver (hourly)
    participant G as gold (hourly)
    P->>PRIM: full network snapshot
    PRIM-->>P: gzip JSON (0.3 to 7 MB)
    P->>B: .json.gz + .meta.json (atomic)
    S->>B: finished hour: last state of each stop call
    S->>S: finished day: rules, delay, category
    G->>S: Paris day D (needs silver D-1 and D)
    G->>G: one row per date, hour, line
    A->>B: hours older than 7 days
    A->>A: tar + zstd, read back, compare every sha256
    A->>B: delete raw only after the check
```

- **Kappa-style:** the bronze files are the log. Silver and gold are rebuilt from them by replay, so a bug in a later layer can always be fixed ([ADR-0001](docs/adr/0001-overall-data-architecture.md))
- **Medallion layers:** bronze (as received), silver (one clean row per stop call), gold (metrics people read)
- **Every job finds its own work:** each run looks for hours or days that are ready and not done yet, so a missed run catches up by itself. `flock` makes sure two runs never overlap
- **Atomic writes everywhere:** a file appears complete or not at all (fsspec transactions, temp file then move)
- **One free server:** Oracle Cloud Always Free (Arm, 2 OCPU, 12 GB RAM). Budget: zero

## The layers

| Layer | Path | Grain | Size |
|---|---|---|---|
| bronze | `bronze/prim_global/date=/hour=/<UTC>.json.gz` + `.meta.json` | one snapshot every 2 min, as received | ~2.4 GB a day, kept 7 days |
| archive | `bronze_archive/prim_global/date=/hour=HH.tar.zst` + manifest | one archive per hour | **11.5%** of the gzip size |
| silver | `silver/calls/date=/calls.parquet` | one row per stop call (journey, stop, planned time) with its **last known state** | ~51 MB a day |
| gold | `gold/line_hour/date=/line_hour.parquet` | one row per **Paris** date, hour, line | ~23,400 rows a day |

**Silver rules** ([ADR-0007](docs/adr/0007-silver-grain-last-state-per-call.md)): `delay_s = expected - planned departure`. Every call gets one category, checked in this order: `cancelled`, `no_report`, `no_aimed`, `no_expected`, `implausible` (the journey's median delay is above 60 min or below -10 min), `measured`. Only `measured` calls have a delay. Cancelled calls are kept, for the cancellation rate. On one evening snapshot: 56.7% measured, 31.1% no planned time, 10.3% no report, 1.1% cancelled, 0.5% implausible.

**Gold:** `calls`, `measured`, `cancelled`, `cancel_rate`, `median_delay_s`, `p90_delay_s` (NULL under 20 measured calls). Hours and dates are **Paris time**, because people read gold; everything before it stays UTC. A Paris day starts at 23:00 UTC the day before, so gold only writes a day when silver has both. Percentiles do not add up: a p90 over several days or lines is always computed again from silver, never averaged from gold rows.

## Measured so far

| Measure | Value |
|---|---|
| Poller v1, 8 days (Oct 16 to 23) | 99.76% complete; 13 connections dropped mid-download, 1 HTTP 502 |
| Poller v2 with retries (Nov 14 to Dec 2) | **0 crashes**; 99.22% complete: 101 failed runs out of 13,014, 97 of them during two PRIM outages |
| PRIM outages, Dec 1 and 2 | 20:00 to 22:00 and 02:00 to 07:00 UTC; HTTP 500, 504, timeouts and a gateway 470. Retries saved 50 runs; 90 failed after 3 attempts |
| Time to first byte (8,499 runs) | median 0.46 s, p99 2.1 s |
| Full download (8,499 runs) | median 3.7 s, p99 17.1 s, max 40.7 s |
| Changes between two snapshots 2 min apart | median **32%** of a full snapshot: every active journey changes |
| Archives | 62 GB of gzip became 7.1 GB (11.5%); 867 raw hours deleted after a byte-for-byte check, 0 failures |
| One snapshot | ~12,200 journeys, ~101,000 stop calls, 877 lines |
| One day of gold | ~1,910 lines, 24 hours, built in under 1 s |
| Disk | ~40 GB used with 7 days of raw, all archives, silver and gold |

![Failed poller runs per hour during the first PRIM outages](docs/adr/images/adr-0004-outage-2026-12-02.png)

## Design decisions

Every significant choice is written down as an Architecture Decision Record, with the options considered, measurements, and the condition for reversing it: [docs/adr](docs/adr/README.md).

| ADR | Decision |
|---|---|
| [0001](docs/adr/0001-overall-data-architecture.md) | Kappa over Lambda: one processing path, history by replay |
| [0002](docs/adr/0002-bronze-snapshots-and-changes.md) | Keyframes + changes for old bronze (**superseded** by 0006: measured changes were 32%, above its own 30% limit) |
| [0003](docs/adr/0003-bronze-storage-plain-files-fsspec.md) | Plain files through fsspec, not an S3 server |
| [0004](docs/adr/0004-poller-retries-and-failure-records.md) | Retries, timeouts, a daily retry budget and a failure record for every run |
| [0005](docs/adr/0005-silver-engine-duckdb.md) | DuckDB for silver and gold, not Spark: one machine, ~50 MB a day |
| [0006](docs/adr/0006-bronze-hourly-zstd-archives.md) | Hourly zstd archives, verified before any raw file is deleted |
| [0007](docs/adr/0007-silver-grain-last-state-per-call.md) | Silver grain: the last known state of each stop call, built hourly then daily |

## Roadmap

| Level | What | Status |
|---|---|---|
| 1. Bronze | poller, retries, raw storage, archives | **running** |
| 2. Silver | one row per stop call, rules, categories | **running** |
| 3. Gold | delay and cancellations per line and hour, first chart | **running** |
| 3+ | line names and timetables from GTFS; data quality checks (stale predictions, outage hours); an orchestrator instead of cron; a circuit breaker for PRIM outages | next |
| 4. Prediction | delay prediction, trained on every prediction over time, rebuilt from the archives by replay | planned |
| 5. Streaming | the model predicts on each snapshot as it arrives | planned |
| 6. MLOps | serving, monitoring, retraining | planned |

## Run it

Requirements: Python 3.12, [uv](https://docs.astral.sh/uv/), a free [PRIM](https://prim.iledefrance-mobilites.fr/) API key.

```bash
git clone https://github.com/ChaimaGharbi/paris-transit-reliability.git
cd paris-transit-reliability
uv venv && uv pip install requests python-dotenv fsspec pytz duckdb zstandard pytest
cp .env.example .env    # then fill in your values; .env is never committed
```

```dotenv
BASE_URL=https://prim.iledefrance-mobilites.fr
BASE_PATH=/marketplace
PRIM_API_KEY=your-key
BRONZE_ROOT=file:///absolute/path/to/data/bronze
# optional: silver, gold and archives default to folders next to bronze
ARCHIVE_DELETE_RAW=false
```

Schedule the four jobs (`crontab -e`):

```
*/2 * * * * cd /path/to/repo && .venv/bin/python poller.py >> /path/to/data/poller.log 2>&1
20 * * * *  cd /path/to/repo && flock -n /tmp/silver.lock .venv/bin/python silver.py >> /path/to/data/silver.log 2>&1
40 * * * *  cd /path/to/repo && flock -n /tmp/gold.lock .venv/bin/python gold.py >> /path/to/data/gold.log 2>&1
30 2 * * *  cd /path/to/repo && flock -n /tmp/archive.lock .venv/bin/python archive.py >> /path/to/data/archive.log 2>&1
```

Tests: `.venv/bin/python -m pytest -q tests`. Open an archive by hand: `zstd -d --long=31 hour=15.tar.zst -c | tar -t`.

## Data and licence

Code: [MIT](LICENSE). Data: **Île-de-France Mobilités**, via [PRIM](https://prim.iledefrance-mobilites.fr/) and [transport.data.gouv.fr](https://transport.data.gouv.fr/datasets/reseau-urbain-et-interurbain-dile-de-france-mobilites), under the [Open Database License (ODbL)](https://opendatacommons.org/licenses/odbl/). Collected data is not published in this repository.
