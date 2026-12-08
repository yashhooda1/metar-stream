# METAR Stream

[![Code quality](https://github.com/yashhooda1/metar-stream/actions/workflows/code-quality.yml/badge.svg)](https://github.com/yashhooda1/metar-stream/actions/workflows/code-quality.yml)

**Live dashboard:** [yashhooda.ai/#metar](https://www.yashhooda.ai/#metar), refreshed from this repo's `data` branch.

![METAR Stream live dashboard: stations reporting, observations retained, current FAA flight categories, and strongest wind gusts](docs/img/metar-dashboard.png)

Real-time ingestion of US aviation weather observations into a Delta Lake
medallion, via Kafka and Spark Structured Streaming.

METAR reports are surface weather observations published by airport stations —
wind, visibility, temperature, ceiling, flight category. Roughly 1,100 North
American stations report at any given time, most on a 20–60 minute cadence, arriving
continuously and out of order. That makes them a genuine unbounded stream
rather than a batch job wearing a streaming costume.

```
NOAA Aviation Weather API
        │  6 tiled requests every 60s
        ▼
   metar_producer.py ──▶ Redpanda topic: metar.raw
                              │  keyed by ICAO station id
                              ▼
                    Spark Structured Streaming
                              │
        ┌─────────────────────┼─────────────────────┐
        ▼                     ▼                     ▼
   bronze/metar_raw     silver/metar_observations   gold/
   append-only          parsed, watermarked,        ├─ metar_15min
   replayable           deduplicated                ├─ metar_alerts
                              │                     └─ metar_quality_15min
                              ▼
                    quarantine/metar_rejected
                    payload + rejection reasons
```

## Running it

```bash
docker compose up -d          # Redpanda broker + console on :8080
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python metar_producer.py      # terminal 1
python metar_stream.py        # terminal 2
```

Requires Python 3.12 or lower (PySpark 3.5.1 does not support 3.13+) and a JRE.

![Spark job, producer, and Delta Lake bronze/gold tables running side by side](docs/img/pipeline-running.png)

### On a Mac

The scripts run on macOS (Apple Silicon or Intel) as well as Linux/WSL. Clone to
`~/metar-stream`, not Desktop/Documents/iCloud: launchd can't read those
folders and iCloud would try to sync the lake.

```bash
git clone https://github.com/yashhooda1/metar-stream ~/metar-stream
cd ~/metar-stream
bash scripts/setup_mac.sh          # brew python@3.12, openjdk@17, tmux; venvs; dbt; data worktree
./start.sh                         # Redpanda + producer + Spark job in tmux
bash scripts/install_launchd.sh    # hourly publish, daily dbt refresh, weekly Delta maintenance
```

The daily dbt job (20:41 local) runs `dbt/refresh.sh`: it registers the Silver
and Spark Gold tables in a local metastore, runs `dbt build`, exports
`docs/metar_dbt.json` and publishes it. Give the stream about an hour first so
the Gold windows have closed, then `bash dbt/refresh.sh` builds it on demand.

Docker comes from OrbStack or Docker Desktop; `start.sh` opens whichever is
installed. The hourly publish job skips itself whenever the Spark job isn't
running, so it can stay loaded. Keep the Mac awake while streaming
(`caffeinate -is ./start.sh`, or System Settings › Battery › prevent sleep on
power adapter); a sleeping Mac pauses the stream and it resumes from its
checkpoints on wake.

**Moving the lake from another machine.** Delta tables are plain files, so copy
`lake/` across but leave out `lake/_checkpoints/`. Checkpoints hold Kafka offsets
for the old broker, and the new Redpanda starts at offset 0. Without them Spark
starts each sink fresh against the existing tables. Skipping the copy also
works; the counters just start again from zero.


## Quality gates

Every pull request runs a Python 3.12 CI job that compiles the codebase and
executes both producer unit tests and local Spark transformation tests. The
suite covers record normalization, malformed timestamps, partial regional API
failures, the Silver data-quality contract, deduplication, visibility parsing,
and gust fallback without requiring Kafka, Delta Lake, or a live NOAA request.

```bash
python -m unittest discover -s tests -v
```

Silver rejects impossible values while Bronze retains the original Kafka payload
for replay. Current contract limits are four-character ICAO identifiers, valid
coordinates, temperatures from -100°C to 70°C, and wind values from 0–250 kt.


## Data-quality observability

Rejected records are not discarded. Spark writes the original JSON payload,
parsed identifiers, rejection timestamp, and one or more stable reason codes to
`quarantine/metar_rejected`. A separate Gold stream explodes those codes into
15-minute counts at `gold/metar_quality_15min`, ready for dashboards and
threshold alerts.

Current reason codes:

- `malformed_payload`
- `invalid_station_id`
- `missing_observed_at`
- `latitude_out_of_range` / `longitude_out_of_range`
- `temperature_out_of_range`
- `wind_speed_out_of_range` / `wind_gust_out_of_range`

```sql
SELECT reason, SUM(rejected_count) AS rejected
FROM delta.`./lake/gold/metar_quality_15min`
GROUP BY reason
ORDER BY rejected DESC;
```

## Delta maintenance

Small streaming micro-batches eventually create too many Parquet files. The
maintenance command compacts those files with Delta `OPTIMIZE`, then removes
expired files with retention-aware `VACUUM`. It targets only the allow-listed
Bronze, Silver, quarantine, and Gold table paths beneath the configured lake
root.

The default is a non-mutating dry run and does not start Spark:

```bash
python delta_maintenance.py --lake-path ./lake
python delta_maintenance.py --lake-path ./lake --tables silver quality
```

Execute the complete plan only on the machine that owns the persistent lake:

```bash
python delta_maintenance.py --lake-path ./lake --execute
```

Each run emits JSON with per-table status, duration, and before/after Parquet
file and byte counts. Missing optional tables are skipped; a table failure is
reported without hiding results from the remaining targets, and the process
returns non-zero if any target fails.

VACUUM retains seven days of files by default. Shorter retention is rejected
because it can delete files still needed by active streams, concurrent readers,
or time-travel queries. The `--allow-unsafe-vacuum` escape hatch exists for an
operator who has verified those consumers are stopped; it is intentionally
never enabled by the scheduler. Use `--skip-vacuum` when compaction alone is
desired.

A user-level systemd timer runs maintenance weekly on the persistent streaming
host, with overlap protection and durable logs:

On macOS, `bash scripts/install_launchd.sh` installs the same weekly job as a
launchd agent (`ops/launchd/`), logging to `maintenance.launchd.log`. On Linux:

```bash
bash scripts/install_maintenance_timer.sh
systemctl --user status metar-delta-maintenance.timer
journalctl --user -u metar-delta-maintenance.service
```

The timer runs Sunday at 03:17 in the host's local timezone, adds up to 15
minutes of randomized delay, and catches missed runs after downtime. Output is
also appended to
`~/.local/state/metar-stream/delta-maintenance.log`. Set
`METAR_STREAM_HOME`, `LAKE_PATH`, or `VACUUM_RETENTION_HOURS` in the user
service environment when the defaults do not match the host.

GitHub Actions intentionally validates the maintenance code but does not run it:
hosted runners are ephemeral and do not contain the production Delta transaction
log or data files.

## Design decisions

**Redpanda over Kafka.** Kafka API compatible, single binary, no ZooKeeper or
KRaft configuration. Moving to MSK or Confluent Cloud is a bootstrap-server
change and nothing else.

**Watermark of 30 minutes.** METAR arrives late routinely — a station's uplink
drops and it flushes an hour of backlog at once. The watermark bounds how long
streaming state is retained so it cannot grow without limit. The tradeoff is
explicit: observations later than 30 minutes are dropped. Ingest lag is tracked
per window in the gold table so the cost of that choice stays visible.

**Dedupe in Spark, not the producer.** The upstream API returns the current
observation set on every poll, so identical observations are republished
repeatedly. `dropDuplicates(["station_id", "observed_at"])` under a watermark
handles this with bounded state. Producers stay simple; the stream carries the
logic.

**Idempotent producer, checkpointed sinks.** `enable.idempotence=true` with
`acks=all` on the write path, a dedicated `checkpointLocation` per sink on the
read path. Combined with the dedupe key, this yields effectively-exactly-once
end to end.

**Backpressure via `maxOffsetsPerTrigger`.** Capped at 50,000. Without it the
first micro-batch after an outage attempts the entire backlog in one pass and
the executors die.

**Coordinated shutdown.** Every sink has a stable query name. SIGINT and SIGTERM
set a shutdown event, the supervisor stops all active queries, waits for their
checkpoint commits, and then stops Spark. Cleanup continues if any individual
query throws, preventing one failed sink from stranding the remaining JVM work.

## Problems found and fixed

Five issues surfaced during development. Each is worth reading as a category of
failure, not just a bug.

### 1. Malformed request returned success, not an error

The API expects `bbox` as `(lat0, lon0, lat1, lon1)`. Passing longitude first
returned HTTP 200 with an empty body, so the failure surfaced only as a JSON
parse error several layers away from the cause. Fixed by correcting the
parameter order and logging the response body on parse failure — a parse error
that hides its own payload is nearly undebuggable.

### 2. The API silently truncates at 400 results

A single CONUS-wide query returned exactly 400 observations on every cycle. The
number being suspiciously round was the only clue; nothing in the response
indicated truncation. Verified by querying a smaller region and getting 244 —
proving 400 was a ceiling, not a station count.

Fixed by partitioning the geographic query space into six tiles, each verified
to return under the cap. Coverage went from 400 to ~1,090 observations per
cycle. The producer now warns if any tile reaches the limit, so future station
growth surfaces immediately instead of silently losing data.

Silent truncation is among the most common ways pipelines lose data without
anyone noticing.

**Coverage note.** The tiles extend to latitude 50, which crosses into southern
Canada, and the southern edge reaches northern Mexico. Grouping station IDs by
ICAO prefix showed 996 K (US), 90 C (Canada), 18 M (Mexico) — so nearly 10% of
coverage is non-US. The bounding box was chosen against API result limits, not
political borders. The extra stations were kept and the description corrected;
the original "US stations" claim was an assumption the data did not support.

### 3. Per-tile isolation contains upstream failures

Tiling produced an unplanned benefit. When one region returned HTTP 502:

```
19:00:42 WARNING tile 38,-125,50,-105 failed: 502 Server Error
19:00:49 INFO published=903 skipped=0
19:02:02 INFO published=1091 skipped=0
```

One region was lost for one cycle and recovered on its own. Before tiling, the
same 502 would have cost the entire batch.

### 4. High-cardinality partitioning produced 2,364 files for 38 MB

Silver was originally partitioned by `station_id`. With ~1,090 stations, every
micro-batch wrote one small file per station.

| | files | size |
|---|---|---|
| `partitionBy("station_id")` | 2,364 | 38 MB |
| `partitionBy("obs_date")` | 6 | same data |
| bronze (unpartitioned, same window) | 34 | 6.5 MB |

At ~16 KB per file, Parquet footer and column metadata dominated the actual
payload. Extrapolated to a full day that is roughly 95,000 files. Partition
keys need low cardinality relative to write frequency; station identity is a
query filter, not a partition key.

### 5. Checkpoint directories assume exactly one writer

Ctrl-C on a PySpark job signals the Python process, but the JVM does not always
receive it. An orphaned JVM kept running and a second job was started against
the same checkpoint directories. Both advanced the offset log independently:

```
ERROR MicroBatchExecution: The offset log for batch 43 doesn't exist,
which is required to restart the query from the latest batch 44
```

Recovery was to drop the corrupted checkpoints and rebuild downstream layers
from Kafka. Nothing was lost, because bronze is append-only and the source
topic retains the data — which is the entire argument for the medallion
pattern, demonstrated rather than asserted.

Standard practice now before starting the job:

```bash
ps aux | grep "[j]ava" | wc -l    # must be 0
```

### 6. Measured before tuning, and did not tune

High p95 ingest lag (3,174 s) suggested the 30-minute watermark was dropping
late-arriving data. Rather than widening it, the drop rate was measured
directly — distinct `(station_id, observed_at)` keys in bronze against row
count in silver:

```
bronze distinct keys: 4,179
silver rows:          4,177
dropped as late:      2 (0.0%)
```

Ingest lag and event-time lateness are different quantities. `lag_seconds`
measures how stale an observation is when it reaches Kafka; a station reporting
hourly hands over a report that is already ~50 minutes old, but on first arrival
it is not late relative to the stream's watermark. The republished copies
inflating p95 were being removed by dedupe, not dropped by the watermark.

Widening to 2 hours would have quadrupled state-store retention to solve a
problem that did not exist. Configuration left unchanged.

## Failure recovery demo

The broker was stopped for 181 seconds under a running streaming job, then
restarted. `failure_demo.py` automates this and captures the evidence.

![failure_demo.py output: broker restarted, silver rows climbing as the job drains the backlog with 0 duplicate keys](docs/img/broker-restart.png)

| claim | evidence |
|---|---|
| job survives broker loss | did not exit during the outage; logged connection failures and continued |
| resumes from checkpointed offsets | 1,379 rows landed in silver after restart |
| no duplicates introduced | 0 duplicate `(station_id, observed_at)` keys, before and after |
| no gap in coverage | latest observation advanced 20:22 → 21:02 across the outage |
| bronze remained replayable | 110,563 → 156,000 raw messages, append-only throughout |

**Measurement limitation.** Recovery time was not isolated. The producer kept
polling the upstream API throughout, so row growth after restart mixes backlog
drain with ordinary ingestion and the two cannot be separated from row counts
alone. Cleanly measuring drain time would require pausing the producer for the
duration of the outage, or reading `StreamingQueryProgress.numInputRows` per
micro-batch rather than table counts.

Duplicate check, run against silver at any time:

```sql
SELECT station_id, observed_at, COUNT(*) AS c
FROM delta.`./lake/silver/metar_observations`
GROUP BY station_id, observed_at
HAVING c > 1;
-- expected: zero rows
```

## Benchmarks

Measured over a 2.78 hour window (2026-08-13 17:25 – 20:12 UTC):

| metric | value |
|---|---|
| distinct stations | 1,096 |
| observations retained (silver) | 4,157 |
| raw messages ingested (bronze) | 99,664 |
| deduplication ratio | 96% discarded as republished duplicates |
| duplicate keys surviving | 0 |
| late-arrival drop rate | 0.0% (2 of 4,179) |
| ingest lag p50 / p95 / p99 | 291 s / 3,174 s / 4,914 s |

Throughput is source-limited, not pipeline-limited: stations report on a
20–60 minute cadence, so retained volume reflects the upstream cadence rather
than any capacity ceiling. The trigger is capped at 50,000 offsets per
micro-batch.

Ingest lag percentiles are high by design — the API serves each observation
repeatedly for as long as it remains current, so the tail is dominated by
re-delivery of already-seen records rather than by pipeline delay.

Still to measure: state store size, and isolated backlog-drain time\n(see the measurement limitation noted above).

## ERCOT grid

The same Kafka → Spark → Delta pattern, applied to the Texas power grid, and
joined back to METAR weather for a weather-versus-load model.

```
ERCOT public dashboards (no key)                NOAA METAR (this repo)
  supply-demand  · 5-min demand + capacity              │
  fuel-mix       · 5-min generation by fuel             │
  systemWidePrices · 15-min RT, hourly DA prices        │
        │  every 2 min                                  │
        ▼                                               │
  ercot_producer.py ──▶ Redpanda topic: ercot.raw       │
                              │  keyed by feed|series   │
                              ▼                         │
                 Spark Structured Streaming             │
        ┌─────────────────────┼──────────────────┐      │
        ▼                     ▼                  ▼      │
  bronze/ercot_raw   silver/ercot_observations   quarantine/ercot_rejected
  append-only        latest revision per key          │
                              │                         │
                              ▼                         ▼
                ercot_gold.py (batch) ◀── silver/metar_observations
                ├─ gold/ercot_grid_15min      demand, margin, fuel mix, net load
                ├─ gold/ercot_prices_hourly   RT vs DA per hub and load zone
                ├─ gold/ercot_alerts          price spikes, thin margins
                └─ gold/ercot_weather_load    hourly demand × weighted temperature
```

```bash
docker compose up -d
python ercot_producer.py     # terminal 3
python ercot_stream.py       # terminal 4
python ercot_gold.py         # on a timer; every 15 minutes is plenty
```

`ercot_feeds.py` is the only module that knows ERCOT's document shapes. The
producer and the hourly GitHub Actions refresh (`scripts/refresh_ercot.py`)
both use it, so the streaming and batch paths cannot drift apart.

### Design decisions

**Public dashboards, not the ERCOT Public API.** api.ercot.com needs a
registered subscription key; the JSON behind ercot.com's dashboards does not.
The cost is that those documents are undocumented and can change. Parsers
reject anything they do not recognise, and a feed that parses to zero records
raises a warning instead of publishing nothing quietly. Moving to the official
API is a change to `ercot_feeds.py` alone.

**Upsert, not dropDuplicates.** METAR observations never change once issued,
so METAR silver keeps the first copy under a watermark. ERCOT revises recent
intervals, so ERCOT silver is written through `foreachBatch`: each batch is
reduced to the newest revision per key (by the document's `lastUpdated`), then
MERGEd into Delta, replacing a stored row only when the incoming revision is
newer. Replaying old offsets cannot overwrite newer numbers. The hourly refresh
counts revised values per run so the size of the effect is visible.

**Gold is batch.** Pivoting fuels into columns is a batch operation, and a
streaming read of a table that receives MERGE updates needs Delta change data
feed. Gold is cheap to recompute from silver, so it is rebuilt and overwritten.

**Interval endings.** Real-time prices are stamped at the END of their 15-minute
interval and day-ahead prices at hour ending, so 14:15 through 15:00 belong to
the 14:00 hour. METAR routine reports land around :53 and are rounded to the
nearest hour. Getting either wrong shifts the weather join by an hour.

**Storage counted once.** fuel-mix reports storage as net, charging and
discharging. Only net is kept; summing all three double-counts it.

### Weather vs load

Demand is joined to a population-weighted temperature across six ERCOT
airports (DFW, IAH, SAT, AUS, CRP, MAF; weights are approximate 2020 metro
populations, renormalised over whichever stations reported that hour) and fit
with a degree-day regression:

    demand = b0 + b1·CDD + b2·HDD      CDD = max(T − 65°F, 0), HDD = max(65°F − T, 0)

The fit is published once 48 hours have accumulated. It is deliberately simple:
it ignores time of day and weekday, which carry much of the variation in hourly
load, so read R² as how much temperature alone explains, not as a forecast.

### Tests

`tests/test_ercot_feeds.py` (parsers, quality contract, model),
`tests/test_ercot_stream.py` (Spark contract parity, latest-revision reduction,
gold builders, weather join) and `tests/test_refresh_ercot.py` (hourly refresh,
including partial feed failure). The Delta MERGE itself needs the Delta jars and
is exercised by running the stream, not in unit tests.

## Preflight briefing agent

The observations this pipeline ingests are the same ones a pilot checks before a
flight. `preflight_brief.py` turns them into a route brief: METARs, TAFs and
NOTAMs for each airport, a go / caution / no-go verdict against a pilot's
minimums, and a written brief in pilot shorthand.

```bash
python preflight_brief.py KAUS KHOU                                   # now, conservative VFR
python preflight_brief.py KAUS KCLL KHOU --etd 2026-11-01T15:00Z --ete 1.2
python preflight_brief.py KAUS KDAL --profile ifr --json
python preflight_brief.py KAUS KHOU --lake-path ./lake                # METARs from Silver
python preflight_brief.py KAUS KHOU --no-llm                          # rules only, no API key
```

The exit code is 0 for GO, 1 for CAUTION and 2 for NO-GO, so a script can use it as a check.

```
route ──▶ sources.py ──▶ rules.py ──▶ agent.py (tool loop) ──▶ brief
          AWC METAR/TAF   flags +       find_nearby_taf
          FAA NOTAM       verdict       use_nearby_taf ──▶ rules re-score
          or Silver Delta               get_station_weather
                                        submit_brief
```

**The rules decide and the model only writes.** `preflight/rules.py` is plain
Python. Every flag names the METAR or TAF group that triggered it, and
the same input always gives the same verdict. The model, called through the raw
Messages API with no framework, has two jobs:

- **Fill gaps.** Many small airports issue no TAF. The agent searches for nearby
  TAF stations, picks one that represents the airport, and adopts it. The rules
  engine checks that choice: it accepts a substitute only if the station was
  actually fetched and is within 50 nm.
- **Write the brief.** It explains the flags in the Departure / Enroute /
  Destination / Alternates order a pilot expects. It can't change the verdict. A
  test feeds it a model that says "GO!" over a 300 ft overcast, and the verdict
  stays NO-GO.

Details that came from flying:

- **TEMPO and PROB groups** downgrade to caution instead of no-go. You still see
  them, but they don't count as the main forecast.
- **Current METAR becomes trend-only** when the ETD or ETA is more than 2 h
  away. At that range the TAF is what matters.
- **`6+` / `P6SM` means unrestricted visibility.** A first version read it as
  exactly 6 sm, which flagged every clear-sky TAF as "near" a 5 sm minimum.
- **The IFR profile applies the 14 CFR 91.169 1-2-3 alternate rule** at the
  destination.
- **Missing NOTAMs are flagged as "not checked"**, never treated as "none".
  Set `FAA_CLIENT_ID` and `FAA_CLIENT_SECRET` (free at api.faa.gov) to pull them.
- **Ceiling and flight-category logic match `metar_flight_category.sql` and
  `int_metar__ceiling.sql`**, so the brief and the dbt marts always agree.

Env: `ANTHROPIC_API_KEY` for the narrative (optional), `PREFLIGHT_MODEL`
(default `claude-sonnet-5-5`). Tests: `tests/test_preflight.py` covers parsing,
every rule, TAF substitution limits, and the agent loop with a scripted model.

Not an official briefing. Get a standard brief from 1800wxbrief.com before you fly.

## Next

- Schema Registry with Avro instead of JSON (Redpanda exposes it on :8081)
- Surface `gold/metar_alerts` on the ClimatePulse dashboard
