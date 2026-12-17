# load-lab

Headless Rust load generator comparing three live-observation strategies against the local
PostgreSQL 19 demo lab:

1. **polling** — configurable interval `SELECT`.
2. **listen_notify** — PostgreSQL `LISTEN`/`NOTIFY` plus `SELECT`.
3. **kyber_client** — the local [`kyber-client`](../kyber-client/README.md) subscription.

All three strategies run the same versioned workload (`single-row-fixed-rate-v1`): a uniquely
named regular table with one row, a unique trigger function/channel for `NOTIFY`, one writer
issuing versioned `UPDATE` statements at a fixed target rate, and one concurrent reader. Tables
and functions are always cleaned up, including after a stop condition or error; the lab never
restarts or reconfigures PostgreSQL.

The default URL matches the probe: `postgres://postgres:local-demo@127.0.0.1:55481/lab`. Override
it only with `--url`; no environment or `.env` file is read.

## Run

```sh
mise x -- cargo run --release -p load-lab
```

Small real smoke run:

```sh
mise x -- cargo run --release -p load-lab -- \
  --warmup 2 --updates 10 --interval-ms 20 --poll-interval-ms 10 --timeout-ms 1500
```

Deterministic seeded scenario (same size + seed produces the same planned schedule and
`trace_fingerprint`):

```sh
mise x -- cargo run --release -p load-lab -- --scenario XS --seed 7
```

Legacy options are unchanged and remain the defaults when `--scenario` is omitted. Scenario
presets fill the workload fields below; explicitly passed `--warmup`, `--updates`,
`--interval-ms`, `--poll-interval-ms`, `--timeout-ms`, `--max-duration-ms`, or `--max-backlog`
override the preset.

### Options

- `--url URL` — database URL (default: probe demo URL).
- `--warmup N` — warmup updates before measurement (default 5, max 1000; max 10000 with a
  scenario).
- `--updates N` — measured updates (default 40, 1..=1000; 1..=1000000 with a scenario).
- `--interval-ms N` — nominal fixed write cadence in ms (default 25, 1..=1000).
- `--poll-interval-ms N` — polling reader interval in ms (default 10, 1..=1000).
- `--timeout-ms N` — wait/timeout limit in ms (default 2000, 100..=10000).
- `--scenario XS|S|M|L|XL` — deterministic scenario preset (table below).
- `--seed N` — unsigned seed for the deterministic scenario schedule (default 1). The scenario
  schedule uses a SplitMix64 stream to jitter each inter-arrival by 80–120% of the nominal
  interval; the same scenario/seed pair reproduces the same schedule and fingerprint.
- `--allow-heavy` — explicit opt-in required for heavy scenarios **L** and **XL**. Without it,
  load-lab rejects the scenario before opening any database connection.
- `--max-duration-ms N` — per-strategy hard duration limit in ms (default 30000,
  1..=3600000). Scenarios set their own bound.
- `--max-errors N` — stop after N strategy errors (default 1; 0 disables this limit).
- `--max-divergences N` — stop after N live correctness divergences (default 1; 0 disables).
- `--max-backlog N` — stop when writer version minus observed version reaches N (default 1000;
  0 disables). Scenario presets set lower bounds.
- `--metrics-addr HOST:PORT` — serve Prometheus text at `GET /metrics` while the run executes
  (for example `127.0.0.1:9095`).
- `--metrics-out PATH` — write the final Prometheus exposition text to a file.

Validation rejects out-of-range limits and unauthorized heavy scenarios before touching the
database. Warmup finishes only after the reader observes the last warmup value, so steady-state
measurement starts from a common state. Each strategy resets the row to zero, uses its own
connections/reader, then verifies the final `SELECT` against the expected last workload value.

### Scenarios

Sizes follow the target scale in [`benchmarks/plan.md`](../../benchmarks/plan.md). The scenario
controls the bounded single-row generator workload; the agent/player/tile columns document the
target scale the scenario represents.

| Size | Agents | Players | Tiles | Warmup | Updates | Interval ms | Poll ms | Timeout ms | Max duration ms | Max backlog | Heavy (`--allow-heavy`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| XS | 100 | 10 | 1,000 | 5 | 100 | 20 | 10 | 2,000 | 15,000 | 50 | no |
| S | 1,000 | 100 | 10,000 | 10 | 1,000 | 10 | 10 | 2,000 | 45,000 | 200 | no |
| M | 10,000 | 1,000 | 100,000 | 20 | 10,000 | 5 | 10 | 3,000 | 60,000 | 500 | no |
| L | 100,000 | 10,000 | 1,000,000 | 50 | 100,000 | 2 | 10 | 3,000 | 120,000 | 2,000 | yes |
| XL | 1,000,000 | 50,000 | 10,000,000 | 100 | 1,000,000 | 1 | 10 | 5,000 | 300,000 | 5,000 | yes |

Every scenario is bounded by `max-duration-ms` and `max-backlog`, so even a large workload stops
with partial reports and a stop reason instead of running unbounded.

## Output

A single pretty-printed JSON document goes to stdout; diagnostics go to stderr. `strategies` is an
array in run order: `polling`, `listen_notify`, `kyber_client`. The top-level document includes
`scenario` metadata (`size`, `seed`, scale columns, `trace_fingerprint` and schedule mode),
`config` with all effective limits, and `stop_reason` (the first non-`completed` strategy reason,
or `completed` when all strategies finish normally). Each strategy entry contains:

- `stop_reason` — `completed`, `max_duration`, `max_errors`, `max_divergences`, or
  `max_backlog`.
- `workload` and strategy `settings` — fixed-rate version, bounds and strategy configuration.
- `counts` — `attempted`, `written`, `observed`, `coalesced`, `unobserved`. An update is
  `coalesced` when the first state the reader sees for it already contains a higher version; it
  is not a divergence.
- `divergent` / `divergences` — non-monotonic/out-of-range observations or a final state/`SELECT`
  mismatch.
- `final_select_value`, `final_observed_value`, `final_match` — final `SELECT` verification.
- `errors` — writer, reader, timeout, WAL, and strategy errors.
- `summary.offered_rate_hz` — attempted measured updates per second over the measurement span.
- `summary.delivered_rate_hz` and legacy `summary.written_rate_hz` — completed write rate;
  `summary.observed_rate_hz` — distinct observed update rate.
- `summary.latency_ns` — nearest-rank `p50`, `p95`, `p99` latency from immediately before each
  measured `UPDATE` to the first reader observation containing that version or a later one.
- `summary.backlog` — maximum and final writer version minus reader-observed version.
- `resources.generator` — CPU and RSS of the **load-lab generator process** sampled during the
  strategy from Linux `/proc/self/stat` (utime+stime, USER_HZ=100) and `/proc/self/statm`
  (resident pages × 4096), reported as `cpu_seconds`, `cpu_percent`, `rss_bytes_peak`,
  `rss_bytes_last`, `samples`, and `wall_seconds`. Values cover all threads in the generator
  process, not the PostgreSQL backend; **database backend CPU/RSS is not measured**.
- `resources.postgres_wal` — PostgreSQL WAL delta for the strategy window from
  `pg_current_wal_lsn()` and `pg_wal_lsn_diff(pg_current_wal_lsn(), start_lsn)` with
  `start_lsn`, `end_lsn`, `delta_bytes`, and `error`. The delta is cluster-wide WAL generated
  while the strategy ran, not only WAL attributable to the lab table.
- `raw.writes`, `raw.observations`, `raw.latency_by_update` — monotonic nanosecond timestamps and
  per-update observation/coalescing samples relative to each strategy's origin.

To measure three rounds, run the same command three times and keep each JSON stdout document, for
example:

```sh
for round in 1 2 3; do
  mise x -- cargo run --release -p load-lab -- \
    --warmup 5 --updates 40 --interval-ms 25 --poll-interval-ms 10 --timeout-ms 2000 \
    > "load-lab-round-$round.json"
done
```

## Prometheus exporter

`--metrics-addr 127.0.0.1:9095` runs a lightweight `tokio::net::TcpListener` that answers
`GET /metrics` with Prometheus text exposition (`text/plain; version=0.0.4; charset=utf-8`).
Other paths return `404`. The server runs only while `load-lab` is executing; `--metrics-out`
writes the final exposition snapshot for offline inspection or a textfile collector.

```sh
./target/release/load-lab --scenario XS --seed 7 \
  --metrics-addr 127.0.0.1:9095 --metrics-out /tmp/load-lab.metrics.prom \
  > /tmp/load-lab.json &
curl -fsS http://127.0.0.1:9095/metrics
wait
```

Metrics (all strategy series carry `strategy`, `scenario`, and `seed` labels; `scenario` is
`custom` when no preset is selected):

- `load_lab_info{workload_version,scenario,seed}`
- `load_lab_run_active`
- `load_lab_strategy_completed`
- `load_lab_strategy_offered_rate_hz`, `load_lab_strategy_delivered_rate_hz`,
  `load_lab_strategy_observed_rate_hz`
- `load_lab_strategy_backlog_max`, `load_lab_strategy_backlog_final`
- `load_lab_strategy_latency_seconds{...,quantile="0.5"|"0.95"|"0.99"}`
- `load_lab_strategy_generator_cpu_seconds`, `load_lab_strategy_generator_cpu_percent`
- `load_lab_strategy_generator_rss_bytes_peak`, `load_lab_strategy_generator_rss_bytes_last`
- `load_lab_strategy_wal_delta_bytes`
- `load_lab_strategy_final_match`, `load_lab_strategy_divergent`
- `load_lab_strategy_written_total`, `load_lab_strategy_observed_total`,
  `load_lab_strategy_coalesced_total`, `load_lab_strategy_unobserved_total`,
  `load_lab_strategy_errors_total`
- `load_lab_strategy_stop_reason_info{...,reason}`

The versioned Grafana dashboard, Prometheus scrape config, provisioning files and reproducible
import/provisioning instructions live in [`benchmarks/grafana/`](../../benchmarks/grafana/README.md).

## Checks

```sh
mise x -- cargo fmt -p load-lab
mise x -- cargo clippy -p load-lab --all-targets --locked -- -D warnings
mise x -- cargo test -p load-lab --locked
mise x -- cargo build --release -p load-lab --locked
```
