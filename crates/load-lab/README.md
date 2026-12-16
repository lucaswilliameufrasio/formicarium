# load-lab

Headless Rust load generator comparing three live-observation strategies against the local
PostgreSQL 19 demo lab:

1. **polling** — configurable interval `SELECT`.
2. **listen_notify** — PostgreSQL `LISTEN`/`NOTIFY` plus `SELECT`.
3. **kyber_client** — the local [`kyber-client`](../kyber-client/README.md) subscription.

All three strategies run the same versioned workload (`single-row-fixed-rate-v1`): a uniquely
named regular table with one row, a unique trigger function/channel for `NOTIFY`, one writer
issuing versioned `UPDATE` statements at a fixed target rate, and one concurrent reader. Tables
and functions are always cleaned up; the lab never restarts or reconfigures PostgreSQL.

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

Useful options:

- `--url URL` — database URL (default: probe demo URL).
- `--warmup N` — warmup updates before measurement (default 5, max 1000).
- `--updates N` — measured updates (default 40, 1..=1000).
- `--interval-ms N` — fixed write cadence in ms (default 25, 1..=1000).
- `--poll-interval-ms N` — polling reader interval in ms (default 10, 1..=1000).
- `--timeout-ms N` — wait/timeout limit in ms (default 2000, 100..=10000).

Validation rejects out-of-range limits before touching the database. Warmup finishes only after
the reader observes the last warmup value, so steady-state measurement starts from a common state.
Each strategy resets the row to zero, uses its own connections/reader, then verifies the final
`SELECT` against the expected last workload value.

## Output

A single pretty-printed JSON document goes to stdout; diagnostics go to stderr. `strategies` is an
array in run order: `polling`, `listen_notify`, `kyber_client`. Each entry contains:

- `workload` and strategy `settings` — fixed-rate version, bounds and strategy configuration.
- `counts` — `written`, `observed`, `coalesced`, `unobserved`. An update is `coalesced` when the
  first state the reader sees for it already contains a higher version; it is not a divergence.
- `divergent` / `divergences` — non-monotonic/out-of-range observations or a final state/`SELECT`
  mismatch.
- `final_select_value`, `final_observed_value`, `final_match` — final `SELECT` verification.
- `errors` — writer, reader, timeout and cleanup/strategy errors.
- `summary.written_rate_hz`, `summary.observed_rate_hz` — completed write and distinct observed
  update rates over the measurement span.
- `summary.latency_ns` — nearest-rank `p50`, `p95`, `p99` latency from immediately before each
  measured `UPDATE` to the first reader observation containing that version or a later one.
- `summary.backlog` — maximum and final writer version minus reader-observed version.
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

## Checks

```sh
mise x -- cargo fmt -p load-lab
mise x -- cargo clippy -p load-lab --all-targets --locked -- -D warnings
mise x -- cargo test -p load-lab --locked
```
