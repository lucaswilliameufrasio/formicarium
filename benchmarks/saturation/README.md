# Saturation pilot: `sync-lab`

Reproducible local saturation campaign runner and pilot measurements for the five
`sync-lab` synchronization strategies (`polling`, `listen_notify`, `kyber_individual`,
`kyber_shared`, `in_memory_reference`).

`run.py` uses Python 3 standard library only. It runs load steps, discards warmups,
keeps raw JSON per execution, writes `summary.json` and `summary.csv`, and renders
dependency-free SVG charts in `charts/`.

## Pilot metadata

- Base commit: `223f2e1998562b63e4e90c4e6faed9d8a0342ff4` (`git_working_tree_dirty=true`
  only because this new `benchmarks/saturation/` directory was untracked during the run).
- Collected at (UTC): `2026-12-17T15:37:07Z` (see `summary.json` for exact probe data).
- Host: `ursoc`, AMD Ryzen 9 7900 12-Core Processor (12 physical cores, 24 logical CPUs),
  63390.6 MiB `MemTotal` from `/proc/meminfo`.
- OS/kernel: CachyOS, kernel `7.3.4-1-cachyos`, Linux x86_64.
- Rust: `rustc 1.100.1 (20ddd0171 2026-11-25)`; Python: `3.15.3`.
- Database: PostgreSQL 19.0 on x86_64-pc-linux-musl with Kyber 0.1.1, reached at
  `postgres://postgres:local-demo@127.0.0.1:55481/lab` (existing `formicarium-pg19-db-1`
  service; not restarted or reconfigured).
- Campaign parameters: seed `7`, `updates=16`, scenarios `sparse` and `slow_reader`,
  load steps `interval-ms=40,20,10` (nominal 25, 50, 100 updates/s), warmups `1`
  discarded per step, measured repetitions `2` per step, `poll-interval-ms=10`,
  `slow-delay-ms=55`, `queue-capacity=4`, per-strategy convergence `timeout-ms=3000`,
  hard runner timeout `15 s` per execution.
- Execution budget: `18` total `sync-lab` executions (6 warmups discarded + 12 measured
  runs), all 18 raw JSON files are under `raw/`; the 6 warmup files are labelled
  `warmup-*.json` and excluded from the summary.
- Declared saturation criteria (a step is unhealthy for a strategy if any measured
  repetition has): non-zero exit/timeout/missing report; `errors > 0`; not converged;
  any divergence or failed authorization/monotonic/final-match correctness; aggregated
  `p95 > 250 ms` freshness budget; or `backlog_max > 4`.
- Aggregation: per-run latency quantiles are aggregated with nearest-rank over the two
  measured reps (so p95/p99 equal the worse run); errors and drops are summed, maxima
  reported, and any unhealthy repetition marks the step unhealthy.
- Lower-bound rule: if no tested step is unhealthy for a strategy, `first_unhealthy` is
  `null` and the result declares only a lower bound up to the tested maximum load.

Exact metadata probe commands, build command state, and the full `sync-lab` command
template are recorded in `summary.json` (`metadata` and `config.command_template`).

## Files

- `raw/<scenario>/interval-<ms>/{warmup-*,run-*}.json` — raw runner record per execution,
  containing the exact command, return code, stderr, and parsed `sync-lab` report.
- `summary.json` — metadata, config, criteria, per-step/per-strategy aggregates,
  per-run metrics, `first_unhealthy`, and `lower_bound`.
- `summary.csv` — flat per-step/per-strategy table with the same aggregates.
- `charts/` — SVG charts:
  - Latency p50/p95/p99 vs nominal offered load per scenario:
    [sparse p50](charts/latency_p50_sparse.svg),
    [sparse p95](charts/latency_p95_sparse.svg),
    [sparse p99](charts/latency_p99_sparse.svg),
    [slow_reader p50](charts/latency_p50_slow_reader.svg),
    [slow_reader p95](charts/latency_p95_slow_reader.svg),
    [slow_reader p99](charts/latency_p99_slow_reader.svg).
  - Convergence and errors:
    [sparse convergence](charts/convergence_sparse.svg),
    [sparse errors](charts/errors_sparse.svg),
    [slow_reader convergence](charts/convergence_slow_reader.svg),
    [slow_reader errors](charts/errors_slow_reader.svg).
- `run.py` — campaign runner.

## Reproduction from a clean checkout

The pilot metadata records base commit `223f2e1` with
`git_working_tree_dirty=true` only because this new `benchmarks/saturation/` directory
was untracked while the pilot ran; the `sync-lab` code was unchanged. Use the commit
that contains this runner and its assets:

```sh
git clone https://github.com/lucaswilliameufrasio/formicarium.git
cd formicarium
git log -1 --format='%H' -- benchmarks/saturation/run.py
docker compose up -d --wait db
mise x -- cargo build --release -p sync-lab --locked
mise x -- python3 benchmarks/saturation/run.py --help
mise x -- python3 benchmarks/saturation/run.py \
  --scenarios sparse,slow_reader \
  --intervals-ms 40,20,10 \
  --seed 7 --updates 16 \
  --warmups 1 --repetitions 2 \
  --timeout-ms 3000 --step-timeout-s 15 \
  --freshness-budget-ms 250 --backlog-limit 4 \
  --output-dir /tmp/formicarium-saturation
```

Use `--output-dir /tmp/formicarium-saturation` (or another directory outside the
checkout) to keep the clone clean; omit it to overwrite the committed pilot outputs in
place. The pilot was run with the same command minus `--build` and `--output-dir`
because `target/release/sync-lab` was already built from the pinned base commit. Add
`--build` to force the release build; `run.py` also builds automatically when the binary
is absent. The runner records the exact commands used and never restarts or reconfigures
PostgreSQL. Temporary `sync_lab_%` schemas are cleaned by `sync-lab`; a check after the
campaign found `0` remaining `sync_lab_%` schemas.

Clean-checkout verification on 2026-12-17 at commit `a9b1a93` (`git_working_tree_dirty=false`,
output written outside the worktree to `/tmp/opencode/fm-repro`): the same 18 executions
produced 18 raw JSON files, `sparse` remained `first_unhealthy=null` for all strategies, and
`slow_reader` again first became unhealthy at `interval_ms=20` for all five strategies
(`backlog_limit_exceeded(6>4)` for polling and `(7>4)` for the others).

Validation checks used:

```sh
mise x -- python3 benchmarks/saturation/run.py --help
python3 -m json.tool benchmarks/saturation/summary.json
for f in benchmarks/saturation/raw/*/*/*.json; do python3 -m json.tool "$f" >/dev/null; done
docker compose exec -T db psql -U postgres -d lab -Atc \
  "SELECT count(*) FROM pg_namespace WHERE nspname LIKE 'sync_lab_%';"
```

## Observed pilot results

### `sparse` — all tested steps healthy (lower bound)

All five strategies converged, matched a fresh authorized `SELECT`, had zero errors and
zero divergences at every tested step. `first_unhealthy` is `null` for every strategy and
`lower_bound=true`: this only establishes health up to `interval_ms=10` (100 nominal
updates/s), not a saturation point.

| Strategy | p95 @40 ms | p95 @20 ms | p95 @10 ms | max backlog | errors |
| --- | ---: | ---: | ---: | ---: | ---: |
| `polling` | 12.343 ms | 12.077 ms | 13.425 ms | 2 | 0 |
| `listen_notify` | 5.800 ms | 5.025 ms | 5.282 ms | 1 | 0 |
| `kyber_individual` | 4.615 ms | 144.407 ms | 8.484 ms | 1 | 0 |
| `kyber_shared` | 5.392 ms | 4.578 ms | 4.523 ms | 1 | 0 |
| `in_memory_reference` | 4.899 ms | 3.894 ms | 3.882 ms | 1 | 0 |

No mailbox drops, coalescing, or reconnects occurred in `sparse`. At 100 nominal updates/s
p50 latency ranged from 2.490 ms (`kyber_shared`) to 7.431 ms (`polling`). The
`kyber_individual` p95 spike at 50 nominal updates/s (144.407 ms, one measured rep) is
still below the 250 ms budget and is a local timing outlier; it is reported rather than
discarded.

### `slow_reader` — pressure observed; first unhealthy at 50 nominal updates/s

The slow reader (`slow-delay-ms=55`, bounded mailbox capacity 4) produced the expected
backpressure drops and coalescing. That bounded-mailbox behavior is reported separately
and is **not** treated as a correctness failure: all measured runs still converged, had
zero errors/divergences, and matched final authorized state. The declared backlog limit
(`> 4`) is what marks the higher-load steps unhealthy.

| Strategy | healthy @40 ms | first unhealthy | p95 @40 / 20 / 10 ms | backlog max @40 / 20 / 10 | dropped total @40 / 20 / 10 | coalesced @40 / 20 / 10 |
| --- | --- | --- | --- | --- | --- | --- |
| `polling` | yes | 20 ms (50/s), `backlog_limit_exceeded(6>4)` | 152.455 / 146.507 / 148.462 | 4 / 6 / 10 | 126 / 76 / 58 | 5 / 14 / 17 |
| `listen_notify` | yes | 20 ms (50/s), `backlog_limit_exceeded(7>4)` | 142.832 / 216.979 / 230.196 | 3 / 7 / 10 | 0 / 6 / 10 | 0 / 6 / 10 |
| `kyber_individual` | yes | 20 ms (50/s), `backlog_limit_exceeded(7>4)` | 141.996 / 214.812 / 233.299 | 3 / 7 / 10 | 0 / 6 / 8 | 0 / 6 / 8 |
| `kyber_shared` | yes | 20 ms (50/s), `backlog_limit_exceeded(7>4)` | 136.899 / 214.292 / 231.169 | 3 / 7 / 10 | 0 / 6 / 10 | 0 / 6 / 10 |
| `in_memory_reference` | yes | 20 ms (50/s), `backlog_limit_exceeded(7>4)` | 145.733 / 244.413 / 211.816 | 3 / 7 / 9 | 0 / 6 / 12 | 0 / 6 / 12 |

At 10 ms interval the largest observed p99 was 278.136 ms
(`in_memory_reference`) and p95 remained below the 250 ms budget for all strategies, but
backlog exceeded the declared limit for all strategies. No strategy had errors,
non-convergence, or divergence in this pilot.

### Failures and inconclusive runs

- No execution failed or timed out; all measured raw reports parsed and had return code 0.
- All `sparse` steps are healthy; that is a recorded lower bound, not a failure.
- All `slow_reader` steps at 50 and 100 nominal updates/s are unhealthy by the declared
  backlog limit; this is an observed saturation/pressure result, not an inconclusive run.
- Scenarios `hotspot`, `complex`, and `recovery` were not part of this bounded pilot.

## Limitations

- Single local host shared with other work; timings are pilot smoke evidence, not
  statistically controlled capacity claims. Only 2 measured reps were used, and
  nearest-rank aggregation makes p95/p99 the worse repetition.
- `sync-lab` runs its five strategies sequentially in a fixed order per scenario, so
  ordering and host contention can bias results.
- Load is the nominal writer interval (`1000 / interval_ms`), not a measured sustained
  offered rate. The work per step is small (`updates=16`), so long-run queue growth or
  sustained throughput is not measured.
- The freshness budget (250 ms) and backlog limit (4) were declared for this local
  pilot; another budget/limit will move `first_unhealthy`.
- PostgreSQL runs with the Compose service limits from the repository (2 CPUs, 1 GiB);
  Kyber is single-worker, so aggregate or busy workloads can delay unrelated views.
- `in_memory_reference` is non-durable by design and is only an in-process baseline.
- The runner captures sync-lab report metrics (latency, backlog, queue, drops,
  coalescing, convergence, correctness); it does not add CPU, RSS, network, or WAL
  instrumentation.
- `slow_reader` drops and coalescing reflect the bounded mailbox policy; they must not be
  read as state divergence, which stayed at zero here.
