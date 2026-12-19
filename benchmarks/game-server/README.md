# Game-server load campaign

Bounded, reproducible, seeded real-WebSocket load campaign for the Formicarium
authoritative session server. It starts its **own isolated server binary on an
ephemeral `127.0.0.1` port** for every execution, creates a fresh alphanumeric
room with `POST /rooms`, connects real WebSocket clients, and captures raw
JSON, aggregate JSON/CSV, resource samples, server metrics and dependency-free
SVG charts.

The runner uses Python 3 standard library only. It does not read `.env*` files,
does not record `FORMICARIUM_DATABASE_URL` or any secret value, and never
modifies the server or repository configuration.

## Dependencies

- Python 3.11+ (pinned in this repository as Python 3.15.3 via `mise`).
- The integrated server release binary at `target/release/server`, with the
  room-scoped protocol below. Build command when integrating server changes:

  ```sh
  mise x -- cargo build --release -p server --locked
  ```

- No Python packages: `wire.py` implements the RFC 6455 client handshake,
  masked client frames, fragmentation, ping/pong and close handling directly.
- `FORMICARIUM_DATABASE_URL` is optional. When it is already present in the
  environment it is inherited by the server unchanged and enables the durable
  kill/restart recovery scenario. The runner only records whether it is set
  (`database_backend`), never its value.

## Server protocol exercised

The runner starts each server as:

```sh
target/release/server --demo --addr 127.0.0.1:<PORT> \
  --tick-interval-ms 500 --bots --bot-interval-ms 1500
```

It then uses:

- `GET /health` for readiness (`{"status":"ok"}`).
- `POST /rooms` with JSON `{"room":"<unique-alphanumeric>"}` (2xx accepted).
- `/ws?room=<room>&role=player&id=1` and `id=2` for players, and
  `/ws?room=<room>&role=spectator` for fast/slow spectators.
- The documented JSON protocol: `snapshot` (version, regions, proposals,
  private stockpile, outbound queue), `update` events (`claim`,
  `proposal_created`, `transfer`, `proposal_rejected`) and `error` responses
  with `request_id` and `code`.
- `GET /metrics` (Prometheus text) before and after each run. Availability is
  required unless `--allow-missing-metrics` is explicitly passed.

The driver sends one outstanding command per player connection, matches
successes to the corresponding public event and errors to `request_id`, and
counts latency from send to the matching response on the same WebSocket.
Intentional claims/conflicts, proposals, acceptances, rejections and reconnect
snapshots are mixed; expected conflicts/rejections are separated from
unexpected rejections.

## Workload and scenarios

- **`mixed`**: two player connections + fast spectator. Deterministic bootstrap
  sends a simultaneous conflicting claim (exactly one success and one
  `conflict`), a `propose_transfer` accepted by player 2, a proposal rejected
  by player 2, and a player reconnect snapshot. A seeded per-player planner then
  runs for `duration-ms` at `interval-ms`, mixing legal claims, conflicts,
  proposals, acceptance, rejection and (in the workload) another reconnect.
  At the end active clients must converge to the same version/ownership as a
  fresh consistent snapshot.
- **`slow_reader`**: the same mixed load plus a spectator that completes the
  handshake, reads its initial snapshot, uses a small receive buffer
  (`--slow-rcvbuf`, default 4096) and then stops reading while updates and a
  burst of proposals broadcast. The driver records whether the connection was
  evicted (close observed or server slow-eviction metric delta), fast spectator
  progress and convergence after reconnecting a fresh spectator. Bounded slow
  reader behavior is reported; the scenario fails only if fast clients are
  harmed or the slow reader's reconnect does not converge.
- **`recovery`**: requires `FORMICARIUM_DATABASE_URL` externally. Captures a
  consistent same-version snapshot of player 1 stockpile, player 2 stockpile,
  region ownership and pending proposals, kills the server with `SIGKILL`,
  restarts the same binary on the same address/port, captures the same room
  again, and requires exact equality of `version`, `owners`, `stockpiles` and
  `proposals`. Without a durable URL the scenario is recorded as `skipped`
  with an explicit reason (or `--require-durable` makes that a startup error).

## Reproduction commands

Run the unit tests locally (driver logic, codec, loopback WebSocket handshake,
metrics parsing, thresholds, recovery comparison, CSV/JSON/SVG generation):

```sh
PYTHONDONTWRITEBYTECODE=1 mise x -- python3 -m unittest discover \
  -s benchmarks/game-server/tests -v
```

Run the bounded **smoke** campaign (default profile). It uses two intervals
(`100,50` ms), one measured repetition, no warmup, 500 ms mixed duration,
600 ms slow-reader duration, 250 slow-reader burst commands and one recovery
repetition. Healthy smoke runs finish in well under 30 seconds (typically a
few seconds); each driver subprocess is bounded by `--step-timeout-s`.

```sh
mise x -- python3 benchmarks/game-server/run.py --profile smoke \
  --output-dir /tmp/opencode/formicarium-game-server-smoke
```

For durable recovery, export `FORMICARIUM_DATABASE_URL` externally in the
environment (do not commit it or write it into a file passed to this runner),
then require it for the run:

```sh
mise x -- python3 benchmarks/game-server/run.py --profile smoke \
  --require-durable --output-dir /tmp/opencode/formicarium-game-server-smoke
```

Larger **full** profile (more load steps, warmups and repetitions; longer than
the smoke budget):

```sh
mise x -- python3 benchmarks/game-server/run.py --profile full \
  --output-dir /tmp/opencode/formicarium-game-server-full
```

The runner writes into `--output-dir` (default: this directory), replacing its
own `raw/`, `charts/` and `logs/` subdirectories:

- `raw/<scenario>/interval-<ms>/{warmup-*,run-*}.json` — exact server/driver
  commands, room, process lifecycle/exit, sanitized log tail, resource samples,
  parsed `/metrics` before/after/delta, driver report with latency samples,
  outcomes, reconnect/convergence/slow-reader evidence. Recovery raw records
  contain pre/post snapshots, kill/restart events and comparison checks.
- `summary.json` — schema
  `formicarium-game-server-load-campaign-v1`: metadata (CPU, memory, OS,
  Python, git SHA, server binary SHA-256, durable-mode boolean, no secret
  values), config, criteria/thresholds, per-step aggregates with per-run
  details, `first_unhealthy`, `lower_bound`, recovery result, chart list and
  raw file list.
- `summary.csv` — flat aggregate table (one row per measured load step plus
  recovery rows/skipped row).
- `charts/*.svg` — p50/p95/p99 latency, throughput, rejection rates and server
  peak RSS vs nominal offered commands/s for each measured load scenario.

## Saturation thresholds and aggregation

Declared criteria are recorded in `summary.json.config.thresholds` and
`criteria`. Defaults (override by flag):

| Criterion | Default |
| --- | --- |
| Aggregated p95 latency | `<= 250 ms` (`--p95-budget-ms`) |
| Total rejection rate | reported; not a criterion unless `--max-rejection-rate` < 1 |
| Unexpected rejection rate | `<= 0.01` (`--max-unexpected-rejection-rate`) |
| Achieved / target throughput ratio | `>= 0.70` (`--min-achieved-ratio`) |
| Timeouts | `<= 0` (`--max-timeouts`) |
| Protocol/version errors | `0` |
| Server peak RSS | disabled when `0` (`--max-server-rss-mib`) |
| Metrics endpoint | required unless `--allow-missing-metrics` |

Total rejections are mostly the conflicts the workload creates on purpose, and
they grow as the 16-region map fills during a run, so they describe the workload
rather than the server's health. The planner chooses commands from its own client
view while earlier commands are still in flight, so `insufficient_resources` on a
claim, proposal or acceptance is also a correct authoritative answer and counts
as expected. Any other error code (rate limit, persistence, unknown) is
unexpected. Benchmark servers run with `FORMICARIUM_RATE=100000`, recorded in
`summary.json`, because the per-connection abuse limit is verified separately by
`crates/server/tests/journeys.py` and would otherwise close the slow-reader burst.

Correctness checks are also mandatory: conflict pair, proposal acceptance,
proposal rejection, reconnect convergence, active-client convergence, fresh
snapshot match, and slow-reader reconnect. Per-run latency quantiles use
nearest rank; per-run p50/p95/p99 are aggregated across repetitions with
nearest rank (conservative), totals are summed, minimum achieved ratio and
maximum resource usage are reported, and any unhealthy repetition marks the
step unhealthy. If no tested step is unhealthy, `first_unhealthy` is `null`
and the result is explicitly a **lower bound** at the tested maximum load.
Target throughput is the nominal offered rate `2 * 1000 / interval-ms` for the
two players; achieved throughput is measured from completed workload commands,
so scheduling lag lowers the ratio and can reveal saturation within the
bounded run.

## Limits

- Local loopback, single-host measurements; Python scheduler/GC and host
  contention affect latency and achieved throughput.
- Updates do not carry `request_id` in the documented protocol, so success
  latency matches the sent command's semantic event on a single outstanding
  command per player connection. Concurrent bot/tick broadcasts are skipped
  while waiting.
- Bots and 500 ms settlement ticks continue during runs; snapshots retry until
  players and spectator observe the same version. Recovery requires exact
  state equality, so if the integrated server advances a room immediately on
  restart (bot/tick before the post-restart snapshot), that is reported as a
  mismatch rather than hidden. Use `--durability-settle-ms` only if the server
  acknowledges before its durable write completes.
- Slow-reader eviction depends on the server's bounded queue, OS socket
  buffers and the small `SO_RCVBUF`; the raw record reports observed close,
  server metric delta and reconnect convergence rather than assuming eviction.
- No TLS, external authentication, or production database provisioning is
  performed by the runner.
