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

## Results (2026-12-19)

Two complete campaigns, `run-a` and `run-b`, ran back to back at the clean
revision `234014b` (`git_working_tree_dirty: false` in every `summary.json`).
Server binary SHA-256 `520b0b7c3502…`, AMD Ryzen 9 7900 (12 cores, 24 threads),
64 GB RAM, CachyOS with Linux 7.3.4, Rust 1.100.1, Python 3.15.3. PostgreSQL 19.0
ran in the repository's rootless Docker Compose service on the same host with
default durability settings, using a database recreated before each campaign.

```sh
mise x -- cargo build --release -p server --locked
mise x -- python3 benchmarks/game-server/run.py --profile full \
  --intervals-ms 50,20,10,5,2,1 --scenarios mixed,slow_reader \
  --output-dir benchmarks/game-server/results/run-a/memory
# FORMICARIUM_DATABASE_URL exported beforehand, pointing at an empty database
mise x -- python3 benchmarks/game-server/run.py --profile full \
  --intervals-ms 50,20,10,5,2,1 --require-durable \
  --output-dir benchmarks/game-server/results/run-a/postgres
# repeated with run-b
```

Each step is one warmup plus two measured repetitions of 2 s per scenario. Offered
load is two players with one outstanding command each. Each cell shows
`run-a / run-b`. Latency is end to end from the client and includes rejected
commands. RSS is the server's peak.

| Backend | Scenario | Offered cmd/s | Achieved cmd/s | p50 ms | p95 ms | p99 ms | Peak RSS MiB | Healthy |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| memory | mixed | 40 | 40 / 40 | 0.23 / 0.21 | 0.42 / 0.38 | 1.2 / 0.5 | 6.5 | yes / yes |
| memory | mixed | 400 | 400 / 400 | 0.19 / 0.15 | 0.36 / 0.22 | 0.6 / 0.3 | 6.6 | yes / yes |
| memory | mixed | 1000 | 1000 / 1000 | 0.15 / 0.14 | 0.29 / 0.24 | 0.5 / 0.3 | 6.6 | yes / yes |
| memory | mixed | 2000 | 2000 / 1999 | 0.15 / 0.12 | 0.31 / 0.20 | 0.7 / 0.3 | 6.5 | yes / yes |
| memory | slow_reader | 2000 | 1999 / 1999 | 0.16 / 0.12 | 0.34 / 0.22 | 0.8 / 0.3 | 6.9 | yes / yes |
| postgres | mixed | 40 | 40 / 40 | 3.76 / 2.80 | 14.30 / 5.02 | 22.0 / 7.0 | 6.8 | yes / yes |
| postgres | mixed | 200 | 200 / 200 | 2.79 / 2.74 | 8.11 / 5.04 | 24.6 / 30.8 | 7.2 | yes / yes |
| postgres | mixed | 400 | 381 / 400 | 3.93 / 3.09 | 9.69 / 6.11 | 40.3 / 26.8 | 7.3 | yes / yes |
| postgres | mixed | 1000 | 390 / 534 | 3.94 / 3.75 | 9.09 / 6.26 | 44.1 / 18.0 | 7.4 | no / no |
| postgres | mixed | 2000 | 393 / 458 | 3.94 / 3.83 | 8.26 / 7.83 | 45.8 / 13.8 | 7.6 | no / no |
| postgres | slow_reader | 40 | 40 / 40 | 3.97 / 3.94 | 7.73 / 5.94 | 68.1 / 51.9 | 8.5 | yes / yes |
| postgres | slow_reader | 400 | 367 / 380 | 3.81 / 3.89 | 7.56 / 6.03 | 97.6 / 86.0 | 10.6 | yes / yes |
| postgres | slow_reader | 1000 | 446 / 429 | 3.89 / 3.88 | 6.11 / 7.67 | 96.0 / 98.2 | 11.5 | no / no |

The full table, every step and per-run values are in `results/run-*/*/summary.csv`.
Charts are in `results/run-*/*/charts/`, for example
[PostgreSQL throughput](results/run-a/postgres/charts/throughput_mixed.svg) and
[PostgreSQL p95](results/run-a/postgres/charts/latency_p95_mixed.svg).

What the runs show:

- **In memory, no saturation was found.** Every step up to 2,000 offered commands/s
  was healthy in both runs, with p95 at or below 0.63 ms and about 7 MiB RSS. That is a
  lower bound set by the driver, not a server limit.
- **With PostgreSQL, a room saturates between 400 and 1,000 offered commands/s.** Both
  runs were healthy at 400 and unhealthy at 1,000, where only 39–53 % of the offered
  load completed. Throughput levels off at 390–534 commands/s. Each room is one
  serial actor that commits every accepted mutation before the next command, and the
  server's own metric (`atlas_commit_microseconds_total / atlas_commits_total`)
  rises from 3–5 ms per commit at low load to 5–9 ms at the plateau. About 43 % of
  the mixed commands are rejected and need no commit, which is why the ceiling is
  above one commit per 4 ms.
- **Commit cost grows with open proposals.** Every commit rewrites the room's full
  audit, including every open proposal, and the `CHECK` constraint parses it as
  `jsonb`. The slow_reader scenario adds a 600-proposal burst, and the average commit
  grows to 11–28 ms. This explains its 52–114 ms p99. Open proposals are capped at
  1,024 per room, so the cost is bounded. Issue #16 (`84b8092`) removed the audit
  from each commit; see the follow-up below.
- **Recovery is exact.** In both runs, SIGKILL during a durable room and restart on the
  same port restored version 22 with identical owners, stockpiles, settlement
  economies and proposals.
- **Variance:** in memory the two runs differ by tenths of a millisecond. With
  PostgreSQL, p50 differs by up to 1 ms and p95 by up to 9 ms at low load (`run-a`
  ran first after the database was created). The plateau moved between 390 and 534
  commands/s. Treat the saturation boundary as a range, not a single number.
- **A fix found by this campaign:** the first run measured a p95 of about 41 ms even
  in memory while p50 stayed near 0.2 ms. That was Nagle's algorithm meeting Linux
  delayed ACKs. The server now sets `TCP_NODELAY` on accepted sockets, which brought
  the in-memory p95 below 1 ms.

### Follow-up: event-only commits (#16, 2026-12-19)

Two PostgreSQL campaigns with the same commands at the clean revision `84b8092`,
where commits append events and the audit moves to a checkpoint every 256
versions. Average commit time from the server's metrics, range over the four
measured runs per step (two per campaign):

| Scenario | Offered cmd/s | Before (`234014b`) ms | After (`84b8092`) ms |
| --- | ---: | ---: | ---: |
| mixed | 40 | 2.6–4.9 | 2.9–5.1 |
| mixed | 400 | 4.5–7.0 | 4.1–5.1 |
| mixed | 2000 | 8.1–9.0 | 4.5–5.3 |
| slow_reader | 40 | 11.0–15.4 | 8.9–13.1 |
| slow_reader | 400 | 16.5–19.4 | 11.0–14.5 |
| slow_reader | 2000 | 22.5–28.1 | 11.2–21.5 |

Commits are cheaper at high load and in the slow_reader scenario. The
remaining difference between slow_reader and mixed turned out to be a defect of
this harness, described next, not of the server.

### Correction: executions shared one database (#17, 2026-12-19)

Every execution started a new server on the same database. Each server
restored every room left by earlier executions and kept their 500 ms ticks and
bots running, so later steps competed with a growing number of idle rooms for
the same connection. Within one campaign the ticks recorded per execution grew
from 8 to 320 in execution order, and the mean commit time grew with them,
whatever the offered load. slow_reader runs after mixed, which is why its
commits looked two to four times slower. The PostgreSQL numbers in the
2026-12-19 results and in the #16 follow-up above are therefore pessimistic,
increasingly so for later steps; the in-memory numbers are unaffected.

Since `c7712c8` the runner gives each execution its own schema through the
server's `FORMICARIUM_DATABASE_SCHEMA` (kept across the recovery restart) and
records `atlas_rooms`, which is 2 in every execution (the benchmark room and the
demo `default` room). Four PostgreSQL campaigns at `c7712c8`, two with
`FORMICARIUM_BATCH_MAX=1` and two with 64, then gave the same commit time in
both scenarios, 2.2–5.2 ms in every step below 2,000 offered commands/s. All
four were healthy at 400 offered commands/s and failed the throughput ratio at
1,000 (one `BATCH_MAX=1` run passed at 1,000 in slow_reader), with 439–733
achieved commands/s at 1,000. Recovery was exact in all four. Three of them
record a dirty tree because the server README and `pipeline.py` were edited
while they ran; the binary and the runner were those of `c7712c8`. These runs
were not added to `results/`.

That ceiling belongs to the closed loop, not to the server: two players with
one outstanding command each cannot exceed about two commands per commit round
trip, and a batch never holds more than about two events (1.00–1.07 events per
commit), so batch size makes no difference here.

### Group commit with open windows (`pipeline.py`)

`pipeline.py` lets each of the two players keep up to `--windows` proposals in
flight and accept every proposal addressed to it, on a fresh schema per
setting, with the demo server and no ticks or bots. Two runs at the clean
revision `332f94d`, 5 s per setting, are in `results/pipeline/`:

```sh
# FORMICARIUM_DATABASE_URL exported beforehand, pointing at an empty database
uv run benchmarks/game-server/pipeline.py --windows 1,8,32 --batch-max 1,8,64 \
  --batch-wait-ms 0,2 --seconds 5 --output benchmarks/game-server/results/pipeline/run-a.json
```

| Window | `BATCH_MAX` | Wait ms | Events/s | Events/commit | Commit ms | Proposal p50 ms | p99 ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 0 | 378–447 | 1.0 | 2.2–2.6 | 8.0–10.0 | 15.2–18.0 |
| 1 | 64 | 0 | 723–759 | 2.0 | 2.6–2.8 | 4.0–5.8 | 9.8–10.0 |
| 1 | 64 | 2 | 614–657 | 4.0 | 2.7–3.4 | 6.0 | 8.1–14.9 |
| 8 | 1 | 0 | 401–406 | 1.0 | 2.5 | 74–78 | 110–118 |
| 8 | 64 | 0 | 4,902–5,737 | 16.0 | 2.8–3.2 | 5.6–6.0 | 8.1–11.2 |
| 32 | 1 | 0 | 368–431 | 1.0 | 2.3–2.7 | 284–334 | 422–492 |
| 32 | 8 | 0 | 2,353–3,182 | 8.0 | 2.5–3.4 | 40–54 | 60–104 |
| 32 | 64 | 0 | 14,111–15,366 | 56.5–56.6 | 3.6–3.9 | 7.5–7.7 | 12.2–19.1 |
| 32 | 64 | 2 | 14,727–15,867 | 64.0 | 3.9–4.1 | 7.2–7.4 | 10.9–13.6 |

Without batching the room is bound to one commit per round trip (about 400
events/s) and extra in-flight commands only add queueing delay. With batching,
throughput grows with the number of queued commands while the commit time
barely moves. The batch cap matters: 8 events per batch reached only a fifth of
the throughput of 64 at window 32. The optional wait trades latency for fuller
batches and gains nothing measurable under load, so it stays at 0 by default.
The first attempt at this measurement found a real defect: a batch larger than
`outbound_queue` (8) was broadcast at once and evicted every client, so client
queues now hold one full batch on top of it (`3d77e26`).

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
- One room, two players and one outstanding command per player: the load is a
  closed loop, so the measured ceiling combines commit latency with driver
  concurrency. Many rooms in one process, or more players per room, were not
  measured.
- No slow-reader eviction happened in these runs: the stalled spectator's
  updates fit in the kernel socket buffers. Eviction is proven by the
  actor-level test in `crates/server/tests/ws.rs`, not by this campaign.
- The slow-reader burst counts toward that scenario's latency percentiles.
- Home-directory paths in the published results were replaced with `~` after
  the run, with the same rule the runner now applies itself.
