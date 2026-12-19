# Formicarium

A Rust experiment in persistent civilization simulation. How quickly can players observe the consequences of a change in PostgreSQL when thousands of other regions are busy?

The [simulation](crates/simulation/README.md) runs headlessly, independently of the database probe. The [Atlas view](docs/visual-directions.md) is now playable through the [Bevy/WASM browser client](crates/client/README.md), with bots and multi-user session tests in the server and client crates. This repository is independent of [Kyber](https://github.com/reylosql/kyber). For five smaller TypeScript examples see [Kyber Toys](https://github.com/lucaswilliameufrasio/kyber-toys).

The [Rust live query client](crates/kyber-client/README.md) handles keyed snapshots, ordered edits, digest checks and worker recovery. The original latency probe still uses its own single-row protocol path so those measurements remain comparable.

The [territory generator](crates/territory/README.md) builds connected regions and
checks adjacent claims and save/load consistency. The [settlement economy](crates/settlement/README.md)
models deterministic population, production, consumption and a source/sink ledger with
canonical state/log replay. The [load lab](crates/load-lab/README.md)
compares three observation strategies with seeded XS–XL scenarios, bounded stop conditions,
Prometheus metrics and a [reproducible Grafana dashboard](benchmarks/grafana/README.md). See
the [first three runs](benchmarks/single-row-v1/README.md). The [sync lab](crates/sync-lab/README.md)
compares five synchronization strategies (polling, LISTEN/NOTIFY, individual Kyber, shared
Kyber and a non-durable in-memory reference) under identical seeded traces, including sparse,
hotspot, complex aggregate, slow-reader and reconnect scenarios. The [saturation pilot](benchmarks/saturation/README.md)
publishes the reproducible campaign runner, raw runs, charts, first unhealthy steps and
limitations for the five strategies. The [game-server load campaign](benchmarks/game-server/README.md)
drives the real room-scoped WebSocket server with a seeded mixed workload, slow spectator,
bounded saturation thresholds, resource/latency metrics and durable kill/restart recovery.
On one host, an in-memory room stayed healthy up to the highest tested 2,000 commands/s
(p95 under 1 ms). A PostgreSQL-backed room levels off at roughly 390–534 commands/s
because every accepted command is committed before the next, and a SIGKILL restart
restored identical state.

## Run the authoritative session server

The [server](crates/server/README.md) owns a deterministic territory world in an actor task,
serializes conflicting claims, enforces player/spectator views with private stockpiles,
bounds slow-reader queues, supports reconnect snapshots and includes deterministic bots with
atomic transfer proposals. Its HTTP/WebSocket protocol is documented in the crate README.

```sh
mise x -- cargo run --locked -p server -- --demo --addr 127.0.0.1:8080
# bots act even with no human connected:
mise x -- cargo run --locked -p server -- --demo --addr 127.0.0.1:8080 --bots --bot-interval-ms 250
```

WebSocket endpoints: `/ws?role=player&id=1`, `/ws?role=player&id=2` and `/ws?role=spectator`.
These identities require `--demo` on loopback. For private rooms omit `--demo`,
open the [lobby](http://127.0.0.1:8081/?lobby), and issue individual invitations.
See [durable rooms](crates/server/README.md) for PostgreSQL 19 recovery,
`--tick-interval-ms`, limits and metrics. The static client runs separately.

## Run the playable Atlas browser client

The [client](crates/client/README.md) is a Bevy 0.20.1 `App`/ECS compiled to
`wasm32-unknown-unknown` and projected into accessible DOM/SVG (Bevy's wgpu renderer is
not linked). It uses the owner-selected **Option A · Cartografia de comando** finish:
dark slate/navy map, cobalt/amber accents, Barlow Semi Condensed and JetBrains Mono.

```sh
mise x -- rustup target add wasm32-unknown-unknown
./crates/client/web/build.sh
mise x -- cargo run --locked -p server -- --demo --addr 127.0.0.1:8080
python3 crates/client/web/serve.py --host 127.0.0.1 --port 8081
```

Open <http://127.0.0.1:8081/?role=player&id=1>,
<http://127.0.0.1:8081/?role=player&id=2> and
<http://127.0.0.1:8081/?role=spectator> in separate tabs. The client loads the live map,
inspects regions, submits expansion claims, displays server rejections, dims stale state
and reconnects after a dropped socket. See the [client README](crates/client/README.md)
for build prerequisites, architecture boundary, observed verification output and limits.

![Formicarium Atlas client](docs/media/atlas-desktop.png)

The standalone settlement economy is tested with:

```sh
mise x -- cargo test --locked -p settlement
mise x -- cargo run --locked -p settlement --example headless -- 20
```

The five-strategy trace comparison uses the local PostgreSQL 19 + Kyber lab:

```sh
mise x -- cargo run --release --locked -p sync-lab -- \
  --scenario sparse --seed 7 --updates 24 --interval-ms 8 --timeout-ms 8000
mise x -- cargo run --release --locked -p sync-lab -- \
  --scenario all --seed 7 --updates 24 --interval-ms 8 --timeout-ms 8000
```

## Replay the simulation without PostgreSQL

With mise installed and the repository trusted:

```sh
mise install
mise exec -- cargo test --locked -p simulation
mise exec -- cargo run --locked --release -p simulation --example bench -- 100000
```

The fixed workload assigns jobs, gathers food and wood, trains workers and replays a serialized log. The 100,000-tick run should report `replay_ok: true`, zero failures and root hash `108963d7beebb102`. Tick throughput excludes replay and is not a database benchmark.

**PostgreSQL 19.0:** 3.803 ms p50, 4.384 ms p95 and 7.063 ms p99 across 300 sequential updates to a single watched row. [Raw samples and environment](benchmarks/pg19/README.md) · [Historical PostgreSQL 18.7 baseline](benchmarks/baseline/README.md)

## Run the PostgreSQL 19 experiment

Install Docker Compose and [mise](https://mise.jdx.dev/). [mise.toml](mise.toml) pins Rust 1.100.1 with rustfmt and Clippy, and Python 3.15.3. Run from the root with `DATABASE_URL` unset. The lab uses a disposable database on `127.0.0.1:55481`; do not point the probe at an application database.

The `formicarium-pg19` Compose project starts PostgreSQL 19.0 with Kyber 0.1.1 on fresh storage. Stop the old lab first. Do not reuse a PostgreSQL 18 data directory with 19.

```sh
mise trust
mise install
docker compose up -d --build --wait
mise exec -- cargo build --locked --release
mise exec -- python3 benchmarks/run.py
docker compose down -v
```

The last command removes the local Compose lab data. The runner writes three raw CSVs and prints nearest-rank percentiles. Use an idle machine and record hardware, software versions and resource limits when comparing runs.

## What the measurement means

One writer waits for the single subscriber to see the expected value before issuing the next update. Each run discards 20 warmups and measures 100 updates. Timing starts **before** sending the update, so it includes the write path, database work, delivery and local networking. It is not isolated post-commit latency. The closed loop cannot reveal open-loop backlog or maximum capacity.

The [protocol notes](docs/kyber.md) explain why a live result is not an event log. The [planned comparison](benchmarks/plan.md) will replay the same traces through polling, LISTEN/NOTIFY, individual and shared Kyber subscriptions and an in-memory reference.
