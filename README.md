# Formicarium

A Rust experiment in persistent civilization simulation. How quickly can players observe the consequences of a change in PostgreSQL when thousands of other regions are busy?

**Phase 0 — protocol and latency probe.** The playable world, bots and multi-user tests are [roadmap items](https://github.com/lucaswilliameufrasio/formicarium/milestones). This repository is independent of [Kyber](https://github.com/reylosql/kyber). For five smaller TypeScript examples see [Kyber Toys](https://github.com/lucaswilliameufrasio/kyber-toys).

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
