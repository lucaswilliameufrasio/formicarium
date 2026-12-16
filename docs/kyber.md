# What the simulation can rely on

Research snapshot: 2026-12-16, [Kyber v0.1.1](https://github.com/reylosql/kyber/tree/v0.1.1). The original baseline used PostgreSQL 18.7 with logical WAL. The current [database build](../db/Dockerfile) pins the PostgreSQL 19.0 Alpine image by digest and the extension source by SHA-256. PostgreSQL 19 can activate logical decoding on demand even when `wal_level` reports `replica`. The runtime starts as `postgres` without `gosu`.

## Separate history from state

The [whitepaper](https://github.com/reylosql/kyber/blob/v0.1.1/site/content/docs/whitepaper.mdx) describes coalescing: a result can jump from tick 7 to 10. Persist accepted commands and tick IDs for deterministic replay. Use live queries for the world view. Check convergence against a fresh SELECT at a known barrier; do not infer missing commands from a gap in rendered ticks.

The [worker](https://github.com/reylosql/kyber/blob/v0.1.1/extension/src/worker.c) decodes WAL and routes changes by read set. A qualifying delta can bypass a full rerun. A single worker per database means an expensive rerun can also delay unrelated views. Vary **where** writes land (one crowded tile vs disjoint regions) separately from **how many** arrive. Include a no-subscriber write baseline.

Time must be written. On this image `kyber.subscribe` accepted a request for `SELECT now()` but `kyber.next` returned SQLSTATE `0A000`. Advance a persisted tick from Rust. A subscription ID alone is not proof the query works.

Reproduce with the lab running, outside any timed runs:

```sh
docker compose exec -T db psql -X -U postgres -d lab < benchmarks/clock.sql
```

## Rust boundary

The upstream [Rust proxy](https://github.com/reylosql/kyber/tree/v0.1.1/proxy) is a coordinator with its own transport. Searches for `kyber postgres` on crates.io and Rust repositories on GitHub did not identify a standalone client for the SQL subscription API. Start with `tokio-postgres` and the [SQL interface](https://github.com/reylosql/kyber/blob/v0.1.1/extension/README.md). Re-evaluate before publishing any crate.

The [delivery queue](https://github.com/reylosql/kyber/blob/v0.1.1/extension/src/delivery.c) is finite. A production client must apply the initial rows and positional edits in order, check the digest, then acknowledge the processed sequence via `after`. On worker reset or lease loss discard stale state and resubscribe. Bound downstream queues; only share a query when role, parameters, settings and visibility agree. The probe deliberately exercises a single row, not the [full client contract](https://github.com/lucaswilliameufrasio/formicarium/issues/1).

At review time the sole open upstream issue concerned [Drizzle v1](https://github.com/reylosql/kyber/issues/126), outside this driver path.
