# Single-row comparison · 2026-12-16

Three local release runs: [1](run-1.json), [2](run-2.json), [3](run-3.json).
Nearest-rank latencies in milliseconds, pooled over 120 measured writes per strategy.

| Strategy | p50 | p95 | p99 |
| --- | ---: | ---: | ---: |
| Polling (10 ms) | 8.656 | 13.746 | 14.861 |
| LISTEN/NOTIFY + SELECT | 2.881 | 4.032 | 5.240 |
| Kyber client | 3.279 | 4.433 | 5.554 |

All 360 writes were observed individually. Each final view matched a fresh SELECT.
Time starts before UPDATE. One writer and one reader share a loopback host. All
strategies use the same table with a NOTIFY trigger and run in the order shown.
Fixed order and host contention can bias results. This does not measure capacity.

Environment: working tree based on `553f598` with the new Rust crates, Rust 1.100.1,
Ryzen 9 7900, Linux x86_64, PostgreSQL 19.0 with Kyber 0.1.1, rootless Docker
Compose with 2 CPU and 1 GiB database limits. From the repository root:

```sh
docker compose up -d --build --wait db
mise exec -- cargo build --locked --release -p load-lab
target/release/load-lab --warmup 5 --updates 40 --interval-ms 25 --poll-interval-ms 10 --timeout-ms 2000
```

Run the last command three times, saving stdout separately. See the
[generator notes](../../crates/load-lab/README.md) for the JSON fields.
