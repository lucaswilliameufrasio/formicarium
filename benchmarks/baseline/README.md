# One watched row — 2026-12-16

[Measured revision](https://github.com/lucaswilliameufrasio/formicarium/commit/468f49da1804b84976b5f9408c95a99166b60092) · [PostgreSQL 18 reproduction commands at that revision](https://github.com/lucaswilliameufrasio/formicarium/blob/468f49da1804b84976b5f9408c95a99166b60092/README.md#reproduce-the-first-experiment)

| Raw data | Samples | p50 (µs) | p95 (µs) | p99 (µs) |
| --- | ---: | ---: | ---: | ---: |
| [Run 1](run-1.csv) | 100 | 3795 | 4183 | 5070 |
| [Run 2](run-2.csv) | 100 | 3803 | 4090 | 4238 |
| [Run 3](run-3.csv) | 100 | 3609 | 4022 | 4119 |
| Pooled | 300 | 3777 | 4091 | 4372 |

Nearest rank on raw observations, not averages of percentiles. Maximum 6345 µs. All 300 measured writes and 60 warmups returned the expected row and were observed without timeouts. Each run used a new table, two connections and one subscription. The deterministic sequence writes 1 through 120; there is no random workload seed.

The timer includes sending the UPDATE, checking RETURNING, requesting the next result and applying the edit. The reader asks for delivery **after** the writer receives its response. No browser or WebSocket is involved. This closed loop measures local write-to-observation time, not server-only delivery time, comparative speed or a scaling limit. With only 100 samples per run, tail estimates are sensitive to individual delays.

## Environment

- AMD Ryzen 9 7900, 12 cores / 24 threads, 61 GiB visible RAM, Linux 7.3.4-1-cachyos x86_64. Shared workstation, no CPU isolation.
- Rust 1.100.0 release build on the host, dependencies in `Cargo.lock`.
- Rootless Docker, Compose 5.7.1, loopback TCP. PostgreSQL 18.7 with Kyber 0.1.1 and logical WAL, 2 CPU and 1 GiB container limits; image digest in [the original compose.yaml](https://github.com/lucaswilliameufrasio/formicarium/blob/468f49da1804b84976b5f9408c95a99166b60092/compose.yaml).
- The database was already running and had served a smoke test. Resource utilization and WAL volume were not sampled in this probe.
