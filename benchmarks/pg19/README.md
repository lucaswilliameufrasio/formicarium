# Single-row visibility on PostgreSQL 19.0 — 2026-12-16

[Reproduction commands and configuration](https://github.com/lucaswilliameufrasio/formicarium/blob/10061ddaff1880a61643e11b6e626018727ec043/README.md#run-the-postgresql-19-experiment). The runner reported HEAD `34a715a` with the upgrade applied locally, subsequently committed as `10061dd`. The Rust probe was unchanged.

| Samples | p50 (µs) | p95 (µs) | p99 (µs) | Max (µs) |
| --- | ---: | ---: | ---: | ---: |
| [Run 1](run-1.csv) | 3777 | 4648 | 6126 | 7063 |
| [Run 2](run-2.csv) | 3803 | 4242 | 8117 | 8216 |
| [Run 3](run-3.csv) | 3802 | 4230 | 5476 | 5864 |
| Pooled | 3803 | 4384 | 7063 | 8216 |

One writer, one subscriber, loopback TCP. Each run discarded 20 warmups and observed 100 sequential writes with no errors. Nearest-rank percentiles measure from before UPDATE to validated observation, including the write response. The pooled row uses all 300 samples.

AMD Ryzen 9 7900, 61 GiB visible RAM, Linux x86_64, rootless Docker, 2 CPU and 1 GiB database limits. PostgreSQL 19.0 Alpine, Kyber 0.1.1, Rust 1.100.1 release build, Python 3.15.3.

The [previous run](../baseline/README.md) used a different base image and toolchain. The difference in tail latency cannot be attributed to PostgreSQL alone. This test does not measure saturation.
