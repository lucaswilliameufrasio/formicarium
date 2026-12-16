# From a single update to a capacity experiment

The Phase 0 probe checks transport and observation timing. The following is a **planned** workload, not measured capacity. Start with XS. Require an explicit resource budget and stop conditions before scaling up.

| Target | Agents | Connected players | Tiles |
| --- | ---: | ---: | ---: |
| XS | 100 | 10 | 1,000 |
| S | 1,000 | 100 | 10,000 |
| M | 10,000 | 1,000 | 100,000 |
| L | 100,000 | 10,000 | 1,000,000 |
| XL | 1,000,000 | 50,000 | 10,000,000 |

## Controls

1. Generate commands independently of response time. Save the seed, ordered trace, planned arrival timestamps, client viewports and authorization boundaries. Reject runs where the generator cannot sustain the offered load.
2. Restore identical starting state for each strategy and rotate run order. Pin versions and record CPU, memory, storage, network, PostgreSQL settings, connection counts and limits. Separate cold subscription time from steady state. Repeat each configuration at least three times.
3. Compare writes without subscriptions, fixed-interval polling (publish interval), LISTEN/NOTIFY plus SELECT, one Kyber subscription per viewer and shared subscriptions for equivalent viewers. Report the non-durable Rust in-memory control separately.
4. Change one factor per sweep: disjoint regions, one hotspot, global rankings, slow readers, worker restart. Repeat at increasing offered rates. Count late and dropped arrivals rather than excluding them from the report.

## Decision rule

Before each campaign publish the freshness budget, maximum recovery time and machine stop limits. Measure update start, commit acknowledgement and client observation separately on a common monotonic clock. Observation may precede acknowledgement. Do not call this difference server commit latency.

At each barrier stop writes, drain for the declared recovery window and compare each authorized view with a fresh SELECT. A divergent view, unauthorized row, growing backlog, missed budget or dropped request fails that step. Report the last healthy **and** first unhealthy step; a capped run only establishes a lower bound.

Keep raw samples, errors, p50/p95/p99, offered and delivered rates, backlog, CPU, RSS, network bytes and WAL volume by run. Distinguish coalesced state updates from incorrect final state. Include the exact command and commit, including failed or inconclusive runs.
