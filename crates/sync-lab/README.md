# sync-lab

`sync-lab` compares five synchronization strategies under the same deterministic, versioned
trace against local PostgreSQL 19 + Kyber. It runs real SQL reads/subscriptions, checks every
viewer's final authorized state against a fresh `SELECT`, and emits one structured JSON report.

## Strategies

| Strategy | Delivery path | Durable | Kyber subscriptions |
| --- | --- | --- | --- |
| `polling` | periodic authorized `SELECT` per viewer | yes | 0 |
| `listen_notify` | table trigger `NOTIFY`, `LISTEN`, authorized `SELECT` refresh | yes | 0 |
| `kyber_individual` | one Kyber SQL subscription per viewer | yes | 4 (one per viewer) |
| `kyber_shared` | one Kyber SQL subscription per equivalent authorization group | yes | 3 (alpha shared by two viewers) |
| `in_memory_reference` | in-process versioned state fan-out, no durable backing | **no** | 0 |

The four database-backed strategies use the same authorization model and the same authorized
view: a `security_barrier` view plus a parameterized `group_key` filter. Four viewers are split
into three equivalence groups: viewer 1 and 2 are `alpha`, viewer 3 is `beta`, viewer 4 is
`gamma`. `kyber_shared` shares one subscription for the two equivalent `alpha` viewers;
`kyber_individual` opens one subscription per viewer. All strategies verify the final state per
viewer against a fresh `SELECT` of the same authorized query.

The in-memory reference is deliberately **non-durable**. It keeps no database backing, no
history across process loss, and is labelled `durable: false` in the JSON and top-level
`durability` note. It still receives the same trace and is validated against the same fresh
`SELECT` so its delivery latency/coalescing can be compared with the durable strategies.

## Trace and scenarios

Every trace has version `sync-lab-trace-v1`, a seed, a fingerprint, and deterministic steps.
The base tables are a uniquely named schema `sync_lab_<pid>_<nanos>_<counter>` with 24 rows
across `alpha`/`beta`/`gamma`; all objects are dropped with `DROP SCHEMA ... CASCADE` after the
run, including on errors. The trigger notifies a unique channel with `NEW.group_key`. The lab
never reads `.env*`, never reconfigures PostgreSQL, and never restarts the container.

Seeded scenarios (`--scenario`):

- `sparse` — updates cycle across many rows/groups; exercises low-fanout delivery.
- `hotspot` — most updates concentrate on a few `alpha` rows.
- `complex` — uses a join + aggregate query (`count`, `sum`, `max`) over the authorized view
  and `groups`; exercises aggregate convergence.
- `slow_reader` — viewer 2 consumes with `--slow-delay-ms`; each viewer has a bounded mailbox
  (`--queue-capacity`) that drops the oldest queued state under backpressure.
- `recovery` — drops the viewer-1 connection/stream at `recovery_at` and reconnects it (for
  `in_memory_reference`, disconnect and reconnect at `reconnect_at`): polling and LISTEN
  connections are terminated through `pg_terminate_backend` on their own `application_name`
  only, Kyber closes/resubscribes, and all strategies must recover and converge. No container
  restart is involved.

## Metrics in the JSON

Top-level fields include `trace_version`, `scenario`, `seed`, `trace_fingerprint`,
`recovery_at`, `reconnect_at`, `query_kind`, `config`, `authorization`, `durability`,
`metric_definitions`, `strategies`, `all_converged`, and `all_correct`.

Each strategy entry includes:

- `durable`, `delivery_model`, `live_subscriptions`;
- `offered`, `delivered`, `observed` and `offered_rate_hz`, `delivered_rate_hz`,
  `observed_rate_hz` over the writer measurement span;
- `latency_samples`, `latency_p50_ms`, `latency_p95_ms`, `latency_p99_ms` (nearest-rank,
  update write timestamp to first authorized viewer observation);
- `backlog_max`, `queue_max`, `queue_capacity`, `mailbox_dropped`, `coalesced`;
- `errors`, `reconnects`, `converged`, `convergence_ms`;
- `final_fresh_select_match`, `correctness` (`final_match`, `authorized`, `monotonic`,
  `divergences`), and per-viewer details under `viewers`.

Definitions: `offered` is trace updates issued by the deterministic writer; `delivered` is
updates committed to PostgreSQL and handed to the strategy; `observed` is distinct update
effects reflected in at least one authorized viewer snapshot; `coalesced` counts per-viewer
update effects first observed together with a newer update; `backlog_max` is the maximum
pending authorized updates not yet observed; `queue_max` is peak bounded mailbox occupancy.
`errors` counts failed writes/read/query/subscription operations (including injected recovery
disconnects where observed); `reconnects` counts reconnections/resubscriptions.

## Reproducible commands

The default URL is `postgres://postgres:local-demo@127.0.0.1:55481/lab` (the local
`formicarium-pg19-db-1` service). Override with `--url` if needed.

Small smoke run of one scenario:

```sh
mise x -- cargo run --release -p sync-lab --locked -- \
  --scenario sparse --seed 7 --updates 24 --interval-ms 8 --timeout-ms 8000
```

Slow-reader backpressure example:

```sh
mise x -- cargo run --release -p sync-lab --locked -- \
  --scenario slow_reader --seed 7 --updates 24 --interval-ms 8 \
  --slow-delay-ms 55 --queue-capacity 4 --timeout-ms 8000
```

Recovery/reconnection example:

```sh
mise x -- cargo run --release -p sync-lab --locked -- \
  --scenario recovery --seed 7 --updates 12 --interval-ms 20 --timeout-ms 8000
```

Run all five scenarios in one report:

```sh
mise x -- cargo run --release -p sync-lab --locked -- \
  --scenario all --seed 7 --updates 24 --interval-ms 8 --timeout-ms 8000
```

Options: `--url`, `--scenario`, `--seed`, `--updates`, `--interval-ms`,
`--poll-interval-ms`, `--slow-delay-ms`, `--queue-capacity`, `--timeout-ms`, `--help`.
stdout is pure JSON; diagnostics go to stderr.

### Tests and quality gate

```sh
mise x -- cargo fmt -p sync-lab
mise x -- cargo test -p sync-lab --locked
mise x -- cargo clippy -p sync-lab --all-targets --locked -- -D warnings
mise x -- cargo build --release -p sync-lab --locked
```

Unit tests are deterministic and require no database. The PostgreSQL + Kyber integration test
is opt-in and small:

```sh
SYNC_LAB_INTEGRATION=1 mise x -- cargo test -p sync-lab --test integration --locked -- --nocapture
```

Set `SYNC_LAB_TEST_DATABASE_URL` to override the local demo URL for the opt-in test.

## Limits

- Kyber is a single-worker extension; an expensive aggregate or a busy worker can delay
  unrelated views, and the local box is shared with other work, so timings are smoke evidence,
  not statistically controlled benchmark claims.
- `complex` projects one aggregate row per group; it verifies join/aggregate delivery and
  convergence, not row-level hotspot diffs for every member row.
- The slow reader uses a bounded latest-state mailbox that drops the oldest queued snapshot on
  overflow; this is an explicit backpressure/coalescing policy, not unbounded buffering.
- Recovery terminates only this lab's own backend connections and closes/reopens clients; it
  does not restart the database or the Kyber extension.
- The memory reference is non-durable by design and is not a PostgreSQL replacement; it is
  kept only as an in-process comparison baseline.
