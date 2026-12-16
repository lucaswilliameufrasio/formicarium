# simulation

Deterministic, dependency-free Rust simulation engine for Formicarium issue 2.

## Model

- Integer ticks starting at 0. `Engine::step` processes commands scheduled for
  the current tick, then runs production, records the tick, and advances.
- Seeded XOR/splitmix64 jitter produces 1 or 2 units per working colonist.
- Jobs: `Idle`, `Gatherer` (food), `Lumberjack` (wood). `TrainWorker` costs
  10 food and adds an idle worker (limit `MAX_WORKERS`).
- Commands (`tick`, `actor`, `action`) are queued by `Engine::submit`. Due
  commands are sorted **stably** by `(tick, actor)`; submission order breaks ties.
- `actor` must be non-zero. Commands for past ticks are rejected at submit time.

## Errors and atomicity

All errors are returned as `SimError` and never mutate engine state, the pending
queue, or the log. This includes submit-time errors (past tick, zero actor, full
queue) and execution-time errors (invalid worker, insufficient food, overflow).
Execution-time errors are checked on a working copy; the tick commits only when
every due command and production succeed.
After a rejection, `Engine::take_due` returns the current batch for correction.
Later commands stay queued. Re-submit the valid commands before retrying.

## Log and replay

`Log::to_text` emits a canonical, versioned text format:

```
simulation-log v1
config seed=42 food=20 wood=0 workers=2
tick 0 hash=<state hash>
cmd tick=0 actor=1 set_job 0 gatherer
...
hash <root hash>
```

Hashes are FNV-1a 64-bit over canonical state/log bytes, so they are stable
across platforms, Rust versions, and runs. `Log::from_text` parses strictly and
verifies the root hash. `replay(&log)` rebuilds the engine from the config,
re-submits logged commands tick by tick, checks every per-tick state hash, and
verifies the final root hash.
An entry labeled tick `t` hashes the committed state at `t + 1`. The root is
updated incrementally using only the new entry. It detects accidental divergence,
not malicious changes.

## Example

```bash
mise x -- cargo run --release -p simulation --example bench -- 100000
```

The headless example accepts 1–500,000 ticks, reports ticks/s and failure count, parses
the serialized log, and replays it.

## Limits

- No persistence beyond the text log, no networking, no async, no external
  dependencies.
- Single-process, single-threaded engine; commands are bounded by `MAX_PENDING`.
- Integer arithmetic only; overflow and worker limits return errors explicitly.
