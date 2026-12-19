# settlement

Deterministic, dependency-free settlement economy for Formicarium issue 4.

## Model

- Integer ticks start at `0`. Each tick advances every settlement with a policy
  derived from `Config` (`seed`, yields, consumption, growth parameters), the
  settlement id and the tick number. No wall clock, threads or external crates
  are used.
- Resources are `food` and `wood`. Each settlement stores population and
  non-negative stocks per resource.
- Production is `population * yield` plus a seeded splitmix64 bonus in
  `0..=variation`. Food consumption demand is
  `population * food_consumption`; only available food is consumed, so
  starvation cannot drive stock negative.
- Population grows by one every `growth_period` ticks when food remains after
  consumption and covers `growth_food_cost`, up to `max_population`. If a
  settlement cannot satisfy its food demand, it consumes what is available and
  loses one person.
- Every stock change is a `Flow` recorded in the ledger as a `production`
  source or `consumption` sink. `State::apply_flows` validates the whole batch
  first: any negative resulting stock, invalid sign, unknown settlement or
  overflow rejects the batch without changing stocks or the ledger.

## Summary, serialization and replay

- `State::economic_summary` returns per-settlement population, stocks,
  production and consumption, plus global totals.
- `State::to_canonical` / `State::from_canonical` and `Log::to_canonical` /
  `Log::from_canonical` use a versioned line format ending in a 16-hex FNV-1a
  64-bit checksum over the body. Parsers verify checksum, config, counts and
  canonical field order; roundtrips are byte-stable.
- `run_simulation(config, ticks)` returns the final `State` and the per-tick
  flow `Log`. `Log::replay` reruns the policy from the logged config, requires
  contiguous ticks starting at `1`, and checks regenerated flows against the
  logged flows. `Log::verify_against(&state)` also compares tick, economic
  summary, settlement balances and ledger with the persisted state, returning a
  `ReplayReport` on success.
- `Log::from_canonical` rejects bad checksums, malformed lines, non-contiguous
  ticks, unknown settlements, zero deltas and wrong flow signs.

## Example

```bash
mise x -- cargo run --locked -p settlement --example headless -- 20
```

The headless example accepts `0..=1_000_000` ticks (default `20`), prints the
per-settlement summary and totals, both checksums, and `replay_ok: true` after
roundtripping state and log and replaying against the persisted state.

## Commands

```bash
mise x -- cargo fmt -p settlement
mise x -- cargo test -p settlement --locked
mise x -- cargo clippy -p settlement --all-targets --locked -- -D warnings
```

## Limits

The [room server](../server/README.md#economy) maps each player and bot to a
settlement in configuration order. Its journal records ticks and wood upgrades,
including the extra food produced by upgrades. Use room replay for these mixed
histories; the standalone `Log` covers autonomous settlement steps only.

- Single-process, single-threaded, std-only library; no persistence beyond the
  canonical text formats, no networking and no async.
- Integer arithmetic only. Overflow, unknown settlements, invalid flow signs
  and negative resulting stocks return explicit non-mutating errors.
- Growth moves at most one person per settlement per `growth_period`; there are
  no external commands, taxes or inter-settlement trades in this issue.
- FNV-1a checksum detects accidental divergence and corruption, not malicious
  tampering.
