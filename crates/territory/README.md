# territory

A small dependency-free Rust crate for deterministic territory graphs.

## What it provides

- A rectangular grid of cells partitioned into contiguous regions generated
  deterministically from a seed using four-neighbour breadth-first growth.
- Per-region resources derived deterministically from the world seed.
- Region ownership per player: a player's first claim can target any region;
  every later claim must be adjacent (four-neighbourhood) to a region the player
  already owns. Claiming an owned region is rejected as a conflict and never
  overwrites the existing owner.
- Canonical plain-text serialization (`to_text`) and validated parsing
  (`from_text`) with a stable FNV-1a 64-bit checksum.
- A headless example (`examples/save_load.rs`) that saves a world to a new file
  and reloads it. It uses `create_new`, so an existing file is never overwritten.

## Usage

```rust
use territory::World;

let mut world = World::new(8, 8, 2026, 10)?;
world.claim(1, 0)?;
let neighbour = world.region_neighbours(0).unwrap()[0];
world.claim(1, neighbour)?;

let text = world.to_text();
let reloaded = World::from_text(&text)?;
assert_eq!(world, reloaded);
assert_eq!(world.checksum(), reloaded.checksum());
# Ok::<(), Box<dyn std::error::Error>>(())
```

Run the example with an explicit path (it refuses to replace an existing file):

```sh
cargo run -p territory --example save_load -- /tmp/my-world.world
```

## Validation and limits

- Dimensions must be positive, with at most 65,536 cells.
- A world has between 1 and 16,384 regions, no more than the number of cells.
- Player ids are `u32`.
- Loaded worlds are rejected if the header, field layout, counts, checksum,
  region references, owners, or region contiguity are invalid.
- The crate has no external dependencies and uses only the Rust standard library.
