# server

Authoritative multiplayer session server for Formicarium, built with Axum and
WebSocket. It owns a deterministic `territory::World` in one actor task, validates
player commands, serializes conflicting claims, and sends role-specific views.

## Run

```sh
mise x -- cargo run --locked -p server -- --addr 127.0.0.1:8080
# defaults: seed 2026, 8x8 grid, 16 contiguous regions, players 1 and 2

# enable deterministic bots 3 and 4 that act even with no human connected
mise x -- cargo run --locked -p server -- --bots --bot-interval-ms 250
```

Endpoints:

- `GET /health` — `{"status":"ok"}`
- `GET /` — service/protocol summary
- `GET /ws?role=player&id=1` — player 1 (initial private stockpile 5000)
- `GET /ws?role=player&id=2` — player 2 (initial private stockpile 4500)
- `GET /ws?role=spectator` — read-only observer (no private stockpile)

Unknown players are rejected with HTTP 403 before the WebSocket upgrade; malformed
roles or missing player ids return HTTP 400. This is a local demo authentication
model (query parameters), not production authentication or TLS termination.

## Protocol

The server sends JSON text frames. A connection starts with a `snapshot`:

```json
{
  "type": "snapshot",
  "protocol": 1,
  "version": 0,
  "role": {"kind": "player", "player": 1},
  "regions": [
    {"id": 0, "owner": null, "neighbors": [1, 4], "resource": 431}
  ],
  "proposals": [],
  "private": {"stockpile": 5000},
  "outbound_queue": 8
}
```

`private` is present only for players and carries that player's own stockpile;
spectators and other players receive `private: null` and never see another player's
stockpile. Region ownership, adjacency and resource yields are public.

Clients submit one command per frame:

```json
{"type":"command","id":"claim-1","action":"claim","region":0}
```

Supported actions:

- `claim` (`region`) — expand to an unowned region; the first claim may target any
  region, later claims must be adjacent to territory that player owns.
- `propose_transfer` (`to`, `amount`) — create a public pending proposal to transfer
  `amount` from the proposer's stockpile to another human or bot player. The proposer
  must currently have enough stockpile; the amount is not reserved until acceptance.
- `accept_proposal` (`proposal_id`) — only the recipient can accept. In one actor step
  the server re-checks the proposer's balance, moves the full amount, removes the
  proposal and increments `version`; insufficient funds return
  `insufficient_resources` without moving anything or removing the proposal.
- `reject_proposal` (`proposal_id`) — proposer or recipient can reject/withdraw; no
  resources move.

Claiming an owned region returns `conflict`; a non-adjacent target returns
`not_adjacent`; invalid regions, unknown actions, malformed JSON, invalid proposal
targets/amounts, unknown proposals and spectators attempting commands return
`invalid_region`, `unsupported_action`, `invalid_command`, `invalid_target`,
`invalid_amount`, `unknown_proposal` and `forbidden`.

A claim costs the region's public `resource` yield from the player's private
stockpile. Insufficient stockpile returns `insufficient_resources` without changing
the world.

Accepted claims increment the world `version` and broadcast an `update` to every
connected client:

```json
{
  "type": "update",
  "protocol": 1,
  "version": 1,
  "event": {"kind": "claim", "player": 1, "region": 0, "owner": 1},
  "private": {"stockpile": 4569}
}
```

Only players whose stockpile changed receive their new stockpile in `private`; other
players and spectators receive `private: null`. Proposals and transfers broadcast
events `proposal_created`, `transfer` and `proposal_rejected` with the same `version`
and per-client `private` rule. Rejected commands send an `error` only to the
requester and do not increment `version` or broadcast:

```json
{"type":"error","protocol":1,"request_id":"claim-1","code":"conflict","message":"region 0 is already owned by player 1"}
```

## Bots, offline action and replay

`SessionConfig::bots` adds server-controlled players with their own stockpile.
When `bot_interval_ms` is set, a timer sends `BotTick` commands independently of any
connected human or spectator; with no clients connected bots still claim regions,
accept/reject proposals addressed to them and create transfer proposals when their
stockpile is above 2000. `--bots` enables players 3 (stockpile 3000) and 4 (3500) in
the binary. Bots are deterministic: each tick visits bots in id order, accepts the
lowest pending proposal addressed to it when valid (or rejects an unfunded one),
claims the lowest affordable legal region, then offers 100 (capped by its surplus
over 1000) to the lowest other player. `SessionHandle::bot_tick()` runs one tick
explicitly for deterministic replay tests, and `SessionHandle::audit()` exposes the
authoritative version, owners, all stockpiles, pending proposals and world checksum.

Invariants used by the mixed-session replay test: no stockpile is negative; every
owner is a known player; claims subtract exactly the region's resource yield while
transfers conserve the stockpile sum, so
`sum(stockpiles) + sum(resource of owned regions) == initial total`. Replaying the
same human commands and explicit bot ticks on a fresh session must produce an
identical `SessionAudit` (ownership, balances, proposals, version and checksum).

## Ordering, slow readers and reconnect

All commands go through one bounded actor channel, so concurrent claims on the same
region are processed one at a time: exactly one can win and the other receives a
conflict. Each connection has a bounded outbound `mpsc` queue
(`SessionConfig::outbound_queue`, default 8 messages). Broadcasts use non-blocking
`try_send`; if a client's queue is full, the server drops that client from the
broadcast set and counts a slow-reader eviction instead of growing memory. The
WebSocket writer also has a 2-second send timeout.

Reconnect by opening a new WebSocket with the same role. The server always answers
with a fresh authoritative `snapshot` at the current version; replacing local state
with that snapshot converges to the same ownership and private stockpile as a fresh
observer. The server keeps no durable history: restarting it resets the world.

## Tests

```sh
mise x -- cargo test -p server --locked
mise x -- cargo clippy -p server --all-targets --locked -- -D warnings
mise x -- cargo fmt -p server -- --check
```

`tests/ws.rs` runs real WebSocket clients against an ephemeral server and covers:

- two players plus a spectator: public map updates, private stockpile isolation and
  spectator command refusal;
- conflict rejection, invalid commands and simultaneous conflicting claims with one
  winner;
- reconnect after a missed claim matching a fresh observer;
- an actor-level slow-reader test proving a bounded two-message queue evicts one
  client while a fast client receives every update, then reconnect converges.

`tests/bots.rs` additionally covers atomic proposal validation/transfers/rejections,
bots acting with zero human clients, and deterministic replay of a mixed human + bot
session with ownership, proposal and stockpile conservation invariants.

## Limits

- Single-process, in-memory authoritative session; no persistence across server
  restarts, external authentication provider, TLS or per-IP rate limiting. The playable
  browser client is in [`crates/client`](../client/README.md).
- Regions use `territory`'s deterministic graph; resource yields are public while the
  stockpile ledger is private per player. Bots are simple deterministic actors, not
  strategic players.
- The standalone `settlement` crate models autonomous production/consumption; this
  server currently uses its own stockpile ledger for claims, transfers and bots and
  does not yet tick `settlement` inside a session.
- This crate covers roadmap issues #5 and #7's server-side acceptance; the playable
  Bevy/Atlas client (#6) lives in [`crates/client`](../client/README.md).
