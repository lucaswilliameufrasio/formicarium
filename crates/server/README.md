# server

Authoritative multiplayer session server for Formicarium, built with Axum and
WebSocket. It owns a deterministic `territory::World` in one actor task, validates
player commands, serializes conflicting claims, and sends role-specific views.

## Run

```sh
mise x -- cargo run --locked -p server -- --demo --addr 127.0.0.1:8080
# defaults: seed 2026, 8x8 grid, 16 contiguous regions, players 1 and 2

# enable deterministic bots 3 and 4 that act even with no human connected
mise x -- cargo run --locked -p server -- --demo --bots --bot-interval-ms 250
```

Demo endpoints:

- `GET /health` — `{"status":"ok"}`
- `GET /` — service/protocol summary
- `GET /ws?role=player&id=1` — player 1 (initial private stockpile 5000)
- `GET /ws?role=player&id=2` — player 2 (initial private stockpile 4500)
- `GET /ws?role=spectator` — read-only observer (no private stockpile)

Unknown players are rejected with HTTP 403 before the WebSocket upgrade; malformed
roles or missing player ids return HTTP 400. This is a local demo authentication
model (query parameters), not production authentication or TLS termination.

## Invite-only rooms (default)

Run `mise x -- cargo run --locked -p server -- --tick-interval-ms 2000`.
Open the Atlas lobby (`?lobby`) on the static server. The lobby API accepts
JSON. Room names are public; creation is open. A room name is 1–48 ASCII
letters, digits, underscores or hyphens. The server holds up to 64 rooms.

1. `GET /rooms` lists names. `POST /rooms` with `{"room":"delta"}` returns
   `room` and a secret `host` capability. Save it privately. Only this host
   can issue or revoke access. A lost host secret cannot be recovered in the UI.
2. `POST /invite` with `room`, `host` and `player` (1, 2 or null for spectator)
   returns a single-use `invite` valid for ten minutes. Share privately. The host
   can grant multiple sessions for the same player. Each room supports up to
   256 live invitations and sessions combined.
3. `POST /join` with `invite` consumes it and returns `room` and `token`.
   Upgrade `/ws?room=delta` with protocols `["atlas", token]`. Only `atlas`
   is echoed. Omit role/id. Reuse the token for reconnects within one hour.
   These are random 256-bit opaque credentials. The server stores SHA-256
   digests and looks up the authorized role and room on each upgrade.
4. `POST /revoke` with `room` and `host` invalidates all outstanding invitations
   and sessions for that room. Issue fresh invitations to restore access.
   Revocation and expiry are checked on inbound commands and every 500 ms.
   An invalid invitation/token returns 401; a wrong host, disallowed Origin
   or attempt to override a token's role returns 403.

`--demo` permits impersonation by query parameter **in all rooms** on loopback.
Use a separate disposable database for demos. Never forward demo traffic.
`FORMICARIUM_ORIGINS` is a comma-separated exact browser origin allowlist
(defaults: `http://127.0.0.1:8081`, `http://127.0.0.1:8082`, `http://localhost:8081`).
Non-browser clients may omit Origin. Defaults: `FORMICARIUM_FRAME_BYTES=16384`
for both frames and messages, `FORMICARIUM_RATE=100` inbound frames per
connection per one-second window, `FORMICARIUM_CONNECTIONS=512` global
upgrades. Exceeding the inbound limits disconnects the socket. There are at
most 1024 pending proposals per room. `GET /metrics` requires a Bearer token
matching `FORMICARIUM_METRICS_TOKEN` outside demo mode; unset denies access.
Restart to rotate this token. `atlas_world_version` sums versions across rooms;
commit and tick times are cumulative microseconds paired with counts.

Keep the listener private. For a trusted deployment, terminate HTTPS/WSS at a
reverse proxy, preserve Origin and WebSocket upgrade/subprotocol headers,
disable header/body logging, limit request rates, protect room creation and
metrics, and configure the browser origin explicitly. There is no built-in TLS,
account recovery, room deletion or per-IP admission control.

## PostgreSQL 19 and restart

Without `FORMICARIUM_DATABASE_URL` worlds and grants live in memory only.
Use a dedicated local database, separate from the benchmark database:

```sh
docker compose up -d --wait db
docker compose exec -T db createdb -U postgres atlas
env FORMICARIUM_DATABASE_URL=postgres://postgres:local-demo@127.0.0.1:55481/atlas \
  mise x -- cargo run --locked -p server -- --tick-interval-ms 2000
```

Create the database once. Repeat only the final command to resume. The
connection uses PostgreSQL's plaintext local transport. On startup the server
acquires a database advisory lock, applies `migrations/001_rooms.sql` idempotently,
and replays every room before starting its timers. Run one server per database.
After a crash PostgreSQL may keep the dead process's backend, and its lock, for a
moment. The server therefore retries the lock every 200 ms for up to
`FORMICARIUM_LOCK_WAIT_MS` (default 15000) before failing with
`another Atlas server owns this database`. A live owner still blocks startup.
Each accepted command, tick or bot batch updates the version and audit and
appends its events in a single SQL statement guarded by the previous version.
The ordered owner vector has one slot per region. Recovery regenerates the world
from the original config, replays the journal, and compares ownership, world
checksum, balances, proposal IDs, tick and all realm economies with the audit.
Configuration changes (including intervals), gaps and mismatches stop startup.
Slow-reader counters are process-local. A failed commit stops the affected actor
before broadcast; restart the process after restoring database availability.
An interrupted connection may lose the confirmation of a committed command:
reconnect and inspect the snapshot before retrying. There is no automatic
failover, journal compaction or offline tick catch-up. Kyber remains a lab
dependency; room commits use PostgreSQL directly.

## Economy

`--tick-interval-ms N` enables one deterministic step per timer event (off
by default). `SessionHandle::economy_tick()` advances explicitly. One settlement
per player or bot in config order shares the room seed. Food supports population.
`{"type":"command","action":"upgrade"}` spends 10 wood to add one level;
each level adds one food after each subsequent settlement step. Territory costs
and transfers still use treasury. `tick` and `upgrade` events are public;
`private.economy` contains only the recipient's population, food, wood and level.
The journal records tick numbers and upgrades to reproduce flows without
retaining the entire settlement ledger in RAM.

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
WebSocket writer also has a 2-second send timeout. Accepted sockets set
`TCP_NODELAY`: without it, small update frames waited for Linux delayed ACKs and
added about 40 ms to the command p95 in the load campaign.

Reconnect by opening a new WebSocket with the same role. The server always answers
with a fresh authoritative `snapshot` at the current version; replacing local state
with that snapshot converges to the same ownership and private stockpile as a fresh
observer. In memory mode a restart resets the world.

## Tests

```sh
mise x -- cargo test -p server --locked
mise x -- cargo clippy -p server --all-targets --locked -- -D warnings
mise x -- cargo fmt -p server -- --check
mise x -- cargo build --release --locked -p server
uv run crates/server/tests/journeys.py
# Optional: use a disposable database created once for the tests.
docker compose exec -T db createdb -U postgres atlas_tests
env FORMICARIUM_TEST_DATABASE_URL=postgres://postgres:local-demo@127.0.0.1:55481/atlas_tests \
  mise x -- cargo test -p server --lib --locked -- --ignored
env FORMICARIUM_TEST_DATABASE_URL=postgres://postgres:local-demo@127.0.0.1:55481/atlas_tests \
  uv run crates/server/tests/journeys.py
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

- Single-process authoritative rooms. The playable browser client is in
  [`crates/client`](../client/README.md).
- Regions use `territory`'s deterministic graph; resource yields are public while the
  stockpile ledger is private per player. Bots are simple deterministic actors, not
  strategic players.
- This crate covers roadmap issues #5 and #7's server-side acceptance; the playable
  Bevy/Atlas client (#6) lives in [`crates/client`](../client/README.md).
