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
acquires a database advisory lock, applies `migrations/001_rooms.sql`, then every
later migration not yet listed in `atlas_migrations`, and restores every room
before starting its timers. Each migration and its bookkeeping row run in one
transaction, so an interrupted startup leaves the schema before or after it.
Run one server per database, or set `FORMICARIUM_DATABASE_SCHEMA` (lowercase
letters, digits and underscores, at most 48 bytes) to keep a server's tables in
that schema, created if missing. The lock then covers only that schema, so
isolated worlds can share one database. `atlas_rooms` counts the rooms the
process holds, including restored ones.
After a crash PostgreSQL may keep the dead process's backend, and its lock, for a
moment. The server therefore retries the lock every 200 ms for up to
`FORMICARIUM_LOCK_WAIT_MS` (default 15000) before failing with
`another Atlas server owns this database`. A live owner still blocks startup.

**Commits and checkpoints.** Each accepted command, tick or bot batch advances
the room version and appends its events in one SQL statement guarded by the
previous version, before anything is broadcast. Every
`FORMICARIUM_CHECKPOINT_EVERY` versions (1–1048576, default 256) the same statement also
writes a checkpoint: a full snapshot (the world and settlement economy in their
checksummed canonical formats, levels, balances, open proposals and next
proposal ID) plus its audit (ownership, world checksum, balances, proposals,
next ID, tick and realm economies). Only the newest two checkpoints are kept.
The database refuses a checkpoint audit with a negative balance. SIGTERM or
Ctrl-C writes a checkpoint for every room before the process exits; the exit
code is 1 if any room failed. Commit cost therefore no longer depends on open
proposals. With one player opening 1,000 proposals one at a time, the server's
own average (`atlas_commit_microseconds_total / atlas_commits_total`) stayed at
2.20–2.27 ms for proposals 0–99 and 900–999; the previous full-audit commit
(`a1019b4`) went from 1.98–3.16 ms to 3.90–3.94 ms (two runs each,
`tests/commit_flat.py`). The store-level test
`commit_time_does_not_grow_with_open_proposals` measures the same at the SQL
call: 2.0–3.0 ms now, against 3.4–5.4 ms growing to 6.5–8.0 ms before.

**Group commit.** A room actor still applies commands one at a time, in queue
order. After the first command it takes whatever is already queued (and, if
`FORMICARIUM_BATCH_WAIT_MS` is above 0, waits up to that long for more, 0–1000,
default 0) until the batch holds `FORMICARIUM_BATCH_MAX` events (1–1048576,
default 64), then commits the whole batch in the statement above. Only after
that commit does it broadcast the batch's updates, in order, and release the
replies owed to timers. Each update carries the player's private view as it was
right after that event, not after the whole batch. A rejected command does not
write anything: if no batch is open its error is sent at once; if it was judged
against events of the open batch (for example a claim that lost to an
uncommitted claim), the error is held and sent right after the batch commits, so
no client learns about state that might not persist. Registering a client,
audits, statistics and checkpoints close the open batch first, so snapshots
always show committed state. If the commit fails, nothing from the batch is
broadcast or acknowledged, held errors are dropped and the actor stops as
before. `atlas_committed_events_total / atlas_commits_total` is the mean batch
size. `FORMICARIUM_BATCH_MAX=1` restores one commit per accepted command.

Each client queue holds the configured `outbound_queue` messages plus one full
batch and one held rejection, because a batch is broadcast at once; without that
slack, the first large batch evicted every fast client as a slow reader.

With two players that each keep up to 32 proposals in flight and accept the
other's proposals (`benchmarks/game-server/pipeline.py`, PostgreSQL 19 on the
same host, two runs at `332f94d`), the room committed 14,111–15,867 events/s
with batches of 56–64 events, against 368–431 events/s with
`FORMICARIUM_BATCH_MAX=1`. The mean commit stayed at 3.6–4.1 ms and the
proposer's p50 latency fell from 284–334 ms to 7.2–7.7 ms. A 2 ms wait barely
changes throughput under load and adds latency when each client has a single
command in flight, so the default is 0. With one outstanding command per client
batches hold at most two events, which is why the closed-loop campaign in
`benchmarks/game-server` shows no difference between batch sizes.

**Restore.** Recovery takes the newest checkpoint, rebuilds the room from its
snapshot, checks that the snapshot fits the room's configuration and matches its
stored audit, then replays only the later events. Replay reuses command
validation, so every event must produce exactly the recorded result. A
checkpoint that fails these checks is logged, counted in
`atlas_checkpoints_rejected_total` and skipped: recovery falls back to the older
checkpoint, then to the deterministic genesis state with the full journal, and
writes a fresh checkpoint before the room starts. A configuration change, a
journal gap or an event that replays differently stops startup.
`atlas_restore_microseconds_total` and `atlas_restored_events_total` report the
time startup spent restoring rooms and how many journal events it replayed.

**Journal compaction.** After a room writes a checkpoint it compacts its journal
in a background task, never two at once for the same room, without blocking the
room. It takes the two newest full checkpoints, rebuilds the older one, checks
it against its stored audit, and replays the journal up to the newer one, whose
audit was taken from the live room. Only when that matches does it delete the
journal rows at or below the older checkpoint's version, minus
`FORMICARIUM_JOURNAL_RETAIN` versions (0 to 2^40, default 0; `all` keeps the
whole journal). A row holds one committed batch, so retention is rounded to
whole batches. The delete is a single statement that runs only while a full
checkpoint at or after the cut exists, so a crash or a lost connection during
pruning leaves the journal as it was, and the room always keeps a checkpoint
plus every later event. Commits only add versions above the head, so they never
conflict with it. A mismatch deletes nothing; it is logged and counted in
`atlas_compaction_failures_total`. `atlas_compactions_total` and
`atlas_journal_pruned_events_total` count the rest. Compaction also gives back
the verification between checkpoints that checkpoints alone dropped: every
event between two checkpoints is replayed against a live audit before it can
go. A room migrated from `001_rooms.sql` keeps its whole journal until it has
two full checkpoints.

Compaction trades the genesis fallback for bounded storage. With a pruned
journal, recovery needs one valid checkpoint at or after the cut (the older of
the two is kept, so one corrupted snapshot is still survivable). If every
remaining checkpoint is invalid, startup stops instead of replaying from
genesis; set `FORMICARIUM_JOURNAL_RETAIN=all` to keep that fallback. Deleted
rows free space for PostgreSQL to reuse after (auto)vacuum; the table file does
not shrink on its own.

Restart against journal length (`tests/restart_time.py`, PostgreSQL 19 on the
same host, two runs at `2f0feb8`, raw JSON in
`benchmarks/game-server/results/restart/`). Startup is from spawning the process
to its `listening` line; restore is `atlas_restore_microseconds_total`:

| Events | Journal | Startup ms | Restore ms | Replayed | Journal rows | Payload |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 10,000 | whole, from checkpoint | 18.5–18.6 | 3.6–3.9 | 0 | 316 | 688 KB |
| 10,000 | whole, no checkpoint | 26.0–26.3 | 7.5–8.5 | 10,000 | 316 | 688 KB |
| 10,000 | compacted | 16.4–18.7 | 2.9–3.1 | 0 | 12 | 21 KB |
| 100,000 | whole, from checkpoint | 13.5–16.2 | 2.6–3.6 | 0 | 3,128 | 7.0 MB |
| 100,000 | whole, no checkpoint | 53.0–54.0 | 37.0–38.0 | 100,000 | 3,128 | 7.0 MB |
| 100,000 | compacted | 14.7–15.4 | 2.8 | 0 | 12 | 21 KB |
| 1,000,000 | whole, from checkpoint | 20.6–26.7 | 3.7–4.7 | 0 | 31,253–31,255 | 70.8 MB |
| 1,000,000 | whole, no checkpoint | 351–524 | 331–504 | 1,000,000 | 31,253–31,255 | 70.8 MB |
| 1,000,000 | compacted | 15.0–21.1 | 3.3–5.2 | 0 | 12 | 21 KB |

Since checkpoints, restart no longer depends on journal length, so compaction
does not make it faster; it bounds what the journal keeps (one checkpoint
interval of rows, whatever the room's age) and gives up the genesis replay,
which costs about half a second per million events here. Payload is the
uncompressed batch text; PostgreSQL compresses large values, so the table on
disk was 22–33 MB at a million events and, without vacuum, did not shrink
right after pruning.

**Upgrading from `001_rooms.sql`.** Migration 002 turns each room's stored audit
into an audit-only checkpoint and drops the per-commit audit column. On the next
start the server replays such a room from genesis, requires the audit to match
exactly (a mismatch stops startup, as before), and then writes a full checkpoint.

Slow-reader counters are process-local. A failed commit stops the affected actor
before broadcast; restart the process after restoring database availability.
An interrupted connection may lose the confirmation of a committed command:
reconnect and inspect the snapshot before retrying. Between checkpoints, the
events after the latest checkpoint are verified only by replay, not by a stored
audit until compaction replays them against the next one. There is no automatic
failover or offline tick catch-up. 

**Connection pool.** `FORMICARIUM_DATABASE_POOL` (1–64, default 16) sets how
many PostgreSQL connections the server opens. Each room is pinned to one of
them in rotation, so its commits stay ordered while different rooms commit in
parallel. With one connection, commits from every room queued on a single
backend and the process topped out at about 5,000–7,000 commands/s whatever the
number of rooms; throughput grows almost linearly with the pool. With the
default 16, 63 rooms were healthy at 25,200 offered commands/s and reached
30,000–46,000 at 63,000, of which 32 connections absorbed 98–100 %
(`benchmarks/game-server`, follow-up to #19). Each connection is a database
backend, so keep the pool within `max_connections`. Ownership covers every
connection: the first one holds the owner lock and startup waits until no extra
connection of an earlier owner is alive (they hold a shared lock); if the first
connection is lost, the extra ones are closed at once, so the server stops
writing. `atlas_database_connections` reports the pool size. Kyber remains a lab dependency; room commits use PostgreSQL directly.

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
  mise x -- cargo test -p server --lib --locked -- --ignored --nocapture
env FORMICARIUM_TEST_DATABASE_URL=postgres://postgres:local-demo@127.0.0.1:55481/atlas_tests \
  uv run crates/server/tests/journeys.py
env FORMICARIUM_DATABASE_URL=postgres://postgres:local-demo@127.0.0.1:55481/atlas_flat \
  uv run crates/server/tests/commit_flat.py target/release/server
# Restart time against journal length, before and after compaction.
env FORMICARIUM_DATABASE_URL=postgres://postgres:local-demo@127.0.0.1:55481/atlas_restart \
  uv run crates/server/tests/restart_time.py target/release/server \
  --events 10000,100000,1000000 --output restart.json
```

`tests/ws.rs` runs real WebSocket clients against an ephemeral server and covers:

- two players plus a spectator: public map updates, private stockpile isolation and
  spectator command refusal;
- conflict rejection, invalid commands and simultaneous conflicting claims with one
  winner;
- reconnect after a missed claim matching a fresh observer;
- an actor-level slow-reader test proving a bounded two-message queue evicts one
  client while a fast client receives every update, then reconnect converges.

The opt-in PostgreSQL tests in `src/store.rs` cover compare-and-swap commits,
restoring after a crash between checkpoints, a corrupted snapshot, a snapshot that
no longer matches its audit, missing checkpoints, pruning to two checkpoints, the
negative-balance constraint, a journal gap, a configuration mismatch, migrating a
`001_rooms.sql` database (including a tampered audit that must stop startup and a
migration interrupted mid-transaction, which leaves the 001 schema), journal
compaction (a refused verification, retention, a pruning transaction whose
backend dies before committing, restoring from either remaining checkpoint and
refusing genesis once the journal is pruned), the connection pool (rooms
rotate over connections; a live owner, a stale extra connection of an earlier
owner and losing the first connection all keep a second server out, and the
last closes the extra connections), compaction on a second connection
racing 60 commits, and the flat commit latency with up to 1,000 open proposals. They share one database
lock and run one at a time. `journeys.py` with PostgreSQL also checks that SIGTERM
exits with code 0 after checkpointing the room at its current version, and that a
server checkpointing every 4 versions prunes every journal event up to the older
checkpoint and still restores the identical room after SIGKILL.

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
