# client

Playable browser client for Formicarium issue #6, implementing the F1 Atlas
composition with the owner-selected **Option A · Cartografia de comando** finish.
It connects to the authoritative [`server`](../server/README.md) over WebSocket,
renders the live map and fixed inspector, submits expansion commands, explains
rejected commands and recovers after a dropped socket.

![Formicarium Atlas desktop client](../../docs/media/atlas-desktop.png)

Retake the screenshots after changing the interface (client and release server
built, from the repository root): `uv run crates/client/tests/screenshots.py`.

## Build and run

Prerequisites: Rust 1.100.1 via `mise`, the `wasm32-unknown-unknown` target, and the
matching `wasm-bindgen` CLI (`0.2.130`):

```sh
mise x -- rustup target add wasm32-unknown-unknown
cargo install wasm-bindgen-cli --version 0.2.130 --locked   # if not already installed
```

Build the release WASM bundle and browser bindings into the gitignored `web/pkg/`:

```sh
./crates/client/web/build.sh
# equivalent to:
# mise x -- cargo build --release -p client --target wasm32-unknown-unknown --locked
# wasm-bindgen --target web --out-dir crates/client/web/pkg \
#   target/wasm32-unknown-unknown/release/client.wasm
```

Run the server and the static file server in two terminals:

```sh
mise x -- cargo run --locked -p server -- --addr 127.0.0.1:8080
python3 crates/client/web/serve.py --host 127.0.0.1 --port 8081
```

By default the server requires invitations. Open the lobby at
<http://127.0.0.1:8081/?lobby>, create a room, generate one single-use invitation per
player (1 or 2) or spectator, and paste each invitation into **Entrar com convite** in
a separate browser profile or tab. The host secret and the session token are kept in
`sessionStorage` per room (`atlas.host.<room>`, `atlas.token.<room>`), never in the URL;
the Atlas then connects to `/ws?room=<room>` with the WebSocket subprotocols
`["atlas", token]`. **Revogar todos os acessos** invalidates every invitation and
session of the room.

For quick local play, start the server with `--demo` (loopback only) and open the
explicit demo links in separate tabs:

- <http://127.0.0.1:8081/?role=player&id=1> — player 1 (Norte, stockpile 5000)
- <http://127.0.0.1:8081/?role=player&id=2> — player 2 (Sul, stockpile 4500)
- <http://127.0.0.1:8081/?role=spectator> — read-only observer

Add `&room=<name>` to pick a room (default `default`). The server defaults to
`<page-host>:8080` (`ws://`, or `wss://` on HTTPS); pass `&server=host:port` to point
the page elsewhere. For bots on the authoritative side, add
`--bots --bot-interval-ms 250`.

## What it does

- Loads the initial authoritative `snapshot`, draws all regions with deterministic
  terrain patterns and ownership fills, and selects a sensible starting region.
- Keeps a fixed inspector with terrain, expansion cost, owner, treasury,
  neighbours and the player's current legal neutral targets. Legal targets are also
  outlined in amber dashed borders on the map.
- Submits `claim` commands only for legal targets while live. A pending claim is
  marked until the server confirms it or rejects it; rapid double-clicks before the
  next render are ignored.
- Shows server rejections in an accessible error panel: code, plain-language
  explanation, raw server message, request id and the fact that authoritative state
  was not changed. Clicking another region dismisses the panel.
- Treats the map as stale on socket loss, shows a reconnecting banner and retries
  about once per second. A new snapshot replaces local state, clears stale errors and
  pending claims, preserves the selected region when it still exists, and announces
  `Reconectado · estado sincronizado na versão N.`
- Shows the player's private settlement (`population`, `food`, `wood`, `level`) from
  the server's private state and offers **Melhorar reino · 10 madeira**; the button is
  disabled until the realm has 10 wood and stays pending until the server answers.
- Offers transfers between players: propose an amount of treasury to the other realm,
  then the recipient can accept or reject and the proposer can withdraw. Pending
  actions are marked until confirmed, and rejections use the same error panel.
- Keeps spectators read-only: no private stockpile or settlement, no legal targets,
  no expansion, upgrade or transfer controls.
- Supports keyboard selection (focus a region, press Enter or Space), restores focus
  after DOM re-renders, exposes status/error live regions and honours
  `prefers-reduced-motion`.
- Self-hosts Barlow Semi Condensed and JetBrains Mono with their OFL license files.
  Desktop and 390 px layouts are verified without horizontal overflow.

See [`docs/visual-directions.md`](../../docs/visual-directions.md) for the selected
palette, typography, references and interaction rules.

## Architecture and Bevy boundary

The client is a **Bevy 0.20.1 `App`/ECS** compiled to `wasm32-unknown-unknown` with
`default-features = false`:

- `state::ClientState` is a Bevy `Resource` holding the role, regions, stockpile,
  version, selection, connection status, pending claim and last error.
- `dom::BrowserBridge` is a `NonSend` resource that owns the WebSocket and DOM
  handles; browser callbacks enqueue socket events and UI actions into queues.
- Scheduled systems in `Update` — `pump_socket`, `manage_connection`,
  `handle_actions`, `render_ui` — apply protocol messages, retry connections, process
  clicks/keys and re-render only when state is dirty.
- A custom `requestAnimationFrame` runner drives `App::update()` continuously; Bevy's
  default runner executes only once and is unsuitable for a live page.

**Renderer limitation:** this iteration does **not** link Bevy's renderer, wgpu or
Bevy UI. The map, inspector and ledger are accessible DOM/SVG projected through
`web-sys`. Bevy owns the application loop, ECS resource and systems; the browser owns
presentation. That is an explicit trade-off for a small, fast-building, accessible
client, not a claim that the scene is rendered by Bevy.

Source layout:

- `src/protocol.rs` — wire types shared with the server's JSON protocol.
- `src/state.rs` — protocol-independent client state, legal-frontier logic, message
  application and unit tests.
- `src/content.rs` — deterministic region names, terrain metadata, owner labels and
  error explanations.
- `src/dom.rs` — WebSocket bridge, DOM event delegation, SVG/DOM rendering and focus
  preservation.
- `src/lib.rs` — Bevy app setup, systems and browser runner.
- `web/` — static HTML/CSS, self-hosted fonts, build and serve scripts; `web/pkg/` is
  generated and gitignored.

## Tests and checks

```sh
mise x -- cargo test -p client --locked
mise x -- cargo clippy -p client --all-targets --locked -- -D warnings
mise x -- cargo fmt -p client -- --check
```

The native unit tests cover first-snapshot legality, accepted claims updating
ownership/stockpile/frontier, other players' claims shrinking the frontier, conflict
rejection clearing the pending claim and explaining the failure, reconnect snapshots
replacing local state while preserving selection, spectator privacy and wire-format
serialization. Server-side multiplayer, conflict, reconnect and slow-reader behavior
is covered by [`crates/server`](../server/README.md) tests.

The automated browser suite builds nothing itself; build the bundle first, then run it
with Brave or Chromium (Playwright 1.66.1 pinned inline, installed by `uv`):

```sh
mise x -- cargo build --release -p server --locked
./crates/client/web/build.sh
uv run crates/client/tests/browser.py
```

It starts its own server and static server on free loopback ports and checks two
journeys. **Demo:** keyboard selection, 390 px viewport, synchronized ownership,
simultaneous conflict and recovery after a dropped socket. **Invitations:** room
creation in the lobby, three single-use invitations (two players, one spectator), no
secret in the URL, a wood upgrade, transfer accept, reject and withdraw with the
expected balances on both players, spectator privacy, a page reload restoring the
session, and host revocation forcing every page stale. No page may overflow
horizontally.

## Local browser verification (2026-12-17)

Environment: Rust 1.100.1, Bevy 0.20.1, `wasm-bindgen 0.2.130`, server on
`127.0.0.1:8080`, static client on `127.0.0.1:8082`, browser driven through
Playwright. To drop a socket without restarting the authoritative server, the pages
were pointed at a throwaway TCP proxy (`&server=127.0.0.1:8083`) that forwarded to the
server; stopping the proxy dropped all three WebSockets while the server stayed
healthy, and starting it again allowed the clients to reconnect.

Observed output:

- **Initial load (three sessions):** player 1 `Norte · jogador 1`, player 2
  `Sul · jogador 2`, spectator `Expectador`; all `Ao vivo`, version `0`, 16 regions,
  players had 16 legal regions, spectator had 0 legal regions and treasury `—`.
  Player stockpiles were `5000` and `4500`; each player saw only their own.
- **Inspect and expand:** player 1 selected `Campo Verde` (`#4`), saw terrain
  `Campos`, population `12`, cost `690`, neighbours and `Tesouro 5000`, then submitted
  `Expandir para Campo Verde`. After confirmation: version `1`, event
  `Expansão confirmada: Campo Verde agora é teu.`, stockpile `4310`, owned `1 / 16`,
  legal neighbours `[0, 2, 8, 9, 14, 15]`.
- **Rejected command:** both players selected neutral `Campo Verde` and clicked
  expand at the same wall-clock instant. Player 1 won; player 2 received version `1`
  with no ownership change, stockpile `4500`, event `Comando recusado pelo servidor.`
  and an error panel containing `conflict`, `Essa província já foi ocupada por outro
  reino antes do teu comando.`, `region 4 is already owned by player 1` and
  `Pedido claim-1.`
- **Synchronized ownership:** the spectator received `Norte expandiu para Campo
  Verde.`; inspecting region 4 as spectator showed `Campo Verde, Campos, Norte` and
  `Estado Fronteira de Norte`. Player 2's inspector showed `Norte` and its legal set
  excluded region 4.
- **Dropped socket and recovery:** stopping the proxy made all three pages show
  `Reconectando…`, the stale-map class and the banner `Conexão interrompida — mostrando
  o último estado conhecido. Tentando reconectar…`, while retaining the last known
  version `1` map. Restarting the proxy reconnected all three to `Ao vivo` with
  `Reconectado · estado sincronizado na versão 1.`; player 1 still owned region 4 with
  stockpile `4310`, player 2 still excluded region 4 from legal targets, spectator still
  saw `Norte` as owner, and the stale error panel was cleared.
- **Keyboard and responsive checks:** focusing a region and pressing Enter selected it
  and kept focus on that region after the re-render. At `390 × 844` there was no
  horizontal overflow, both fonts reported loaded and region labels rendered at 30 SVG
  user units.

## Limits

- No Bevy renderer/wgpu scene, camera or Bevy UI; presentation is DOM/SVG as described
  above. The WASM bundle is about 1.8 MB before optional `wasm-opt` tuning.
- Invitations are copied by hand between people; there are no accounts, and the static
  pages provide no TLS. Put a TLS terminator in front of both servers before exposing
  them beyond loopback.
- The map projection is tuned for the default 16-region world; other region counts fall
  back to a generic grid and may have cramped labels. At `<= 660 px` the inspector
  stacks below the map rather than overlaying it as a bottom sheet.
- The 2026-12-17 section above records the original manual run; the cycle 04 flows are
  covered by the automated suite instead of a second manual transcript.
