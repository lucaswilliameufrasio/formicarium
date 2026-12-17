# World interface studies · 2026-12-16

Owner selected **F1 · Atlas** for the main view. [Grayscale comparison board](https://stitch.withgoogle.com/projects/18077315006072222007). This decision covers layout only, not palette or type.

Same test in both views: tick 420, North region, 80 food. Select the region, identify a legal neighbor, choose **Expand**.

| Direction | Evidence | What to carry over | Trade-off |
| --- | --- | --- | --- |
| **F1 · Atlas** | [Wesnoth terrain, 1672 × 937](https://www.wesnoth.org/start/1.18/images/start-4.jpg) shows contiguous terrain with relief transitions | Top-down territories, explicit boundaries and a fixed inspector. Aim for at least 75% map width at desktop size | Easiest to inspect ownership, legal moves and state changes; residents need a focused view |
| **F2 · Living city** | [OpenTTD, 637 × 414](https://www.openttd.org/screenshots/1.9-alexthedacian_1.png) connects buildings through paths; [Factorio, 1920 × 1080](https://cdn.factorio.com/assets/img/screenshots/screenshot-1.jpg) shows dense production routes | Isometric settlement, focus one route, contextual bottom dock | Better at explaining why a resource changed; buildings can obscure borders and increase rendering cost |

Start with F1 to test territory visibility independently from agent rendering. For F2, test occlusion with dense traffic before committing to detailed buildings. Do not transfer source artwork, maps, palettes or brand styling.

In both directions, keep selection stable when a tick arrives. Mark a pending expansion until confirmed, explain a rejected claim, and distinguish stale data from an empty region. At 390 px use a bottom sheet and verify that the chosen neighbor remains visible. Compare against the same seed and tick at 1440 and 390 px. No rendered gameplay or mobile validation is implied by these studies.

## Selected finish · Option A — Cartografia de comando (2026-12-17)

The owner selected **Option A · Cartografia de comando** from the two interactive
previews. Option B (the Alegreya night war-room) was not chosen. The playable client
lives in [`crates/client`](../crates/client/README.md); the desktop capture is
[`docs/media/atlas-desktop.png`](media/atlas-desktop.png).

### References and what was carried over

| Reference | Observed | Carried into Option A |
| --- | --- | --- |
| [Stamen / CARTO Dark Matter materials](https://stamen.com/stamens-dark-map-materials/) | Desaturated slate/navy basemap with a compressed lightness range so data overlays stay dominant | Dark map field, low-saturation terrain patterns and ownership fills that read as overlays rather than bright paint |
| [Slate Strategy UI Kit](https://vizucraft.itch.io/slate-strategy-ui-kit) | Dark command panels, compact stat grids, condensed headings and monospaced figures | Panel hierarchy, inspector stat grid, ledger rows and condensed/mono typography |

No map tiles, artwork, components, palettes or brand marks were copied from either
reference. Both fonts are self-hosted as `woff2` with their SIL OFL 1.1 license files
under [`crates/client/web/fonts`](../crates/client/web/fonts):

- **Barlow Semi Condensed** (400/500/600/700) for interface copy, headings and map labels.
- **JetBrains Mono** (400/500/600) for stockpiles, coordinates, versions and codes.

### Tokens

```css
--bg: #0a1018;        --panel: #0f1823;     --panel2: #142130;
--line: #24364a;      --lineStrong: #36516b;
--text: #e8f1fa;      --sub: #8ea6bf;
--accent: #57a6ff;    --accent2: #ffb454;
--danger: #ff6b7a;    --ok: #63d2b0;
--mapBg: #0b141d;     --forest: #15332e;    --field: #26322b;
--hill: #3a3028;      --water: #102d43;     --neutral: #25384b;
--north: #57a6ff;     --south: #ff7b8b;     --east: #e4ad62;
--fourth: #b48cff;    --selected: #ffffff;
```

### Interaction rules and scope

- F1 composition stays intact: top-down map on the left, fixed inspector on the right,
  and the realm ledger below it. At `<= 1000 px` the layout becomes one column; at
  `<= 660 px` the map is followed by the inspector (stacked, not an overlay bottom
  sheet) and SVG labels scale up to 30 user units so names remain legible at 390 px.
- Selecting a region is stable when updates arrive. Legal neutral neighbours carry an
  amber dashed border; a pending expansion is marked until the server confirms or
  rejects it.
- A rejected command shows a dedicated error panel with the server code, a plain
  explanation, the raw server message and the request id. The authoritative state is
  left untouched.
- On a dropped socket the last known map is dimmed as stale, a reconnecting banner
  appears and the client retries; the next snapshot replaces local state while keeping
  the selected region when it still exists.
- Regions are focusable `role="button"` elements with labels and `aria-pressed`;
  Enter/Space selects, focus is restored after DOM re-renders, status and error regions
  are live, and `prefers-reduced-motion` disables transitions.

### Implementation boundary

The client is a **Bevy 0.20.1 `App`/ECS** compiled to `wasm32-unknown-unknown` with
`default-features = false`. Bevy resources and scheduled systems drive the WebSocket
session, command validation and state projection, with a custom
`requestAnimationFrame` runner. The visual layer is accessible **DOM/SVG rendered
through `web-sys`**; Bevy's renderer/wgpu backend and Bevy UI are not linked. This is
not a Bevy-rendered 3D/2D scene, and that trade-off is intentional for a small,
accessible, fast-building browser client.
