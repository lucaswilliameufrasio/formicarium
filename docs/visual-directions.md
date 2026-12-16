# World interface studies · 2026-12-16

Owner selected **F1 · Atlas** for the main view. [Grayscale comparison board](https://stitch.withgoogle.com/projects/18077315006072222007). This decision covers layout only, not palette or type.

Same test in both views: tick 420, North region, 80 food. Select the region, identify a legal neighbor, choose **Expand**.

| Direction | Evidence | What to carry over | Trade-off |
| --- | --- | --- | --- |
| **F1 · Atlas** | [Wesnoth terrain, 1672 × 937](https://www.wesnoth.org/start/1.18/images/start-4.jpg) shows contiguous terrain with relief transitions | Top-down territories, explicit boundaries and a fixed inspector. Aim for at least 75% map width at desktop size | Easiest to inspect ownership, legal moves and state changes; residents need a focused view |
| **F2 · Living city** | [OpenTTD, 637 × 414](https://www.openttd.org/screenshots/1.9-alexthedacian_1.png) connects buildings through paths; [Factorio, 1920 × 1080](https://cdn.factorio.com/assets/img/screenshots/screenshot-1.jpg) shows dense production routes | Isometric settlement, focus one route, contextual bottom dock | Better at explaining why a resource changed; buildings can obscure borders and increase rendering cost |

Start with F1 to test territory visibility independently from agent rendering. For F2, test occlusion with dense traffic before committing to detailed buildings. Do not transfer source artwork, maps, palettes or brand styling.

In both directions, keep selection stable when a tick arrives. Mark a pending expansion until confirmed, explain a rejected claim, and distinguish stale data from an empty region. At 390 px use a bottom sheet and verify that the chosen neighbor remains visible. Compare against the same seed and tick at 1440 and 390 px. No rendered gameplay or mobile validation is implied by these studies.
