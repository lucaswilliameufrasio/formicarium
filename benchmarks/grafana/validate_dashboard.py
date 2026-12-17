#!/usr/bin/env python3
"""Validate the versioned load-lab Grafana dashboard JSON."""

from __future__ import annotations

import json
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parents[2]
DASHBOARD = ROOT / "benchmarks" / "grafana" / "load-lab-dashboard.json"
METRICS_SOURCE = ROOT / "crates" / "load-lab" / "src" / "metrics.rs"
METRIC_RE = re.compile(r"\b(load_lab_[a-z0-9_]+)\b")


def main() -> int:
    dashboard = json.loads(DASHBOARD.read_text(encoding="utf-8"))
    if not isinstance(dashboard.get("panels"), list) or not dashboard["panels"]:
        raise ValueError("dashboard must contain a non-empty panels array")
    if dashboard.get("schemaVersion") != 39:
        raise ValueError("dashboard schemaVersion must be 39")

    known_metrics = set(
        re.findall(r'"(load_lab_[a-z0-9_]+)"', METRICS_SOURCE.read_text(encoding="utf-8"))
    )
    if not known_metrics:
        raise ValueError("could not discover load_lab metrics in metrics.rs")

    seen_ids: set[int] = set()
    referenced: set[str] = set()
    for panel in dashboard["panels"]:
        panel_id = panel.get("id")
        if not isinstance(panel_id, int) or panel_id in seen_ids:
            raise ValueError(f"panel id missing or duplicated: {panel_id!r}")
        seen_ids.add(panel_id)
        targets = panel.get("targets") or []
        if not targets:
            raise ValueError(f"panel {panel_id} has no targets")
        for target in targets:
            expression = target.get("expr", "")
            if not expression:
                raise ValueError(f"panel {panel_id} target has empty expr")
            refs = set(METRIC_RE.findall(expression))
            if not refs:
                raise ValueError(f"panel {panel_id} does not query a load_lab metric")
            referenced.update(refs)

    unknown = sorted(referenced - known_metrics)
    if unknown:
        raise ValueError(f"dashboard references unknown metrics: {unknown}")

    print(
        f"valid dashboard: {len(dashboard['panels'])} panels, "
        f"{len(referenced)} load_lab metrics referenced"
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # noqa: BLE001 - CLI validation error
        print(f"invalid dashboard: {exc}", file=sys.stderr)
        sys.exit(1)
