#!/usr/bin/env python3
"""Reproducible saturation campaign runner for formicarium's sync-lab.

Python 3 standard library only. It runs a bounded matrix of sync-lab
scenarios/load steps, keeps raw JSON per run, writes an aggregate summary
(JSON + CSV), and renders dependency-free SVG charts.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import platform
import shutil
import socket
import subprocess
import sys
import time
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path
from xml.sax.saxutils import escape

STRATEGIES = [
    "polling",
    "listen_notify",
    "kyber_individual",
    "kyber_shared",
    "in_memory_reference",
]

STRATEGY_COLORS = {
    "polling": "#1f77b4",
    "listen_notify": "#2ca02c",
    "kyber_individual": "#9467bd",
    "kyber_shared": "#ff7f0e",
    "in_memory_reference": "#7f7f7f",
}

SCENARIOS = ("sparse", "hotspot", "complex", "slow_reader", "recovery")
DEFAULT_URL = "postgres://postgres:local-demo@127.0.0.1:55481/lab"


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def run_capture(cmd, cwd, timeout=30, env=None):
    started = time.monotonic()
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(cwd),
            capture_output=True,
            text=True,
            timeout=timeout,
            env=env,
        )
        return {
            "command": cmd,
            "returncode": proc.returncode,
            "stdout": proc.stdout,
            "stderr": proc.stderr,
            "duration_ms": round((time.monotonic() - started) * 1000.0, 3),
        }
    except subprocess.TimeoutExpired as exc:
        return {
            "command": cmd,
            "returncode": None,
            "stdout": exc.stdout if isinstance(exc.stdout, str) else "",
            "stderr": exc.stderr if isinstance(exc.stderr, str) else "",
            "timed_out": True,
            "duration_ms": round((time.monotonic() - started) * 1000.0, 3),
        }
    except OSError as exc:
        return {
            "command": cmd,
            "returncode": None,
            "stdout": "",
            "stderr": str(exc),
            "error": str(exc),
            "duration_ms": round((time.monotonic() - started) * 1000.0, 3),
        }


def read_cpu_info():
    info = {
        "model_name": None,
        "logical_cpus": 0,
        "physical_cores": None,
    }
    proc = Path("/proc/cpuinfo")
    if not proc.exists():
        return info
    text = proc.read_text(encoding="utf-8", errors="replace")
    physical = set()
    for block in text.strip().split("\n\n"):
        fields = {}
        for line in block.splitlines():
            if ":" in line:
                key, value = line.split(":", 1)
                fields[key.strip()] = value.strip()
        if "processor" in fields:
            info["logical_cpus"] += 1
        if info["model_name"] is None and fields.get("model name"):
            info["model_name"] = fields["model name"]
        phys_id = fields.get("physical id")
        core_id = fields.get("core id")
        if phys_id is not None and core_id is not None:
            physical.add((phys_id, core_id))
    if physical:
        info["physical_cores"] = len(physical)
    if info["logical_cpus"] == 0:
        info["logical_cpus"] = os.cpu_count() or 0
    return info


def read_mem_info():
    wanted = ("MemTotal", "MemFree", "MemAvailable", "SwapTotal", "SwapFree")
    info = {}
    path = Path("/proc/meminfo")
    if not path.exists():
        return info
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        if ":" not in line:
            continue
        key, value = line.split(":", 1)
        key = key.strip()
        if key not in wanted:
            continue
        parts = value.strip().split()
        if not parts:
            continue
        try:
            kb = int(parts[0])
        except ValueError:
            continue
        info[key + "_kb"] = kb
        info[key + "_mib"] = round(kb / 1024.0, 1)
    return info


def read_os_release():
    path = Path("/etc/os-release")
    result = {}
    if not path.exists():
        return result
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        if "=" not in line or line.startswith("#"):
            continue
        key, value = line.split("=", 1)
        value = value.strip().strip('"')
        if key in ("PRETTY_NAME", "ID", "VERSION_ID"):
            result[key.lower()] = value
    return result


def query_database_versions(repo_root, url):
    query = "SELECT version(); SELECT kyber.version();"
    docker_cmd = [
        "docker",
        "compose",
        "exec",
        "-T",
        "db",
        "psql",
        "-U",
        "postgres",
        "-d",
        "lab",
        "-Atc",
        query,
    ]
    probes = []
    res = run_capture(docker_cmd, repo_root, timeout=20)
    probes.append(
        {
            "method": "docker_compose_exec",
            "command": docker_cmd,
            "returncode": res.get("returncode"),
            "stderr": res.get("stderr", "").strip(),
        }
    )
    parsed = urllib.parse.urlparse(url)
    if res.get("returncode") == 0 and res.get("stdout", "").strip():
        selected = res
        selected_method = "docker_compose_exec"
    else:
        env = os.environ.copy()
        if parsed.password:
            env["PGPASSWORD"] = parsed.password
        psql_cmd = [
            "psql",
            "-h",
            parsed.hostname or "127.0.0.1",
            "-p",
            str(parsed.port or 5432),
            "-U",
            parsed.username or "postgres",
            "-d",
            (parsed.path or "/postgres").lstrip("/") or "postgres",
            "-Atc",
            query,
        ]
        local = run_capture(psql_cmd, repo_root, timeout=20, env=env)
        probes.append(
            {
                "method": "local_psql",
                "command": psql_cmd,
                "returncode": local.get("returncode"),
                "stderr": local.get("stderr", "").strip(),
            }
        )
        selected = local
        selected_method = "local_psql"

    out = {
        "postgres_version": None,
        "kyber_version": None,
        "method": selected_method,
        "probes": probes,
    }
    if selected.get("returncode") == 0:
        lines = [line.strip() for line in selected.get("stdout", "").splitlines() if line.strip()]
        if lines:
            out["postgres_version"] = lines[0]
        if len(lines) >= 2:
            out["kyber_version"] = lines[1]
        out["raw_stdout"] = lines
    else:
        out["error"] = selected.get("stderr", "").strip()
    return out


def collect_metadata(repo_root, args):
    git_sha = run_capture(["git", "rev-parse", "HEAD"], repo_root, timeout=10)
    git_status = run_capture(["git", "status", "--porcelain"], repo_root, timeout=10)
    rustc = run_capture(["mise", "x", "--", "rustc", "--version"], repo_root, timeout=20)
    if rustc.get("returncode") != 0:
        rustc = run_capture(["rustc", "--version"], repo_root, timeout=10)

    return {
        "collected_at_utc": utc_now(),
        "git_sha": git_sha.get("stdout", "").strip() or None,
        "git_working_tree_dirty": bool(git_status.get("stdout", "").strip()),
        "hostname": socket.gethostname(),
        "cpu": read_cpu_info(),
        "memory": read_mem_info(),
        "os": {
            "os_release": read_os_release(),
            "platform": platform.platform(),
            "system": platform.system(),
            "kernel_release": platform.release(),
            "kernel_version": platform.version(),
            "machine": platform.machine(),
        },
        "rustc_version": rustc.get("stdout", "").strip() or None,
        "rustc_command": rustc.get("command"),
        "python_version": platform.python_version(),
        "database": query_database_versions(repo_root, args.url),
    }


def nearest_rank(values, quantile):
    vals = sorted(v for v in values if isinstance(v, (int, float)) and not isinstance(v, bool))
    if not vals:
        return None
    if len(vals) == 1:
        return float(vals[0])
    rank = math.ceil(quantile * len(vals))
    idx = min(max(rank - 1, 0), len(vals) - 1)
    return float(vals[idx])


def rounded(value, digits=4):
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            return None
        return round(value, digits)
    return value


def build_sync_lab_command(bin_display, args, scenario, interval_ms):
    return [
        bin_display,
        "--url",
        args.url,
        "--scenario",
        scenario,
        "--seed",
        str(args.seed),
        "--updates",
        str(args.updates),
        "--interval-ms",
        str(interval_ms),
        "--poll-interval-ms",
        str(args.poll_interval_ms),
        "--slow-delay-ms",
        str(args.slow_delay_ms),
        "--queue-capacity",
        str(args.queue_capacity),
        "--timeout-ms",
        str(args.timeout_ms),
    ]


def execute_one(repo_root, raw_path, raw_rel, cmd, phase, scenario, interval_ms, label, step_timeout_s):
    started_utc = utc_now()
    t0 = time.monotonic()
    timed_out = False
    stdout = ""
    stderr = ""
    returncode = None
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(repo_root),
            capture_output=True,
            text=True,
            timeout=step_timeout_s,
        )
        returncode = proc.returncode
        stdout = proc.stdout
        stderr = proc.stderr
    except subprocess.TimeoutExpired as exc:
        timed_out = True
        stdout = exc.stdout if isinstance(exc.stdout, str) else ""
        stderr = exc.stderr if isinstance(exc.stderr, str) else ""
    except OSError as exc:
        stderr = str(exc)

    duration_ms = round((time.monotonic() - t0) * 1000.0, 3)
    report = None
    parse_error = None
    if stdout.strip():
        try:
            report = json.loads(stdout)
        except json.JSONDecodeError as exc:
            parse_error = str(exc)

    record = {
        "phase": phase,
        "label": label,
        "scenario": scenario,
        "interval_ms": interval_ms,
        "command": cmd,
        "started_at_utc": started_utc,
        "duration_ms": duration_ms,
        "returncode": returncode,
        "timed_out": timed_out,
        "stderr": stderr,
        "stdout_parse_error": parse_error,
        "report": report,
    }
    if report is None and stdout:
        record["stdout_text"] = stdout

    raw_path.parent.mkdir(parents=True, exist_ok=True)
    raw_path.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return record, raw_rel


def evaluate_strategy_run(record, entry, args):
    reasons = []
    if record.get("timed_out"):
        reasons.append("execution_timeout")
    if record.get("returncode") not in (0, None):
        reasons.append(f"nonzero_exit({record.get('returncode')})")
    if record.get("returncode") is None and not record.get("timed_out"):
        reasons.append("execution_error")
    if record.get("report") is None:
        reasons.append("missing_report")
        return reasons
    if not isinstance(entry, dict):
        reasons.append("missing_strategy_entry")
        return reasons

    errors = entry.get("errors")
    if not isinstance(errors, (int, float)) or isinstance(errors, bool):
        reasons.append("missing_errors")
    elif errors > 0:
        reasons.append(f"errors={int(errors)}")

    if entry.get("converged") is not True:
        reasons.append("not_converged")

    correctness = entry.get("correctness")
    if not isinstance(correctness, dict):
        reasons.append("missing_correctness")
    else:
        divergences = correctness.get("divergences")
        failed = (
            entry.get("final_fresh_select_match") is not True
            or correctness.get("final_match") is not True
            or correctness.get("authorized") is not True
            or correctness.get("monotonic") is not True
            or not isinstance(divergences, (int, float))
            or isinstance(divergences, bool)
            or divergences > 0
        )
        if failed:
            detail = []
            if correctness.get("authorized") is not True:
                detail.append("authorized=false")
            if correctness.get("monotonic") is not True:
                detail.append("monotonic=false")
            if correctness.get("final_match") is not True or entry.get("final_fresh_select_match") is not True:
                detail.append("final_match=false")
            if isinstance(divergences, (int, float)) and divergences > 0:
                detail.append(f"divergences={int(divergences)}")
            reasons.append("divergence(" + ",".join(detail or ["failed"]) + ")")

    p95 = entry.get("latency_p95_ms")
    if not isinstance(p95, (int, float)) or isinstance(p95, bool):
        reasons.append("missing_p95")
    elif p95 > args.freshness_budget_ms:
        reasons.append(f"p95_budget_exceeded({p95:.3f}>{args.freshness_budget_ms:g})")

    backlog = entry.get("backlog_max")
    if not isinstance(backlog, (int, float)) or isinstance(backlog, bool):
        reasons.append("missing_backlog")
    elif backlog > args.backlog_limit:
        reasons.append(f"backlog_limit_exceeded({int(backlog)}>{args.backlog_limit})")

    return reasons


def extract_metrics(entry, reasons, raw_rel):
    entry = entry if isinstance(entry, dict) else {}
    correctness = entry.get("correctness") if isinstance(entry.get("correctness"), dict) else {}
    return {
        "raw_file": raw_rel,
        "latency_p50_ms": entry.get("latency_p50_ms"),
        "latency_p95_ms": entry.get("latency_p95_ms"),
        "latency_p99_ms": entry.get("latency_p99_ms"),
        "latency_samples": entry.get("latency_samples"),
        "errors": entry.get("errors"),
        "converged": entry.get("converged"),
        "convergence_ms": entry.get("convergence_ms"),
        "correctness": correctness,
        "final_fresh_select_match": entry.get("final_fresh_select_match"),
        "divergences": correctness.get("divergences"),
        "backlog_max": entry.get("backlog_max"),
        "queue_max": entry.get("queue_max"),
        "queue_capacity": entry.get("queue_capacity"),
        "mailbox_dropped": entry.get("mailbox_dropped"),
        "coalesced": entry.get("coalesced"),
        "reconnects": entry.get("reconnects"),
        "offered": entry.get("offered"),
        "delivered": entry.get("delivered"),
        "observed": entry.get("observed"),
        "healthy": len(reasons) == 0,
        "unhealthy_reasons": reasons,
    }


def aggregate_strategy(runs):
    lat_keys = ("latency_p50_ms", "latency_p95_ms", "latency_p99_ms")
    agg = {}
    for key in lat_keys:
        agg[key] = rounded(nearest_rank([r.get(key) for r in runs], {"latency_p50_ms": 0.50, "latency_p95_ms": 0.95, "latency_p99_ms": 0.99}[key]))
    errors_vals = [r.get("errors") for r in runs if isinstance(r.get("errors"), (int, float)) and not isinstance(r.get("errors"), bool)]
    backlog_vals = [r.get("backlog_max") for r in runs if isinstance(r.get("backlog_max"), (int, float)) and not isinstance(r.get("backlog_max"), bool)]
    queue_vals = [r.get("queue_max") for r in runs if isinstance(r.get("queue_max"), (int, float)) and not isinstance(r.get("queue_max"), bool)]
    cap_vals = [r.get("queue_capacity") for r in runs if isinstance(r.get("queue_capacity"), (int, float)) and not isinstance(r.get("queue_capacity"), bool)]
    drop_vals = [r.get("mailbox_dropped") for r in runs if isinstance(r.get("mailbox_dropped"), (int, float)) and not isinstance(r.get("mailbox_dropped"), bool)]
    coal_vals = [r.get("coalesced") for r in runs if isinstance(r.get("coalesced"), (int, float)) and not isinstance(r.get("coalesced"), bool)]
    rec_vals = [r.get("reconnects") for r in runs if isinstance(r.get("reconnects"), (int, float)) and not isinstance(r.get("reconnects"), bool)]
    conv_vals = [r.get("convergence_ms") for r in runs if isinstance(r.get("convergence_ms"), (int, float)) and not isinstance(r.get("convergence_ms"), bool)]
    divergences_vals = [r.get("divergences") for r in runs if isinstance(r.get("divergences"), (int, float)) and not isinstance(r.get("divergences"), bool)]

    reasons = sorted({reason for r in runs for reason in r.get("unhealthy_reasons", [])})
    agg.update(
        {
            "repetitions": len(runs),
            "errors_total": int(sum(errors_vals)) if errors_vals else None,
            "errors_max": int(max(errors_vals)) if errors_vals else None,
            "converged_all": bool(runs) and all(r.get("converged") is True for r in runs),
            "correct_all": bool(runs)
            and all(
                r.get("final_fresh_select_match") is True
                and isinstance(r.get("correctness"), dict)
                and r["correctness"].get("authorized") is True
                and r["correctness"].get("monotonic") is True
                and r["correctness"].get("final_match") is True
                and isinstance(r["correctness"].get("divergences"), (int, float))
                and r["correctness"].get("divergences") == 0
                for r in runs
            ),
            "divergences_total": int(sum(divergences_vals)) if divergences_vals else None,
            "backlog_max": int(max(backlog_vals)) if backlog_vals else None,
            "queue_max": int(max(queue_vals)) if queue_vals else None,
            "queue_capacity": int(max(cap_vals)) if cap_vals else None,
            "mailbox_dropped_total": int(sum(drop_vals)) if drop_vals else None,
            "mailbox_dropped_max": int(max(drop_vals)) if drop_vals else None,
            "coalesced_total": int(sum(coal_vals)) if coal_vals else None,
            "coalesced_max": int(max(coal_vals)) if coal_vals else None,
            "reconnects_total": int(sum(rec_vals)) if rec_vals else None,
            "convergence_ms_max": rounded(max(conv_vals)) if conv_vals else None,
            "convergence_ms_p50": rounded(nearest_rank(conv_vals, 0.50)) if conv_vals else None,
            "healthy": bool(runs) and len(reasons) == 0,
            "unhealthy_reasons": reasons,
            "runs": runs,
        }
    )
    return agg


def write_summary_csv(path, summary):
    fieldnames = [
        "scenario",
        "interval_ms",
        "nominal_offered_hz",
        "strategy",
        "repetitions",
        "latency_p50_ms",
        "latency_p95_ms",
        "latency_p99_ms",
        "errors_total",
        "errors_max",
        "converged_all",
        "correct_all",
        "divergences_total",
        "backlog_max",
        "queue_max",
        "queue_capacity",
        "mailbox_dropped_total",
        "mailbox_dropped_max",
        "coalesced_total",
        "reconnects_total",
        "convergence_ms_max",
        "convergence_ms_p50",
        "healthy",
        "unhealthy_reasons",
    ]
    rows = []
    for scenario, scenario_data in summary["scenarios"].items():
        for step in scenario_data["steps"]:
            for strategy in STRATEGIES:
                s = step["strategies"].get(strategy, {})
                row = {
                    "scenario": scenario,
                    "interval_ms": step["interval_ms"],
                    "nominal_offered_hz": step["nominal_offered_hz"],
                    "strategy": strategy,
                }
                for key in fieldnames[4:]:
                    value = s.get(key)
                    if key == "unhealthy_reasons":
                        value = "; ".join(value or [])
                    elif isinstance(value, bool):
                        value = "true" if value else "false"
                    elif isinstance(value, float):
                        value = f"{value:.4f}"
                    elif value is None:
                        value = ""
                    row[key] = value
                rows.append(row)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def nice_max(value):
    if value is None or value <= 0:
        return 1.0
    padded = value * 1.12
    exponent = math.floor(math.log10(padded))
    fraction = padded / (10**exponent)
    if fraction <= 1:
        nice = 1
    elif fraction <= 2:
        nice = 2
    elif fraction <= 5:
        nice = 5
    else:
        nice = 10
    return nice * (10**exponent)


def format_num(value):
    if value is None:
        return ""
    if abs(value) >= 100:
        return f"{value:.0f}"
    if abs(value) >= 10:
        return f"{value:.1f}"
    return f"{value:.2f}"


def svg_line_chart(path, title, x_label, y_label, x_values, series, reference_lines=None, note=None):
    width, height = 880, 460
    left, right, top, bottom = 78, 245, 46, 66
    plot_w = width - left - right
    plot_h = height - top - bottom
    reference_lines = reference_lines or []

    all_y = []
    for label in series:
        for value in series[label]:
            if isinstance(value, (int, float)):
                all_y.append(float(value))
    for ref in reference_lines:
        if isinstance(ref.get("y"), (int, float)):
            all_y.append(float(ref["y"]))
    y_max = nice_max(max(all_y) if all_y else 1.0)
    y_min = 0.0

    if x_values:
        x_min = min(x_values)
        x_max = max(x_values)
        if x_max == x_min:
            x_max = x_min + 1.0
    else:
        x_min, x_max = 0.0, 1.0

    def sx(x):
        return left + (x - x_min) / (x_max - x_min) * plot_w

    def sy(y):
        return top + plot_h - (y - y_min) / (y_max - y_min) * plot_h

    parts = []
    parts.append(f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">')
    parts.append('<rect width="100%" height="100%" fill="#ffffff"/>')
    parts.append(f'<text x="{left}" y="25" font-family="sans-serif" font-size="16" font-weight="bold" fill="#111">{escape(title)}</text>')
    if note:
        parts.append(f'<text x="{left}" y="{height - 14}" font-family="sans-serif" font-size="11" fill="#555">{escape(note)}</text>')

    # horizontal grid + y ticks
    y_ticks = 5
    for i in range(y_ticks + 1):
        value = y_min + (y_max - y_min) * i / y_ticks
        y = sy(value)
        parts.append(f'<line x1="{left}" y1="{y:.2f}" x2="{left + plot_w}" y2="{y:.2f}" stroke="#e6e6e6" stroke-width="1"/>')
        parts.append(f'<text x="{left - 8}" y="{y + 4:.2f}" text-anchor="end" font-family="sans-serif" font-size="11" fill="#333">{escape(format_num(value))}</text>')

    # x ticks
    x_ticks = 5
    for i in range(x_ticks + 1):
        value = x_min + (x_max - x_min) * i / x_ticks
        x = sx(value)
        parts.append(f'<line x1="{x:.2f}" y1="{top}" x2="{x:.2f}" y2="{top + plot_h}" stroke="#f0f0f0" stroke-width="1"/>')
        parts.append(f'<text x="{x:.2f}" y="{top + plot_h + 20}" text-anchor="middle" font-family="sans-serif" font-size="11" fill="#333">{escape(format_num(value))}</text>')

    # axes
    parts.append(f'<line x1="{left}" y1="{top}" x2="{left}" y2="{top + plot_h}" stroke="#333" stroke-width="1.2"/>')
    parts.append(f'<line x1="{left}" y1="{top + plot_h}" x2="{left + plot_w}" y2="{top + plot_h}" stroke="#333" stroke-width="1.2"/>')
    parts.append(f'<text x="{left + plot_w / 2:.2f}" y="{height - 36}" text-anchor="middle" font-family="sans-serif" font-size="13" fill="#111">{escape(x_label)}</text>')
    parts.append(f'<text x="18" y="{top + plot_h / 2:.2f}" text-anchor="middle" font-family="sans-serif" font-size="13" fill="#111" transform="rotate(-90 18 {top + plot_h / 2:.2f})">{escape(y_label)}</text>')

    # reference lines
    for ref in reference_lines:
        y = ref.get("y")
        if not isinstance(y, (int, float)):
            continue
        py = sy(float(y))
        if top <= py <= top + plot_h:
            color = ref.get("color", "#cc0000")
            dash = ref.get("dash", "6 4")
            parts.append(f'<line x1="{left}" y1="{py:.2f}" x2="{left + plot_w}" y2="{py:.2f}" stroke="{color}" stroke-width="1.3" stroke-dasharray="{dash}"/>')
            label = ref.get("label", "reference")
            parts.append(f'<text x="{left + 6}" y="{py - 5:.2f}" font-family="sans-serif" font-size="11" fill="{color}">{escape(str(label))}</text>')

    palette = ["#1f77b4", "#2ca02c", "#9467bd", "#ff7f0e", "#7f7f7f", "#d62728", "#17becf"]
    legend_x = left + plot_w + 20
    legend_y = top + 8
    for idx, (label, values) in enumerate(series.items()):
        color = STRATEGY_COLORS.get(label, palette[idx % len(palette)])
        points = []
        for x, y in zip(x_values, values):
            if isinstance(y, (int, float)):
                points.append((sx(float(x)), sy(float(y)), float(x), float(y)))
        if len(points) >= 2:
            poly = " ".join(f"{px:.2f},{py:.2f}" for px, py, _, _ in points)
            parts.append(f'<polyline points="{poly}" fill="none" stroke="{color}" stroke-width="2"/>')
        for px, py, _, yv in points:
            parts.append(f'<circle cx="{px:.2f}" cy="{py:.2f}" r="3" fill="{color}"><title>{escape(label)}: {escape(format_num(yv))}</title></circle>')
        ly = legend_y + idx * 20
        parts.append(f'<line x1="{legend_x}" y1="{ly}" x2="{legend_x + 20}" y2="{ly}" stroke="{color}" stroke-width="2.5"/>')
        parts.append(f'<text x="{legend_x + 27}" y="{ly + 4}" font-family="sans-serif" font-size="11" fill="#222">{escape(label)}</text>')

    parts.append("</svg>")
    path.write_text("\n".join(parts) + "\n", encoding="utf-8")


def render_charts(charts_dir, summary, args):
    charts_dir.mkdir(parents=True, exist_ok=True)
    generated = []
    for scenario, scenario_data in summary["scenarios"].items():
        steps = sorted(scenario_data["steps"], key=lambda s: s["nominal_offered_hz"])
        x_values = [s["nominal_offered_hz"] for s in steps]
        note_base = (
            f"seed={args.seed}, updates={args.updates}, warmups={args.warmups}, "
            f"reps={args.repetitions}; x is nominal offered load (1000/interval-ms)"
        )
        for quant, title_name in (
            ("latency_p50_ms", "latency p50"),
            ("latency_p95_ms", "latency p95"),
            ("latency_p99_ms", "latency p99"),
        ):
            series = {}
            for strategy in STRATEGIES:
                values = []
                for step in steps:
                    entry = step["strategies"].get(strategy, {})
                    values.append(entry.get(quant))
                series[strategy] = values
            refs = []
            if quant == "latency_p95_ms":
                refs.append(
                    {
                        "y": args.freshness_budget_ms,
                        "color": "#cc0000",
                        "label": f"freshness budget = {args.freshness_budget_ms:g} ms",
                    }
                )
            safe = quant.replace("_ms", "")
            filename = f"{safe}_{scenario}.svg"
            svg_line_chart(
                charts_dir / filename,
                f"{scenario}: {title_name} vs load",
                "Nominal offered load (updates/s)",
                "Latency (ms)",
                x_values,
                series,
                reference_lines=refs,
                note=note_base,
            )
            generated.append(filename)

        conv_series = {}
        for strategy in STRATEGIES:
            conv_series[strategy] = [
                step["strategies"].get(strategy, {}).get("convergence_ms_max") for step in steps
            ]
        filename = f"convergence_{scenario}.svg"
        svg_line_chart(
            charts_dir / filename,
            f"{scenario}: convergence (max across reps) vs load",
            "Nominal offered load (updates/s)",
            "Convergence time (ms)",
            x_values,
            conv_series,
            note=note_base,
        )
        generated.append(filename)

        err_series = {}
        for strategy in STRATEGIES:
            err_series[strategy] = [
                step["strategies"].get(strategy, {}).get("errors_total") for step in steps
            ]
        filename = f"errors_{scenario}.svg"
        svg_line_chart(
            charts_dir / filename,
            f"{scenario}: errors (sum across reps) vs load",
            "Nominal offered load (updates/s)",
            "Errors (count)",
            x_values,
            err_series,
            note=note_base,
        )
        generated.append(filename)
    return generated


def parse_csv_list(raw, name):
    values = [part.strip() for part in raw.split(",") if part.strip()]
    if not values:
        raise SystemExit(f"--{name}: expected at least one value")
    return values


def parse_intervals(raw):
    values = []
    for item in parse_csv_list(raw, "intervals-ms"):
        try:
            value = int(item)
        except ValueError:
            raise SystemExit(f"--intervals-ms: {item!r} is not an integer")
        if value <= 0:
            raise SystemExit("--intervals-ms: values must be positive integers")
        values.append(value)
    unique = sorted(set(values), reverse=True)
    return unique


def parse_scenarios(raw):
    values = []
    for item in parse_csv_list(raw, "scenarios"):
        if item not in SCENARIOS:
            raise SystemExit(f"--scenarios: unknown scenario {item!r}; choose from {', '.join(SCENARIOS)}")
        if item not in values:
            values.append(item)
    return values


def parse_args(argv):
    parser = argparse.ArgumentParser(
        description=(
            "Run a reproducible sync-lab saturation campaign against local PostgreSQL + Kyber. "
            "Saves raw JSON per run, summary.json/csv, and SVG charts."
        )
    )
    parser.add_argument(
        "--scenarios",
        default="sparse",
        help="comma-separated scenarios: sparse,hotspot,complex,slow_reader,recovery (default: sparse)",
    )
    parser.add_argument(
        "--intervals-ms",
        "--interval-ms",
        dest="intervals_ms",
        default="40,20,10",
        help="comma-separated write intervals in ms, descending = increasing load (default: 40,20,10)",
    )
    parser.add_argument("--seed", type=int, default=7, help="deterministic trace seed (default: 7)")
    parser.add_argument("--updates", type=int, default=24, help="trace updates per run (default: 24)")
    parser.add_argument("--warmups", type=int, default=1, help="discarded warmup runs per step (default: 1)")
    parser.add_argument("--repetitions", type=int, default=3, help="measured repetitions per step (default: 3)")
    parser.add_argument("--poll-interval-ms", type=int, default=10, help="sync-lab polling interval (default: 10)")
    parser.add_argument("--slow-delay-ms", type=int, default=55, help="sync-lab slow reader delay (default: 55)")
    parser.add_argument("--queue-capacity", type=int, default=4, help="sync-lab bounded mailbox capacity (default: 4)")
    parser.add_argument("--timeout-ms", type=int, default=8000, help="per-strategy convergence timeout (default: 8000)")
    parser.add_argument("--step-timeout-s", type=float, default=45.0, help="hard subprocess timeout per run (default: 45)")
    parser.add_argument("--url", default=DEFAULT_URL, help="PostgreSQL URL passed to sync-lab")
    parser.add_argument("--bin", default="target/release/sync-lab", help="sync-lab binary path (default: target/release/sync-lab)")
    parser.add_argument("--build", action="store_true", help="build sync-lab with mise x -- cargo build --release -p sync-lab --locked")
    parser.add_argument(
        "--output-dir",
        default=str(Path(__file__).resolve().parent),
        help="directory for raw/, charts/, summary.json and summary.csv (default: script directory)",
    )
    parser.add_argument(
        "--freshness-budget-ms",
        type=float,
        default=250.0,
        help="healthy step requires aggregated p95 <= this budget in ms (default: 250)",
    )
    parser.add_argument(
        "--backlog-limit",
        type=int,
        default=4,
        help="healthy step requires backlog_max <= this limit (default: 4)",
    )
    args = parser.parse_args(argv)
    if args.seed < 0 or args.updates < 1:
        raise SystemExit("--seed must be >= 0 and --updates >= 1")
    if args.warmups < 0 or args.repetitions < 1:
        raise SystemExit("--warmups must be >= 0 and --repetitions >= 1")
    if args.freshness_budget_ms <= 0 or args.backlog_limit < 0:
        raise SystemExit("--freshness-budget-ms must be > 0 and --backlog-limit >= 0")
    if args.step_timeout_s <= 0:
        raise SystemExit("--step-timeout-s must be > 0")
    args.interval_list = parse_intervals(args.intervals_ms)
    args.scenario_list = parse_scenarios(args.scenarios)
    return parser, args


def main(argv):
    _, args = parse_args(argv)
    repo_root = Path(__file__).resolve().parents[2]
    out_dir = Path(args.output_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)

    raw_dir = out_dir / "raw"
    charts_dir = out_dir / "charts"
    for stale in (raw_dir, charts_dir):
        if stale.exists():
            shutil.rmtree(stale)
    raw_dir.mkdir(parents=True, exist_ok=True)
    charts_dir.mkdir(parents=True, exist_ok=True)

    bin_path = Path(args.bin)
    if not bin_path.is_absolute():
        bin_path = repo_root / bin_path
    try:
        bin_display = str(bin_path.relative_to(repo_root))
    except ValueError:
        bin_display = str(bin_path)

    build_record = None
    if args.build or not bin_path.exists():
        build_cmd = ["mise", "x", "--", "cargo", "build", "--release", "-p", "sync-lab", "--locked"]
        print("building sync-lab: " + " ".join(build_cmd), file=sys.stderr)
        build = run_capture(build_cmd, repo_root, timeout=600)
        build_record = {
            "command": build_cmd,
            "returncode": build.get("returncode"),
            "duration_ms": build.get("duration_ms"),
            "stderr_tail": build.get("stderr", "")[-4000:],
        }
        if build.get("returncode") != 0:
            print(build.get("stderr", ""), file=sys.stderr)
            raise SystemExit("failed to build sync-lab")

    metadata = collect_metadata(repo_root, args)
    if build_record is not None:
        metadata["build"] = build_record
    else:
        metadata["build"] = {
            "command": None,
            "note": "skipped because the binary existed; pass --build to force a release build",
        }

    config = {
        "scenarios": args.scenario_list,
        "interval_steps_ms": args.interval_list,
        "seed": args.seed,
        "updates": args.updates,
        "warmups": args.warmups,
        "repetitions": args.repetitions,
        "poll_interval_ms": args.poll_interval_ms,
        "slow_delay_ms": args.slow_delay_ms,
        "queue_capacity": args.queue_capacity,
        "timeout_ms": args.timeout_ms,
        "step_timeout_s": args.step_timeout_s,
        "url": args.url,
        "binary": bin_display,
        "freshness_budget_ms": args.freshness_budget_ms,
        "backlog_limit": args.backlog_limit,
        "command_template": build_sync_lab_command(bin_display, args, "<scenario>", "<interval-ms>"),
    }
    criteria = {
        "unhealthy_if_any": [
            "execution failure: timeout, parse error, missing report, or non-zero exit",
            "errors > 0 for any measured repetition",
            "converged is false for any measured repetition",
            "divergence: final_fresh_select_match/final_match/authorized/monotonic false or divergences > 0",
            f"aggregated p95 latency > freshness budget ({args.freshness_budget_ms:g} ms)",
            f"max backlog_max > backlog limit ({args.backlog_limit})",
        ],
        "aggregation": "per-run latency quantiles are aggregated with nearest-rank over repetitions (conservative for p95/p99); errors and drops are summed and maxima reported; any unhealthy repetition marks the step unhealthy",
        "lower_bound_rule": "if no measured step is unhealthy for a strategy, first_unhealthy is null and the campaign declares only a lower bound on capacity at the tested maximum load",
        "expected_backpressure_note": "slow_reader mailbox drops/coalescing are expected bounded-mailbox behavior, not necessarily disease; they are reported separately and only the declared criteria mark a step unhealthy",
    }

    scenarios_output = {}
    for scenario in args.scenario_list:
        steps = []
        for interval_ms in args.interval_list:
            cmd = build_sync_lab_command(bin_display, args, scenario, interval_ms)
            step_dir = raw_dir / scenario / f"interval-{interval_ms}"
            for warm_idx in range(1, args.warmups + 1):
                raw_rel = str((step_dir / f"warmup-{warm_idx}.json").relative_to(out_dir))
                print(
                    f"running scenario={scenario} interval_ms={interval_ms} warmup {warm_idx}/{args.warmups}",
                    file=sys.stderr,
                )
                execute_one(
                    repo_root,
                    out_dir / raw_rel,
                    raw_rel,
                    cmd,
                    "warmup",
                    scenario,
                    interval_ms,
                    f"warmup-{warm_idx}",
                    args.step_timeout_s,
                )
            measured_records = []
            for rep in range(1, args.repetitions + 1):
                raw_rel = str((step_dir / f"run-{rep}.json").relative_to(out_dir))
                print(
                    f"running scenario={scenario} interval_ms={interval_ms} repetition {rep}/{args.repetitions}",
                    file=sys.stderr,
                )
                record, _ = execute_one(
                    repo_root,
                    out_dir / raw_rel,
                    raw_rel,
                    cmd,
                    "measured",
                    scenario,
                    interval_ms,
                    f"run-{rep}",
                    args.step_timeout_s,
                )
                measured_records.append((record, raw_rel))

            strategy_runs = {name: [] for name in STRATEGIES}
            for record, raw_rel in measured_records:
                report = record.get("report")
                entries = {}
                if isinstance(report, dict) and isinstance(report.get("strategies"), list):
                    for entry in report["strategies"]:
                        if isinstance(entry, dict) and isinstance(entry.get("strategy"), str):
                            entries[entry["strategy"]] = entry
                for strategy in STRATEGIES:
                    entry = entries.get(strategy)
                    reasons = evaluate_strategy_run(record, entry, args)
                    strategy_runs[strategy].append(extract_metrics(entry, reasons, raw_rel))

            step_strategies = {}
            for strategy in STRATEGIES:
                step_strategies[strategy] = aggregate_strategy(strategy_runs[strategy])
            steps.append(
                {
                    "scenario": scenario,
                    "interval_ms": interval_ms,
                    "nominal_offered_hz": round(1000.0 / interval_ms, 4),
                    "warmups_discarded": args.warmups,
                    "repetitions_measured": args.repetitions,
                    "strategies": step_strategies,
                }
            )

        ordered = sorted(steps, key=lambda s: s["nominal_offered_hz"])
        first_unhealthy = {}
        for strategy in STRATEGIES:
            found = None
            for step in ordered:
                agg = step["strategies"][strategy]
                if not agg.get("healthy"):
                    found = {
                        "interval_ms": step["interval_ms"],
                        "nominal_offered_hz": step["nominal_offered_hz"],
                        "reasons": agg.get("unhealthy_reasons", []),
                    }
                    break
            first_unhealthy[strategy] = found

        all_first_null = all(v is None for v in first_unhealthy.values())
        max_load_step = ordered[-1] if ordered else None
        if all_first_null:
            limit_note = (
                "No strategy crossed the declared unhealthy criteria in the tested steps; "
                f"this is only a lower bound on capacity up to interval_ms={max_load_step['interval_ms']} "
                f"({max_load_step['nominal_offered_hz']} nominal updates/s)."
                if max_load_step
                else "No steps were tested."
            )
        else:
            limit_note = (
                "At least one strategy crossed the declared unhealthy criteria; "
                "see first_unhealthy for the first failing step in increasing load order."
            )

        scenarios_output[scenario] = {
            "interval_steps_ms": args.interval_list,
            "steps": steps,
            "first_unhealthy": first_unhealthy,
            "lower_bound": all_first_null,
            "limit_note": limit_note,
        }

    top_first_unhealthy = {
        scenario: data["first_unhealthy"] for scenario, data in scenarios_output.items()
    }
    global_lower_bound = all(data["lower_bound"] for data in scenarios_output.values())
    summary = {
        "schema": "formicarium-saturation-summary-v1",
        "generated_at_utc": utc_now(),
        "metadata": metadata,
        "config": config,
        "criteria": criteria,
        "scenarios": scenarios_output,
        "first_unhealthy": top_first_unhealthy,
        "lower_bound": global_lower_bound,
    }

    summary_json_path = out_dir / "summary.json"
    summary_csv_path = out_dir / "summary.csv"
    summary_json_path.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    write_summary_csv(summary_csv_path, summary)
    generated_charts = render_charts(charts_dir, summary, args)
    summary["charts"] = generated_charts
    summary_json_path.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    print(f"wrote {summary_json_path}", file=sys.stderr)
    print(f"wrote {summary_csv_path}", file=sys.stderr)
    print(f"wrote {len(generated_charts)} SVG charts in {charts_dir}", file=sys.stderr)
    print(
        f"lower_bound={str(global_lower_bound).lower()} first_unhealthy="
        + json.dumps(top_first_unhealthy, sort_keys=True),
        file=sys.stderr,
    )


if __name__ == "__main__":
    main(sys.argv[1:])
