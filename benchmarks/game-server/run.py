#!/usr/bin/env python3
"""Bounded, seeded load campaign runner for the Formicarium game server.

Standard library only. Each measured run starts its own isolated server binary:

  target/release/server --demo --addr 127.0.0.1:<port> \
    --tick-interval-ms 500 --bots --bot-interval-ms 1500

The server keeps its normal environment, so FORMICARIUM_DATABASE_URL is
inherited when provided externally (used for durable recovery); this runner
never reads .env files and never records environment values or URLs.

Outputs: raw JSON per execution, summary.json, summary.csv and dependency-free
SVG charts under charts/.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import os
import platform
import re
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from xml.sax.saxutils import escape

sys.path.insert(0, str(Path(__file__).resolve().parent))
from driver import (  # noqa: E402
    compare_recovery_snapshots,
    make_room_name,
    nearest_rank,
)

SCENARIOS = ("mixed", "slow_reader", "recovery")
LOAD_SCENARIOS = ("mixed", "slow_reader")
SERVER_ADDR_FLAG = "--addr"
TICK_INTERVAL_MS = 500
BOT_INTERVAL_MS = 1500

PROFILES = {
    "smoke": {
        "scenarios": "mixed,slow_reader,recovery",
        "intervals_ms": "100,50",
        "duration_ms": 500,
        "slow_duration_ms": 600,
        "recovery_duration_ms": 400,
        "warmups": 0,
        "repetitions": 1,
        "recovery_repetitions": 1,
        "slow_burst_commands": 250,
    },
    "full": {
        "scenarios": "mixed,slow_reader,recovery",
        "intervals_ms": "200,100,50",
        "duration_ms": 2000,
        "slow_duration_ms": 2000,
        "recovery_duration_ms": 1000,
        "warmups": 1,
        "repetitions": 2,
        "recovery_repetitions": 1,
        "slow_burst_commands": 600,
    },
}


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def home_relative(path: str) -> str:
    """Display a path without the local home directory (and so the user name)."""
    home = str(Path.home())
    return "~" + path[len(home):] if home and path.startswith(home + os.sep) else path


PYTHON_DISPLAY = home_relative(sys.executable)


def redact_sensitive(text: str) -> str:
    text = text.replace(str(Path.home()) + os.sep, "~" + os.sep)
    text = re.sub(r"(postgres(?:ql)?://)[^\s\"']+", r"\1<redacted>", text)
    text = re.sub(r"(?i)(password|passwd|secret|token)=([^\s&\"']+)", r"\1=<redacted>", text)
    return text


def rounded(value: Any, digits: int = 4) -> Any:
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            return None
        return round(value, digits)
    return value


def repo_root_for(script: Path) -> Path:
    return script.resolve().parents[2]


def run_capture(
    cmd: list[str], cwd: Path, timeout: float = 20.0, env: dict[str, str] | None = None
) -> dict[str, Any]:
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


def read_cpu_info() -> dict[str, Any]:
    info: dict[str, Any] = {"model_name": None, "logical_cpus": 0, "physical_cores": None}
    path = Path("/proc/cpuinfo")
    if not path.exists():
        return info
    physical = set()
    for block in path.read_text(encoding="utf-8", errors="replace").strip().split("\n\n"):
        fields = {}
        for line in block.splitlines():
            if ":" in line:
                key, value = line.split(":", 1)
                fields[key.strip()] = value.strip()
        if "processor" in fields:
            info["logical_cpus"] += 1
        if info["model_name"] is None and fields.get("model name"):
            info["model_name"] = fields["model name"]
        if "physical id" in fields and "core id" in fields:
            physical.add((fields["physical id"], fields["core id"]))
    if physical:
        info["physical_cores"] = len(physical)
    if info["logical_cpus"] == 0:
        info["logical_cpus"] = os.cpu_count() or 0
    return info


def read_mem_info() -> dict[str, Any]:
    info: dict[str, Any] = {}
    path = Path("/proc/meminfo")
    if not path.exists():
        return info
    wanted = ("MemTotal", "MemFree", "MemAvailable", "SwapTotal", "SwapFree")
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
            kib = int(parts[0])
        except ValueError:
            continue
        info[key + "_kib"] = kib
        info[key + "_mib"] = round(kib / 1024.0, 1)
    return info


def read_os_release() -> dict[str, str]:
    result: dict[str, str] = {}
    path = Path("/etc/os-release")
    if not path.exists():
        return result
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        if "=" not in line or line.startswith("#"):
            continue
        key, value = line.split("=", 1)
        if key in ("PRETTY_NAME", "ID", "VERSION_ID"):
            result[key.lower()] = value.strip().strip('"')
    return result


def sha256_file(path: Path) -> str | None:
    try:
        digest = hashlib.sha256()
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
        return digest.hexdigest()
    except OSError:
        return None


def collect_metadata(
    repo_root: Path, binary_path: Path, binary_display: str, durable_configured: bool
) -> dict[str, Any]:
    git_sha = run_capture(["git", "rev-parse", "HEAD"], repo_root, timeout=10)
    git_status = run_capture(["git", "status", "--porcelain"], repo_root, timeout=10)
    rustc = run_capture(["rustc", "--version"], repo_root, timeout=10)
    if rustc.get("returncode") != 0:
        rustc = run_capture(["mise", "x", "--", "rustc", "--version"], repo_root, timeout=20)
    binary_stat: dict[str, Any] = {"exists": binary_path.exists()}
    try:
        stat = binary_path.stat()
        binary_stat.update(
            {
                "size_bytes": stat.st_size,
                "mtime_utc": datetime.fromtimestamp(stat.st_mtime, timezone.utc).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                ),
            }
        )
    except OSError:
        pass
    return {
        "collected_at_utc": utc_now(),
        "git_sha": git_sha.get("stdout", "").strip() or None,
        "git_working_tree_dirty": bool(git_status.get("stdout", "").strip()),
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
        "python_version": platform.python_version(),
        "python_executable": PYTHON_DISPLAY,
        "rustc_version": rustc.get("stdout", "").strip() or None,
        "rustc_command": rustc.get("command"),
        "server_binary": {
            "display_path": binary_display,
            **binary_stat,
            "sha256": sha256_file(binary_path) if binary_path.exists() else None,
        },
        "database_backend": (
            "durable_env_configured" if durable_configured else "memory_default"
        ),
        "database_url_recorded": False,
    }


def reserve_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


# The per-connection abuse limit (default 100 frames/s) is verified by
# crates/server/tests/journeys.py. The campaign measures fanout and backlog, so
# benchmark servers raise it; otherwise the slow-reader burst is closed early.
BENCHMARK_SERVER_ENV = {"FORMICARIUM_RATE": "100000"}
# Non-secret tuning variables inherited from the caller and recorded verbatim.
RECORDED_SERVER_ENV = (
    "FORMICARIUM_BATCH_MAX",
    "FORMICARIUM_BATCH_WAIT_MS",
    "FORMICARIUM_CHECKPOINT_EVERY",
    "FORMICARIUM_DATABASE_POOL",
)


def run_schema(room: str) -> str:
    """Per-execution PostgreSQL schema. Each server would otherwise restore and
    keep ticking every room left by earlier executions in the same database,
    which made later steps slower for reasons unrelated to their load."""
    return "gs_" + hashlib.sha256(room.encode("utf-8")).hexdigest()[:16]


def server_environment() -> dict[str, str]:
    inherited = {key: os.environ[key] for key in RECORDED_SERVER_ENV if key in os.environ}
    return {**inherited, **BENCHMARK_SERVER_ENV}


def build_server_command(binary_display: str, port: int) -> list[str]:
    return [
        binary_display,
        "--demo",
        "--addr",
        f"127.0.0.1:{port}",
        "--tick-interval-ms",
        str(TICK_INTERVAL_MS),
        "--bots",
        "--bot-interval-ms",
        str(BOT_INTERVAL_MS),
    ]


def http_request(
    method: str,
    url: str,
    *,
    payload: dict[str, Any] | None = None,
    timeout: float = 2.0,
) -> dict[str, Any]:
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            body = response.read().decode("utf-8", errors="replace")
            return {"status": response.status, "body": body}
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace") if exc.fp else ""
        return {"status": exc.code, "body": body, "error": f"HTTP {exc.code}"}
    except (urllib.error.URLError, OSError, TimeoutError) as exc:
        return {"status": None, "body": "", "error": str(exc)}


def parse_prometheus(text: str) -> dict[str, float]:
    samples: dict[str, float] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) < 2:
            continue
        metric = parts[0]
        value_text = parts[1]
        try:
            value = float(value_text)
        except ValueError:
            continue
        if math.isnan(value) or math.isinf(value):
            continue
        samples[metric] = value
    return samples


def metrics_delta(before: dict[str, float], after: dict[str, float]) -> dict[str, float]:
    delta: dict[str, float] = {}
    for key in sorted(set(before) | set(after)):
        if key in before and key in after:
            diff = after[key] - before[key]
        elif key in after:
            diff = after[key]
        else:
            diff = -before[key]
        if diff != 0:
            delta[key] = diff
    return delta


def select_metrics_delta(delta: dict[str, float]) -> dict[str, float]:
    keywords = (
        "slow",
        "evict",
        "ws",
        "websocket",
        "command",
        "commit",
        "error",
        "reject",
        "room",
        "tick",
        "version",
        "connection",
        "client",
        "drop",
    )
    selected = {}
    for key, value in delta.items():
        lower = key.lower()
        if "_bucket" in lower:
            continue
        if any(word in lower for word in keywords):
            selected[key] = value
    return selected


def fetch_metrics(base_url: str, timeout: float) -> dict[str, Any]:
    response = http_request("GET", f"{base_url}/metrics", timeout=timeout)
    if response.get("status") != 200:
        return {
            "ok": False,
            "status": response.get("status"),
            "error": response.get("error") or f"HTTP {response.get('status')}",
            "body": response.get("body", "")[:500],
        }
    samples = parse_prometheus(response.get("body", ""))
    return {
        "ok": True,
        "status": 200,
        "sample_count": len(samples),
        "samples": samples,
        "raw_text": response.get("body", ""),
    }


def create_room(base_url: str, room: str, timeout: float) -> dict[str, Any]:
    response = http_request(
        "POST", f"{base_url}/rooms", payload={"room": room}, timeout=timeout
    )
    status = response.get("status")
    ok = isinstance(status, int) and 200 <= status < 300
    parsed = None
    body = response.get("body", "")
    if body.strip():
        try:
            parsed = json.loads(body)
        except json.JSONDecodeError:
            parsed = None
    return {
        "ok": ok,
        "status": status,
        "error": response.get("error"),
        "body": body[:2000],
        "parsed": parsed,
        "request": {"room": room},
    }


def read_proc_sample(pid: int) -> dict[str, Any] | None:
    status_path = Path(f"/proc/{pid}/status")
    stat_path = Path(f"/proc/{pid}/stat")
    if not status_path.exists() or not stat_path.exists():
        return None
    rss_kib = None
    hwm_kib = None
    try:
        for line in status_path.read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("VmRSS:"):
                rss_kib = int(line.split()[1])
            elif line.startswith("VmHWM:"):
                hwm_kib = int(line.split()[1])
        stat_text = stat_path.read_text(encoding="utf-8", errors="replace")
        close_paren = stat_text.rfind(")")
        rest = stat_text[close_paren + 2 :].split()
        utime_ticks = int(rest[11])
        stime_ticks = int(rest[12])
        ticks_per_second = os.sysconf("SC_CLK_TCK")
        cpu_seconds = (utime_ticks + stime_ticks) / float(ticks_per_second)
    except (OSError, ValueError, IndexError):
        return None
    return {
        "rss_kib": rss_kib,
        "hwm_kib": hwm_kib,
        "cpu_seconds": round(cpu_seconds, 4),
    }


class ProcessMonitor:
    def __init__(self, pid: int, interval_ms: float = 50.0):
        self.pid = pid
        self.interval_s = max(interval_ms, 10.0) / 1000.0
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._started_monotonic = 0.0
        self._samples: list[dict[str, Any]] = []

    def _sample_once(self) -> None:
        sample = read_proc_sample(self.pid)
        if sample is None:
            return
        sample["t_ms"] = round(
            (time.monotonic() - self._started_monotonic) * 1000.0, 3
        )
        self._samples.append(sample)

    def _run(self) -> None:
        self._sample_once()
        while not self._stop.wait(self.interval_s):
            self._sample_once()

    def start(self) -> None:
        self._started_monotonic = time.monotonic()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self) -> dict[str, Any]:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=1.0)
        self._sample_once()
        wall_ms = (time.monotonic() - self._started_monotonic) * 1000.0
        samples = list(self._samples)
        rss_values = [s["rss_kib"] for s in samples if s.get("rss_kib") is not None]
        hwm_values = [s["hwm_kib"] for s in samples if s.get("hwm_kib") is not None]
        cpu_values = [s["cpu_seconds"] for s in samples if s.get("cpu_seconds") is not None]
        cpu_start = cpu_values[0] if cpu_values else None
        cpu_end = cpu_values[-1] if cpu_values else None
        cpu_delta = (
            round(max(0.0, cpu_end - cpu_start), 4)
            if cpu_start is not None and cpu_end is not None
            else None
        )
        cpu_percent = (
            round(cpu_delta / (wall_ms / 1000.0) * 100.0, 3)
            if cpu_delta is not None and wall_ms > 0
            else None
        )
        return {
            "sampling_interval_ms": round(self.interval_s * 1000.0, 3),
            "wall_ms": round(wall_ms, 3),
            "sample_count": len(samples),
            "start_rss_kib": rss_values[0] if rss_values else None,
            "end_rss_kib": rss_values[-1] if rss_values else None,
            "peak_rss_kib": max(rss_values) if rss_values else None,
            "peak_rss_mib": round(max(rss_values) / 1024.0, 3) if rss_values else None,
            "peak_hwm_kib": max(hwm_values) if hwm_values else None,
            "cpu_seconds_start": cpu_start,
            "cpu_seconds_end": cpu_end,
            "cpu_seconds_delta": cpu_delta,
            "cpu_percent_avg": cpu_percent,
            "samples": samples,
        }


class ServerProcess:
    def __init__(
        self,
        repo_root: Path,
        binary_display: str,
        port: int,
        log_path: Path,
    ):
        self.repo_root = repo_root
        self.binary_display = binary_display
        self.port = port
        self.log_path = log_path
        self.command = build_server_command(binary_display, port)
        self.process: subprocess.Popen[bytes] | None = None
        self.log_handle: Any = None
        self.started_at_utc: str | None = None
        self.pid: int | None = None
        self.schema: str | None = None

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def start(self) -> None:
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self.log_handle = self.log_path.open("ab")
        self.started_at_utc = utc_now()
        self.process = subprocess.Popen(
            self.command,
            cwd=str(self.repo_root),
            stdout=self.log_handle,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            env={
                **os.environ,
                **BENCHMARK_SERVER_ENV,
                **({"FORMICARIUM_DATABASE_SCHEMA": self.schema} if self.schema else {}),
            },
        )
        self.pid = self.process.pid

    def wait_healthy(self, timeout_ms: float) -> dict[str, Any]:
        deadline = time.monotonic() + timeout_ms / 1000.0
        attempts = 0
        last_error: str | None = None
        while time.monotonic() < deadline:
            attempts += 1
            if self.process is not None and self.process.poll() is not None:
                return {
                    "ok": False,
                    "attempts": attempts,
                    "error": f"server exited early with code {self.process.returncode}",
                    "log_tail": self.log_tail(),
                }
            response = http_request("GET", f"{self.base_url}/health", timeout=0.3)
            if response.get("status") == 200:
                return {
                    "ok": True,
                    "attempts": attempts,
                    "status": 200,
                    "body": response.get("body", "")[:500],
                }
            last_error = response.get("error") or f"HTTP {response.get('status')}"
            time.sleep(0.02)
        return {
            "ok": False,
            "attempts": attempts,
            "error": last_error or "health timeout",
            "log_tail": self.log_tail(),
        }

    def log_tail(self, max_chars: int = 4000) -> str:
        try:
            data = self.log_path.read_text(encoding="utf-8", errors="replace")
            return redact_sensitive(data[-max_chars:])
        except OSError:
            return ""

    def send_signal(self, sig: int) -> bool:
        if self.process is None or self.process.poll() is not None:
            return False
        try:
            os.killpg(os.getpgid(self.process.pid), sig)
            return True
        except (OSError, ProcessLookupError):
            try:
                self.process.send_signal(sig)
                return True
            except (OSError, ProcessLookupError):
                return False

    def stop(self, sig: int = signal.SIGTERM, timeout: float = 2.0) -> dict[str, Any]:
        already_exited = self.process is not None and self.process.poll() is not None
        signaled = False if already_exited else self.send_signal(sig)
        if self.process is not None and self.process.poll() is None:
            try:
                self.process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                self.send_signal(signal.SIGKILL)
                try:
                    self.process.wait(timeout=1.0)
                except subprocess.TimeoutExpired:
                    pass
        returncode = self.process.returncode if self.process is not None else None
        if self.log_handle is not None:
            try:
                self.log_handle.close()
            except OSError:
                pass
            self.log_handle = None
        try:
            if self.log_path.exists():
                original = self.log_path.read_text(encoding="utf-8", errors="replace")
                cleaned = redact_sensitive(original)
                if cleaned != original:
                    self.log_path.write_text(cleaned, encoding="utf-8")
        except OSError:
            pass
        return {
            "signaled": signaled,
            "signal": signal.Signals(sig).name if signaled else None,
            "returncode": returncode,
            "stopped_at_utc": utc_now(),
            "log_tail": self.log_tail(),
        }


class DriverSubprocessError(Exception):
    def __init__(self, message: str, record: dict[str, Any]):
        super().__init__(message)
        self.record = record


def invoke_driver(
    repo_root: Path,
    driver_display: str,
    driver_args: list[str],
    *,
    timeout_s: float,
) -> dict[str, Any]:
    command = [sys.executable, driver_display, *driver_args]
    started_utc = utc_now()
    t0 = time.monotonic()
    timed_out = False
    stdout = ""
    stderr = ""
    returncode = None
    try:
        proc = subprocess.run(
            command,
            cwd=str(repo_root),
            capture_output=True,
            text=True,
            timeout=timeout_s,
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
        "driver_command": [PYTHON_DISPLAY, *command[1:]],
        "started_at_utc": started_utc,
        "duration_ms": duration_ms,
        "returncode": returncode,
        "timed_out": timed_out,
        "stderr": redact_sensitive(stderr)[-4000:],
        "stdout_parse_error": parse_error,
        "report": report,
    }
    if report is None and stdout:
        record["stdout_text"] = stdout[-8000:]
    return record


def driver_base_args(
    base_url: str,
    room: str,
    scenario: str,
    seed: int,
    args: argparse.Namespace,
) -> list[str]:
    driver_args = [
        "--base-url",
        base_url,
        "--room",
        room,
        "--scenario",
        scenario,
        "--seed",
        str(seed),
        "--interval-ms",
        str(args.current_interval_ms),
        "--command-timeout-ms",
        str(args.command_timeout_ms),
        "--connect-timeout-ms",
        str(args.connect_timeout_ms),
        "--convergence-timeout-ms",
        str(args.convergence_timeout_ms),
        "--snapshot-timeout-ms",
        str(args.snapshot_timeout_ms),
        "--max-commands-per-client",
        str(args.max_commands_per_client),
    ]
    if scenario == "slow_reader":
        driver_args.extend(
            [
                "--slow-rcvbuf",
                str(args.slow_rcvbuf),
                "--slow-burst-commands",
                str(args.slow_burst_commands),
            ]
        )
    if not args.reconnect:
        driver_args.append("--no-reconnect")
    return driver_args


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def execute_load_run(
    repo_root: Path,
    driver_display: str,
    binary_path: Path,
    binary_display: str,
    args: argparse.Namespace,
    *,
    scenario: str,
    interval_ms: int,
    phase: str,
    label: str,
    seed: int,
    campaign_nonce: str,
    run_counter: int,
    out_dir: Path,
) -> tuple[dict[str, Any], str]:
    args.current_interval_ms = interval_ms
    raw_rel = str((out_dir / "raw" / scenario / f"interval-{interval_ms}" / f"{label}.json").relative_to(out_dir))
    log_rel = str(
        (out_dir / "logs" / scenario / f"interval-{interval_ms}" / f"{label}-server.log").relative_to(out_dir)
    )
    port = reserve_port()
    base_url = f"http://127.0.0.1:{port}"
    server = ServerProcess(repo_root, binary_display, port, out_dir / log_rel)
    room = make_room_name(
        "gs",
        seed,
        f"{campaign_nonce}{run_counter}{interval_ms}",
    )
    if os.environ.get("FORMICARIUM_DATABASE_URL"):
        server.schema = run_schema(room)
    server_events: list[dict[str, Any]] = []
    started_utc = utc_now()
    t0 = time.monotonic()
    metrics_before: dict[str, Any] = {"ok": False, "error": "not collected"}
    metrics_after: dict[str, Any] = {"ok": False, "error": "not collected"}
    resources: dict[str, Any] = {}
    room_creation: dict[str, Any] = {"ok": False, "error": "not attempted"}
    health: dict[str, Any] = {"ok": False, "error": "not started"}
    driver_record: dict[str, Any] | None = None
    try:
        server.start()
        server_events.append(
            {
                "event": "start",
                "pid": server.pid,
                "at_utc": server.started_at_utc,
                "command": server.command,
                "log_file": log_rel,
                "database_schema": server.schema,
            }
        )
        health = server.wait_healthy(args.server_start_timeout_ms)
        if not health.get("ok"):
            raise DriverSubprocessError(f"server failed health check: {health.get('error')}", {})
        room_creation = create_room(base_url, room, args.metrics_timeout_ms / 1000.0)
        if not room_creation.get("ok"):
            raise DriverSubprocessError(
                f"POST /rooms failed: {room_creation.get('error') or room_creation.get('status')}",
                {},
            )
        metrics_before = fetch_metrics(base_url, args.metrics_timeout_ms / 1000.0)
        monitor = ProcessMonitor(server.pid)
        monitor.start()
        try:
            driver_args = driver_base_args(base_url, room, scenario, seed, args)
            driver_args.extend(
                [
                    "--duration-ms",
                    str(
                        args.slow_duration_ms
                        if scenario == "slow_reader"
                        else args.duration_ms
                    )
                ]
            )
            driver_record = invoke_driver(
                repo_root,
                driver_display,
                driver_args,
                timeout_s=args.step_timeout_s,
            )
        finally:
            resources = monitor.stop()
        metrics_after = fetch_metrics(base_url, args.metrics_timeout_ms / 1000.0)
    except DriverSubprocessError as exc:
        driver_record = {
            "driver_command": None,
            "started_at_utc": utc_now(),
            "duration_ms": 0.0,
            "returncode": None,
            "timed_out": False,
            "stderr": str(exc),
            "report": None,
            "setup_error": str(exc),
        }
    except Exception as exc:  # noqa: BLE001
        driver_record = {
            "driver_command": None,
            "started_at_utc": utc_now(),
            "duration_ms": 0.0,
            "returncode": None,
            "timed_out": False,
            "stderr": f"{type(exc).__name__}: {exc}",
            "report": None,
            "setup_error": f"{type(exc).__name__}: {exc}",
        }
    finally:
        if server.process is not None:
            stop_info = server.stop()
            server_events.append({"event": "stop", "pid": server.pid, **stop_info})
    total_duration_ms = round((time.monotonic() - t0) * 1000.0, 3)
    delta = (
        metrics_delta(metrics_before["samples"], metrics_after["samples"])
        if metrics_before.get("ok") and metrics_after.get("ok")
        else {}
    )
    metrics_record = {
        "before": {
            "ok": metrics_before.get("ok"),
            "status": metrics_before.get("status"),
            "error": metrics_before.get("error"),
            "sample_count": metrics_before.get("sample_count"),
            "samples": metrics_before.get("samples"),
        },
        "after": {
            "ok": metrics_after.get("ok"),
            "status": metrics_after.get("status"),
            "error": metrics_after.get("error"),
            "sample_count": metrics_after.get("sample_count"),
            "samples": metrics_after.get("samples"),
        },
        "delta": delta,
        "selected_delta": select_metrics_delta(delta),
        "error": (
            None
            if metrics_before.get("ok") and metrics_after.get("ok")
            else metrics_before.get("error") or metrics_after.get("error")
        ),
    }
    record = {
        "phase": phase,
        "label": label,
        "scenario": scenario,
        "interval_ms": interval_ms,
        "seed": seed,
        "room": room,
        "started_at_utc": started_utc,
        "duration_ms": total_duration_ms,
        "room_creation": room_creation,
        "server": {
            "addr": base_url,
            "port": port,
            "binary": binary_display,
            "command": build_server_command(binary_display, port),
            "health": health,
            "events": server_events,
            "log_file": log_rel,
            "log_tail": server.log_tail(),
        },
        "resources": resources,
        "metrics": metrics_record,
        "driver": driver_record,
        "report": (driver_record or {}).get("report"),
    }
    write_json(out_dir / raw_rel, record)
    return record, raw_rel


def execute_recovery_run(
    repo_root: Path,
    driver_display: str,
    binary_display: str,
    args: argparse.Namespace,
    *,
    label: str,
    seed: int,
    campaign_nonce: str,
    run_counter: int,
    out_dir: Path,
) -> tuple[dict[str, Any], str]:
    if not args.durable_configured:
        raw_rel = str((out_dir / "raw" / "recovery" / f"{label}.json").relative_to(out_dir))
        record = {
            "phase": "measured",
            "label": label,
            "scenario": "recovery",
            "seed": seed,
            "skipped": True,
            "status": "skipped",
            "reason": (
                "FORMICARIUM_DATABASE_URL is not set; the server uses in-memory rooms "
                "and restart recovery requires a durable backend"
            ),
            "started_at_utc": utc_now(),
            "duration_ms": 0.0,
        }
        write_json(out_dir / raw_rel, record)
        return record, raw_rel

    raw_rel = str((out_dir / "raw" / "recovery" / f"{label}.json").relative_to(out_dir))
    port = reserve_port()
    base_url = f"http://127.0.0.1:{port}"
    room = make_room_name("gr", seed, f"{campaign_nonce}{run_counter}recovery")
    started_utc = utc_now()
    t0 = time.monotonic()
    args.current_interval_ms = args.recovery_interval_ms
    phases: list[dict[str, Any]] = []
    server1 = ServerProcess(
        repo_root,
        binary_display,
        port,
        out_dir / "logs" / "recovery" / f"{label}-server1.log",
    )
    server2 = ServerProcess(
        repo_root,
        binary_display,
        port,
        out_dir / "logs" / "recovery" / f"{label}-server2.log",
    )
    # Both instances share one schema: the restart must restore this room only.
    server1.schema = server2.schema = run_schema(room)
    setup_driver: dict[str, Any] | None = None
    pre_snapshot: dict[str, Any] = {"ok": False, "error": "not captured"}
    post_snapshot: dict[str, Any] = {"ok": False, "error": "not captured"}
    comparison: dict[str, Any] = {"ok": False}
    metrics_first: dict[str, Any] = {"ok": False, "error": "not collected"}
    metrics_restart: dict[str, Any] = {"ok": False, "error": "not collected"}
    room_creation: dict[str, Any] = {"ok": False}
    setup_error: str | None = None
    kill_info: dict[str, Any] = {}
    restart_health: dict[str, Any] = {"ok": False}
    try:
        server1.start()
        health1 = server1.wait_healthy(args.server_start_timeout_ms)
        phases.append(
            {
                "phase": "before_kill",
                "pid": server1.pid,
                "command": server1.command,
                "started_at_utc": server1.started_at_utc,
                "health": health1,
                "log_file": str(
                    (out_dir / "logs" / "recovery" / f"{label}-server1.log").relative_to(out_dir)
                ),
            }
        )
        if not health1.get("ok"):
            raise DriverSubprocessError(f"server #1 health failed: {health1.get('error')}", {})
        room_creation = create_room(base_url, room, args.metrics_timeout_ms / 1000.0)
        if not room_creation.get("ok"):
            raise DriverSubprocessError(
                f"POST /rooms failed: {room_creation.get('error') or room_creation.get('status')}",
                {},
            )
        metrics_first = fetch_metrics(base_url, args.metrics_timeout_ms / 1000.0)
        monitor1 = ProcessMonitor(server1.pid)
        monitor1.start()
        setup_args = driver_base_args(base_url, room, "mixed", seed, args)
        setup_args.extend(["--duration-ms", str(args.recovery_duration_ms)])
        try:
            setup_driver = invoke_driver(
                repo_root,
                driver_display,
                setup_args,
                timeout_s=args.step_timeout_s,
            )
        finally:
            resource1 = monitor1.stop()
        snapshot_args = [
            "--base-url",
            base_url,
            "--room",
            room,
            "--scenario",
            "snapshot",
            "--snapshot-timeout-ms",
            str(args.snapshot_timeout_ms),
        ]
        pre_run = invoke_driver(
            repo_root,
            driver_display,
            snapshot_args,
            timeout_s=args.step_timeout_s,
        )
        pre_snapshot = pre_run.get("report") or {
            "ok": False,
            "error": pre_run.get("stderr") or "snapshot did not produce JSON",
        }
        phases[-1]["resources"] = resource1
        phases[-1]["setup_driver"] = setup_driver
        phases[-1]["pre_kill_snapshot"] = pre_snapshot
        if args.durability_settle_ms > 0:
            time.sleep(args.durability_settle_ms / 1000.0)
        kill_at = utc_now()
        kill_result = server1.stop(signal.SIGKILL, timeout=2.0)
        kill_info = {"at_utc": kill_at, **kill_result}
        phases[-1]["kill"] = kill_info

        # Restart the same server binary on the same address and room.
        server2.start()
        restart_health = server2.wait_healthy(args.server_start_timeout_ms)
        metrics_restart = fetch_metrics(base_url, args.metrics_timeout_ms / 1000.0)
        monitor2 = ProcessMonitor(server2.pid) if restart_health.get("ok") else None
        if monitor2 is not None:
            monitor2.start()
        post_run = invoke_driver(
            repo_root,
            driver_display,
            snapshot_args,
            timeout_s=args.step_timeout_s,
        )
        post_snapshot = post_run.get("report") or {
            "ok": False,
            "error": post_run.get("stderr") or "post-restart snapshot did not produce JSON",
        }
        resource2 = monitor2.stop() if monitor2 is not None else {}
        phases.append(
            {
                "phase": "after_restart",
                "pid": server2.pid,
                "command": server2.command,
                "started_at_utc": server2.started_at_utc,
                "health": restart_health,
                "metrics": {
                    "ok": metrics_restart.get("ok"),
                    "error": metrics_restart.get("error"),
                    "sample_count": metrics_restart.get("sample_count"),
                },
                "post_restart_snapshot": post_snapshot,
                "post_snapshot_driver": post_run,
                "resources": resource2,
                "log_file": str(
                    (out_dir / "logs" / "recovery" / f"{label}-server2.log").relative_to(out_dir)
                ),
            }
        )
        comparison = compare_recovery_snapshots(pre_snapshot, post_snapshot)
    except DriverSubprocessError as exc:
        setup_error = str(exc)
    except Exception as exc:  # noqa: BLE001
        setup_error = f"{type(exc).__name__}: {exc}"
    finally:
        if server1.process is not None and server1.process.poll() is None:
            stop1 = server1.stop()
            phases.append({"phase": "before_kill_cleanup_stop", "pid": server1.pid, **stop1})
        if server2.process is not None:
            stop2 = server2.stop()
            phases.append({"phase": "after_restart_stop", "pid": server2.pid, **stop2})
    total_duration_ms = round((time.monotonic() - t0) * 1000.0, 3)
    record = {
        "phase": "measured",
        "label": label,
        "scenario": "recovery",
        "seed": seed,
        "room": room,
        "started_at_utc": started_utc,
        "duration_ms": total_duration_ms,
        "setup_error": setup_error,
        "room_creation": room_creation,
        "setup_driver": setup_driver,
        "pre_kill_snapshot": pre_snapshot,
        "post_restart_snapshot": post_snapshot,
        "comparison": comparison,
        "kill": kill_info,
        "restart_health": restart_health,
        "phases": phases,
        "metrics": {
            "before_kill": {
                "ok": metrics_first.get("ok"),
                "status": metrics_first.get("status"),
                "error": metrics_first.get("error"),
                "sample_count": metrics_first.get("sample_count"),
                "samples": metrics_first.get("samples"),
            },
            "after_restart": {
                "ok": metrics_restart.get("ok"),
                "status": metrics_restart.get("status"),
                "error": metrics_restart.get("error"),
                "sample_count": metrics_restart.get("sample_count"),
                "samples": metrics_restart.get("samples"),
            },
        },
        "report": {
            "ok": bool(
                setup_error is None
                and room_creation.get("ok")
                and setup_driver
                and setup_driver.get("report", {}).get("ok")
                and comparison.get("ok")
            ),
            "setup_error": setup_error,
            "comparison": comparison,
        },
    }
    write_json(out_dir / raw_rel, record)
    return record, raw_rel


def evaluate_load_run(
    record: dict[str, Any], args: argparse.Namespace
) -> tuple[dict[str, Any], list[str]]:
    reasons: list[str] = []
    driver = record.get("driver") or {}
    report = record.get("report")
    if driver.get("timed_out"):
        reasons.append("execution_timeout")
    if driver.get("returncode") not in (0, None):
        reasons.append(f"nonzero_exit({driver.get('returncode')})")
    if driver.get("returncode") is None and not driver.get("timed_out"):
        reasons.append("execution_error")
    if driver.get("setup_error"):
        reasons.append(f"setup_error({driver.get('setup_error')})")
    if not isinstance(report, dict):
        reasons.append("missing_report")
        return {
            "raw_file": None,
            "healthy": False,
            "unhealthy_reasons": sorted(set(reasons)),
        }, reasons
    if report.get("fatal"):
        reasons.append(f"fatal({report.get('fatal')})")
    if report.get("ok") is not True:
        reasons.append("driver_report_not_ok")
    bootstrap = report.get("bootstrap") if isinstance(report.get("bootstrap"), dict) else {}
    if bootstrap and bootstrap.get("conflict_ok") is not True:
        reasons.append("conflict_pair_failed")
    if bootstrap and bootstrap.get("acceptance_ok") is not True:
        reasons.append("proposal_acceptance_failed")
    if bootstrap and bootstrap.get("rejection_ok") is not True:
        reasons.append("proposal_rejection_failed")
    if report.get("reconnect_converged_all") is not True and args.reconnect:
        reasons.append("reconnect_not_converged")
    convergence = report.get("convergence") if isinstance(report.get("convergence"), dict) else {}
    if convergence.get("ok") is not True:
        reasons.append("active_clients_not_converged")
    fresh = report.get("fresh_snapshot") if isinstance(report.get("fresh_snapshot"), dict) else {}
    if fresh.get("matches_active") is not True:
        reasons.append("fresh_snapshot_mismatch")
    if report.get("protocol_errors", 0) > 0:
        reasons.append(f"protocol_errors({report.get('protocol_errors')})")
    if report.get("version_regressions", 0) > 0:
        reasons.append(f"version_regressions({report.get('version_regressions')})")
    if report.get("scenario") == "slow_reader":
        slow = report.get("slow_reader") if isinstance(report.get("slow_reader"), dict) else {}
        if slow.get("connected") is not True:
            reasons.append("slow_reader_not_connected")
        if slow.get("reconnect_converged") is not True:
            reasons.append("slow_reader_reconnect_failed")

    metrics = record.get("metrics") if isinstance(record.get("metrics"), dict) else {}
    metrics_error = metrics.get("error")
    if metrics_error and not args.allow_missing_metrics:
        reasons.append(f"metrics_unavailable({metrics_error})")

    commands = report.get("commands") if isinstance(report.get("commands"), dict) else {}
    commands_total = commands.get("commands_total")
    if not isinstance(commands_total, int) or commands_total <= 0:
        reasons.append("missing_commands")
    timeouts = commands.get("timeouts", 0)
    if isinstance(timeouts, int) and timeouts > args.max_timeouts:
        reasons.append(f"timeouts_exceeded({timeouts}>{args.max_timeouts})")
    connection_errors = commands.get("connection_errors", 0)
    if isinstance(connection_errors, int) and connection_errors > 0:
        reasons.append(f"connection_errors({connection_errors})")
    rejection_rate = commands.get("rejection_rate")
    if isinstance(rejection_rate, (int, float)):
        if rejection_rate > args.max_rejection_rate:
            reasons.append(
                f"rejection_rate_exceeded({rejection_rate:.4f}>{args.max_rejection_rate:g})"
            )
    unexpected_rate = commands.get("unexpected_rejection_rate")
    if isinstance(unexpected_rate, (int, float)):
        if unexpected_rate > args.max_unexpected_rejection_rate:
            reasons.append(
                "unexpected_rejection_rate_exceeded("
                f"{unexpected_rate:.4f}>{args.max_unexpected_rejection_rate:g})"
            )
    latency = commands.get("latency_ms") if isinstance(commands.get("latency_ms"), dict) else {}
    p95 = latency.get("p95")
    if not isinstance(p95, (int, float)):
        reasons.append("missing_latency_p95")
    elif p95 > args.p95_budget_ms:
        reasons.append(f"p95_budget_exceeded({p95:.3f}>{args.p95_budget_ms:g})")
    achieved_ratio = report.get("achieved_ratio")
    if not isinstance(achieved_ratio, (int, float)):
        reasons.append("missing_achieved_ratio")
    elif achieved_ratio < args.min_achieved_ratio:
        reasons.append(
            f"achieved_ratio_below_threshold({achieved_ratio:.4f}<{args.min_achieved_ratio:g})"
        )
    resources = record.get("resources") if isinstance(record.get("resources"), dict) else {}
    peak_rss_mib = resources.get("peak_rss_mib")
    if args.max_server_rss_mib > 0 and isinstance(peak_rss_mib, (int, float)):
        if peak_rss_mib > args.max_server_rss_mib:
            reasons.append(
                f"server_rss_exceeded({peak_rss_mib:.2f}>{args.max_server_rss_mib:g})"
            )
    return {
        "healthy": len(reasons) == 0,
        "unhealthy_reasons": sorted(set(reasons)),
    }, reasons


def extract_run_metrics(record: dict[str, Any], args: argparse.Namespace) -> dict[str, Any]:
    report = record.get("report") if isinstance(record.get("report"), dict) else {}
    commands = report.get("commands") if isinstance(report.get("commands"), dict) else {}
    latency = commands.get("latency_ms") if isinstance(commands.get("latency_ms"), dict) else {}
    resources = record.get("resources") if isinstance(record.get("resources"), dict) else {}
    bootstrap = report.get("bootstrap") if isinstance(report.get("bootstrap"), dict) else {}
    slow = report.get("slow_reader") if isinstance(report.get("slow_reader"), dict) else {}
    metrics = record.get("metrics") if isinstance(record.get("metrics"), dict) else {}
    selected_delta = metrics.get("selected_delta") if isinstance(metrics.get("selected_delta"), dict) else {}
    strict_metrics_error = (
        metrics.get("error") if not args.allow_missing_metrics else None
    )
    health, reasons = evaluate_load_run(record, args)
    slow_probe = slow.get("probe") if isinstance(slow.get("probe"), dict) else {}
    slow_metric_delta = sum(
        value
        for key, value in (metrics.get("delta") or {}).items()
        if ("slow" in key.lower() or "evict" in key.lower())
        and isinstance(value, (int, float))
        and not isinstance(value, bool)
    )
    slow_evicted = bool(slow_probe.get("closed")) or slow_metric_delta > 0
    return {
        "raw_file": record.get("_raw_file"),
        "label": record.get("label"),
        "phase": record.get("phase"),
        "interval_ms": record.get("interval_ms"),
        "commands_total": commands.get("commands_total"),
        "successes": commands.get("successes"),
        "latency_p50_ms": latency.get("p50"),
        "latency_p95_ms": latency.get("p95"),
        "latency_p99_ms": latency.get("p99"),
        "latency_samples": latency.get("count"),
        "expected_rejections": commands.get("expected_rejections"),
        "unexpected_rejections": commands.get("unexpected_rejections"),
        "rejections_total": commands.get("rejections_total"),
        "rejection_rate": commands.get("rejection_rate"),
        "expected_rejection_rate": commands.get("expected_rejection_rate"),
        "unexpected_rejection_rate": commands.get("unexpected_rejection_rate"),
        "rejection_rate_by_code": commands.get("rejection_rate_by_code"),
        "action_counts": commands.get("action_counts"),
        "timeouts": commands.get("timeouts"),
        "connection_errors": commands.get("connection_errors"),
        "target_commands_per_s": report.get("target_commands_per_s"),
        "achieved_commands_per_s": report.get("achieved_commands_per_s"),
        "achieved_ratio": report.get("achieved_ratio"),
        "protocol_errors": report.get("protocol_errors"),
        "version_regressions": report.get("version_regressions"),
        "reconnects": report.get("reconnects"),
        "reconnect_converged_all": report.get("reconnect_converged_all"),
        "convergence_ok": (report.get("convergence") or {}).get("ok")
        if isinstance(report.get("convergence"), dict)
        else None,
        "fresh_snapshot_matches": (report.get("fresh_snapshot") or {}).get("matches_active")
        if isinstance(report.get("fresh_snapshot"), dict)
        else None,
        "conflict_ok": bootstrap.get("conflict_ok"),
        "acceptance_ok": bootstrap.get("acceptance_ok"),
        "rejection_ok": bootstrap.get("rejection_ok"),
        "fast_spectator_updates_received": report.get("fast_spectator_updates_received"),
        "slow_reader_enabled": bool(slow.get("enabled")),
        "slow_reader_connected": slow.get("connected"),
        "slow_reader_reconnect_converged": slow.get("reconnect_converged"),
        "slow_reader_evicted": slow_evicted if slow.get("enabled") else None,
        "slow_reader_probe": slow_probe if slow.get("enabled") else None,
        "slow_metric_delta": slow_metric_delta if slow.get("enabled") else None,
        "driver_duration_ms": report.get("elapsed_ms"),
        "server_peak_rss_kib": resources.get("peak_rss_kib"),
        "server_peak_rss_mib": resources.get("peak_rss_mib"),
        "server_cpu_seconds": resources.get("cpu_seconds_delta"),
        "server_cpu_percent_avg": resources.get("cpu_percent_avg"),
        "metrics_available": not bool(strict_metrics_error),
        "metrics_error": metrics.get("error"),
        "selected_metrics_delta": selected_delta,
        "healthy": health["healthy"],
        "unhealthy_reasons": health["unhealthy_reasons"],
    }


def aggregate_load_step(
    records: list[tuple[dict[str, Any], str]],
    scenario: str,
    interval_ms: int,
    args: argparse.Namespace,
) -> dict[str, Any]:
    runs: list[dict[str, Any]] = []
    all_reasons: set[str] = set()
    for record, raw_rel in records:
        record["_raw_file"] = raw_rel
        extracted = extract_run_metrics(record, args)
        runs.append(extracted)
        all_reasons.update(extracted.get("unhealthy_reasons") or [])
    numeric = lambda key: [
        run[key]
        for run in runs
        if isinstance(run.get(key), (int, float)) and not isinstance(run.get(key), bool)
    ]
    p50_agg = nearest_rank(numeric("latency_p50_ms"), 0.50)
    p95_agg = nearest_rank(numeric("latency_p95_ms"), 0.95)
    p99_agg = nearest_rank(numeric("latency_p99_ms"), 0.99)
    commands_total = sum(numeric("commands_total"))
    rejections_total = sum(numeric("rejections_total"))
    unexpected_total = sum(numeric("unexpected_rejections"))
    expected_total = sum(numeric("expected_rejections"))
    timeouts_total = sum(numeric("timeouts"))
    rejection_by_code: dict[str, int] = {}
    action_counts: dict[str, int] = {}
    selected_metrics_total: dict[str, float] = {}
    for run in runs:
        for key, value in (run.get("rejection_rate_by_code") or {}).items():
            if isinstance(value, (int, float)):
                rejection_by_code[key] = rejection_by_code.get(key, 0) + int(value)
        for key, value in (run.get("action_counts") or {}).items():
            if isinstance(value, (int, float)):
                action_counts[key] = action_counts.get(key, 0) + int(value)
        for key, value in (run.get("selected_metrics_delta") or {}).items():
            if isinstance(value, (int, float)):
                selected_metrics_total[key] = round(
                    selected_metrics_total.get(key, 0.0) + float(value), 4
                )
    achieved_values = numeric("achieved_commands_per_s")
    target_values = numeric("target_commands_per_s")
    ratio_values = numeric("achieved_ratio")
    nominal_commands_per_s = round(2 * 1000.0 / max(interval_ms, 1), 4)
    step = {
        "scenario": scenario,
        "interval_ms": interval_ms,
        "nominal_commands_per_s": nominal_commands_per_s,
        "warmups_discarded": args.warmups,
        "repetitions_measured": len(runs),
        "latency_p50_ms": rounded(p50_agg),
        "latency_p95_ms": rounded(p95_agg),
        "latency_p99_ms": rounded(p99_agg),
        "latency_samples_total": int(sum(numeric("latency_samples"))),
        "target_commands_per_s": rounded(
            sum(target_values) / len(target_values) if target_values else None
        ),
        "achieved_commands_per_s_mean": rounded(
            sum(achieved_values) / len(achieved_values) if achieved_values else None
        ),
        "achieved_commands_per_s_max": rounded(max(achieved_values) if achieved_values else None),
        "achieved_commands_per_s_min": rounded(min(achieved_values) if achieved_values else None),
        "achieved_ratio_min": rounded(min(ratio_values) if ratio_values else None),
        "achieved_ratio_mean": rounded(
            sum(ratio_values) / len(ratio_values) if ratio_values else None
        ),
        "commands_total": int(commands_total),
        "rejections_total": int(rejections_total),
        "expected_rejections_total": int(expected_total),
        "unexpected_rejections_total": int(unexpected_total),
        "rejection_rate": rounded(rejections_total / commands_total, 6)
        if commands_total
        else None,
        "expected_rejection_rate": rounded(expected_total / commands_total, 6)
        if commands_total
        else None,
        "unexpected_rejection_rate": rounded(unexpected_total / commands_total, 6)
        if commands_total
        else None,
        "rejection_rate_by_code": dict(sorted(rejection_by_code.items())),
        "action_counts": dict(sorted(action_counts.items())),
        "timeouts_total": int(timeouts_total),
        "protocol_errors_total": int(sum(numeric("protocol_errors"))),
        "version_regressions_total": int(sum(numeric("version_regressions"))),
        "reconnects_total": int(
            sum(len(run.get("reconnects") or []) for run in runs)
        ),
        "reconnect_converged_all": all(
            run.get("reconnect_converged_all") is not False for run in runs
        ),
        "convergence_all": all(run.get("convergence_ok") is True for run in runs),
        "fresh_snapshot_matches_all": all(
            run.get("fresh_snapshot_matches") is True for run in runs
        ),
        "conflict_pairs_all_ok": all(run.get("conflict_ok") is True for run in runs),
        "acceptance_flows_all_ok": all(run.get("acceptance_ok") is True for run in runs),
        "rejection_flows_all_ok": all(run.get("rejection_ok") is True for run in runs),
        "slow_reader_evicted_repetitions": int(
            sum(1 for run in runs if run.get("slow_reader_evicted"))
        ),
        "slow_reader_reconnect_all_ok": all(
            run.get("slow_reader_reconnect_converged") is True
            for run in runs
            if run.get("slow_reader_enabled")
        )
        if any(run.get("slow_reader_enabled") for run in runs)
        else None,
        "server_peak_rss_kib_max": int(max(numeric("server_peak_rss_kib")))
        if numeric("server_peak_rss_kib")
        else None,
        "server_peak_rss_mib_max": rounded(max(numeric("server_peak_rss_mib")))
        if numeric("server_peak_rss_mib")
        else None,
        "server_cpu_seconds_max": rounded(max(numeric("server_cpu_seconds")))
        if numeric("server_cpu_seconds")
        else None,
        "server_cpu_seconds_mean": rounded(
            sum(numeric("server_cpu_seconds")) / len(numeric("server_cpu_seconds"))
        )
        if numeric("server_cpu_seconds")
        else None,
        "server_cpu_percent_avg_mean": rounded(
            sum(numeric("server_cpu_percent_avg")) / len(numeric("server_cpu_percent_avg"))
        )
        if numeric("server_cpu_percent_avg")
        else None,
        "metrics_available_all": all(run.get("metrics_available") for run in runs),
        "selected_metrics_delta_total": selected_metrics_total,
        "healthy": len(all_reasons) == 0,
        "unhealthy_reasons": sorted(all_reasons),
        "runs": runs,
    }
    return step


def evaluate_recovery_run(
    record: dict[str, Any], args: argparse.Namespace
) -> tuple[dict[str, Any], list[str]]:
    if record.get("skipped"):
        return {
            "status": "skipped",
            "skipped": True,
            "healthy": None,
            "unhealthy_reasons": [],
            "reason": record.get("reason"),
        }, []
    reasons: list[str] = []
    if record.get("setup_error"):
        reasons.append(f"setup_error({record.get('setup_error')})")
    setup_driver = record.get("setup_driver") if isinstance(record.get("setup_driver"), dict) else {}
    if setup_driver.get("timed_out"):
        reasons.append("setup_timeout")
    if setup_driver.get("returncode") not in (0, None):
        reasons.append(f"setup_nonzero_exit({setup_driver.get('returncode')})")
    setup_report = setup_driver.get("report") if isinstance(setup_driver.get("report"), dict) else {}
    if setup_report.get("ok") is not True:
        reasons.append("setup_driver_report_not_ok")
    comparison = record.get("comparison") if isinstance(record.get("comparison"), dict) else {}
    checks = comparison.get("checks") if isinstance(comparison.get("checks"), dict) else {}
    if comparison.get("ok") is not True:
        failed = [name for name, value in checks.items() if value is not True]
        reasons.append("recovery_mismatch(" + ",".join(failed or ["unknown"]) + ")")
    metrics = record.get("metrics") if isinstance(record.get("metrics"), dict) else {}
    for phase in ("before_kill", "after_restart"):
        phase_metrics = metrics.get(phase) if isinstance(metrics.get(phase), dict) else {}
        if not phase_metrics.get("ok") and not args.allow_missing_metrics:
            reasons.append(f"metrics_unavailable_{phase}")
    restart_health = record.get("restart_health") if isinstance(record.get("restart_health"), dict) else {}
    if restart_health.get("ok") is not True:
        reasons.append("restart_health_failed")
    return {"status": "measured", "healthy": len(reasons) == 0}, reasons


def aggregate_recovery(
    records: list[tuple[dict[str, Any], str]], args: argparse.Namespace
) -> dict[str, Any]:
    if records and records[0][0].get("skipped"):
        record, raw_rel = records[0]
        return {
            "status": "skipped",
            "skipped": True,
            "healthy": None,
            "unhealthy_reasons": [],
            "reason": record.get("reason"),
            "raw_file": raw_rel,
            "runs": [],
        }
    runs = []
    all_reasons: set[str] = set()
    for record, raw_rel in records:
        evaluation, reasons = evaluate_recovery_run(record, args)
        all_reasons.update(reasons)
        comparison = record.get("comparison") if isinstance(record.get("comparison"), dict) else {}
        checks = comparison.get("checks") if isinstance(comparison.get("checks"), dict) else {}
        pre = record.get("pre_kill_snapshot") if isinstance(record.get("pre_kill_snapshot"), dict) else {}
        post = record.get("post_restart_snapshot") if isinstance(record.get("post_restart_snapshot"), dict) else {}
        phase_resources = [
            phase.get("resources")
            for phase in record.get("phases", [])
            if isinstance(phase, dict)
            and isinstance(phase.get("resources"), dict)
            and phase.get("resources", {}).get("peak_rss_kib") is not None
        ]
        peak_rss = max((r["peak_rss_kib"] for r in phase_resources), default=None)
        cpu = sum((r.get("cpu_seconds_delta") or 0.0) for r in phase_resources)
        setup_driver = record.get("setup_driver") if isinstance(record.get("setup_driver"), dict) else {}
        setup_report = setup_driver.get("report") if isinstance(setup_driver.get("report"), dict) else {}
        runs.append(
            {
                "raw_file": raw_rel,
                "label": record.get("label"),
                "room": record.get("room"),
                "healthy": evaluation.get("healthy"),
                "unhealthy_reasons": evaluation.get("unhealthy_reasons"),
                "pre_version": pre.get("version"),
                "post_version": post.get("version"),
                "version_equal": checks.get("version_equal"),
                "owners_equal": checks.get("owners_equal"),
                "stockpiles_equal": checks.get("stockpiles_equal"),
                "proposals_equal": checks.get("proposals_equal"),
                "nonzero_activity": checks.get("nonzero_activity"),
                "setup_ok": setup_report.get("ok"),
                "setup_commands": (setup_report.get("commands") or {}).get("commands_total")
                if isinstance(setup_report.get("commands"), dict)
                else None,
                "setup_latency_p95_ms": (
                    (setup_report.get("commands") or {}).get("latency_ms") or {}
                ).get("p95")
                if isinstance(setup_report.get("commands"), dict)
                else None,
                "setup_rejection_rate": (setup_report.get("commands") or {}).get(
                    "rejection_rate"
                )
                if isinstance(setup_report.get("commands"), dict)
                else None,
                "server_peak_rss_kib_max": peak_rss,
                "server_peak_rss_mib_max": round(peak_rss / 1024.0, 3)
                if peak_rss is not None
                else None,
                "server_cpu_seconds_total": round(cpu, 4) if phase_resources else None,
                "driver_duration_ms": record.get("duration_ms"),
            }
        )
    return {
        "status": "measured",
        "skipped": False,
        "kind": "recovery",
        "repetitions_measured": len(runs),
        "version_equal_all": all(run.get("version_equal") is True for run in runs),
        "owners_equal_all": all(run.get("owners_equal") is True for run in runs),
        "balances_equal_all": all(run.get("stockpiles_equal") is True for run in runs),
        "proposals_equal_all": all(run.get("proposals_equal") is True for run in runs),
        "pre_versions": [run.get("pre_version") for run in runs],
        "post_versions": [run.get("post_version") for run in runs],
        "healthy": len(all_reasons) == 0,
        "unhealthy_reasons": sorted(all_reasons),
        "runs": runs,
    }


def write_summary_csv(path: Path, summary: dict[str, Any]) -> None:
    fieldnames = [
        "scenario",
        "step",
        "status",
        "interval_ms",
        "nominal_commands_per_s",
        "repetitions",
        "latency_p50_ms",
        "latency_p95_ms",
        "latency_p99_ms",
        "latency_samples_total",
        "target_commands_per_s",
        "achieved_commands_per_s_mean",
        "achieved_ratio_min",
        "commands_total",
        "rejections_total",
        "rejection_rate",
        "expected_rejection_rate",
        "unexpected_rejection_rate",
        "timeouts_total",
        "protocol_errors_total",
        "reconnects_total",
        "convergence_all",
        "server_peak_rss_kib_max",
        "server_peak_rss_mib_max",
        "server_cpu_seconds_max",
        "server_cpu_seconds_mean",
        "slow_reader_evicted_repetitions",
        "metrics_available_all",
        "recovery_pre_version",
        "recovery_post_version",
        "version_equal",
        "owners_equal",
        "balances_equal",
        "proposals_equal",
        "healthy",
        "unhealthy_reasons",
    ]
    rows: list[dict[str, Any]] = []
    for scenario in ("mixed", "slow_reader"):
        scenario_data = summary["scenarios"].get(scenario)
        if not scenario_data:
            continue
        for step in scenario_data["steps"]:
            rows.append(
                {
                    "scenario": scenario,
                    "step": f"interval-{step['interval_ms']}",
                    "status": "measured",
                    "interval_ms": step["interval_ms"],
                    "nominal_commands_per_s": step["nominal_commands_per_s"],
                    "repetitions": step["repetitions_measured"],
                    "latency_p50_ms": step["latency_p50_ms"],
                    "latency_p95_ms": step["latency_p95_ms"],
                    "latency_p99_ms": step["latency_p99_ms"],
                    "latency_samples_total": step["latency_samples_total"],
                    "target_commands_per_s": step["target_commands_per_s"],
                    "achieved_commands_per_s_mean": step["achieved_commands_per_s_mean"],
                    "achieved_ratio_min": step["achieved_ratio_min"],
                    "commands_total": step["commands_total"],
                    "rejections_total": step["rejections_total"],
                    "rejection_rate": step["rejection_rate"],
                    "expected_rejection_rate": step["expected_rejection_rate"],
                    "unexpected_rejection_rate": step["unexpected_rejection_rate"],
                    "timeouts_total": step["timeouts_total"],
                    "protocol_errors_total": step["protocol_errors_total"],
                    "reconnects_total": step["reconnects_total"],
                    "convergence_all": step["convergence_all"],
                    "server_peak_rss_kib_max": step["server_peak_rss_kib_max"],
                    "server_peak_rss_mib_max": step["server_peak_rss_mib_max"],
                    "server_cpu_seconds_max": step["server_cpu_seconds_max"],
                    "server_cpu_seconds_mean": step["server_cpu_seconds_mean"],
                    "slow_reader_evicted_repetitions": step.get(
                        "slow_reader_evicted_repetitions"
                    ),
                    "metrics_available_all": step["metrics_available_all"],
                    "healthy": step["healthy"],
                    "unhealthy_reasons": "; ".join(step["unhealthy_reasons"]),
                }
            )
    recovery = summary["scenarios"].get("recovery")
    if recovery:
        if recovery.get("skipped"):
            rows.append(
                {
                    "scenario": "recovery",
                    "step": "recovery",
                    "status": "skipped",
                    "healthy": "",
                    "unhealthy_reasons": recovery.get("reason", ""),
                }
            )
        else:
            for run in recovery.get("runs", []):
                rows.append(
                    {
                        "scenario": "recovery",
                        "step": run.get("label"),
                        "status": "measured",
                        "repetitions": 1,
                        "recovery_pre_version": run.get("pre_version"),
                        "recovery_post_version": run.get("post_version"),
                        "version_equal": run.get("version_equal"),
                        "owners_equal": run.get("owners_equal"),
                        "balances_equal": run.get("stockpiles_equal"),
                        "proposals_equal": run.get("proposals_equal"),
                        "server_peak_rss_kib_max": run.get("server_peak_rss_kib_max"),
                        "server_peak_rss_mib_max": run.get("server_peak_rss_mib_max"),
                        "server_cpu_seconds_max": run.get("server_cpu_seconds_total"),
                        "healthy": run.get("healthy"),
                        "unhealthy_reasons": "; ".join(run.get("unhealthy_reasons") or []),
                    }
                )
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            rendered = {}
            for key in fieldnames:
                value = row.get(key)
                if isinstance(value, bool):
                    value = "true" if value else "false"
                elif isinstance(value, float):
                    value = f"{value:.4f}"
                elif value is None:
                    value = ""
                rendered[key] = value
            writer.writerow(rendered)


def nice_max(value: float | None) -> float:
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


def format_num(value: float | None) -> str:
    if value is None:
        return ""
    if abs(value) >= 100:
        return f"{value:.0f}"
    if abs(value) >= 10:
        return f"{value:.1f}"
    return f"{value:.2f}"


SERIES_COLORS = [
    "#1f77b4",
    "#d62728",
    "#2ca02c",
    "#9467bd",
    "#ff7f0e",
    "#17becf",
    "#7f7f7f",
]


def svg_line_chart(
    path: Path,
    title: str,
    x_label: str,
    y_label: str,
    x_values: list[float],
    series: dict[str, list[float | None]],
    *,
    reference_lines: list[dict[str, Any]] | None = None,
    note: str | None = None,
) -> None:
    width, height = 900, 470
    left, right, top, bottom = 82, 245, 46, 68
    plot_w = width - left - right
    plot_h = height - top - bottom
    reference_lines = reference_lines or []
    all_y: list[float] = []
    for values in series.values():
        for value in values:
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                all_y.append(float(value))
    for reference in reference_lines:
        value = reference.get("y")
        if isinstance(value, (int, float)):
            all_y.append(float(value))
    y_max = nice_max(max(all_y) if all_y else 1.0)
    y_min = 0.0
    if x_values:
        x_min = min(x_values)
        x_max = max(x_values)
        if x_max == x_min:
            x_max = x_min + 1.0
    else:
        x_min, x_max = 0.0, 1.0

    def sx(x: float) -> float:
        return left + (x - x_min) / (x_max - x_min) * plot_w

    def sy(y: float) -> float:
        return top + plot_h - (y - y_min) / (y_max - y_min) * plot_h

    parts: list[str] = []
    parts.append(
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}">'
    )
    parts.append('<rect width="100%" height="100%" fill="#ffffff"/>')
    parts.append(
        f'<text x="{left}" y="25" font-family="sans-serif" font-size="16" '
        f'font-weight="bold" fill="#111">{escape(title)}</text>'
    )
    if note:
        parts.append(
            f'<text x="{left}" y="{height - 14}" font-family="sans-serif" font-size="11" '
            f'fill="#555">{escape(note)}</text>'
        )
    y_ticks = 5
    for index in range(y_ticks + 1):
        value = y_min + (y_max - y_min) * index / y_ticks
        y = sy(value)
        parts.append(
            f'<line x1="{left}" y1="{y:.2f}" x2="{left + plot_w}" y2="{y:.2f}" '
            f'stroke="#e6e6e6" stroke-width="1"/>'
        )
        parts.append(
            f'<text x="{left - 8}" y="{y + 4:.2f}" text-anchor="end" '
            f'font-family="sans-serif" font-size="11" fill="#333">{escape(format_num(value))}</text>'
        )
    x_ticks = 5
    for index in range(x_ticks + 1):
        value = x_min + (x_max - x_min) * index / x_ticks
        x = sx(value)
        parts.append(
            f'<line x1="{x:.2f}" y1="{top}" x2="{x:.2f}" y2="{top + plot_h}" '
            f'stroke="#f0f0f0" stroke-width="1"/>'
        )
        parts.append(
            f'<text x="{x:.2f}" y="{top + plot_h + 20}" text-anchor="middle" '
            f'font-family="sans-serif" font-size="11" fill="#333">{escape(format_num(value))}</text>'
        )
    parts.append(
        f'<line x1="{left}" y1="{top}" x2="{left}" y2="{top + plot_h}" '
        f'stroke="#333" stroke-width="1.2"/>'
    )
    parts.append(
        f'<line x1="{left}" y1="{top + plot_h}" x2="{left + plot_w}" y2="{top + plot_h}" '
        f'stroke="#333" stroke-width="1.2"/>'
    )
    parts.append(
        f'<text x="{left + plot_w / 2:.2f}" y="{height - 38}" text-anchor="middle" '
        f'font-family="sans-serif" font-size="13" fill="#111">{escape(x_label)}</text>'
    )
    parts.append(
        f'<text x="18" y="{top + plot_h / 2:.2f}" text-anchor="middle" '
        f'font-family="sans-serif" font-size="13" fill="#111" '
        f'transform="rotate(-90 18 {top + plot_h / 2:.2f})">{escape(y_label)}</text>'
    )
    for reference in reference_lines:
        value = reference.get("y")
        if not isinstance(value, (int, float)):
            continue
        py = sy(float(value))
        if top <= py <= top + plot_h:
            color = reference.get("color", "#cc0000")
            dash = reference.get("dash", "6 4")
            label = reference.get("label", "reference")
            parts.append(
                f'<line x1="{left}" y1="{py:.2f}" x2="{left + plot_w}" y2="{py:.2f}" '
                f'stroke="{color}" stroke-width="1.3" stroke-dasharray="{dash}"/>'
            )
            parts.append(
                f'<text x="{left + 6}" y="{py - 5:.2f}" font-family="sans-serif" '
                f'font-size="11" fill="{color}">{escape(str(label))}</text>'
            )
    legend_x = left + plot_w + 20
    legend_y = top + 8
    for index, (label, values) in enumerate(series.items()):
        color = SERIES_COLORS[index % len(SERIES_COLORS)]
        points = []
        for x_value, y_value in zip(x_values, values):
            if isinstance(y_value, (int, float)) and not isinstance(y_value, bool):
                points.append((sx(float(x_value)), sy(float(y_value)), float(x_value), float(y_value)))
        if len(points) >= 2:
            poly = " ".join(f"{px:.2f},{py:.2f}" for px, py, _, _ in points)
            parts.append(
                f'<polyline points="{poly}" fill="none" stroke="{color}" stroke-width="2"/>'
            )
        for px, py, _, y_value in points:
            parts.append(
                f'<circle cx="{px:.2f}" cy="{py:.2f}" r="3" fill="{color}">'
                f'<title>{escape(label)}: {escape(format_num(y_value))}</title></circle>'
            )
        legend_y_current = legend_y + index * 20
        parts.append(
            f'<line x1="{legend_x}" y1="{legend_y_current}" x2="{legend_x + 20}" '
            f'y2="{legend_y_current}" stroke="{color}" stroke-width="2.5"/>'
        )
        parts.append(
            f'<text x="{legend_x + 27}" y="{legend_y_current + 4}" font-family="sans-serif" '
            f'font-size="11" fill="#222">{escape(label)}</text>'
        )
    parts.append("</svg>")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(parts) + "\n", encoding="utf-8")


def render_charts(charts_dir: Path, summary: dict[str, Any], args: argparse.Namespace) -> list[str]:
    charts_dir.mkdir(parents=True, exist_ok=True)
    generated: list[str] = []
    note_base = (
        f"seed={args.seed}, warmups={args.warmups}, reps={args.repetitions}; "
        f"x is nominal offered commands/s (2 players); "
        f"budgets p95<={args.p95_budget_ms:g}ms, ratio>={args.min_achieved_ratio:g}"
    )
    for scenario in LOAD_SCENARIOS:
        scenario_data = summary["scenarios"].get(scenario)
        if not scenario_data or not scenario_data.get("steps"):
            continue
        steps = sorted(
            scenario_data["steps"], key=lambda step: step["nominal_commands_per_s"]
        )
        x_values = [step["nominal_commands_per_s"] for step in steps]
        for quant_key, quant_label in (
            ("latency_p50_ms", "p50"),
            ("latency_p95_ms", "p95"),
            ("latency_p99_ms", "p99"),
        ):
            values = [step.get(quant_key) for step in steps]
            filename = f"latency_{quant_label}_{scenario}.svg"
            refs = []
            if quant_label == "p95":
                refs.append(
                    {
                        "y": args.p95_budget_ms,
                        "color": "#cc0000",
                        "label": f"p95 budget = {args.p95_budget_ms:g} ms",
                    }
                )
            svg_line_chart(
                charts_dir / filename,
                f"{scenario}: command latency {quant_label} vs offered load",
                "Nominal offered load (commands/s)",
                "Latency (ms)",
                x_values,
                {"latency": values},
                reference_lines=refs,
                note=note_base,
            )
            generated.append(filename)
        svg_line_chart(
            charts_dir / f"throughput_{scenario}.svg",
            f"{scenario}: achieved vs target throughput",
            "Nominal offered load (commands/s)",
            "Throughput (commands/s)",
            x_values,
            {
                "achieved_mean": [step.get("achieved_commands_per_s_mean") for step in steps],
                "target": [step.get("target_commands_per_s") for step in steps],
            },
            note=note_base,
        )
        generated.append(f"throughput_{scenario}.svg")
        svg_line_chart(
            charts_dir / f"rejection_rate_{scenario}.svg",
            f"{scenario}: rejection rates vs offered load",
            "Nominal offered load (commands/s)",
            "Rejection rate (fraction)",
            x_values,
            {
                "total_rejection": [step.get("rejection_rate") for step in steps],
                "unexpected_rejection": [
                    step.get("unexpected_rejection_rate") for step in steps
                ],
            },
            reference_lines=[
                {
                    "y": args.max_rejection_rate,
                    "color": "#cc0000",
                    "label": f"total rejection limit = {args.max_rejection_rate:g}",
                }
            ],
            note=note_base,
        )
        generated.append(f"rejection_rate_{scenario}.svg")
        svg_line_chart(
            charts_dir / f"resources_{scenario}.svg",
            f"{scenario}: server peak RSS vs offered load",
            "Nominal offered load (commands/s)",
            "Peak RSS (MiB)",
            x_values,
            {
                "server_peak_rss_mib": [
                    step.get("server_peak_rss_mib_max") for step in steps
                ]
            },
            note=note_base,
        )
        generated.append(f"resources_{scenario}.svg")
    return generated


def parse_csv_list(raw: str, name: str) -> list[str]:
    values = [part.strip() for part in raw.split(",") if part.strip()]
    if not values:
        raise SystemExit(f"--{name}: expected at least one value")
    return values


def parse_intervals(raw: str) -> list[int]:
    values = []
    for item in parse_csv_list(raw, "intervals-ms"):
        try:
            value = int(item)
        except ValueError as exc:
            raise SystemExit(f"--intervals-ms: {item!r} is not an integer") from exc
        if value <= 0:
            raise SystemExit("--intervals-ms: values must be positive integers")
        values.append(value)
    return sorted(set(values), reverse=True)


def parse_scenarios(raw: str) -> list[str]:
    values: list[str] = []
    for item in parse_csv_list(raw, "scenarios"):
        if item not in SCENARIOS:
            raise SystemExit(
                f"--scenarios: unknown scenario {item!r}; choose from {', '.join(SCENARIOS)}"
            )
        if item not in values:
            values.append(item)
    return values


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Run a bounded seeded real-WebSocket load campaign against isolated "
            "formicarium server processes. Writes raw JSON, summary.json, summary.csv "
            "and SVG charts."
        )
    )
    parser.add_argument(
        "--profile",
        choices=sorted(PROFILES),
        default="smoke",
        help="smoke (bounded under 30s) or full (default: smoke)",
    )
    parser.add_argument("--scenarios", default=None, help="mixed,slow_reader,recovery")
    parser.add_argument("--intervals-ms", default=None, help="comma-separated command intervals in ms")
    parser.add_argument("--duration-ms", type=int, default=None)
    parser.add_argument("--slow-duration-ms", type=int, default=None)
    parser.add_argument("--recovery-duration-ms", type=int, default=None)
    parser.add_argument("--recovery-interval-ms", type=int, default=100)
    parser.add_argument("--warmups", type=int, default=None)
    parser.add_argument("--repetitions", type=int, default=None)
    parser.add_argument("--recovery-repetitions", type=int, default=None)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--slow-burst-commands", type=int, default=None)
    parser.add_argument("--slow-rcvbuf", type=int, default=4096)
    parser.add_argument("--max-commands-per-client", type=int, default=0)
    parser.add_argument("--command-timeout-ms", type=int, default=2000)
    parser.add_argument("--connect-timeout-ms", type=int, default=3000)
    parser.add_argument("--convergence-timeout-ms", type=int, default=1500)
    parser.add_argument("--snapshot-timeout-ms", type=int, default=3000)
    parser.add_argument("--step-timeout-s", type=float, default=12.0)
    # Covers the server's bounded wait for a stale PostgreSQL advisory lock (15 s).
    parser.add_argument("--server-start-timeout-ms", type=float, default=20000.0)
    parser.add_argument("--metrics-timeout-ms", type=float, default=1500.0)
    parser.add_argument("--durability-settle-ms", type=float, default=0.0)
    parser.add_argument("--p95-budget-ms", type=float, default=250.0)
    # Total rejections are dominated by intentional conflicts on a 16-region map
    # that fills up during each run, so they are reported but do not decide
    # saturation unless a stricter value is passed explicitly.
    parser.add_argument("--max-rejection-rate", type=float, default=1.0)
    parser.add_argument("--max-unexpected-rejection-rate", type=float, default=0.01)
    parser.add_argument("--min-achieved-ratio", type=float, default=0.70)
    parser.add_argument("--max-timeouts", type=int, default=0)
    parser.add_argument("--max-server-rss-mib", type=float, default=0.0)
    parser.add_argument("--allow-missing-metrics", action="store_true")
    parser.add_argument("--no-reconnect", action="store_true")
    parser.add_argument("--require-durable", action="store_true")
    parser.add_argument(
        "--binary", default="target/release/server", help="server binary path (default: target/release/server)"
    )
    parser.add_argument(
        "--output-dir",
        default=str(Path(__file__).resolve().parent),
        help="directory for raw/, logs/, charts/, summary.json and summary.csv",
    )
    parser.add_argument("--build", action="store_true", help="build the server release binary first")
    return parser


def main(argv: list[str]) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    profile = PROFILES[args.profile]
    for key, value in (
        ("scenarios", profile["scenarios"]),
        ("intervals_ms", profile["intervals_ms"]),
        ("duration_ms", profile["duration_ms"]),
        ("slow_duration_ms", profile["slow_duration_ms"]),
        ("recovery_duration_ms", profile["recovery_duration_ms"]),
        ("warmups", profile["warmups"]),
        ("repetitions", profile["repetitions"]),
        ("recovery_repetitions", profile["recovery_repetitions"]),
        ("slow_burst_commands", profile["slow_burst_commands"]),
    ):
        if getattr(args, key) is None:
            setattr(args, key, value)
    if args.seed < 0:
        raise SystemExit("--seed must be >= 0")
    if args.duration_ms < 1 or args.slow_duration_ms < 1 or args.recovery_duration_ms < 1:
        raise SystemExit("durations must be positive")
    if args.warmups < 0 or args.repetitions < 1 or args.recovery_repetitions < 1:
        raise SystemExit("warmups must be >=0, repetitions >=1")
    if args.command_timeout_ms < 1 or args.connect_timeout_ms < 1:
        raise SystemExit("timeouts must be positive")
    if args.step_timeout_s <= 0 or args.server_start_timeout_ms <= 0:
        raise SystemExit("timeouts must be positive")
    if not (0 < args.max_rejection_rate <= 1) or not (0 <= args.max_unexpected_rejection_rate <= 1):
        raise SystemExit("rejection thresholds must be between 0 and 1")
    if not (0 <= args.min_achieved_ratio <= 1):
        raise SystemExit("--min-achieved-ratio must be between 0 and 1")
    if args.p95_budget_ms <= 0:
        raise SystemExit("--p95-budget-ms must be positive")
    if args.slow_rcvbuf < 0 or args.slow_burst_commands < 0 or args.max_commands_per_client < 0:
        raise SystemExit("slow reader and max command options must be >= 0")
    if args.recovery_interval_ms < 1:
        raise SystemExit("--recovery-interval-ms must be positive")
    args.scenario_list = parse_scenarios(args.scenarios)
    args.interval_list = parse_intervals(args.intervals_ms)
    args.reconnect = not args.no_reconnect
    args.durable_configured = bool(os.environ.get("FORMICARIUM_DATABASE_URL"))
    if args.require_durable and not args.durable_configured:
        raise SystemExit(
            "--require-durable was set but FORMICARIUM_DATABASE_URL is not present in the environment"
        )

    script_path = Path(__file__).resolve()
    repo_root = repo_root_for(script_path)
    driver_path = script_path.parent / "driver.py"
    driver_display = str(driver_path.relative_to(repo_root))
    binary_path = Path(args.binary)
    if not binary_path.is_absolute():
        binary_path = repo_root / binary_path
    try:
        binary_display = str(binary_path.relative_to(repo_root))
    except ValueError:
        binary_display = str(binary_path)

    out_dir = Path(args.output_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    for stale in (out_dir / "raw", out_dir / "charts", out_dir / "logs"):
        if stale.exists():
            shutil.rmtree(stale)
    (out_dir / "raw").mkdir(parents=True, exist_ok=True)
    (out_dir / "charts").mkdir(parents=True, exist_ok=True)
    (out_dir / "logs").mkdir(parents=True, exist_ok=True)

    build_record = None
    if args.build:
        build_cmd = ["mise", "x", "--", "cargo", "build", "--release", "-p", "server", "--locked"]
        print("building server: " + " ".join(build_cmd), file=sys.stderr)
        build = run_capture(build_cmd, repo_root, timeout=600)
        build_record = {
            "command": build_cmd,
            "returncode": build.get("returncode"),
            "duration_ms": build.get("duration_ms"),
            "stderr_tail": build.get("stderr", "")[-4000:],
        }
        if build.get("returncode") != 0:
            print(build.get("stderr", ""), file=sys.stderr)
            raise SystemExit("failed to build server")
    if not binary_path.exists():
        raise SystemExit(
            f"server binary not found: {binary_display}; build it with "
            "`mise x -- cargo build --release -p server --locked` or pass --build"
        )
    if not driver_path.exists():
        raise SystemExit(f"driver not found: {driver_path}")

    metadata = collect_metadata(
        repo_root, binary_path, binary_display, args.durable_configured
    )
    if build_record is not None:
        metadata["build"] = build_record

    campaign_nonce = uuid.uuid4().hex[:12]
    run_counter = 0
    scenario_outputs: dict[str, Any] = {}
    raw_refs_all: list[str] = []

    for scenario in args.scenario_list:
        if scenario in LOAD_SCENARIOS:
            steps = []
            for interval_ms in args.interval_list:
                step_dir_records: list[tuple[dict[str, Any], str]] = []
                for warm_idx in range(1, args.warmups + 1):
                    run_counter += 1
                    print(
                        f"running scenario={scenario} interval_ms={interval_ms} "
                        f"warmup {warm_idx}/{args.warmups}",
                        file=sys.stderr,
                    )
                    execute_load_run(
                        repo_root,
                        driver_display,
                        binary_path,
                        binary_display,
                        args,
                        scenario=scenario,
                        interval_ms=interval_ms,
                        phase="warmup",
                        label=f"warmup-{warm_idx}",
                        seed=args.seed,
                        campaign_nonce=campaign_nonce,
                        run_counter=run_counter,
                        out_dir=out_dir,
                    )
                for rep in range(1, args.repetitions + 1):
                    run_counter += 1
                    print(
                        f"running scenario={scenario} interval_ms={interval_ms} "
                        f"repetition {rep}/{args.repetitions}",
                        file=sys.stderr,
                    )
                    record, raw_rel = execute_load_run(
                        repo_root,
                        driver_display,
                        binary_path,
                        binary_display,
                        args,
                        scenario=scenario,
                        interval_ms=interval_ms,
                        phase="measured",
                        label=f"run-{rep}",
                        seed=args.seed,
                        campaign_nonce=campaign_nonce,
                        run_counter=run_counter,
                        out_dir=out_dir,
                    )
                    step_dir_records.append((record, raw_rel))
                    raw_refs_all.append(raw_rel)
                step = aggregate_load_step(
                    step_dir_records, scenario, interval_ms, args
                )
                steps.append(step)

            ordered = sorted(steps, key=lambda s: s["interval_ms"], reverse=True)
            first_unhealthy = None
            for step in ordered:
                if not step.get("healthy"):
                    first_unhealthy = {
                        "interval_ms": step["interval_ms"],
                        "nominal_commands_per_s": step["nominal_commands_per_s"],
                        "reasons": step.get("unhealthy_reasons", []),
                    }
                    break
            lower_bound = first_unhealthy is None and bool(steps)
            if lower_bound:
                max_load = max(steps, key=lambda s: s["nominal_commands_per_s"])
                limit_note = (
                    "No tested step crossed the declared unhealthy criteria; this is only "
                    f"a lower bound on capacity up to interval_ms={max_load['interval_ms']} "
                    f"({max_load['nominal_commands_per_s']} nominal commands/s)."
                )
            else:
                limit_note = (
                    "At least one tested step crossed the declared unhealthy criteria; "
                    "see first_unhealthy in increasing-load order."
                )
            scenario_outputs[scenario] = {
                "interval_steps_ms": args.interval_list,
                "steps": steps,
                "first_unhealthy": first_unhealthy,
                "lower_bound": lower_bound,
                "limit_note": limit_note,
            }
        elif scenario == "recovery":
            recovery_records: list[tuple[dict[str, Any], str]] = []
            reps = 1 if not args.durable_configured else args.recovery_repetitions
            for rep in range(1, reps + 1):
                run_counter += 1
                if args.durable_configured:
                    print(
                        f"running scenario=recovery repetition {rep}/{reps}",
                        file=sys.stderr,
                    )
                else:
                    print(
                        "skipping scenario=recovery: FORMICARIUM_DATABASE_URL not set",
                        file=sys.stderr,
                    )
                record, raw_rel = execute_recovery_run(
                    repo_root,
                    driver_display,
                    binary_display,
                    args,
                    label=f"run-{rep}",
                    seed=args.seed,
                    campaign_nonce=campaign_nonce,
                    run_counter=run_counter,
                    out_dir=out_dir,
                )
                recovery_records.append((record, raw_rel))
                raw_refs_all.append(raw_rel)
            scenario_outputs["recovery"] = aggregate_recovery(recovery_records, args)

    criteria = {
        "unhealthy_if_any": [
            "driver execution timeout, nonzero exit, missing report, or setup error",
            "conflict pair, proposal acceptance, proposal rejection, reconnect, active convergence, or fresh-snapshot check failed",
            "protocol errors or version regressions > 0",
            "slow_reader reconnect failed or slow spectator disconnected unexpectedly",
            f"command timeouts > {args.max_timeouts}",
            f"total rejection rate > {args.max_rejection_rate:g}",
            f"unexpected rejection rate > {args.max_unexpected_rejection_rate:g}",
            f"aggregated p95 latency > {args.p95_budget_ms:g} ms",
            f"minimum achieved/target throughput ratio < {args.min_achieved_ratio:g}",
            "metrics endpoint unavailable (unless --allow-missing-metrics)",
            (
                f"server peak RSS > {args.max_server_rss_mib:g} MiB"
                if args.max_server_rss_mib > 0
                else "server RSS threshold disabled (--max-server-rss-mib 0)"
            ),
        ],
        "aggregation": (
            "per-run latencies are summarized with nearest-rank; run p50/p95/p99 are "
            "aggregated across repetitions with nearest-rank; totals are summed, "
            "min achieved ratio and max resource usage are reported; any unhealthy "
            "repetition marks the step unhealthy"
        ),
        "lower_bound_rule": (
            "if no measured step is unhealthy for a load scenario, first_unhealthy is "
            "null and the result is only a lower bound on capacity at the tested maximum load"
        ),
        "rejection_note": (
            "total rejection rate includes intentional conflicts/rejections; unexpected "
            "rejection rate excludes planned errors and allowed race conflicts"
        ),
        "slow_reader_note": (
            "the slow spectator stalls reads with a small receive buffer while updates "
            "broadcast; eviction is recorded when observed via close or server metrics, "
            "and reconnect must converge to the fast observer"
        ),
        "recovery_note": (
            "recovery requires FORMICARIUM_DATABASE_URL provided externally; it kills "
            "the isolated server with SIGKILL, restarts on the same address and verifies "
            "exact version, region ownership, private stockpiles and pending proposals"
        ),
    }
    load_scenarios_present = [
        scenario for scenario in LOAD_SCENARIOS if scenario in scenario_outputs
    ]
    top_first_unhealthy = {
        scenario: scenario_outputs[scenario].get("first_unhealthy")
        for scenario in load_scenarios_present
    }
    top_lower_bound = (
        all(scenario_outputs[scenario].get("lower_bound") for scenario in load_scenarios_present)
        if load_scenarios_present
        else False
    )
    summary: dict[str, Any] = {
        "schema": "formicarium-game-server-load-campaign-v1",
        "generated_at_utc": utc_now(),
        "metadata": metadata,
        "config": {
            "profile": args.profile,
            "scenarios": args.scenario_list,
            "interval_steps_ms": args.interval_list,
            "seed": args.seed,
            "duration_ms": args.duration_ms,
            "slow_duration_ms": args.slow_duration_ms,
            "recovery_duration_ms": args.recovery_duration_ms,
            "recovery_interval_ms": args.recovery_interval_ms,
            "warmups": args.warmups,
            "repetitions": args.repetitions,
            "recovery_repetitions": args.recovery_repetitions,
            "slow_burst_commands": args.slow_burst_commands,
            "slow_rcvbuf": args.slow_rcvbuf,
            "max_commands_per_client": args.max_commands_per_client,
            "command_timeout_ms": args.command_timeout_ms,
            "connect_timeout_ms": args.connect_timeout_ms,
            "convergence_timeout_ms": args.convergence_timeout_ms,
            "snapshot_timeout_ms": args.snapshot_timeout_ms,
            "step_timeout_s": args.step_timeout_s,
            "server_start_timeout_ms": args.server_start_timeout_ms,
            "metrics_timeout_ms": args.metrics_timeout_ms,
            "durability_settle_ms": args.durability_settle_ms,
            "thresholds": {
                "p95_budget_ms": args.p95_budget_ms,
                "max_rejection_rate": args.max_rejection_rate,
                "max_unexpected_rejection_rate": args.max_unexpected_rejection_rate,
                "min_achieved_ratio": args.min_achieved_ratio,
                "max_timeouts": args.max_timeouts,
                "max_server_rss_mib": args.max_server_rss_mib,
                "allow_missing_metrics": args.allow_missing_metrics,
                "require_durable": args.require_durable,
            },
            "server_environment": server_environment(),
            "server_command_template": [
                binary_display,
                "--demo",
                "--addr",
                "127.0.0.1:<PORT>",
                "--tick-interval-ms",
                str(TICK_INTERVAL_MS),
                "--bots",
                "--bot-interval-ms",
                str(BOT_INTERVAL_MS),
            ],
            "driver_command_template": [
                PYTHON_DISPLAY,
                driver_display,
                "--base-url",
                "http://127.0.0.1:<PORT>",
                "--room",
                "<unique-alphanumeric-room>",
                "--scenario",
                "<mixed|slow_reader|snapshot>",
                "--seed",
                str(args.seed),
                "--duration-ms",
                "<duration-ms>",
                "--interval-ms",
                "<interval-ms>",
            ],
            "database_backend": metadata["database_backend"],
            "database_url_recorded": False,
        },
        "criteria": criteria,
        "scenarios": scenario_outputs,
        "first_unhealthy": top_first_unhealthy,
        "lower_bound": top_lower_bound,
        "raw_files": raw_refs_all,
    }
    summary_json_path = out_dir / "summary.json"
    summary_csv_path = out_dir / "summary.csv"
    charts = render_charts(out_dir / "charts", summary, args)
    summary["charts"] = charts
    write_json(summary_json_path, summary)
    write_summary_csv(summary_csv_path, summary)

    print(f"wrote {summary_json_path}", file=sys.stderr)
    print(f"wrote {summary_csv_path}", file=sys.stderr)
    print(f"wrote {len(charts)} SVG charts in {out_dir / 'charts'}", file=sys.stderr)
    print(
        "lower_bound="
        + str(top_lower_bound).lower()
        + " first_unhealthy="
        + json.dumps(top_first_unhealthy, sort_keys=True),
        file=sys.stderr,
    )
    if scenario_outputs.get("recovery", {}).get("skipped"):
        print("recovery=skipped (durable backend not configured)", file=sys.stderr)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except KeyboardInterrupt:
        print("interrupted", file=sys.stderr)
        sys.exit(130)
