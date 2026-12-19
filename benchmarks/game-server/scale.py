#!/usr/bin/env python3
"""Multi-room scale scenario for the Formicarium session server.

One server process (the same command as run.py: demo mode, 500 ms ticks and
bots) holds ROOMS rooms. Each room gets two player connections, SPECTATORS fast
spectators and one slow reader:

- each player sends seeded commands at a paced rate with up to WINDOW in
  flight: it answers proposals addressed to it (30 % accept, 70 % reject) and
  otherwise proposes a small transfer to the other player. Claims are left to
  run.py; a 16-region map fills within seconds and then only yields conflicts;
- fast spectators read every update and must see contiguous versions, never be
  closed and catch up with a fresh snapshot after the load;
- the slow reader reads its snapshot and then stops reading. It advertises a
  small TCP MSS, so the server's send buffer for it stays small (on loopback the
  kernel otherwise buffers about 1.8 MB, some 12,800 updates, before the server
  sees any backpressure). It must be evicted: the client sees its socket close
  and `atlas_evictions_total` grows by exactly one per room.

Rooms are spread over driver worker processes so that the Python client is not
the bottleneck; each worker reports its CPU use, and a step where a worker used
90 % of a core or more is flagged as driver-bound (a lower bound).

The thresholds are those of run.py (p95, unexpected rejections, achieved ratio,
timeouts, protocol errors) plus the correctness checks above. Outputs go to
--output-dir: raw/<step>.json, summary.json, summary.csv and charts/*.svg.

FORMICARIUM_DATABASE_URL is inherited from the environment when set (each step
then uses its own schema) and is never printed or stored.

Usage:
  mise x -- python3 benchmarks/game-server/scale.py --output-dir DIR \\
      [--rooms 1,4,16,64] [--room-rates 100,400] [--duration-s 5] [--require-durable]
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import json
import os
import random
import resource
import subprocess
import sys
import time
from collections import Counter, deque
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from driver import make_room_name, nearest_rank  # noqa: E402
from run import (  # noqa: E402
    BENCHMARK_SERVER_ENV,
    ProcessMonitor,
    ServerProcess,
    collect_metadata,
    create_room,
    fetch_metrics,
    metrics_delta,
    repo_root_for,
    reserve_port,
    run_schema,
    server_environment,
    svg_line_chart,
    utc_now,
    write_json,
)
from wire import ConnectionClosed, WebSocketConnection, WebSocketError  # noqa: E402

SCHEMA = "formicarium-game-server-scale-v1"
EXPECTED_CODES = ("conflict", "insufficient_resources")
# Rooms x (players + spectators + slow reader) must fit; recorded in the summary.
SCALE_SERVER_ENV = {"FORMICARIUM_CONNECTIONS": "4096"}


# --------------------------------------------------------------------------
# Driver worker (runs in its own process)
# --------------------------------------------------------------------------


def ws_url(base: str, room: str, role: str, player: int | None = None) -> str:
    url = base.replace("http://", "ws://") + f"/ws?room={room}&role={role}"
    return url + (f"&id={player}" if player else "")


def update_version(text: str) -> int | None:
    """Version of an update frame without a full JSON parse (serde writes
    type, protocol, version in that order)."""
    if not text.startswith('{"type":"update"'):
        return None
    start = text.find('"version":') + 10
    end = start
    while text[end].isdigit():
        end += 1
    return int(text[start:end])


class Player:
    def __init__(self, cfg: dict[str, Any], room: str, me: int, rng: random.Random):
        self.cfg, self.room, self.me, self.other, self.rng = cfg, room, me, 3 - me, rng
        self.ws: WebSocketConnection | None = None
        self.pending: dict[str, tuple[str, float]] = {}
        self.fifo: dict[str, deque[str]] = {"propose_transfer": deque(), "claim": deque()}
        self.answers: dict[int, str] = {}
        self.incoming: deque[int] = deque()
        self.latencies: list[float] = []
        self.outcomes: Counter[str] = Counter()
        self.codes: Counter[str] = Counter()
        self.sent = 0
        self.seq = 0
        self.version = 0
        self.protocol_errors: list[str] = []
        self.closed: str | None = None
        self.slot = asyncio.Event()
        self.measuring = False

    async def connect(self) -> None:
        self.ws = await WebSocketConnection.connect(
            ws_url(self.cfg["base_url"], self.room, "player", self.me), timeout=10)
        snapshot = json.loads(await self.ws.recv_text(timeout=10))
        if snapshot.get("type") != "snapshot":
            raise RuntimeError("player did not receive a snapshot first")
        self.version = snapshot["version"]
        for proposal in snapshot.get("proposals") or []:
            if proposal.get("to") == self.me:
                self.incoming.append(proposal["id"])

    def complete(self, rid: str, outcome: str, code: str | None = None) -> None:
        kind, sent_at = self.pending.pop(rid)
        if outcome != "timeout":
            self.latencies.append((time.monotonic() - sent_at) * 1000.0)
        self.outcomes[outcome] += 1
        if code:
            self.codes[code] += 1
        self.slot.set()

    async def reader(self) -> None:
        assert self.ws is not None
        try:
            while True:
                message = json.loads(await self.ws.recv_text(timeout=3600))
                kind = message.get("type")
                if kind == "update":
                    version = message["version"]
                    if version != self.version + 1:
                        self.protocol_errors.append(f"version {self.version} -> {version}")
                    self.version = version
                    self.on_event(message["event"])
                elif kind == "error":
                    rid = message.get("request_id")
                    if rid in self.pending:
                        kind_sent, _ = self.pending[rid]
                        if kind_sent in self.fifo:
                            self.fifo[kind_sent].remove(rid)
                        else:
                            self.answers = {k: v for k, v in self.answers.items() if v != rid}
                        code = message.get("code")
                        self.complete(rid, "expected_rejection" if code in EXPECTED_CODES
                                      else "unexpected_rejection", code)
                    else:
                        self.protocol_errors.append(f"unmatched error {message.get('code')}")
        except (ConnectionClosed, WebSocketError, OSError) as error:
            self.closed = str(error) or type(error).__name__

    def on_event(self, event: dict[str, Any]) -> None:
        kind = event.get("kind")
        if kind == "proposal_created":
            if event["from"] == self.me and self.fifo["propose_transfer"]:
                self.complete(self.fifo["propose_transfer"].popleft(), "success")
            if event["to"] == self.me:
                self.incoming.append(event["proposal_id"])
        elif kind in ("transfer", "proposal_rejected"):
            pid = event["proposal_id"]
            if pid in self.answers:
                self.complete(self.answers.pop(pid), "success")
            if pid in self.incoming:
                self.incoming.remove(pid)
        elif kind == "claim" and event["player"] == self.me and self.fifo["claim"]:
            self.complete(self.fifo["claim"].popleft(), "success")

    def next_command(self) -> tuple[str, dict[str, Any]]:
        roll = self.rng.random()
        if self.incoming:
            pid = self.incoming.popleft()
            action = "accept_proposal" if roll < 0.3 else "reject_proposal"
            return action, {"proposal_id": pid}
        return "propose_transfer", {"to": self.other, "amount": self.rng.randint(1, 5)}

    async def send_one(self) -> None:
        assert self.ws is not None
        action, fields = self.next_command()
        self.seq += 1
        rid = f"s{self.me}-{self.seq}"
        self.pending[rid] = (action, time.monotonic())
        if action in self.fifo:
            self.fifo[action].append(rid)
        else:
            self.answers[fields["proposal_id"]] = rid
        self.sent += 1
        await self.ws.send_text(json.dumps({"type": "command", "id": rid, "action": action,
                                            **fields}))

    async def sender(self, start: float, stop: float) -> None:
        interval = 1.0 / self.cfg["rate_per_player"]
        window = self.cfg["window"]
        due = start
        while self.closed is None:
            now = time.monotonic()
            if now >= stop:
                return
            if now >= due and len(self.pending) < window:
                await self.send_one()
                due += interval
                continue
            self.slot.clear()
            wait = max(0.0, min(due, stop) - now) if len(self.pending) < window else stop - now
            try:
                await asyncio.wait_for(self.slot.wait(), timeout=wait)
            except asyncio.TimeoutError:
                pass

    def expire(self) -> None:
        for rid in list(self.pending):
            self.complete(rid, "timeout")


class Spectator:
    def __init__(self, cfg: dict[str, Any], room: str):
        self.cfg, self.room = cfg, room
        self.ws: WebSocketConnection | None = None
        self.version = 0
        self.updates = 0
        self.gaps = 0
        self.closed: str | None = None

    async def connect(self) -> None:
        self.ws = await WebSocketConnection.connect(
            ws_url(self.cfg["base_url"], self.room, "spectator"), timeout=10)
        snapshot = json.loads(await self.ws.recv_text(timeout=10))
        self.version = snapshot["version"]

    async def reader(self) -> None:
        assert self.ws is not None
        try:
            while True:
                version = update_version(await self.ws.recv_text(timeout=3600))
                if version is None:
                    continue
                self.gaps += version != self.version + 1
                self.version = version
                self.updates += 1
        except (ConnectionClosed, WebSocketError, OSError) as error:
            self.closed = str(error) or type(error).__name__


class SlowReader:
    def __init__(self, cfg: dict[str, Any], room: str):
        self.cfg, self.room = cfg, room
        self.ws: WebSocketConnection | None = None
        self.frames_after_stop = 0

    async def connect(self) -> None:
        self.ws = await WebSocketConnection.connect(
            ws_url(self.cfg["base_url"], self.room, "spectator"), timeout=10,
            rcvbuf=self.cfg["slow_rcvbuf"], maxseg=self.cfg["slow_maxseg"])
        await self.ws.recv_text(timeout=10)
        self.ws.pause_reading()

    async def evicted(self) -> dict[str, Any]:
        """Drain what the kernel buffered; an evicted socket then closes."""
        assert self.ws is not None
        self.ws.resume_reading()
        # Ticks keep arriving every 500 ms on a live socket, so both a short
        # per-frame timeout and an overall deadline are needed.
        deadline = time.monotonic() + 3.0
        try:
            while time.monotonic() < deadline:
                await self.ws.recv_text(timeout=0.3)
                self.frames_after_stop += 1
            return {"closed": False, "frames_buffered": self.frames_after_stop}
        except asyncio.TimeoutError:
            return {"closed": False, "frames_buffered": self.frames_after_stop}
        except (ConnectionClosed, WebSocketError, OSError) as error:
            return {"closed": True, "frames_buffered": self.frames_after_stop,
                    "close": str(error) or type(error).__name__}


class Room:
    def __init__(self, cfg: dict[str, Any], name: str, seed: int):
        self.cfg, self.name = cfg, name
        self.players = [Player(cfg, name, me, random.Random(f"{seed}:{name}:{me}"))
                        for me in (1, 2)]
        self.spectators = [Spectator(cfg, name) for _ in range(cfg["spectators"])]
        self.slow = SlowReader(cfg, name)
        self.tasks: list[asyncio.Task[None]] = []

    async def connect(self) -> None:
        await self.slow.connect()
        for client in [*self.players, *self.spectators]:
            await client.connect()
        self.tasks = [asyncio.create_task(c.reader()) for c in [*self.players, *self.spectators]]

    async def run(self, start: float, stop: float) -> None:
        for player in self.players:
            player.measuring = True
        await asyncio.gather(*(p.sender(start, stop) for p in self.players))

    async def finish(self) -> dict[str, Any]:
        # Let in-flight commands complete, then count the rest as timeouts.
        deadline = time.monotonic() + self.cfg["drain_s"]
        while time.monotonic() < deadline and any(p.pending for p in self.players):
            await asyncio.sleep(0.02)
        for player in self.players:
            player.measuring = False
            player.expire()
        slow = await self.slow.evicted()
        # A fresh snapshot after the load; every client must catch up with it.
        fresh = await WebSocketConnection.connect(
            ws_url(self.cfg["base_url"], self.name, "spectator"), timeout=10)
        target = json.loads(await fresh.recv_text(timeout=10))["version"]
        await fresh.close()
        clients = [*self.players, *self.spectators]
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and any(c.version < target for c in clients):
            await asyncio.sleep(0.02)
        converged = all(c.version >= target for c in clients)
        for task in self.tasks:
            task.cancel()
        for client in clients:
            if client.ws is not None:
                await client.ws.close()
        latencies = [v for p in self.players for v in p.latencies]
        return {
            "room": self.name,
            "sent": sum(p.sent for p in self.players),
            "outcomes": dict(sum((p.outcomes for p in self.players), Counter())),
            "codes": dict(sum((p.codes for p in self.players), Counter())),
            "latencies_ms": [round(v, 3) for v in latencies],
            "protocol_errors": [e for p in self.players for e in p.protocol_errors][:20],
            "player_closed": [p.closed for p in self.players if p.closed],
            "spectator_updates": [s.updates for s in self.spectators],
            "spectator_gaps": sum(s.gaps for s in self.spectators),
            "spectator_closed": [s.closed for s in self.spectators if s.closed],
            "slow_reader": slow,
            "fresh_version": target,
            "converged": converged,
        }


async def worker_main(cfg: dict[str, Any]) -> dict[str, Any]:
    rooms = [Room(cfg, name, cfg["seed"]) for name in cfg["rooms"]]
    for room in rooms:
        await room.connect()
    print("ready", flush=True)
    loop = asyncio.get_running_loop()
    line = await loop.run_in_executor(None, sys.stdin.readline)
    start_wall = float(line.split()[1])
    await asyncio.sleep(max(0.0, start_wall - time.time()))
    usage0 = resource.getrusage(resource.RUSAGE_SELF)
    start = time.monotonic()
    stop = start + cfg["duration_s"]
    await asyncio.gather(*(room.run(start, stop) for room in rooms))
    usage1 = resource.getrusage(resource.RUSAGE_SELF)
    elapsed = time.monotonic() - start
    results = [await room.finish() for room in rooms]
    cpu = (usage1.ru_utime + usage1.ru_stime) - (usage0.ru_utime + usage0.ru_stime)
    return {"elapsed_s": round(elapsed, 4), "cpu_seconds": round(cpu, 4),
            "cpu_percent": round(cpu / elapsed * 100.0, 1), "rooms": results}


# --------------------------------------------------------------------------
# Runner
# --------------------------------------------------------------------------


def metric(samples: dict[str, float], name: str) -> float:
    return float(samples.get(name, 0.0))


def execute_step(args: argparse.Namespace, repo: Path, rooms: int, room_rate: int,
                 rep: int, out: Path) -> dict[str, Any]:
    label = f"rooms-{rooms}_rate-{room_rate}_run-{rep}"
    port = reserve_port()
    server = ServerProcess(repo, args.binary, port, out / "logs" / f"{label}.log")
    names = [make_room_name("sc", args.seed, f"{args.nonce}r{rooms}x{room_rate}n{rep}i{i}")
             for i in range(rooms)]
    if os.environ.get("FORMICARIUM_DATABASE_URL"):
        server.schema = run_schema(names[0])
    record: dict[str, Any] = {"label": label, "rooms": rooms, "room_rate": room_rate,
                              "repetition": rep, "started_at_utc": utc_now(),
                              "server_command": server.command,
                              "database_schema": server.schema}
    workers: list[subprocess.Popen[str]] = []
    try:
        server.start()
        health = server.wait_healthy(15000)
        if not health["ok"]:
            raise RuntimeError(f"server not healthy: {health.get('error')}")
        for name in names:
            created = create_room(server.base_url, name, 10)
            if not created["ok"]:
                raise RuntimeError(f"room creation failed: {created.get('status')}")
        count = min(rooms, args.workers)
        for w in range(count):
            cfg = {"base_url": server.base_url, "rooms": names[w::count], "seed": args.seed,
                   "rate_per_player": room_rate / 2, "window": args.window,
                   "duration_s": args.duration_s, "spectators": args.spectators,
                   "slow_rcvbuf": args.slow_rcvbuf, "slow_maxseg": args.slow_maxseg,
                   "drain_s": args.drain_s}
            workers.append(subprocess.Popen(
                [sys.executable, str(Path(__file__).resolve()), "--worker", json.dumps(cfg)],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True))
        for proc in workers:
            assert proc.stdout is not None
            if proc.stdout.readline().strip() != "ready":
                raise RuntimeError("driver worker failed to connect its rooms")
        before = fetch_metrics(server.base_url, 5)
        monitor = ProcessMonitor(server.pid or 0)
        monitor.start()
        start_at = time.time() + 0.3
        for proc in workers:
            assert proc.stdin is not None
            proc.stdin.write(f"go {start_at}\n")
            proc.stdin.flush()
        reports = []
        for proc in workers:
            output, _ = proc.communicate(timeout=args.duration_s + 120)
            if proc.returncode != 0:
                raise RuntimeError(f"driver worker exited with {proc.returncode}")
            reports.append(json.loads(output.strip().splitlines()[-1]))
        resources = monitor.stop()
        after = fetch_metrics(server.base_url, 5)
        record.update({
            "workers": [{k: r[k] for k in ("elapsed_s", "cpu_seconds", "cpu_percent")}
                        for r in reports],
            "room_results": [room for r in reports for room in r["rooms"]],
            "metrics_delta": metrics_delta(before.get("samples", {}), after.get("samples", {})),
            "metrics_after": {k: v for k, v in after.get("samples", {}).items()
                              if k.startswith("atlas_") and "_bucket" not in k},
            "resources": {k: v for k, v in resources.items() if k != "samples"},
            "resource_samples": resources.get("samples", []),
            "elapsed_s": max(r["elapsed_s"] for r in reports),
        })
    except Exception as error:  # recorded, the step is unhealthy
        record["error"] = f"{type(error).__name__}: {error}"
    finally:
        for proc in workers:
            if proc.poll() is None:
                proc.kill()
        record["server_stop"] = server.stop()
        record["finished_at_utc"] = utc_now()
    return record


def evaluate(record: dict[str, Any], args: argparse.Namespace) -> dict[str, Any]:
    rooms, rate = record["rooms"], record["room_rate"]
    row: dict[str, Any] = {"rooms": rooms, "room_rate": rate, "repetition": record["repetition"],
                           "offered_cmd_s": rooms * rate}
    if "error" in record:
        return {**row, "healthy": False, "reasons": [record["error"]]}
    results = record["room_results"]
    outcomes: Counter[str] = Counter()
    codes: Counter[str] = Counter()
    for room in results:
        outcomes.update(room["outcomes"])
        codes.update(room["codes"])
    latencies = [v for room in results for v in room["latencies_ms"]]
    answered = sum(outcomes[k] for k in ("success", "expected_rejection", "unexpected_rejection"))
    elapsed = record["elapsed_s"]
    delta = record["metrics_delta"]
    commits = metric(delta, "atlas_commits_total")
    evictions = int(metric(delta, "atlas_evictions_total"))
    slow_closed = sum(room["slow_reader"]["closed"] for room in results)
    driver_cpu = max(w["cpu_percent"] for w in record["workers"])
    row.update({
        "achieved_cmd_s": round(answered / elapsed, 1),
        "achieved_ratio": round(answered / elapsed / (rooms * rate), 4),
        "latency_p50_ms": nearest_rank(latencies, 0.50),
        "latency_p95_ms": nearest_rank(latencies, 0.95),
        "latency_p99_ms": nearest_rank(latencies, 0.99),
        "commands": answered + outcomes["timeout"],
        "expected_rejection_rate": round(outcomes["expected_rejection"] / max(answered, 1), 4),
        "unexpected_rejection_rate": round(outcomes["unexpected_rejection"] / max(answered, 1), 4),
        "timeouts": outcomes["timeout"],
        "rejection_codes": dict(codes),
        "protocol_errors": sum(len(room["protocol_errors"]) for room in results),
        "player_closed": sum(len(room["player_closed"]) for room in results),
        "spectators": rooms * args.spectators,
        "spectator_updates": sum(sum(room["spectator_updates"]) for room in results),
        "spectator_gaps": sum(room["spectator_gaps"] for room in results),
        "spectator_closed": sum(len(room["spectator_closed"]) for room in results),
        "slow_readers_closed": slow_closed,
        "evictions_delta": evictions,
        "rooms_converged": sum(room["converged"] for room in results),
        "committed_events_s": round(metric(delta, "atlas_committed_events_total") / elapsed, 1),
        "events_per_commit": round(metric(delta, "atlas_committed_events_total")
                                   / commits, 2) if commits else None,
        "commit_ms_mean": round(metric(delta, "atlas_commit_microseconds_total")
                                / commits / 1000, 3) if commits else None,
        "server_cpu_percent": record["resources"].get("cpu_percent_avg"),
        "server_peak_rss_mib": record["resources"].get("peak_rss_mib"),
        "driver_workers": len(record["workers"]),
        "driver_cpu_percent_max": driver_cpu,
        "driver_bound": driver_cpu >= 90.0,
    })
    reasons = []
    checks = [
        (row["latency_p95_ms"] is None or row["latency_p95_ms"] <= args.p95_budget_ms,
         f"p95_over_budget({row['latency_p95_ms']}>{args.p95_budget_ms})"),
        (row["unexpected_rejection_rate"] <= args.max_unexpected_rejection_rate,
         f"unexpected_rejections({row['unexpected_rejection_rate']})"),
        (row["achieved_ratio"] >= args.min_achieved_ratio,
         f"achieved_ratio_below_threshold({row['achieved_ratio']}<{args.min_achieved_ratio})"),
        (row["timeouts"] <= args.max_timeouts, f"timeouts({row['timeouts']})"),
        (row["protocol_errors"] == 0, f"protocol_errors({row['protocol_errors']})"),
        (row["player_closed"] == 0, f"player_closed({row['player_closed']})"),
        (row["spectator_gaps"] == 0, f"spectator_gaps({row['spectator_gaps']})"),
        (row["spectator_closed"] == 0, f"fast_spectator_closed({row['spectator_closed']})"),
        (slow_closed == rooms, f"slow_reader_not_evicted({rooms - slow_closed})"),
        (evictions == rooms, f"evictions_delta({evictions}!={rooms})"),
        (row["rooms_converged"] == rooms, f"not_converged({rooms - row['rooms_converged']})"),
    ]
    reasons = [reason for ok, reason in checks if not ok]
    return {**row, "healthy": not reasons, "reasons": reasons}


CSV_FIELDS = ["rooms", "room_rate", "repetition", "offered_cmd_s", "achieved_cmd_s",
              "achieved_ratio", "latency_p50_ms", "latency_p95_ms", "latency_p99_ms",
              "commands", "expected_rejection_rate", "unexpected_rejection_rate", "timeouts",
              "protocol_errors", "spectators", "spectator_updates", "spectator_gaps",
              "spectator_closed", "slow_readers_closed", "evictions_delta", "rooms_converged",
              "committed_events_s", "events_per_commit", "commit_ms_mean",
              "server_cpu_percent", "server_peak_rss_mib", "driver_workers",
              "driver_cpu_percent_max", "driver_bound", "healthy", "reasons"]


def write_outputs(out: Path, summary: dict[str, Any]) -> None:
    write_json(out / "summary.json", summary)
    with (out / "summary.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=CSV_FIELDS, extrasaction="ignore")
        writer.writeheader()
        for row in summary["steps"]:
            writer.writerow({**row, "reasons": ";".join(row.get("reasons", []))})
    charts = out / "charts"
    charts.mkdir(parents=True, exist_ok=True)
    rooms = summary["config"]["rooms"]
    rates = summary["config"]["room_rates"]
    by = {(r["rooms"], r["room_rate"]): r for r in summary["steps"] if r["repetition"] == 1}
    series = lambda key: {f"{rate} cmd/s per room": [by.get((n, rate), {}).get(key)
                                                    for n in rooms] for rate in rates}
    for key, title, unit in [
        ("achieved_cmd_s", "Achieved commands/s", "commands/s"),
        ("latency_p95_ms", "p95 latency", "ms"),
        ("committed_events_s", "Committed events/s", "events/s"),
        ("server_cpu_percent", "Server CPU", "% of one core"),
        ("server_peak_rss_mib", "Server peak RSS", "MiB"),
    ]:
        svg_line_chart(charts / f"{key}.svg", f"{title} vs rooms ({summary['backend']})",
                       "rooms in one process", unit, [float(n) for n in rooms], series(key))
    summary["charts"] = sorted(p.name for p in charts.glob("*.svg"))
    write_json(out / "summary.json", summary)


def main(argv: list[str]) -> int:
    if argv[:1] == ["--worker"]:
        print(json.dumps(asyncio.run(worker_main(json.loads(argv[1])))), flush=True)
        return 0
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--binary", default="target/release/server")
    parser.add_argument("--rooms", default="1,4,16,64")
    parser.add_argument("--room-rates", default="100,400",
                        help="offered commands/s per room (two players share it)")
    parser.add_argument("--repetitions", type=int, default=1)
    parser.add_argument("--duration-s", type=float, default=5.0)
    parser.add_argument("--window", type=int, default=16, help="commands in flight per player")
    parser.add_argument("--spectators", type=int, default=4, help="fast spectators per room")
    parser.add_argument("--slow-rcvbuf", type=int, default=4096)
    parser.add_argument("--slow-maxseg", type=int, default=536)
    parser.add_argument("--drain-s", type=float, default=5.0)
    parser.add_argument("--workers", type=int, default=max(1, (os.cpu_count() or 2) // 2))
    parser.add_argument("--seed", type=int, default=2026)
    parser.add_argument("--p95-budget-ms", type=float, default=250.0)
    parser.add_argument("--max-unexpected-rejection-rate", type=float, default=0.01)
    parser.add_argument("--min-achieved-ratio", type=float, default=0.70)
    parser.add_argument("--max-timeouts", type=int, default=0)
    parser.add_argument("--require-durable", action="store_true")
    args = parser.parse_args(argv)
    durable = bool(os.environ.get("FORMICARIUM_DATABASE_URL"))
    if args.require_durable and not durable:
        parser.error("--require-durable needs FORMICARIUM_DATABASE_URL in the environment")
    repo = repo_root_for(Path(__file__).resolve())
    os.chdir(repo)
    os.environ.update(SCALE_SERVER_ENV)
    args.nonce = f"{int(time.time())}"
    out: Path = args.output_dir
    for sub in ("raw", "logs", "charts"):
        (out / sub).mkdir(parents=True, exist_ok=True)
    rooms = [int(v) for v in args.rooms.split(",")]
    rates = [int(v) for v in args.room_rates.split(",")]
    summary: dict[str, Any] = {
        "schema": SCHEMA,
        "backend": "postgres" if durable else "memory",
        "metadata": collect_metadata(repo, repo / args.binary, args.binary, durable),
        "config": {
            "rooms": rooms, "room_rates": rates, "repetitions": args.repetitions,
            "duration_s": args.duration_s, "window_per_player": args.window,
            "players_per_room": 2, "fast_spectators_per_room": args.spectators,
            "slow_readers_per_room": 1, "slow_rcvbuf": args.slow_rcvbuf,
            "slow_maxseg": args.slow_maxseg, "drain_s": args.drain_s,
            "driver_workers_max": args.workers, "seed": args.seed,
            "server_environment": {**server_environment(), **SCALE_SERVER_ENV,
                                   **BENCHMARK_SERVER_ENV},
            "thresholds": {"p95_budget_ms": args.p95_budget_ms,
                           "max_unexpected_rejection_rate": args.max_unexpected_rejection_rate,
                           "min_achieved_ratio": args.min_achieved_ratio,
                           "max_timeouts": args.max_timeouts,
                           "driver_bound_cpu_percent": 90.0},
        },
        "steps": [],
    }
    for rate in rates:
        for count in rooms:
            for rep in range(1, args.repetitions + 1):
                record = execute_step(args, repo, count, rate, rep, out)
                write_json(out / "raw" / f"{record['label']}.json", record)
                row = evaluate(record, args)
                summary["steps"].append(row)
                print(json.dumps({k: row.get(k) for k in (
                    "rooms", "room_rate", "offered_cmd_s", "achieved_cmd_s", "latency_p95_ms",
                    "evictions_delta", "slow_readers_closed", "driver_cpu_percent_max",
                    "healthy", "reasons")}), flush=True)
    write_outputs(out, summary)
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
