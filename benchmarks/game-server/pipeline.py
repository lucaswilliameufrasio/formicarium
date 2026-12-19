# /// script
# requires-python = ">=3.11"
# dependencies = ["websockets==17.4"]
# ///
"""Open-window load for group commit.

The main campaign keeps one outstanding command per player, so commands
alternate and a batch rarely holds more than one event. Here each of the two
players keeps up to WINDOW proposals in flight and accepts every proposal
addressed to it, so commands queue while a commit is running. The script
reports what the server's metrics say about each setting: committed events per
second, events per commit and mean commit time, plus the proposer's
end-to-end latency.

Each setting starts its own demo server (no ticks or bots) on a fresh
PostgreSQL schema. FORMICARIUM_DATABASE_URL must point at a disposable
database; its value is never printed or stored.

Usage:
  uv run benchmarks/game-server/pipeline.py --output results.json \\
      [--windows 1,8,32] [--batch-max 1,64] [--batch-wait-ms 0,2] [--seconds 5]
"""
import argparse
import asyncio
import json
import os
import re
import subprocess
import time
import urllib.request
import uuid

from websockets.asyncio.client import connect

BINARY = "target/release/server"


def metrics(addr):
    text = urllib.request.urlopen(f"http://{addr}/metrics", timeout=5).read().decode()

    def get(key):
        match = re.search(rf"^atlas_{key} (\S+)$", text, re.M)
        return float(match.group(1)) if match else 0.0

    return {key: get(key) for key in (
        "commits_total", "committed_events_total", "commit_microseconds_total", "accepted_total")}


def percentile(values, q):
    if not values:
        return None
    values = sorted(values)
    return round(values[min(len(values) - 1, int(q * len(values)))], 3)


async def player(addr, room, me, other, window, stop, latencies):
    async with connect(f"ws://{addr}/ws?room={room}&role=player&id={me}", max_queue=None) as ws:
        json.loads(await ws.recv())
        slots = asyncio.Semaphore(window)
        sent = {}
        seq = 0

        async def proposer():
            nonlocal seq
            while not stop.is_set():
                await slots.acquire()
                if stop.is_set():
                    break
                seq += 1
                request = f"p{me}-{seq}"
                sent[request] = time.monotonic()
                await ws.send(json.dumps({"type": "command", "action": "propose_transfer",
                                          "id": request, "to": other, "amount": 1}))

        task = asyncio.create_task(proposer())
        # Updates carry no request id; proposals from this player complete in order.
        order = []
        try:
            while not stop.is_set():
                try:
                    message = json.loads(await asyncio.wait_for(ws.recv(), 0.2))
                except TimeoutError:
                    continue
                if message.get("type") == "error":
                    request = message.get("request_id") or ""
                    if request.startswith(f"p{me}-"):
                        sent.pop(request, None)
                        slots.release()
                    continue
                event = message.get("event") or {}
                if event.get("kind") != "proposal_created":
                    continue
                if event["from"] == me:
                    pending = sorted(sent, key=lambda r: int(r.split("-")[1]))
                    if pending:
                        latencies.append((time.monotonic() - sent.pop(pending[0])) * 1000)
                        slots.release()
                elif event["to"] == me:
                    order.append(event["proposal_id"])
                    await ws.send(json.dumps({"type": "command", "action": "accept_proposal",
                                              "id": f"a{me}", "proposal_id": event["proposal_id"]}))
        finally:
            stop.set()
            slots.release()
            task.cancel()


async def measure(addr, window, seconds):
    room = "pl" + uuid.uuid4().hex[:12]
    request = urllib.request.Request(f"http://{addr}/rooms", data=json.dumps({"room": room}).encode(),
                                     headers={"Content-Type": "application/json"})
    urllib.request.urlopen(request, timeout=5).read()
    stop = asyncio.Event()
    latencies = []
    tasks = [asyncio.create_task(player(addr, room, me, 3 - me, window, stop, latencies))
             for me in (1, 2)]
    await asyncio.sleep(0.5)
    latencies.clear()
    before, t0 = metrics(addr), time.monotonic()
    await asyncio.sleep(seconds)
    after, elapsed = metrics(addr), time.monotonic() - t0
    stop.set()
    await asyncio.gather(*tasks, return_exceptions=True)
    d = {key: after[key] - before[key] for key in after}
    commits = d["commits_total"] or 1
    return {
        "events_per_s": round(d["committed_events_total"] / elapsed, 1),
        "events_per_commit": round(d["committed_events_total"] / commits, 2),
        "commit_ms_mean": round(d["commit_microseconds_total"] / commits / 1000, 3),
        "propose_latency_ms_p50": percentile(latencies, 0.50),
        "propose_latency_ms_p95": percentile(latencies, 0.95),
        "propose_latency_ms_p99": percentile(latencies, 0.99),
        "proposals_measured": len(latencies),
    }


def run_setting(window, batch_max, batch_wait, seconds):
    env = dict(os.environ, FORMICARIUM_RATE="100000", FORMICARIUM_BATCH_MAX=str(batch_max),
               FORMICARIUM_BATCH_WAIT_MS=str(batch_wait),
               FORMICARIUM_DATABASE_SCHEMA="pl_" + uuid.uuid4().hex[:16])
    proc = subprocess.Popen([BINARY, "--demo", "--addr", "127.0.0.1:0"], env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    try:
        addr = proc.stdout.readline().split()[-1]
        result = asyncio.run(measure(addr, window, seconds))
    finally:
        proc.terminate()
        proc.wait(timeout=10)
    return {"window": window, "batch_max": batch_max, "batch_wait_ms": batch_wait, **result}


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--windows", default="1,8,32")
    parser.add_argument("--batch-max", default="1,64")
    parser.add_argument("--batch-wait-ms", default="0,2")
    parser.add_argument("--seconds", type=float, default=5.0)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    if not os.environ.get("FORMICARIUM_DATABASE_URL"):
        raise SystemExit("FORMICARIUM_DATABASE_URL must point at a disposable database")
    ints = lambda text: [int(v) for v in text.split(",")]
    rows = []
    for window in ints(args.windows):
        for batch_max in ints(args.batch_max):
            for batch_wait in ints(args.batch_wait_ms):
                if batch_max == 1 and batch_wait:
                    continue  # one event per batch: waiting cannot add anything
                row = run_setting(window, batch_max, batch_wait, args.seconds)
                rows.append(row)
                print(json.dumps(row), flush=True)
    sha = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
    dirty = bool(subprocess.run(["git", "status", "--porcelain"], capture_output=True,
                                text=True).stdout.strip())
    with open(args.output, "w") as handle:
        json.dump({"git_sha": sha, "git_working_tree_dirty": dirty, "seconds": args.seconds,
                   "players": 2, "rows": rows}, handle, indent=1)


if __name__ == "__main__":
    main()
