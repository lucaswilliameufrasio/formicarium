# /// script
# requires-python = ">=3.11"
# dependencies = ["websockets==17.4", "psycopg[binary]==3.3.10"]
# ///
"""Restart time against journal length, before and after compaction.

For each journal length the script writes that many events into one room
(pipelined proposals, so they are committed in batches), stops the server
with SIGTERM (which checkpoints the head) and measures three restarts:

  full        whole journal kept (FORMICARIUM_JOURNAL_RETAIN=all), restore
              from the newest checkpoint;
  genesis     the same journal with its checkpoints deleted, so restore
              replays every event (the cost before checkpoints, and what an
              uncompacted journal is kept for);
  compacted   after a compacting run (retention 0) wrote one more
              checkpoint interval.

Restart time is from spawning the process to its "listening" line, which is
printed after every room is restored; restore time and replayed events come
from /metrics. Journal rows and size come from PostgreSQL.

Usage:
  FORMICARIUM_DATABASE_URL=... uv run crates/server/tests/restart_time.py \\
      target/release/server [--events 10000,100000] [--output results.json]

Use a disposable database. Each length gets its own schema, dropped at the end.
The URL is never printed or stored.
"""
import argparse
import asyncio
import json
import os
import re
import signal
import subprocess
import time
import urllib.request
import uuid

import psycopg
from websockets.asyncio.client import connect

ROOM = "restart"
LIVE = []  # every spawned server, killed on exit


class Server:
    def __init__(self, binary, schema, **extra):
        env = dict(os.environ, FORMICARIUM_RATE="100000", FORMICARIUM_DATABASE_SCHEMA=schema,
                   FORMICARIUM_CHECKPOINT_EVERY="256", **extra)
        self.t0 = time.monotonic()
        self.proc = subprocess.Popen([binary, "--demo", "--addr", "127.0.0.1:0"], env=env,
                                     stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                     text=True)
        LIVE.append(self.proc)
        self.addr = self.proc.stdout.readline().split()[-1]
        self.startup_ms = round((time.monotonic() - self.t0) * 1000, 1)

    def metric(self, name):
        text = urllib.request.urlopen(f"http://{self.addr}/metrics", timeout=5).read().decode()
        match = re.search(rf"^atlas_{name} (\S+)$", text, re.M)
        return float(match.group(1)) if match else 0.0

    def stop(self):
        self.proc.send_signal(signal.SIGTERM)
        assert self.proc.wait(timeout=60) == 0, "graceful shutdown failed"


async def write_events(addr, count, window=64):
    """Add at least `count` events: player 1 proposes transfers with up to
    `window` open, player 2 rejects each one (two events per proposal)."""
    url = f"ws://{addr}/ws?room={ROOM}&role=player&id="
    async with connect(url + "1", max_queue=None) as p1, \
            connect(url + "2", max_queue=None) as p2:
        start = json.loads(await p1.recv())["version"]
        json.loads(await p2.recv())
        target = start + count

        async def rejecter():
            while True:
                event = json.loads(await p2.recv()).get("event") or {}
                if event.get("kind") == "proposal_created":
                    await p2.send(json.dumps({"type": "command", "action": "reject_proposal",
                                              "proposal_id": event["proposal_id"]}))

        task = asyncio.create_task(rejecter())
        sent = closed = version = 0
        try:
            while version < target:
                while sent - closed < window and start + 2 * sent < target:
                    await p1.send(json.dumps({"type": "command", "action": "propose_transfer",
                                              "to": 2, "amount": 1}))
                    sent += 1
                message = json.loads(await p1.recv())
                if message.get("type") == "error":
                    raise RuntimeError(f"command rejected: {message}")
                version = message.get("version", version)
                closed += (message.get("event") or {}).get("kind") == "proposal_rejected"
        finally:
            task.cancel()


def journal(db, schema):
    # Table size includes dead rows until (auto)vacuum reuses them; the
    # payload is what the journal still holds.
    rows, payload, size = db.execute(
        f"SELECT count(*), coalesce(sum(octet_length(batch)), 0), "
        f"pg_total_relation_size('{schema}.atlas_events') FROM {schema}.atlas_events").fetchone()
    return {"journal_rows": rows, "journal_payload_bytes": payload, "journal_table_bytes": size}


def restart(binary, schema, label, **extra):
    server = Server(binary, schema, **extra)
    row = {"restart": label, "startup_ms": server.startup_ms,
           "restore_ms": round(server.metric("restore_microseconds_total") / 1000, 1),
           "replayed_events": int(server.metric("restored_events_total"))}
    return server, row


def measure(binary, count, db):
    schema = "rt_" + uuid.uuid4().hex[:12]
    rows = []
    server = Server(binary, schema, FORMICARIUM_JOURNAL_RETAIN="all")
    urllib.request.urlopen(urllib.request.Request(
        f"http://{server.addr}/rooms", data=json.dumps({"room": ROOM}).encode(),
        headers={"Content-Type": "application/json"}), timeout=5).read()
    t0 = time.monotonic()
    asyncio.run(write_events(server.addr, count))
    write_s = time.monotonic() - t0
    server.stop()

    server, row = restart(binary, schema, "full", FORMICARIUM_JOURNAL_RETAIN="all")
    server.stop()
    rows.append({**row, **journal(db, schema)})

    # Same journal, no checkpoints: what restore costs when it replays it all.
    db.execute(f"DELETE FROM {schema}.atlas_checkpoints WHERE session_id=%s", (ROOM,))
    server, row = restart(binary, schema, "genesis", FORMICARIUM_JOURNAL_RETAIN="all")
    server.stop()
    rows.append({**row, **journal(db, schema)})

    # Compact: one more checkpoint interval with retention 0, then restart.
    server = Server(binary, schema, FORMICARIUM_JOURNAL_RETAIN="0")
    asyncio.run(write_events(server.addr, 300))
    for _ in range(100):
        if server.metric("compactions_total") >= 1:
            break
        time.sleep(0.1)
    pruned = int(server.metric("journal_pruned_events_total"))
    server.stop()
    server, row = restart(binary, schema, "compacted", FORMICARIUM_JOURNAL_RETAIN="0")
    server.stop()
    rows.append({**row, **journal(db, schema), "pruned_events": pruned})
    db.execute(f"DROP SCHEMA {schema} CASCADE")
    return {"events": count, "write_events_per_s": round(count / write_s), "rows": rows}


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("binary")
    parser.add_argument("--events", default="10000,100000")
    parser.add_argument("--output")
    args = parser.parse_args()
    url = os.environ.get("FORMICARIUM_DATABASE_URL")
    if not url:
        raise SystemExit("FORMICARIUM_DATABASE_URL must point at a disposable database")
    results = []
    try:
        with psycopg.connect(url, autocommit=True) as db:
            for count in (int(v) for v in args.events.split(",")):
                result = measure(args.binary, count, db)
                results.append(result)
                print(json.dumps(result), flush=True)
    finally:
        for proc in LIVE:
            if proc.poll() is None:
                proc.kill()
    if args.output:
        sha = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True,
                             text=True).stdout.strip()
        dirty = bool(subprocess.run(["git", "status", "--porcelain"], capture_output=True,
                                    text=True).stdout.strip())
        with open(args.output, "w") as handle:
            json.dump({"git_sha": sha, "git_working_tree_dirty": dirty, "results": results},
                      handle, indent=1)


if __name__ == "__main__":
    main()
