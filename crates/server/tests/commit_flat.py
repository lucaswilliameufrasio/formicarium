# /// script
# requires-python = ">=3.11"
# dependencies = ["websockets==17.4"]
# ///
"""Average server commit time (atlas_commit_microseconds_total / atlas_commits_total)
while one player opens 1,000 proposals one at a time.

Usage: FORMICARIUM_DATABASE_URL=... uv run crates/server/tests/commit_flat.py target/release/server
Use an empty disposable database: the demo server creates rooms in it."""
import json
import os
import re
import subprocess
import sys
import urllib.request

from websockets.sync.client import connect

binary = sys.argv[1]
env = dict(os.environ, FORMICARIUM_RATE="100000")
proc = subprocess.Popen([binary, "--demo", "--addr", "127.0.0.1:0"], env=env,
                        stdout=subprocess.PIPE, text=True)
try:
    addr = proc.stdout.readline().split()[-1]
    room = "flat" + str(os.getpid())
    req = urllib.request.Request(f"http://{addr}/rooms", data=json.dumps({"room": room}).encode(),
                                 headers={"Content-Type": "application/json"})
    urllib.request.urlopen(req, timeout=5).read()

    def metrics():
        text = urllib.request.urlopen(f"http://{addr}/metrics", timeout=5).read().decode()
        get = lambda k: float(re.search(rf"^atlas_{k} (\S+)$", text, re.M).group(1))
        return get("commit_microseconds_total"), get("commits_total")

    with connect(f"ws://{addr}/ws?room={room}&role=player&id=1") as ws:
        json.loads(ws.recv())
        marks = {}
        for i in range(1000):
            if i in (0, 100, 900):
                marks[i] = metrics()
            ws.send(json.dumps({"type": "command", "action": "propose_transfer", "request_id": f"p{i}", "to": 2, "amount": 1}))
            while True:
                msg = json.loads(ws.recv())
                if msg.get("type") == "error":
                    raise SystemExit(msg)
                if msg.get("type") == "update" and msg["event"].get("kind") == "proposal_created":
                    break
        end = metrics()
    avg = lambda a, b: (b[0] - a[0]) / (b[1] - a[1]) / 1000
    print(f"{binary}: server commit ms, proposals 0-99 {avg(marks[0], marks[100]):.2f}, "
          f"900-999 {avg(marks[900], end):.2f}")
finally:
    proc.terminate()
    proc.wait(timeout=10)
