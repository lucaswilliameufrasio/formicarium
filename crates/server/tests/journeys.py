# /// script
# requires-python = ">=3.11"
# dependencies = ["websockets==17.4", "psycopg[binary]==3.3.10"]
# ///
"""Black-box room and access checks. Use a disposable database only."""
import json
import os
import secrets
import signal
import subprocess
import time
import urllib.error
import urllib.request
from contextlib import contextmanager

from websockets.exceptions import ConnectionClosed, InvalidStatus
from websockets.sync.client import connect


@contextmanager
def server(graceful=False, **extra):
    env = dict(os.environ, **{"FORMICARIUM_RATE": "12", "FORMICARIUM_FRAME_BYTES": "1024",
                              "FORMICARIUM_METRICS_TOKEN": "test-only", **extra})
    env.pop("FORMICARIUM_DATABASE_URL", None)
    if "FORMICARIUM_TEST_DATABASE_URL" in env:
        env["FORMICARIUM_DATABASE_URL"] = env["FORMICARIUM_TEST_DATABASE_URL"]
    with subprocess.Popen(["target/release/server", "--addr", "127.0.0.1:0"],
                          env=env, stdout=subprocess.PIPE, text=True) as proc:
        try:
            address = proc.stdout.readline().strip().split()[-1]
            yield address
        finally:
            if graceful:
                proc.send_signal(signal.SIGTERM)
                assert proc.wait(timeout=10) == 0, "graceful shutdown failed"
            else:
                proc.kill()
                proc.wait(timeout=5)


def api(path, status=200, **body):
    request = urllib.request.Request(f"http://{addr}/{path}",
        data=json.dumps(body).encode() if body else None,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=4) as res:
            assert res.status == status
            return json.load(res)
    except urllib.error.HTTPError as e:
        assert e.code == status, (path, e.code)


def grant(player):
    invite = api("invite", **host, player=player)["invite"]
    token = api("join", invite=invite)["token"]
    api("join", 401, invite=invite)
    return token


def ws(token, room, status=101, origin=None):
    try:
        s = connect(f"ws://{addr}/ws?room={room}", subprotocols=["atlas", token],
                    open_timeout=3, close_timeout=1, origin=origin, proxy=None)
        assert status == 101
        return s
    except InvalidStatus as e:
        assert e.response.status_code == status


def read(s):
    return json.loads(s.recv(timeout=3))


def cmd(s, action, **fields):
    s.send(json.dumps(dict(type="command", action=action, **fields)))
    return read(s)


def metric(name):
    req = urllib.request.Request(f"http://{addr}/metrics",
                                 headers={"Authorization": "Bearer test-only"})
    data = urllib.request.urlopen(req, timeout=3).read().decode()
    return int(data.split(f"atlas_{name} ")[1].split()[0])


def closed(s):
    try:
        while True:
            read(s)
    except ConnectionClosed:
        return


room = secrets.token_hex(6)
with server() as addr:
    host = dict(room=room, host=api("rooms", room=room)["host"])
    other = api("rooms", room=room+"b")
    api("invite", 403, room=room, host=other["host"])
    api("metrics", 401)
    t1, t2, ts = map(grant, [1, 2, None])
    ws(t1, other["room"], 401)
    ws(t1, room, 403, "https://example.invalid")
    ws("invalid", room, 401)
    with ws(t1, room) as a, ws(t2, room) as b, ws(ts, room) as obs:
        assert read(a)["private"]["stockpile"] == 5000
        assert read(b)["private"]["stockpile"] == 4500
        assert read(obs)["private"] is None
        assert cmd(obs, "claim", region=0)["code"] == "forbidden"
        assert cmd(a, "claim", region=0)["version"] == 1
        assert read(b)["private"] is None
        assert read(obs)["private"] is None
        assert cmd(b, "claim", region=0)["code"] == "conflict"
        assert cmd(a, "upgrade")["private"]["economy"]["level"] == 1
        assert read(b)["private"] is None
        for i, action in enumerate(["accept_proposal", "reject_proposal", None], 1):
            assert cmd(a, "propose_transfer", to=2, amount=10)["event"]["proposal_id"] == i
            read(b)
            if action:
                assert cmd(b, action, proposal_id=i)["type"] == "update"
                read(a)
        with ws(t1, room) as fresh:
            before = read(fresh)
            assert before["version"] == 7 and len(before["proposals"]) == 1
        b.send("x"*2048)
        closed(b)
        try:
            for _ in range(16):
                a.send("{}")
        except ConnectionClosed:
            pass
        closed(a)
        with ws(t2, room) as fresh:
            assert read(fresh)["private"]["stockpile"] == 4510
        req = urllib.request.Request(f"http://{addr}/metrics", headers={"Authorization":"Bearer test-only"})
        data = urllib.request.urlopen(req, timeout=3).read().decode()
        assert 'atlas_rejected_total{code="rate_limit"} 1' in data
        assert "atlas_accepted_total 7\n" in data and room not in data
        if "FORMICARIUM_TEST_DATABASE_URL" not in os.environ:
            api("revoke", **host)
            closed(obs)
            ws(t1, room, 401)
            print("PASS memory: room isolation, grants, privacy, trade, limits, metrics, revocation")

if "FORMICARIUM_TEST_DATABASE_URL" in os.environ:
    import psycopg

    with server(graceful=True) as addr, ws(t1, room) as a:
        assert read(a) == before
        assert cmd(a, "propose_transfer", to=2, amount=20)["event"]["proposal_id"] == 4
    with psycopg.connect(os.environ["FORMICARIUM_TEST_DATABASE_URL"]) as db:
        head, checkpoint = db.execute(
            "SELECT r.version, max(c.version) FROM atlas_rooms r JOIN atlas_checkpoints c"
            " USING (session_id) WHERE session_id=%s GROUP BY r.version", (room,)).fetchone()
        assert head == checkpoint, (head, checkpoint)
    # SIGKILL while a group commit may be in flight: every acknowledged event
    # must survive, and a batch is never half applied.
    with server(FORMICARIUM_BATCH_WAIT_MS="20") as addr, ws(t1, room) as a:
        assert read(a)["version"] == head
        for _ in range(10):
            a.send(json.dumps(dict(type="command", action="propose_transfer", to=2, amount=1)))
        acked = []
        while len(acked) < 3:
            message = read(a)
            if message["type"] == "update":
                acked.append(message)
        events, commits = metric("committed_events_total"), metric("commits_total")
        assert events > commits, (events, commits)
    with server() as addr, ws(t1, room) as a:
        state = read(a)
        assert state["version"] >= acked[-1]["version"]
        ids = {proposal["id"] for proposal in state["proposals"]}
        assert {m["event"]["proposal_id"] for m in acked} <= ids
        # The restored room is a prefix of the journal: one version per proposal.
        assert state["version"] - head == max(ids) - 4, (state["version"], head, ids)
    # Journal compaction: frequent checkpoints let the room prune its journal
    # behind the older checkpoint, and the room still restores after SIGKILL.
    with server(FORMICARIUM_CHECKPOINT_EVERY="4", FORMICARIUM_RATE="1000") as addr, \
            ws(t1, room) as a:
        read(a)
        for _ in range(20):
            a.send(json.dumps(dict(type="command", action="propose_transfer", to=2, amount=1)))
        updates = 0
        while updates < 20:
            updates += read(a)["type"] == "update"
        with ws(t1, room) as fresh:
            compacted = read(fresh)
        with psycopg.connect(os.environ["FORMICARIUM_TEST_DATABASE_URL"]) as db:
            # Journal rows hold whole batches; every event up to the older
            # full checkpoint goes (retention 0), the rest stays.
            for _ in range(50):
                oldest, kept = db.execute(
                    "SELECT min(version), count(*) FROM atlas_events WHERE session_id=%s",
                    (room,)).fetchone()
                older = db.execute(
                    "SELECT version FROM atlas_checkpoints WHERE session_id=%s"
                    " AND state IS NOT NULL ORDER BY version DESC OFFSET 1 LIMIT 1",
                    (room,)).fetchone()[0]
                pruned = metric("journal_pruned_events_total")
                if oldest > older and pruned == older:
                    break
                time.sleep(0.1)
            assert oldest > older and pruned == older, (oldest, older, kept, pruned)
            assert kept < 12 and compacted["version"] > 30, (kept, compacted["version"])
        assert metric("compactions_total") >= 1 and metric("compaction_failures_total") == 0
    with server() as addr, ws(t1, room) as a:
        assert read(a) == compacted
        assert metric("restored_events_total") < 12
        api("revoke", **host)
        closed(a)
        ws(t1, room, 401)
        print("PASS PostgreSQL: SIGKILL, identical snapshot, SIGTERM checkpoint, SIGKILL during group commit, proposal sequence, journal compaction, revocation")
