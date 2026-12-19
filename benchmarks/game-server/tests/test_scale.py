import argparse
import asyncio
import random
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import scale  # noqa: E402
from wire import OPCODE_TEXT, WebSocketConnection, build_websocket_accept, encode_frame  # noqa: E402

THRESHOLDS = argparse.Namespace(p95_budget_ms=250.0, max_unexpected_rejection_rate=0.01,
                                min_achieved_ratio=0.7, max_timeouts=0, spectators=2)


def player(me=1):
    cfg = {"base_url": "http://127.0.0.1:1", "rate_per_player": 10, "window": 4}
    return scale.Player(cfg, "room", me, random.Random(1))


def room_result(**changes):
    result = {"room": "r", "sent": 10, "outcomes": {"success": 9, "expected_rejection": 1},
              "codes": {"conflict": 1}, "latencies_ms": [1.0] * 10, "protocol_errors": [],
              "player_closed": [], "spectator_updates": [20, 20], "spectator_gaps": 0,
              "spectator_closed": [], "slow_reader": {"closed": True, "frames_buffered": 3},
              "fresh_version": 20, "converged": True}
    result.update(changes)
    return result


def record(rooms=2, evictions=2, results=None, cpu=10.0):
    return {"rooms": rooms, "room_rate": 4, "repetition": 1, "elapsed_s": 1.0,
            "room_results": results or [room_result() for _ in range(rooms)],
            "workers": [{"elapsed_s": 1.0, "cpu_seconds": 0.1, "cpu_percent": cpu}],
            "metrics_delta": {"atlas_evictions_total": evictions, "atlas_commits_total": 4,
                              "atlas_committed_events_total": 8,
                              "atlas_commit_microseconds_total": 8000},
            "resources": {"cpu_percent_avg": 5.0, "peak_rss_mib": 7.0}}


class ScaleTests(unittest.TestCase):
    def test_update_version_reads_updates_only(self):
        self.assertEqual(scale.update_version(
            '{"type":"update","protocol":1,"version":1234,"event":{}}'), 1234)
        self.assertIsNone(scale.update_version('{"type":"snapshot","version":3}'))

    def test_player_matches_successes_errors_and_answers(self):
        async def scenario():
            p = player(1)
            sent = []

            class FakeWs:
                async def send_text(self, text):
                    sent.append(text)

            p.ws = FakeWs()
            p.incoming.append(7)
            await p.send_one()  # answers proposal 7
            await p.send_one()  # proposes
            await p.send_one()  # proposes
            self.assertEqual(len(p.pending), 3)
            # Proposal 7 closed by this player's answer.
            p.on_event({"kind": "proposal_rejected", "proposal_id": 7, "from": 2, "to": 1})
            # First proposal succeeds, the second is rejected by request id.
            p.on_event({"kind": "proposal_created", "proposal_id": 8, "from": 1, "to": 2,
                        "amount": 1})
            second = p.fifo["propose_transfer"][0]
            p.fifo["propose_transfer"].remove(second)
            p.complete(second, "expected_rejection", "insufficient_resources")
            # A proposal addressed to this player is queued for an answer.
            p.on_event({"kind": "proposal_created", "proposal_id": 9, "from": 2, "to": 1,
                        "amount": 1})
            return p, sent

        p, sent = asyncio.run(scenario())
        self.assertEqual(p.pending, {})
        self.assertEqual(p.outcomes["success"], 2)
        self.assertEqual(p.codes["insufficient_resources"], 1)
        self.assertEqual(list(p.incoming), [9])
        self.assertIn('"proposal_id": 7', sent[0])

    def test_expire_counts_timeouts_without_latency(self):
        p = player()
        p.pending["x"] = ("propose_transfer", 0.0)
        p.expire()
        self.assertEqual((p.outcomes["timeout"], p.latencies), (1, []))

    def test_healthy_step(self):
        row = scale.evaluate(record(), THRESHOLDS)
        self.assertTrue(row["healthy"], row["reasons"])
        self.assertEqual((row["events_per_commit"], row["commit_ms_mean"]), (2.0, 2.0))
        self.assertFalse(row["driver_bound"])

    def test_evictions_must_match_slow_readers_exactly(self):
        missing = scale.evaluate(record(results=[room_result(), room_result(
            slow_reader={"closed": False, "frames_buffered": 9})], evictions=1), THRESHOLDS)
        self.assertIn("slow_reader_not_evicted(1)", missing["reasons"])
        extra = scale.evaluate(record(evictions=3), THRESHOLDS)
        self.assertIn("evictions_delta(3!=2)", extra["reasons"])

    def test_fast_clients_must_not_be_harmed(self):
        row = scale.evaluate(record(results=[room_result(spectator_gaps=1),
                                             room_result(spectator_closed=["closed"])]),
                             THRESHOLDS)
        self.assertIn("spectator_gaps(1)", row["reasons"])
        self.assertIn("fast_spectator_closed(1)", row["reasons"])

    def test_driver_bound_is_flagged(self):
        self.assertTrue(scale.evaluate(record(cpu=95.0), THRESHOLDS)["driver_bound"])

    def test_failed_step_is_unhealthy(self):
        row = scale.evaluate({"rooms": 1, "room_rate": 4, "repetition": 1, "error": "boom"},
                             THRESHOLDS)
        self.assertEqual((row["healthy"], row["reasons"]), (False, ["boom"]))

    def test_paused_reader_leaves_bytes_in_the_kernel(self):
        """Without pause_reading asyncio pulls ~128 KiB off the socket even when
        nobody calls recv; with it the bytes stay in kernel buffers, so the
        server sees backpressure."""
        async def buffered(pause):
            async def accept(reader, writer):
                head = (await reader.readuntil(b"\r\n\r\n")).decode()
                key = next(line.split(": ", 1)[1] for line in head.split("\r\n")
                           if line.lower().startswith("sec-websocket-key"))
                writer.write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                              "Connection: Upgrade\r\nSec-WebSocket-Accept: "
                              f"{build_websocket_accept(key)}\r\n\r\n").encode())
                await writer.drain()
                await asyncio.sleep(0.1)
                frame = encode_frame(OPCODE_TEXT, b"x" * 120, mask_key=b"")
                for _ in range(8000):
                    writer.write(frame)
                await asyncio.sleep(1.0)
                writer.close()

            server = await asyncio.start_server(accept, "127.0.0.1", 0)
            port = server.sockets[0].getsockname()[1]
            ws = await WebSocketConnection.connect(f"ws://127.0.0.1:{port}/", maxseg=536,
                                                   rcvbuf=4096)
            if pause:
                ws.pause_reading()
            await asyncio.sleep(0.5)
            size = len(ws._reader._buffer)
            server.close()
            return size

        self.assertLess(asyncio.run(buffered(True)), 8 * 1024)
        self.assertGreater(asyncio.run(buffered(False)), 64 * 1024)

if __name__ == "__main__":
    unittest.main()
