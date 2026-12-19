import argparse
import asyncio
import csv
import json
import struct
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import run as campaign  # noqa: E402  (run.py in benchmarks/game-server)
import driver  # noqa: E402
from wire import (  # noqa: E402
    OPCODE_CLOSE,
    OPCODE_PING,
    OPCODE_PONG,
    OPCODE_TEXT,
    ConnectionClosed,
    WebSocketConnection,
    build_websocket_accept,
    encode_frame,
    try_decode_frame,
)


def snapshot_message(
    version=0,
    owners=None,
    stockpile=5000,
    proposals=None,
    player=1,
    role=None,
):
    owners = owners or {}
    regions = []
    for region_id, owner in sorted(owners.items()):
        regions.append(
            {
                "id": region_id,
                "owner": owner,
                "neighbors": [region_id + 1] if region_id + 1 < len(owners) else [],
                "resource": 10,
            }
        )
    if role is None:
        role = {"kind": "player", "player": player} if player else {"kind": "spectator"}
    return {
        "type": "snapshot",
        "protocol": 1,
        "version": version,
        "role": role,
        "regions": regions,
        "proposals": proposals or [],
        "private": {"stockpile": stockpile} if player else None,
        "outbound_queue": 8,
    }


def update_message(version, event, private=None):
    return {
        "type": "update",
        "protocol": 1,
        "version": version,
        "event": event,
        "private": private,
    }


def error_message(code, request_id="req-1"):
    return {
        "type": "error",
        "protocol": 1,
        "request_id": request_id,
        "code": code,
        "message": code,
    }


class WireCodecTests(unittest.TestCase):
    def test_rfc6455_accept_vector(self):
        self.assertEqual(
            build_websocket_accept("dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=",
        )

    def test_frame_roundtrip_and_partial_decode(self):
        for length in (0, 5, 125, 126, 300, 65535, 65536):
            payload = bytes(index % 256 for index in range(length))
            frame_bytes = encode_frame(OPCODE_TEXT, payload, mask_key=b"\x01\x02\x03\x04")
            self.assertTrue(frame_bytes[1] & 0x80)
            buffer = bytearray(frame_bytes[:1])
            self.assertIsNone(try_decode_frame(buffer))
            buffer.extend(frame_bytes[1:])
            frame = try_decode_frame(buffer)
            self.assertIsNotNone(frame)
            assert frame is not None
            self.assertTrue(frame.fin)
            self.assertEqual(frame.opcode, OPCODE_TEXT)
            self.assertEqual(frame.payload, payload)
            self.assertEqual(buffer, bytearray())

    def test_unmasked_server_frame_and_invalid_control(self):
        raw = encode_frame(OPCODE_TEXT, b"hello")
        buffer = bytearray(raw)
        frame = try_decode_frame(buffer)
        assert frame is not None
        self.assertEqual(frame.payload, b"hello")
        with self.assertRaises(ValueError):
            encode_frame(OPCODE_PING, b"x", fin=False)
        with self.assertRaises(ValueError):
            encode_frame(OPCODE_PING, b"x" * 126)


class ProtocolAndStateTests(unittest.TestCase):
    def test_parse_and_apply_snapshot_updates(self):
        message = driver.parse_server_message(
            json.dumps(snapshot_message(2, {0: 1, 1: None}, stockpile=4800))
        )
        state = driver.ClientState("player", 1)
        state.apply(message)
        self.assertEqual(state.version, 2)
        self.assertEqual(state.owners(), {"0": 1, "1": None})
        self.assertEqual(state.private_stockpile, 4800)

        state.apply(update_message(3, {"kind": "claim", "player": 2, "region": 1, "owner": 2}))
        self.assertEqual(state.owners()["1"], 2)

        state.apply(
            update_message(
                4,
                {
                    "kind": "proposal_created",
                    "proposal_id": 9,
                    "from": 1,
                    "to": 2,
                    "amount": 5,
                },
            )
        )
        self.assertIn(9, state.proposals)
        state.apply(update_message(5, {"kind": "transfer", "proposal_id": 9, "from": 1, "to": 2, "amount": 5}, {"stockpile": 4795}))
        self.assertNotIn(9, state.proposals)
        self.assertEqual(state.private_stockpile, 4795)
        state.apply(update_message(4, {"kind": "proposal_rejected", "proposal_id": 10}))
        self.assertEqual(state.version_regressions, 1)

    def test_parse_rejects_malformed(self):
        with self.assertRaises(driver.ProtocolViolation):
            driver.parse_server_message("not json")
        with self.assertRaises(driver.ProtocolViolation):
            driver.parse_server_message('{"type":"snapshot"}')
        with self.assertRaises(driver.ProtocolViolation):
            driver.parse_server_message('{"type":"error"}')
        with self.assertRaises(driver.ProtocolViolation):
            driver.parse_server_message('{"type":"other"}')

    def test_url_and_room_validation(self):
        url = driver.build_ws_url("http://127.0.0.1:9000", "Room1", "player", 1)
        self.assertEqual(url, "ws://127.0.0.1:9000/ws?room=Room1&role=player&id=1")
        spectator = driver.build_ws_url("https://example.test/base/", "R2", "spectator")
        self.assertEqual(spectator, "wss://example.test/base/ws?room=R2&role=spectator")
        with self.assertRaises(ValueError):
            driver.validate_room_name("bad room")
        name = driver.make_room_name("gs", 7, "abc-123")
        self.assertTrue(name.isalnum())
        self.assertEqual(driver.validate_room_name(name), name)

    def test_outcome_classification(self):
        allowed = driver.PlannedCommand(
            "claim", {"region": 1}, intent="claim", allow_error_codes=("conflict",)
        )
        self.assertEqual(driver.classify_outcome(allowed, "success", None), "success")
        self.assertEqual(
            driver.classify_outcome(allowed, "error", "conflict"), "expected_rejection"
        )
        self.assertEqual(
            driver.classify_outcome(allowed, "error", "not_adjacent"),
            "unexpected_rejection",
        )
        expected_error = driver.PlannedCommand(
            "claim",
            {"region": 1},
            intent="conflict",
            allow_error_codes=("conflict",),
            require_error=True,
        )
        self.assertEqual(
            driver.classify_outcome(expected_error, "error", "conflict"),
            "expected_rejection",
        )
        self.assertEqual(
            driver.classify_outcome(expected_error, "success", None),
            "unexpected_success",
        )
        self.assertEqual(driver.classify_outcome(allowed, "timeout", None), "timeout")

    def test_planner_is_deterministic_and_covers_mix(self):
        state = driver.ClientState("player", 1)
        state.apply(
            driver.parse_server_message(
                json.dumps(
                    snapshot_message(
                        1,
                        {0: 1, 1: 2, 2: None, 3: None},
                        stockpile=5000,
                        proposals=[
                            {"id": 1, "from": 2, "to": 1, "amount": 5},
                            {"id": 2, "from": 3, "to": 1, "amount": 7},
                        ],
                    )
                )
            )
        )
        planner_a = driver.CommandPlanner(1, 2, 123)
        planner_b = driver.CommandPlanner(1, 2, 123)
        plans_a = [planner_a.plan(state, index) for index in range(120)]
        plans_b = [planner_b.plan(state, index) for index in range(120)]
        self.assertEqual(
            [(plan.action, plan.params, plan.intent) for plan in plans_a],
            [(plan.action, plan.params, plan.intent) for plan in plans_b],
        )
        actions = {plan.action for plan in plans_a}
        intents = {plan.intent for plan in plans_a}
        self.assertIn("claim", actions)
        self.assertIn("propose_transfer", actions)
        self.assertIn("accept_proposal", actions)
        self.assertIn("reject_proposal", actions)
        self.assertIn("conflict", intents)

    def test_percentiles_and_aggregate_outcomes(self):
        self.assertEqual(driver.nearest_rank(list(range(1, 101)), 0.95), 95.0)
        summary = driver.percentile_summary([1, 2, 3, 4, 5])
        self.assertEqual(summary["count"], 5)
        self.assertEqual(summary["p50"], 3.0)
        self.assertEqual(summary["p95"], 5.0)
        outcomes = [
            driver.CommandOutcome(
                "1", "claim", "claim", 0.0, 0.01, 10.0, "success"
            ),
            driver.CommandOutcome(
                "2", "claim", "conflict", 0.0, 0.02, 20.0, "error", code="conflict"
            ),
            driver.CommandOutcome(
                "3", "claim", "claim", 0.0, 0.03, 30.0, "error", code="not_adjacent"
            ),
        ]
        for outcome in outcomes[:2]:
            outcome.classification = driver.classify_outcome(
                driver.PlannedCommand(
                    outcome.action,
                    {"region": 0},
                    intent=outcome.intent,
                    allow_error_codes=("conflict",),
                    require_error=outcome.intent == "conflict",
                ),
                outcome.kind,
                outcome.code,
            )
        outcomes[2].classification = driver.classify_outcome(
            driver.PlannedCommand("claim", {"region": 0}, intent="claim"),
            "error",
            "not_adjacent",
        )
        agg = driver.aggregate_command_outcomes(outcomes)
        self.assertEqual(agg["commands_total"], 3)
        self.assertEqual(agg["rejections_total"], 2)
        self.assertEqual(agg["expected_rejections"], 1)
        self.assertEqual(agg["unexpected_rejections"], 1)
        self.assertAlmostEqual(agg["rejection_rate"], 2 / 3, places=5)
        self.assertEqual(agg["rejection_rate_by_code"], {"conflict": 1, "not_adjacent": 1})


class RecoveryAndMetricsTests(unittest.TestCase):
    def test_compare_recovery_snapshots(self):
        base = {
            "ok": True,
            "version": 12,
            "owners": {"0": 1, "1": 2},
            "stockpiles": {"1": 490, "2": 510},
            "proposals": [{"id": 1, "from": 1, "to": 2, "amount": 5}],
        }
        after = json.loads(json.dumps(base))
        self.assertTrue(driver.compare_recovery_snapshots(base, after)["ok"])
        mutated = json.loads(json.dumps(base))
        mutated["version"] = 13
        comparison = driver.compare_recovery_snapshots(base, mutated)
        self.assertFalse(comparison["ok"])
        self.assertFalse(comparison["checks"]["version_equal"])
        mutated = json.loads(json.dumps(base))
        mutated["stockpiles"]["1"] = 480
        self.assertFalse(driver.compare_recovery_snapshots(base, mutated)["checks"]["stockpiles_equal"])
        mutated = json.loads(json.dumps(base))
        mutated["owners"]["0"] = 2
        self.assertFalse(driver.compare_recovery_snapshots(base, mutated)["checks"]["owners_equal"])

    def test_prometheus_parse_and_delta(self):
        text = """# HELP ws_connections current
ws_connections{room="a"} 2
slow_evictions_total 1
ignored_nan NaN
hist_bucket{le="0.1"} 3
"""
        parsed = campaign.parse_prometheus(text)
        self.assertEqual(parsed["ws_connections{room=\"a\"}"], 2.0)
        self.assertEqual(parsed["slow_evictions_total"], 1.0)
        self.assertNotIn("ignored_nan", parsed)
        delta = campaign.metrics_delta(
            {"slow_evictions_total": 1, "same": 2}, {"slow_evictions_total": 3, "same": 2}
        )
        self.assertEqual(delta, {"slow_evictions_total": 2})
        selected = campaign.select_metrics_delta({"slow_evictions_total": 2, "other": 9})
        self.assertEqual(selected, {"slow_evictions_total": 2})

    def test_server_command_and_redaction(self):
        command = campaign.build_server_command("target/release/server", 4567)
        self.assertEqual(
            command,
            [
                "target/release/server",
                "--demo",
                "--addr",
                "127.0.0.1:4567",
                "--tick-interval-ms",
                "500",
                "--bots",
                "--bot-interval-ms",
                "1500",
            ],
        )
        redacted = campaign.redact_sensitive(
            "failed postgres://user:pass@127.0.0.1:5432/db?password=secret"
        )
        self.assertNotIn("pass", redacted)
        self.assertNotIn("secret", redacted)
        self.assertIn("<redacted>", redacted)


def make_eval_args(**overrides):
    values = {
        "p95_budget_ms": 250.0,
        "max_rejection_rate": 0.35,
        "max_unexpected_rejection_rate": 0.01,
        "min_achieved_ratio": 0.70,
        "max_timeouts": 0,
        "max_server_rss_mib": 0.0,
        "allow_missing_metrics": False,
        "reconnect": True,
    }
    values.update(overrides)
    return argparse.Namespace(**values)


def healthy_load_record():
    report = {
        "scenario": "mixed",
        "ok": True,
        "seed": 7,
        "room": "r1",
        "elapsed_ms": 500.0,
        "duration_ms": 400,
        "interval_ms": 100,
        "target_commands_per_s": 20.0,
        "achieved_commands_per_s": 19.5,
        "achieved_ratio": 0.975,
        "bootstrap": {
            "conflict_ok": True,
            "acceptance_ok": True,
            "rejection_ok": True,
        },
        "reconnect_converged_all": True,
        "reconnects": [{"ok": True, "role": "player", "player": 1, "previous_version": 1, "reconnected_version": 2}],
        "convergence": {"ok": True, "version": 7},
        "fresh_snapshot": {"ok": True, "version": 7, "matches_active": True},
        "protocol_errors": 0,
        "version_regressions": 0,
        "commands": {
            "commands_total": 40,
            "successes": 30,
            "expected_rejections": 10,
            "unexpected_rejections": 0,
            "unexpected_successes": 0,
            "timeouts": 0,
            "connection_errors": 0,
            "rejections_total": 10,
            "rejection_rate": 0.25,
            "expected_rejection_rate": 0.25,
            "unexpected_rejection_rate": 0.0,
            "rejection_rate_by_code": {"conflict": 10},
            "action_counts": {"claim": 10, "propose_transfer": 20, "accept_proposal": 5, "reject_proposal": 5},
            "latency_ms": {"count": 40, "min": 1.0, "p50": 2.0, "p95": 8.0, "p99": 10.0, "max": 11.0, "mean": 3.0},
        },
        "fast_spectator_updates_received": 40,
    }
    record = {
        "phase": "measured",
        "label": "run-1",
        "scenario": "mixed",
        "interval_ms": 100,
        "seed": 7,
        "room": "r1",
        "driver": {
            "driver_command": ["python3", "driver.py"],
            "duration_ms": 520.0,
            "returncode": 0,
            "timed_out": False,
            "stderr": "",
            "report": report,
        },
        "report": report,
        "resources": {
            "peak_rss_kib": 20480,
            "peak_rss_mib": 20.0,
            "cpu_seconds_delta": 0.05,
            "cpu_percent_avg": 10.0,
            "samples": [],
        },
        "metrics": {
            "before": {"ok": True, "samples": {}},
            "after": {"ok": True, "samples": {}},
            "delta": {},
            "selected_delta": {},
            "error": None,
        },
    }
    return record


class EvaluationAndOutputTests(unittest.TestCase):
    def test_evaluate_healthy_and_unhealthy_thresholds(self):
        record = healthy_load_record()
        args = make_eval_args()
        result, reasons = campaign.evaluate_load_run(record, args)
        self.assertTrue(result["healthy"], reasons)
        self.assertEqual(reasons, [])

        record["report"]["commands"]["latency_ms"]["p95"] = 300.0
        record["report"]["commands"]["rejection_rate"] = 0.6
        record["report"]["commands"]["unexpected_rejection_rate"] = 0.2
        record["report"]["achieved_ratio"] = 0.2
        record["report"]["fresh_snapshot"]["matches_active"] = False
        result, reasons = campaign.evaluate_load_run(record, args)
        self.assertFalse(result["healthy"])
        joined = " ".join(result["unhealthy_reasons"])
        self.assertIn("p95_budget_exceeded", joined)
        self.assertIn("rejection_rate_exceeded", joined)
        self.assertIn("unexpected_rejection_rate_exceeded", joined)
        self.assertIn("achieved_ratio_below_threshold", joined)
        self.assertIn("fresh_snapshot_mismatch", joined)

    def test_metrics_unavailable_reason(self):
        record = healthy_load_record()
        record["metrics"]["error"] = "HTTP 404"
        result, _ = campaign.evaluate_load_run(record, make_eval_args())
        self.assertFalse(result["healthy"])
        self.assertTrue(any("metrics_unavailable" in reason for reason in result["unhealthy_reasons"]))
        result2, _ = campaign.evaluate_load_run(
            record, make_eval_args(allow_missing_metrics=True)
        )
        self.assertTrue(result2["healthy"])

    def test_aggregate_load_step_and_outputs(self):
        record = healthy_load_record()
        args = make_eval_args()
        args.warmups = 0
        args.repetitions = 1
        step = campaign.aggregate_load_step(
            [(record, "raw/mixed/interval-100/run-1.json")], "mixed", 100, args
        )
        self.assertTrue(step["healthy"])
        self.assertEqual(step["latency_p95_ms"], 8.0)
        self.assertEqual(step["nominal_commands_per_s"], 20.0)
        self.assertEqual(step["rejection_rate"], 0.25)
        summary = {
            "schema": "formicarium-game-server-load-campaign-v1",
            "generated_at_utc": "2026-12-19T00:00:00Z",
            "metadata": {},
            "config": {},
            "criteria": {},
            "scenarios": {
                "mixed": {
                    "interval_steps_ms": [100],
                    "steps": [step],
                    "first_unhealthy": None,
                    "lower_bound": True,
                    "limit_note": "lower bound",
                },
                "recovery": {
                    "status": "skipped",
                    "skipped": True,
                    "healthy": None,
                    "unhealthy_reasons": [],
                    "reason": "no durable backend",
                    "runs": [],
                },
            },
            "first_unhealthy": {"mixed": None},
            "lower_bound": True,
            "raw_files": ["raw/mixed/interval-100/run-1.json"],
        }
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            campaign.write_summary_csv(out / "summary.csv", summary)
            with (out / "summary.csv").open(newline="", encoding="utf-8") as handle:
                rows = list(csv.DictReader(handle))
            self.assertEqual(len(rows), 2)
            self.assertEqual(rows[0]["scenario"], "mixed")
            self.assertEqual(rows[0]["healthy"], "true")
            self.assertEqual(rows[1]["status"], "skipped")
            chart_args = argparse.Namespace(
                seed=7,
                warmups=0,
                repetitions=1,
                p95_budget_ms=250.0,
                min_achieved_ratio=0.7,
                max_rejection_rate=0.35,
            )
            charts = campaign.render_charts(out / "charts", summary, chart_args)
            self.assertIn("latency_p95_mixed.svg", charts)
            self.assertIn("throughput_mixed.svg", charts)
            self.assertIn("rejection_rate_mixed.svg", charts)
            for filename in charts:
                text = (out / "charts" / filename).read_text(encoding="utf-8")
                self.assertTrue(text.startswith("<svg"))
                self.assertIn("</svg>", text)


class LoopbackWebSocketTests(unittest.IsolatedAsyncioTestCase):
    async def test_client_handshake_ping_pong_masked_send_and_close(self):
        received = {}

        async def read_frame(reader, buffer):
            while True:
                frame = try_decode_frame(buffer)
                if frame is not None:
                    return frame
                chunk = await reader.read(4096)
                if not chunk:
                    raise ConnectionClosed("eof")
                buffer.extend(chunk)

        async def handler(reader, writer):
            try:
                raw = await reader.readuntil(b"\r\n\r\n")
                lines = raw.decode("iso-8859-1").split("\r\n")
                headers = {}
                for line in lines[1:]:
                    if ":" in line:
                        key, value = line.split(":", 1)
                        headers[key.strip().lower()] = value.strip()
                accept = build_websocket_accept(headers["sec-websocket-key"])
                response = (
                    "HTTP/1.1 101 Switching Protocols\r\n"
                    "Upgrade: websocket\r\n"
                    "Connection: Upgrade\r\n"
                    f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
                ).encode("ascii")
                writer.write(response)
                snapshot = json.dumps(snapshot_message(0, {0: None})).encode("utf-8")
                writer.write(encode_frame(OPCODE_PING, b"ping"))
                writer.write(encode_frame(OPCODE_TEXT, snapshot))
                await writer.drain()
                buffer = bytearray()
                pong = await read_frame(reader, buffer)
                received["pong"] = (pong.opcode, pong.payload)
                command = await read_frame(reader, buffer)
                received["command"] = (command.opcode, command.payload)
                writer.write(encode_frame(OPCODE_CLOSE, struct.pack("!H", 1000)))
                await writer.drain()
            finally:
                writer.close()
                try:
                    await writer.wait_closed()
                except Exception:
                    pass

        server = await asyncio.start_server(handler, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        try:
            ws = await WebSocketConnection.connect(
                f"ws://127.0.0.1:{port}/ws?room=r&role=player&id=1",
                timeout=2.0,
                rcvbuf=4096,
            )
            text = await ws.recv_text(timeout=2.0)
            parsed = driver.parse_server_message(text)
            self.assertEqual(parsed["type"], "snapshot")
            await ws.send_text('{"type":"command","id":"c1","action":"claim","region":0}')
            with self.assertRaises(ConnectionClosed) as closed:
                await ws.recv_text(timeout=2.0)
            self.assertEqual(closed.exception.code, 1000)
            await ws.close()
        finally:
            server.close()
            await server.wait_closed()
        self.assertEqual(received["pong"], (OPCODE_PONG, b"ping"))
        opcode, payload = received["command"]
        self.assertEqual(opcode, OPCODE_TEXT)
        self.assertEqual(
            json.loads(payload.decode("utf-8")),
            {"type": "command", "id": "c1", "action": "claim", "region": 0},
        )


if __name__ == "__main__":
    unittest.main()
