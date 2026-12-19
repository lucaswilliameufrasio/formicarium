#!/usr/bin/env python3
"""Real WebSocket driver for the Formicarium game server load campaign.

This module is intentionally dependency-free (Python standard library only).
It talks to the server exactly through the public protocol:

  POST /rooms {"room": "<alphanumeric>"}
  GET  /ws?room=<room>&role=player&id=1
  GET  /ws?room=<room>&role=spectator

The driver exercises claims, conflicting claims, transfer proposals,
acceptance, rejection, reconnect snapshots and a slow spectator.  The
campaign runner in run.py starts an isolated server per run and wraps this
driver with bounded timeouts, metrics, resource sampling and output files.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import math
import random
import re
import sys
import time
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlencode, urlsplit, urlunsplit

from wire import ConnectionClosed, WebSocketConnection, WebSocketError

ROOM_RE = re.compile(r"^[A-Za-z0-9]+$")
PLAYER_IDS = (1, 2)
ERROR_CODES = {
    "conflict",
    "not_adjacent",
    "invalid_region",
    "unsupported_action",
    "invalid_command",
    "invalid_target",
    "invalid_amount",
    "unknown_proposal",
    "forbidden",
    "insufficient_resources",
}


class ProtocolViolation(Exception):
    """A server message did not match the documented JSON protocol."""


def utc_now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def validate_room_name(room: str) -> str:
    if not isinstance(room, str) or not ROOM_RE.fullmatch(room):
        raise ValueError("room must be non-empty alphanumeric")
    if len(room) > 96:
        raise ValueError("room must be at most 96 characters")
    return room


def make_room_name(prefix: str, seed: int, nonce: str) -> str:
    raw = re.sub(r"[^A-Za-z0-9]", "", f"{prefix}{seed}{nonce}")
    if not raw:
        raw = "room"
    if not raw[0].isalpha():
        raw = f"r{raw}"
    return raw[:96]


def derived_seed(base_seed: int, *parts: Any) -> int:
    digest = hashlib.sha256(
        "|".join([str(base_seed), *(str(part) for part in parts)]).encode("utf-8")
    ).digest()
    return int.from_bytes(digest[:8], "big") & 0x7FFFFFFF


def build_ws_url(base_url: str, room: str, role: str, player_id: int | None = None) -> str:
    validate_room_name(room)
    parts = urlsplit(base_url)
    if parts.scheme not in ("http", "https", "ws", "wss"):
        raise ValueError(f"unsupported base URL scheme: {base_url!r}")
    scheme = "wss" if parts.scheme in ("https", "wss") else "ws"
    base_path = parts.path.rstrip("/")
    path = f"{base_path}/ws"
    query_items = [("room", room), ("role", role)]
    if role == "player":
        if player_id is None:
            raise ValueError("player role requires player_id")
        query_items.append(("id", str(player_id)))
    elif role != "spectator":
        raise ValueError(f"unsupported role {role!r}")
    return urlunsplit((scheme, parts.netloc, path, urlencode(query_items), ""))


def parse_server_message(raw: str | bytes) -> dict[str, Any]:
    if isinstance(raw, bytes):
        try:
            raw = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ProtocolViolation("server frame is not UTF-8") from exc
    try:
        message = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ProtocolViolation(f"invalid JSON: {exc}") from exc
    if not isinstance(message, dict):
        raise ProtocolViolation("message must be a JSON object")
    kind = message.get("type")
    if kind == "snapshot":
        if not isinstance(message.get("version"), int) or isinstance(message.get("version"), bool):
            raise ProtocolViolation("snapshot missing integer version")
        if not isinstance(message.get("regions"), list):
            raise ProtocolViolation("snapshot missing regions list")
        role = message.get("role")
        if not isinstance(role, dict) or role.get("kind") not in ("player", "spectator"):
            raise ProtocolViolation("snapshot missing role view")
        private = message.get("private")
        if private is not None and not isinstance(private, dict):
            raise ProtocolViolation("snapshot private must be object or null")
        if "proposals" in message and not isinstance(message["proposals"], list):
            raise ProtocolViolation("snapshot proposals must be a list")
    elif kind == "update":
        if not isinstance(message.get("version"), int) or isinstance(message.get("version"), bool):
            raise ProtocolViolation("update missing integer version")
        event = message.get("event")
        if not isinstance(event, dict) or not isinstance(event.get("kind"), str):
            raise ProtocolViolation("update missing event kind")
    elif kind == "error":
        if not isinstance(message.get("code"), str):
            raise ProtocolViolation("error missing string code")
    else:
        raise ProtocolViolation(f"unknown server message type {kind!r}")
    return message


@dataclass
class ClientState:
    role_kind: str
    player_id: int | None = None
    protocol: int | None = None
    version: int | None = None
    regions: dict[int, dict[str, Any]] = field(default_factory=dict)
    proposals: dict[int, dict[str, Any]] = field(default_factory=dict)
    private_stockpile: int | None = None
    outbound_queue: int | None = None
    version_regressions: int = 0
    snapshots_received: int = 0
    updates_received: int = 0
    errors_received: int = 0
    unknown_events: int = 0

    def owners(self) -> dict[str, int | None]:
        return {str(region_id): info.get("owner") for region_id, info in sorted(self.regions.items())}

    def apply(self, message: dict[str, Any]) -> None:
        kind = message.get("type")
        if "protocol" in message and isinstance(message["protocol"], int):
            self.protocol = message["protocol"]
        if kind == "snapshot":
            self.snapshots_received += 1
            self.version = message["version"]
            self.regions = {}
            for region in message["regions"]:
                if not isinstance(region, dict):
                    raise ProtocolViolation("region view must be an object")
                region_id = region.get("id")
                if not isinstance(region_id, int) or isinstance(region_id, bool):
                    raise ProtocolViolation("region id must be an integer")
                neighbors = region.get("neighbors", [])
                resource = region.get("resource", 0)
                self.regions[region_id] = {
                    "owner": region.get("owner"),
                    "neighbors": list(neighbors) if isinstance(neighbors, list) else [],
                    "resource": resource if isinstance(resource, int) else 0,
                }
            self.proposals = {}
            for proposal in message.get("proposals", []) or []:
                if isinstance(proposal, dict) and isinstance(proposal.get("id"), int):
                    self.proposals[proposal["id"]] = dict(proposal)
            private = message.get("private")
            self.private_stockpile = (
                private.get("stockpile") if isinstance(private, dict) else None
            )
            if isinstance(message.get("outbound_queue"), int):
                self.outbound_queue = message["outbound_queue"]
        elif kind == "update":
            self.updates_received += 1
            version = message["version"]
            if self.version is not None and version < self.version:
                self.version_regressions += 1
            self.version = version
            event = message["event"]
            event_kind = event.get("kind")
            if event_kind == "claim":
                region = event.get("region")
                owner = event.get("owner", event.get("player"))
                if isinstance(region, int) and region in self.regions:
                    self.regions[region]["owner"] = owner
                elif isinstance(region, int):
                    self.regions[region] = {
                        "owner": owner,
                        "neighbors": [],
                        "resource": 0,
                    }
            elif event_kind == "proposal_created":
                proposal_id = event.get("proposal_id")
                if isinstance(proposal_id, int):
                    self.proposals[proposal_id] = {
                        "id": proposal_id,
                        "from": event.get("from"),
                        "to": event.get("to"),
                        "amount": event.get("amount"),
                    }
            elif event_kind in ("transfer", "proposal_rejected"):
                proposal_id = event.get("proposal_id")
                if isinstance(proposal_id, int):
                    self.proposals.pop(proposal_id, None)
            else:
                self.unknown_events += 1
            private = message.get("private")
            if isinstance(private, dict) and isinstance(private.get("stockpile"), int):
                self.private_stockpile = private["stockpile"]
        elif kind == "error":
            self.errors_received += 1
        else:
            raise ProtocolViolation(f"unknown message type {kind!r}")


@dataclass
class PlannedCommand:
    action: str
    params: dict[str, Any]
    intent: str = "workload"
    allow_error_codes: tuple[str, ...] = ()
    require_error: bool = False

    def payload(self, request_id: str) -> dict[str, Any]:
        body = {"type": "command", "id": request_id, "action": self.action}
        body.update(self.params)
        return body


@dataclass
class CommandOutcome:
    request_id: str
    action: str
    intent: str
    sent_at: float
    received_at: float | None
    latency_ms: float | None
    kind: str  # success | error | timeout | connection_error
    code: str | None = None
    message: dict[str, Any] | None = None
    classification: str = "unclassified"

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "action": self.action,
            "intent": self.intent,
            "latency_ms": round(self.latency_ms, 3) if self.latency_ms is not None else None,
            "kind": self.kind,
            "code": self.code,
            "classification": self.classification,
            "response": self.message,
        }


def classify_outcome(plan: PlannedCommand, kind: str, code: str | None) -> str:
    if kind in ("timeout", "connection_error"):
        return kind
    if plan.require_error:
        if kind == "error":
            if not plan.allow_error_codes or code in plan.allow_error_codes:
                return "expected_rejection"
            return "unexpected_rejection"
        return "unexpected_success"
    if kind == "success":
        return "success"
    if code in plan.allow_error_codes:
        return "expected_rejection"
    return "unexpected_rejection"


# The planner reads its own client view while earlier commands are still in
# flight. A transfer or claim acknowledged after the plan can make a stockpile
# too small; the server's insufficient_resources answer is then correct, not a
# fault. Codes outside this set (rate_limit, persistence, unknown) stay unexpected.
STALE_VIEW_CODES = ("conflict", "insufficient_resources")


class CommandPlanner:
    """Seeded deterministic command planner for one player connection."""

    def __init__(self, player_id: int, other_id: int, seed: int):
        self.player_id = player_id
        self.other_id = other_id
        self.rng = random.Random(seed)

    def plan(self, state: ClientState, seq: int) -> PlannedCommand:
        roll = self.rng.random()
        pending_to_me = sorted(
            proposal_id
            for proposal_id, proposal in state.proposals.items()
            if proposal.get("to") == self.player_id
            and proposal.get("from") == self.other_id
        )
        owned = sorted(
            region_id
            for region_id, info in state.regions.items()
            if info.get("owner") == self.player_id
        )
        owned_by_any = sorted(
            region_id
            for region_id, info in state.regions.items()
            if info.get("owner") is not None
        )
        owned_by_other = sorted(
            region_id
            for region_id, info in state.regions.items()
            if info.get("owner") not in (None, self.player_id)
        )
        owned_set = set(owned)
        stockpile = state.private_stockpile if isinstance(state.private_stockpile, int) else 0

        if roll < 0.34:
            # Legal expansion when possible, otherwise an intentional conflict/broke claim.
            legal = []
            for region_id, info in sorted(state.regions.items()):
                if info.get("owner") is not None:
                    continue
                resource = info.get("resource", 0)
                if not isinstance(resource, int) or resource > stockpile:
                    continue
                neighbors = info.get("neighbors", [])
                if not owned_set or any(neighbor in owned_set for neighbor in neighbors):
                    legal.append(region_id)
            if legal:
                region = self.rng.choice(legal)
                return PlannedCommand(
                    "claim",
                    {"region": region},
                    intent="claim",
                    allow_error_codes=STALE_VIEW_CODES,
                )
            if owned_by_other or owned:
                target_pool = owned_by_other or owned
                return PlannedCommand(
                    "claim",
                    {"region": self.rng.choice(target_pool)},
                    intent="conflict",
                    allow_error_codes=STALE_VIEW_CODES,
                    require_error=True,
                )
            region = self.rng.choice(sorted(state.regions)) if state.regions else 0
            return PlannedCommand(
                "claim",
                {"region": region},
                intent="conflict",
                allow_error_codes=("conflict", "insufficient_resources"),
                require_error=True,
            )
        if roll < 0.46:
            target_pool = owned_by_other or owned_by_any or owned
            if target_pool:
                region = self.rng.choice(target_pool)
                return PlannedCommand(
                    "claim",
                    {"region": region},
                    intent="conflict",
                    allow_error_codes=STALE_VIEW_CODES,
                    require_error=True,
                )
            amount = self.rng.choice((1, 5, 10, 25))
            if stockpile > 0:
                amount = min(amount, stockpile)
            return PlannedCommand(
                "propose_transfer",
                {"to": self.other_id, "amount": max(1, amount)},
                intent="propose",
                allow_error_codes=STALE_VIEW_CODES,
            )
        if roll < 0.68:
            amount = self.rng.choice((1, 5, 10, 25))
            if stockpile > 0:
                amount = min(amount, stockpile)
            return PlannedCommand(
                "propose_transfer",
                {"to": self.other_id, "amount": max(1, amount)},
                intent="propose",
                allow_error_codes=STALE_VIEW_CODES,
            )
        if roll < 0.84 and pending_to_me:
            proposal_id = self.rng.choice(pending_to_me)
            return PlannedCommand(
                "accept_proposal",
                {"proposal_id": proposal_id},
                intent="accept",
                allow_error_codes=STALE_VIEW_CODES,
            )
        if roll < 0.94 and pending_to_me:
            proposal_id = self.rng.choice(pending_to_me)
            return PlannedCommand(
                "reject_proposal",
                {"proposal_id": proposal_id},
                intent="reject",
                allow_error_codes=STALE_VIEW_CODES,
            )
        # Fall back to a proposal when no pending proposal exists to act on.
        amount = self.rng.choice((1, 5, 10))
        if stockpile > 0:
            amount = min(amount, stockpile)
        return PlannedCommand(
            "propose_transfer",
            {"to": self.other_id, "amount": max(1, amount)},
            intent="propose",
        )


class ClientSession:
    """One WebSocket connection with an active reader and one outstanding command."""

    def __init__(
        self,
        url: str,
        role_kind: str,
        player_id: int | None = None,
        *,
        rcvbuf: int | None = None,
    ):
        self.url = url
        self.role_kind = role_kind
        self.player_id = player_id
        self.rcvbuf = rcvbuf
        self.ws: WebSocketConnection | None = None
        self.state = ClientState(role_kind, player_id)
        self._receiver_task: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()
        self._snapshot_event = asyncio.Event()
        self._pending: dict[str, Any] | None = None
        self._pending_future: asyncio.Future[CommandOutcome] | None = None
        self._send_sequence = 0
        self.connected_at: float | None = None
        self.closed_event: str | None = None
        self.reconnects = 0
        self.protocol_errors = 0
        self.messages_received = 0
        self.bytes_received = 0
        self.commands_sent = 0
        self.commands_completed = 0
        self.command_timeouts = 0
        self.background_errors: list[dict[str, Any]] = []
        self.reconnect_history: list[dict[str, Any]] = []

    async def connect(self, *, timeout: float = 5.0) -> None:
        self._stop = asyncio.Event()
        self._snapshot_event = asyncio.Event()
        self._pending = None
        self._pending_future = None
        self.closed_event = None
        self.ws = await WebSocketConnection.connect(
            self.url, timeout=timeout, rcvbuf=self.rcvbuf
        )
        self.connected_at = time.monotonic()
        self.state = ClientState(self.role_kind, self.player_id)
        self._receiver_task = asyncio.create_task(self._receiver_loop())
        try:
            await asyncio.wait_for(self._snapshot_event.wait(), timeout=timeout)
        except asyncio.TimeoutError as exc:
            await self.close()
            raise TimeoutError("timed out waiting for initial snapshot") from exc

    async def _receiver_loop(self) -> None:
        assert self.ws is not None
        try:
            while not self._stop.is_set():
                try:
                    text = await self.ws.recv_text(timeout=0.25)
                except asyncio.TimeoutError:
                    continue
                except ConnectionClosed as exc:
                    self.closed_event = f"closed:{exc.code}:{exc.reason}"
                    self._fail_pending("connection_error")
                    break
                except WebSocketError as exc:
                    self.protocol_errors += 1
                    self.closed_event = f"websocket_error:{exc}"
                    self._fail_pending("connection_error")
                    break
                now = time.monotonic()
                self.messages_received += 1
                self.bytes_received += len(text.encode("utf-8"))
                try:
                    message = parse_server_message(text)
                    self.state.apply(message)
                except ProtocolViolation as exc:
                    self.protocol_errors += 1
                    if len(self.background_errors) < 20:
                        self.background_errors.append({"error": str(exc), "at": utc_now()})
                    continue
                if message.get("type") == "snapshot" and not self._snapshot_event.is_set():
                    self._snapshot_event.set()
                self._maybe_resolve_pending(message, now)
        except asyncio.CancelledError:
            raise
        finally:
            self._fail_pending("connection_error")

    def _fail_pending(self, kind: str) -> None:
        future = self._pending_future
        pending = self._pending
        if future is not None and not future.done() and pending is not None:
            plan: PlannedCommand = pending["plan"]
            outcome = CommandOutcome(
                request_id=pending["request_id"],
                action=plan.action,
                intent=plan.intent,
                sent_at=pending["sent_at"],
                received_at=None,
                latency_ms=None,
                kind=kind,
                classification=kind,
            )
            future.set_result(outcome)
        self._pending = None
        self._pending_future = None

    def _maybe_resolve_pending(self, message: dict[str, Any], received_at: float) -> None:
        pending = self._pending
        future = self._pending_future
        if pending is None or future is None or future.done():
            return
        plan: PlannedCommand = pending["plan"]
        request_id: str = pending["request_id"]
        matched = False
        if message.get("type") == "error":
            if message.get("request_id") == request_id:
                matched = True
            elif message.get("request_id") is None:
                # A protocol error without request id is still relevant to the active client.
                if len(self.background_errors) < 20:
                    self.background_errors.append(
                        {"error": message.get("message"), "code": message.get("code")}
                    )
                    self.protocol_errors += 1
                return
        elif message.get("type") == "update":
            event = message.get("event", {})
            kind = event.get("kind")
            if plan.action == "claim":
                target = plan.params.get("region")
                matched = (
                    kind == "claim"
                    and event.get("player") == self.player_id
                    and event.get("region") == target
                )
            elif plan.action == "propose_transfer":
                matched = (
                    kind == "proposal_created"
                    and event.get("from") == self.player_id
                    and event.get("to") == plan.params.get("to")
                    and event.get("amount") == plan.params.get("amount")
                )
            elif plan.action == "accept_proposal":
                matched = (
                    kind == "transfer"
                    and event.get("proposal_id") == plan.params.get("proposal_id")
                )
            elif plan.action == "reject_proposal":
                matched = (
                    kind == "proposal_rejected"
                    and event.get("proposal_id") == plan.params.get("proposal_id")
                )
        if not matched:
            return
        latency_ms = (received_at - pending["sent_at"]) * 1000.0
        if message.get("type") == "error":
            kind = "error"
            code = message.get("code")
        else:
            kind = "success"
            code = None
        classification = classify_outcome(plan, kind, code)
        outcome = CommandOutcome(
            request_id=request_id,
            action=plan.action,
            intent=plan.intent,
            sent_at=pending["sent_at"],
            received_at=received_at,
            latency_ms=latency_ms,
            kind=kind,
            code=code,
            message=message,
            classification=classification,
        )
        self._pending = None
        self._pending_future = None
        future.set_result(outcome)

    async def execute(
        self,
        plan: PlannedCommand,
        *,
        timeout: float,
        request_id: str | None = None,
    ) -> CommandOutcome:
        if self.ws is None or self.ws.closed:
            outcome = CommandOutcome(
                request_id=request_id or "disconnected",
                action=plan.action,
                intent=plan.intent,
                sent_at=time.monotonic(),
                received_at=None,
                latency_ms=None,
                kind="connection_error",
                classification="connection_error",
            )
            return outcome
        if self._pending is not None:
            raise RuntimeError("ClientSession supports one outstanding command at a time")
        self._send_sequence += 1
        request_id = request_id or f"p{self.player_id or 0}-{self._send_sequence}"
        future: asyncio.Future[CommandOutcome] = asyncio.get_running_loop().create_future()
        sent_at = time.monotonic()
        self._pending = {
            "request_id": request_id,
            "plan": plan,
            "sent_at": sent_at,
        }
        self._pending_future = future
        self.commands_sent += 1
        payload = json.dumps(plan.payload(request_id), separators=(",", ":"))
        try:
            await self.ws.send_text(payload, timeout=timeout)
        except (ConnectionClosed, WebSocketError, asyncio.TimeoutError):
            self._pending = None
            self._pending_future = None
            if not future.done():
                future.cancel()
            self.commands_completed += 1
            return CommandOutcome(
                request_id=request_id,
                action=plan.action,
                intent=plan.intent,
                sent_at=sent_at,
                received_at=None,
                latency_ms=None,
                kind="connection_error",
                classification="connection_error",
            )
        try:
            outcome = await asyncio.wait_for(future, timeout=timeout)
        except asyncio.TimeoutError:
            self.command_timeouts += 1
            self._pending = None
            self._pending_future = None
            outcome = CommandOutcome(
                request_id=request_id,
                action=plan.action,
                intent=plan.intent,
                sent_at=sent_at,
                received_at=None,
                latency_ms=None,
                kind="timeout",
                classification="timeout",
            )
        self.commands_completed += 1
        return outcome

    async def reconnect(self, *, timeout: float = 5.0) -> dict[str, Any]:
        previous_version = self.state.version
        previous_owners = self.state.owners()
        old_closed = self.closed_event
        await self._close_transport()
        await self.connect(timeout=timeout)
        version = self.state.version
        result = {
            "role": self.role_kind,
            "player": self.player_id,
            "previous_version": previous_version,
            "reconnected_version": version,
            "version_not_regressed": (
                previous_version is None
                or (version is not None and version >= previous_version)
            ),
            "owners_equal_when_same_version": (
                version == previous_version and self.state.owners() == previous_owners
            ),
            "old_connection_closed_state": old_closed,
            "ok": version is not None
            and (previous_version is None or version >= previous_version),
            "at": utc_now(),
        }
        self.reconnects += 1
        self.reconnect_history.append(result)
        return result

    async def _close_transport(self) -> None:
        self._stop.set()
        task = self._receiver_task
        self._receiver_task = None
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        ws = self.ws
        self.ws = None
        if ws is not None:
            await ws.close()

    async def close(self) -> None:
        await self._close_transport()

    def metrics(self) -> dict[str, Any]:
        return {
            "role": self.role_kind,
            "player": self.player_id,
            "connected": self.ws is not None and not self.ws.closed,
            "closed_event": self.closed_event,
            "snapshots_received": self.state.snapshots_received,
            "updates_received": self.state.updates_received,
            "errors_received": self.state.errors_received,
            "messages_received": self.messages_received,
            "bytes_received": self.bytes_received,
            "protocol_errors": self.protocol_errors,
            "version": self.state.version,
            "private_stockpile": self.state.private_stockpile,
            "version_regressions": self.state.version_regressions,
            "unknown_events": self.state.unknown_events,
            "commands_sent": self.commands_sent,
            "commands_completed": self.commands_completed,
            "command_timeouts": self.command_timeouts,
            "reconnects": self.reconnects,
            "reconnect_history": self.reconnect_history,
            "outbound_queue": self.state.outbound_queue,
            "background_errors": self.background_errors,
        }


def nearest_rank(values: list[float | int], quantile: float) -> float | None:
    vals = sorted(
        float(v)
        for v in values
        if isinstance(v, (int, float)) and not isinstance(v, bool)
    )
    if not vals:
        return None
    if len(vals) == 1:
        return vals[0]
    rank = math.ceil(quantile * len(vals))
    index = min(max(rank - 1, 0), len(vals) - 1)
    return vals[index]


def percentile_summary(values: list[float | int]) -> dict[str, Any]:
    vals = sorted(
        float(v)
        for v in values
        if isinstance(v, (int, float)) and not isinstance(v, bool)
    )
    if not vals:
        return {
            "count": 0,
            "min": None,
            "p50": None,
            "p95": None,
            "p99": None,
            "max": None,
            "mean": None,
        }
    return {
        "count": len(vals),
        "min": round(vals[0], 4),
        "p50": round(nearest_rank(vals, 0.50), 4),
        "p95": round(nearest_rank(vals, 0.95), 4),
        "p99": round(nearest_rank(vals, 0.99), 4),
        "max": round(vals[-1], 4),
        "mean": round(sum(vals) / len(vals), 4),
    }


async def read_single_snapshot(
    base_url: str,
    room: str,
    role: str,
    player_id: int | None = None,
    *,
    timeout: float = 3.0,
) -> tuple[ClientState, dict[str, Any]]:
    url = build_ws_url(base_url, room, role, player_id)
    ws = await WebSocketConnection.connect(url, timeout=timeout)
    try:
        text = await ws.recv_text(timeout=timeout)
        message = parse_server_message(text)
        if message.get("type") != "snapshot":
            raise ProtocolViolation(
                f"{role} connection did not start with a snapshot: {message.get('type')}"
            )
        state = ClientState(role, player_id)
        state.apply(message)
        return state, message
    finally:
        await ws.close()


async def capture_consistent_snapshot(
    base_url: str,
    room: str,
    *,
    players: tuple[int, ...] = PLAYER_IDS,
    timeout_ms: int = 3000,
    include_spectator: bool = True,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_ms / 1000.0
    attempts = 0
    last_versions: list[int | None] = []
    while time.monotonic() < deadline:
        attempts += 1
        states: dict[str, ClientState] = {}
        try:
            for player_id in players:
                state, _ = await read_single_snapshot(
                    base_url, room, "player", player_id, timeout=min(2.0, timeout_ms / 1000.0)
                )
                states[f"player{player_id}"] = state
            if include_spectator:
                state, _ = await read_single_snapshot(
                    base_url, room, "spectator", None, timeout=min(2.0, timeout_ms / 1000.0)
                )
                states["spectator"] = state
        except (OSError, WebSocketError, asyncio.TimeoutError, ProtocolViolation) as exc:
            await asyncio.sleep(0.02)
            last_versions = [f"error:{type(exc).__name__}"]  # type: ignore[list-item]
            continue
        versions = [state.version for state in states.values()]
        last_versions = versions
        if len(set(versions)) == 1 and versions[0] is not None:
            first = next(iter(states.values()))
            owners = first.owners()
            owners_consistent = all(state.owners() == owners for state in states.values())
            if owners_consistent:
                stockpiles: dict[str, int | None] = {}
                for player_id in players:
                    state = states[f"player{player_id}"]
                    stockpiles[str(player_id)] = state.private_stockpile
                proposals_source = states.get("spectator", first)
                proposals = sorted(
                    (dict(proposal) for proposal in proposals_source.proposals.values()),
                    key=lambda item: item.get("id", 0),
                )
                return {
                    "ok": True,
                    "attempts": attempts,
                    "protocol": first.protocol,
                    "version": versions[0],
                    "owners": owners,
                    "stockpiles": stockpiles,
                    "proposals": proposals,
                    "players": list(players),
                    "includes_spectator": include_spectator,
                }
        await asyncio.sleep(0.02)
    return {
        "ok": False,
        "attempts": attempts,
        "last_versions": last_versions,
        "error": "could not capture a consistent same-version snapshot before timeout",
        "players": list(players),
    }


def compare_recovery_snapshots(
    before: dict[str, Any], after: dict[str, Any]
) -> dict[str, Any]:
    checks = {
        "before_ok": before.get("ok") is True,
        "after_ok": after.get("ok") is True,
        "version_equal": before.get("version") == after.get("version"),
        "owners_equal": before.get("owners") == after.get("owners"),
        "stockpiles_equal": before.get("stockpiles") == after.get("stockpiles"),
        "proposals_equal": before.get("proposals") == after.get("proposals"),
        "nonzero_activity": isinstance(before.get("version"), int)
        and before.get("version", 0) > 0,
    }
    ok = all(checks.values())
    return {"ok": ok, "checks": checks, "before": before, "after": after}


async def wait_for_active_convergence(
    sessions: list[ClientSession], timeout_ms: int = 1500
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_ms / 1000.0
    last: dict[str, Any] = {}
    while time.monotonic() < deadline:
        versions = [session.state.version for session in sessions]
        owners = [session.state.owners() for session in sessions]
        last = {
            "versions": versions,
            "owners_equal": all(item == owners[0] for item in owners) if owners else True,
        }
        if (
            sessions
            and all(version is not None for version in versions)
            and len(set(versions)) == 1
            and last["owners_equal"]
        ):
            return {
                "ok": True,
                "version": versions[0],
                "owners": owners[0],
                "versions": versions,
                "checked_sessions": len(sessions),
            }
        await asyncio.sleep(0.01)
    return {
        "ok": False,
        "error": "active clients did not converge before timeout",
        "last": last,
        "checked_sessions": len(sessions),
    }


async def confirm_fresh_snapshot_matches_active(
    sessions: list[ClientSession],
    base_url: str,
    room: str,
    *,
    timeout_ms: int = 1500,
) -> dict[str, Any]:
    """Capture a fresh consistent snapshot that matches all active clients."""
    deadline = time.monotonic() + timeout_ms / 1000.0
    attempts = 0
    last: dict[str, Any] = {}
    while time.monotonic() < deadline:
        attempts += 1
        remaining_ms = max(50, int((deadline - time.monotonic()) * 1000.0))
        fresh = await capture_consistent_snapshot(
            base_url, room, timeout_ms=min(remaining_ms, 800)
        )
        last = {"fresh": fresh, "attempts": attempts}
        if fresh.get("ok") is not True:
            await asyncio.sleep(0.01)
            continue
        target_version = fresh.get("version")
        fresh_owners = fresh.get("owners")
        # Wait briefly for live clients to reach the captured version.
        wait_deadline = min(deadline, time.monotonic() + 0.25)
        while time.monotonic() < wait_deadline:
            versions = [session.state.version for session in sessions]
            if all(
                isinstance(version, int) and version >= target_version
                for version in versions
            ):
                break
            await asyncio.sleep(0.005)
        versions = [session.state.version for session in sessions]
        if any(version != target_version for version in versions):
            # A tick advanced a client past the fresh snapshot; retry.
            await asyncio.sleep(0.005)
            continue
        if all(session.state.owners() == fresh_owners for session in sessions):
            return {
                "ok": True,
                "attempts": attempts,
                "version": target_version,
                "owners": fresh_owners,
                "stockpiles": fresh.get("stockpiles"),
                "proposals": fresh.get("proposals"),
                "matches_active": True,
            }
        await asyncio.sleep(0.01)
    return {
        "ok": False,
        "attempts": attempts,
        "matches_active": False,
        "error": "fresh snapshot did not match active clients before timeout",
        "last": last,
    }


def aggregate_command_outcomes(outcomes: list[CommandOutcome]) -> dict[str, Any]:
    classifications: dict[str, int] = {}
    rejection_by_code: dict[str, int] = {}
    rejection_by_intent: dict[str, int] = {}
    action_counts: dict[str, int] = {}
    latencies: list[float] = []
    for outcome in outcomes:
        classifications[outcome.classification] = (
            classifications.get(outcome.classification, 0) + 1
        )
        action_counts[outcome.action] = action_counts.get(outcome.action, 0) + 1
        if outcome.kind == "error":
            code = outcome.code or "unknown"
            rejection_by_code[code] = rejection_by_code.get(code, 0) + 1
            rejection_by_intent[outcome.intent] = (
                rejection_by_intent.get(outcome.intent, 0) + 1
            )
        if outcome.latency_ms is not None:
            latencies.append(outcome.latency_ms)
    total = len(outcomes)
    rejections = sum(rejection_by_code.values())
    expected_rejections = classifications.get("expected_rejection", 0)
    unexpected_rejections = classifications.get("unexpected_rejection", 0)
    errors = rejections
    return {
        "commands_total": total,
        "successes": classifications.get("success", 0),
        "expected_rejections": expected_rejections,
        "unexpected_rejections": unexpected_rejections,
        "unexpected_successes": classifications.get("unexpected_success", 0),
        "timeouts": classifications.get("timeout", 0),
        "connection_errors": classifications.get("connection_error", 0),
        "classifications": classifications,
        "rejections_total": rejections,
        "rejection_rate": round(rejections / total, 6) if total else None,
        "expected_rejection_rate": round(expected_rejections / total, 6) if total else None,
        "unexpected_rejection_rate": round(unexpected_rejections / total, 6)
        if total
        else None,
        "rejection_rate_by_code": dict(sorted(rejection_by_code.items())),
        "rejection_rate_by_intent": dict(sorted(rejection_by_intent.items())),
        "action_counts": dict(sorted(action_counts.items())),
        "latency_ms": percentile_summary(latencies),
        "latency_samples_ms": [round(value, 3) for value in sorted(latencies)],
        "errors_total": errors,
    }


async def _create_players_and_spectator(
    config: "DriverConfig", *, include_fast_spectator: bool = True
) -> tuple[ClientSession, ClientSession, ClientSession | None]:
    timeout = config.connect_timeout_ms / 1000.0
    p1 = ClientSession(build_ws_url(config.base_url, config.room, "player", 1), "player", 1)
    p2 = ClientSession(build_ws_url(config.base_url, config.room, "player", 2), "player", 2)
    tasks = [p1.connect(timeout=timeout), p2.connect(timeout=timeout)]
    spectator = None
    if include_fast_spectator:
        spectator = ClientSession(
            build_ws_url(config.base_url, config.room, "spectator"), "spectator", None
        )
        tasks.append(spectator.connect(timeout=timeout))
    try:
        await asyncio.gather(*tasks)
    except Exception:
        await asyncio.gather(
            *(session.close() for session in (p1, p2, spectator) if session is not None),
            return_exceptions=True,
        )
        raise
    return p1, p2, spectator


async def _bootstrap_mix(
    p1: ClientSession,
    p2: ClientSession,
    *,
    seed: int,
    timeout: float,
) -> tuple[list[CommandOutcome], dict[str, Any]]:
    outcomes: list[CommandOutcome] = []
    region_ids = sorted(p1.state.regions)
    if not region_ids:
        raise ProtocolViolation("snapshot contained no regions")
    affordable = [
        region_id
        for region_id in region_ids
        if isinstance(p1.state.regions[region_id].get("resource"), int)
        and p1.state.regions[region_id]["resource"] <= 4500
    ]
    # Pick the highest-id affordable region: deterministic bots prefer low ids.
    conflict_region = (affordable or region_ids)[-1]
    claim_plan = PlannedCommand(
        "claim",
        {"region": conflict_region},
        intent="conflict_pair",
        allow_error_codes=("conflict",),
    )
    conflict_outcomes = await asyncio.gather(
        p1.execute(claim_plan, timeout=timeout, request_id="boot-conflict-1"),
        p2.execute(claim_plan, timeout=timeout, request_id="boot-conflict-2"),
    )
    outcomes.extend(conflict_outcomes)
    successes = sum(1 for outcome in conflict_outcomes if outcome.kind == "success")
    conflicts = sum(
        1
        for outcome in conflict_outcomes
        if outcome.kind == "error" and outcome.code == "conflict"
    )
    conflict_ok = successes == 1 and conflicts == 1

    # Proposal + acceptance.
    propose_plan = PlannedCommand(
        "propose_transfer", {"to": 2, "amount": 25}, intent="acceptance_flow"
    )
    propose_outcome = await p1.execute(
        propose_plan, timeout=timeout, request_id="boot-propose-1"
    )
    outcomes.append(propose_outcome)
    acceptance_ok = False
    proposal_id = None
    if propose_outcome.kind == "success" and propose_outcome.message:
        event = propose_outcome.message.get("event", {})
        candidate = event.get("proposal_id")
        if isinstance(candidate, int):
            proposal_id = candidate
            accept_plan = PlannedCommand(
                "accept_proposal",
                {"proposal_id": proposal_id},
                intent="acceptance_flow",
            )
            accept_outcome = await p2.execute(
                accept_plan, timeout=timeout, request_id="boot-accept-1"
            )
            outcomes.append(accept_outcome)
            acceptance_ok = accept_outcome.kind == "success"

    # Proposal + rejection.
    propose2 = await p1.execute(
        PlannedCommand(
            "propose_transfer", {"to": 2, "amount": 7}, intent="rejection_flow"
        ),
        timeout=timeout,
        request_id="boot-propose-2",
    )
    outcomes.append(propose2)
    rejection_ok = False
    if propose2.kind == "success" and propose2.message:
        event = propose2.message.get("event", {})
        candidate = event.get("proposal_id")
        if isinstance(candidate, int):
            reject_plan = PlannedCommand(
                "reject_proposal",
                {"proposal_id": candidate},
                intent="rejection_flow",
            )
            reject_outcome = await p2.execute(
                reject_plan, timeout=timeout, request_id="boot-reject-1"
            )
            outcomes.append(reject_outcome)
            rejection_ok = reject_outcome.kind == "success"

    bootstrap = {
        "conflict_region": conflict_region,
        "conflict_ok": conflict_ok,
        "conflict_successes": successes,
        "conflict_rejections": conflicts,
        "acceptance_ok": acceptance_ok,
        "acceptance_proposal_id": proposal_id,
        "rejection_ok": rejection_ok,
    }
    return outcomes, bootstrap


async def _run_player_workload(
    session: ClientSession,
    planner: CommandPlanner,
    *,
    duration_ms: int,
    interval_ms: int,
    command_timeout_ms: int,
    max_commands: int,
    reconnect_after_commands: int | None,
    reconnect_timeout_ms: int,
) -> dict[str, Any]:
    outcomes: list[CommandOutcome] = []
    reconnects: list[dict[str, Any]] = []
    errors: list[str] = []
    loop = asyncio.get_running_loop()
    started = loop.time()
    deadline = started + duration_ms / 1000.0
    interval = max(interval_ms, 1) / 1000.0
    next_at = started
    sequence = 0
    fatal: str | None = None
    while loop.time() < deadline:
        if max_commands > 0 and sequence >= max_commands:
            break
        now = loop.time()
        if next_at > now:
            sleep_for = min(next_at - now, max(0.0, deadline - now))
            if sleep_for > 0:
                await asyncio.sleep(sleep_for)
            if loop.time() >= deadline:
                break
        if session.ws is None or session.ws.closed:
            fatal = f"connection closed before command {sequence + 1}: {session.closed_event}"
            errors.append(fatal)
            break
        stream_sequence = sequence + 1
        if reconnect_after_commands is not None and stream_sequence == reconnect_after_commands:
            try:
                result = await session.reconnect(timeout=reconnect_timeout_ms / 1000.0)
                reconnects.append(result)
            except Exception as exc:  # noqa: BLE001 - recorded as driver evidence
                reconnects.append({"ok": False, "error": str(exc), "at": utc_now()})
                errors.append(f"reconnect failed: {exc}")
                fatal = f"reconnect failed: {exc}"
                break
        plan = planner.plan(session.state, sequence)
        request_id = f"p{session.player_id}-r{sequence + 1}"
        outcome = await session.execute(
            plan, timeout=command_timeout_ms / 1000.0, request_id=request_id
        )
        outcomes.append(outcome)
        sequence += 1
        if outcome.kind == "connection_error":
            fatal = f"connection error on command {sequence}: {outcome.code}"
            errors.append(fatal)
            break
        next_at += interval
    elapsed_ms = (loop.time() - started) * 1000.0
    return {
        "outcomes": outcomes,
        "reconnects": reconnects,
        "commands": sequence,
        "elapsed_ms": round(elapsed_ms, 3),
        "errors": errors,
        "fatal": fatal,
    }


async def _slow_spectator_setup(
    config: "DriverConfig",
) -> tuple[WebSocketConnection, ClientState, dict[str, Any]]:
    url = build_ws_url(config.base_url, config.room, "spectator")
    ws = await WebSocketConnection.connect(
        url,
        timeout=config.connect_timeout_ms / 1000.0,
        rcvbuf=config.slow_rcvbuf,
    )
    try:
        text = await ws.recv_text(timeout=config.command_timeout_ms / 1000.0)
        message = parse_server_message(text)
        if message.get("type") != "snapshot":
            raise ProtocolViolation("slow spectator did not receive snapshot first")
        state = ClientState("spectator", None)
        state.apply(message)
        return ws, state, message
    except Exception:
        await ws.close()
        raise


async def _slow_probe(
    ws: WebSocketConnection, *, timeout: float = 0.15
) -> dict[str, Any]:
    """Check whether the slow connection was closed or still has buffered data."""
    closed = False
    frames_read = 0
    error: str | None = None
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        remaining = max(0.001, deadline - time.monotonic())
        try:
            await ws.recv_text(timeout=min(remaining, 0.05))
            frames_read += 1
            if frames_read >= 200:
                break
        except asyncio.TimeoutError:
            break
        except ConnectionClosed as exc:
            closed = True
            error = str(exc)
            break
        except WebSocketError as exc:
            closed = True
            error = str(exc)
            break
    return {"closed": closed, "frames_read": frames_read, "error": error}


async def run_mixed_scenario(config: "DriverConfig") -> dict[str, Any]:
    outcomes: list[CommandOutcome] = []
    reconnects: list[dict[str, Any]] = []
    errors: list[str] = []
    started_mono = time.monotonic()
    slow_info: dict[str, Any] = {"enabled": config.slow_reader}
    slow_ws: WebSocketConnection | None = None
    slow_state: ClientState | None = None

    try:
        p1, p2, spectator = await _create_players_and_spectator(
            config, include_fast_spectator=True
        )
    except Exception as exc:  # noqa: BLE001
        return {
            "scenario": "slow_reader" if config.slow_reader else "mixed",
            "seed": config.seed,
            "room": config.room,
            "ok": False,
            "fatal": f"connect failed: {exc}",
            "errors": [f"connect failed: {exc}"],
            "duration_ms": 0.0,
        }

    sessions = [p1, p2] + ([spectator] if spectator is not None else [])
    command_timeout_s = config.command_timeout_ms / 1000.0
    try:
        if config.slow_reader:
            try:
                slow_ws, slow_state, slow_snapshot = await _slow_spectator_setup(config)
                slow_info.update(
                    {
                        "connected": True,
                        "initial_version": slow_snapshot.get("version"),
                        "rcvbuf": config.slow_rcvbuf,
                        "snapshot_region_count": len(slow_state.regions),
                    }
                )
            except Exception as exc:  # noqa: BLE001
                slow_info.update({"connected": False, "error": str(exc)})
                errors.append(f"slow spectator connect failed: {exc}")

        boot_outcomes, bootstrap = await _bootstrap_mix(
            p1, p2, seed=config.seed, timeout=command_timeout_s
        )
        outcomes.extend(boot_outcomes)

        # Explicit reconnect immediately after bootstrap guarantees reconnect coverage
        # even for very short smoke runs.
        reconnect_ok = True
        if config.reconnect_enabled:
            try:
                result = await p1.reconnect(timeout=config.command_timeout_ms / 1000.0)
                reconnects.append(result)
                reconnect_ok = bool(result.get("ok"))
            except Exception as exc:  # noqa: BLE001
                reconnects.append({"ok": False, "error": str(exc), "at": utc_now()})
                reconnect_ok = False
                errors.append(f"bootstrap reconnect failed: {exc}")

        planner1 = CommandPlanner(1, 2, derived_seed(config.seed, "player", 1))
        planner2 = CommandPlanner(2, 1, derived_seed(config.seed, "player", 2))
        reconnect_after = 3 if config.reconnect_enabled and not config.slow_reader else None
        results = await asyncio.gather(
            _run_player_workload(
                p1,
                planner1,
                duration_ms=config.duration_ms,
                interval_ms=config.interval_ms,
                command_timeout_ms=config.command_timeout_ms,
                max_commands=config.max_commands_per_client,
                reconnect_after_commands=reconnect_after,
                reconnect_timeout_ms=config.command_timeout_ms,
            ),
            _run_player_workload(
                p2,
                planner2,
                duration_ms=config.duration_ms,
                interval_ms=config.interval_ms,
                command_timeout_ms=config.command_timeout_ms,
                max_commands=config.max_commands_per_client,
                reconnect_after_commands=None,
                reconnect_timeout_ms=config.command_timeout_ms,
            ),
        )
        workload_outcomes: list[CommandOutcome] = []
        for result in results:
            workload_outcomes.extend(result["outcomes"])
            reconnects.extend(result["reconnects"])
            errors.extend(result["errors"])
        outcomes.extend(workload_outcomes)
        workload_elapsed_ms = max(
            (result["elapsed_ms"] for result in results), default=0.0
        )

        slow_burst_outcomes: list[CommandOutcome] = []
        if config.slow_reader and config.slow_burst_commands > 0 and p1.ws is not None:
            burst_start = time.monotonic()
            for index in range(config.slow_burst_commands):
                plan = PlannedCommand(
                    "propose_transfer",
                    {"to": 2, "amount": 1},
                    intent="slow_reader_burst",
                )
                outcome = await p1.execute(
                    plan,
                    timeout=command_timeout_s,
                    request_id=f"burst-{index + 1}",
                )
                slow_burst_outcomes.append(outcome)
                outcomes.append(outcome)
                if outcome.kind in ("timeout", "connection_error"):
                    break
            slow_info["burst_commands"] = len(slow_burst_outcomes)
            slow_info["burst_elapsed_ms"] = round(
                (time.monotonic() - burst_start) * 1000.0, 3
            )

        if slow_ws is not None:
            probe = await _slow_probe(slow_ws)
            slow_info["probe"] = probe
            await slow_ws.close()
            slow_ws = None
            try:
                reconnected_slow = ClientSession(
                    build_ws_url(config.base_url, config.room, "spectator"),
                    "spectator",
                    None,
                    rcvbuf=None,
                )
                await reconnected_slow.connect(
                    timeout=config.connect_timeout_ms / 1000.0
                )
                convergence = await wait_for_active_convergence(
                    [spectator, reconnected_slow],
                    timeout_ms=config.convergence_timeout_ms,
                )
                slow_info["reconnected_snapshot_version"] = (
                    reconnected_slow.state.version
                )
                slow_info["reconnect_converged"] = convergence.get("ok") is True
                slow_info["reconnect_convergence_version"] = convergence.get("version")
                if not slow_info["reconnect_converged"]:
                    errors.append("slow spectator reconnect did not converge")
                await reconnected_slow.close()
            except Exception as exc:  # noqa: BLE001
                slow_info["reconnect_converged"] = False
                slow_info["reconnect_error"] = str(exc)
                errors.append(f"slow spectator reconnect failed: {exc}")

        convergence = await wait_for_active_convergence(
            [p1, p2] + ([spectator] if spectator is not None else []),
            timeout_ms=config.convergence_timeout_ms,
        )
        if not convergence.get("ok"):
            errors.append(str(convergence.get("error", "active convergence failed")))

        # Confirm a fresh consistent snapshot of the same room matches the fast clients.
        fresh = await confirm_fresh_snapshot_matches_active(
            [p1, p2] + ([spectator] if spectator is not None else []),
            config.base_url,
            config.room,
            timeout_ms=config.convergence_timeout_ms,
        )
        fresh_matches_active = fresh.get("ok") is True

        aggregate = aggregate_command_outcomes(outcomes)
        elapsed_ms = (time.monotonic() - started_mono) * 1000.0
        effective_elapsed_s = max(workload_elapsed_ms / 1000.0, 1e-9)
        target_commands_per_s = (
            (2 * 1000.0 / max(config.interval_ms, 1)) if config.duration_ms > 0 else 0.0
        )
        workload_aggregate = aggregate_command_outcomes(workload_outcomes)
        achieved_commands_per_s = (
            len(workload_outcomes) / effective_elapsed_s
            if workload_outcomes
            else 0.0
        )
        achieved_ratio = (
            achieved_commands_per_s / target_commands_per_s
            if target_commands_per_s > 0
            else 0.0
        )
        protocol_errors = sum(session.protocol_errors for session in sessions)
        version_regressions = sum(
            session.state.version_regressions for session in sessions
        )
        background_errors = [
            entry for session in sessions for entry in session.background_errors
        ]
        observer_updates = spectator.state.updates_received if spectator else 0

        reconnect_converged_all = (
            all(item.get("ok") for item in reconnects) if reconnects else None
        )
        reconnect_criterion = (
            reconnect_converged_all is True if config.reconnect_enabled else True
        )
        ok = (
            bootstrap.get("conflict_ok") is True
            and bootstrap.get("acceptance_ok") is True
            and bootstrap.get("rejection_ok") is True
            and reconnect_criterion
            and convergence.get("ok") is True
            and fresh_matches_active
            and protocol_errors == 0
            and version_regressions == 0
            and aggregate["timeouts"] == 0
            and aggregate["connection_errors"] == 0
            and not errors
            and (not config.slow_reader or slow_info.get("reconnect_converged") is True)
        )

        # Keep bootstrap-only commands separate from workload throughput while preserving totals.
        report = {
            "scenario": "slow_reader" if config.slow_reader else "mixed",
            "ok": ok,
            "seed": config.seed,
            "room": config.room,
            "elapsed_ms": round(elapsed_ms, 3),
            "workload_elapsed_ms": round(workload_elapsed_ms, 3),
            "duration_ms": config.duration_ms,
            "interval_ms": config.interval_ms,
            "target_commands_per_s": round(target_commands_per_s, 4),
            "achieved_commands_per_s": round(achieved_commands_per_s, 4),
            "achieved_ratio": round(achieved_ratio, 6),
            "commands": aggregate,
            "workload_commands": workload_aggregate,
            "bootstrap": bootstrap,
            "reconnects": reconnects,
            "reconnect_converged_all": reconnect_converged_all,
            "convergence": convergence,
            "fresh_snapshot": {
                "ok": fresh.get("ok"),
                "version": fresh.get("version"),
                "matches_active": fresh_matches_active,
                "attempts": fresh.get("attempts"),
            },
            "spectator": spectator.metrics() if spectator else None,
            "fast_spectator_updates_received": observer_updates,
            "players": [p1.metrics(), p2.metrics()],
            "slow_reader": slow_info if config.slow_reader else {"enabled": False},
            "protocol_errors": protocol_errors,
            "version_regressions": version_regressions,
            "background_errors": background_errors[:20],
            "errors": errors,
            "latency_samples_ms": aggregate["latency_samples_ms"],
        }
        return report
    except Exception as exc:  # noqa: BLE001
        return {
            "scenario": "slow_reader" if config.slow_reader else "mixed",
            "ok": False,
            "seed": config.seed,
            "room": config.room,
            "fatal": f"{type(exc).__name__}: {exc}",
            "errors": errors + [f"{type(exc).__name__}: {exc}"],
            "elapsed_ms": round((time.monotonic() - started_mono) * 1000.0, 3),
            "slow_reader": slow_info,
        }
    finally:
        if slow_ws is not None:
            await slow_ws.close()
        await asyncio.gather(
            *(session.close() for session in sessions), return_exceptions=True
        )


@dataclass
class DriverConfig:
    base_url: str
    room: str
    seed: int = 7
    duration_ms: int = 500
    interval_ms: int = 100
    command_timeout_ms: int = 2000
    connect_timeout_ms: int = 3000
    convergence_timeout_ms: int = 1500
    max_commands_per_client: int = 0
    reconnect_enabled: bool = True
    scenario: str = "mixed"
    slow_reader: bool = False
    slow_rcvbuf: int = 4096
    slow_burst_commands: int = 0
    snapshot_timeout_ms: int = 3000


def parse_args(argv: list[str]) -> DriverConfig:
    parser = argparse.ArgumentParser(
        description="Run one bounded seeded WebSocket driver pass against a room."
    )
    parser.add_argument("--base-url", required=True, help="e.g. http://127.0.0.1:8080")
    parser.add_argument("--room", required=True, help="alphanumeric room name")
    parser.add_argument(
        "--scenario",
        choices=("mixed", "slow_reader", "snapshot"),
        default="mixed",
    )
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--duration-ms", type=int, default=500)
    parser.add_argument("--interval-ms", type=int, default=100)
    parser.add_argument("--command-timeout-ms", type=int, default=2000)
    parser.add_argument("--connect-timeout-ms", type=int, default=3000)
    parser.add_argument("--convergence-timeout-ms", type=int, default=1500)
    parser.add_argument("--snapshot-timeout-ms", type=int, default=3000)
    parser.add_argument("--max-commands-per-client", type=int, default=0)
    parser.add_argument("--no-reconnect", action="store_true")
    parser.add_argument("--slow-rcvbuf", type=int, default=4096)
    parser.add_argument("--slow-burst-commands", type=int, default=0)
    args = parser.parse_args(argv)
    if args.seed < 0:
        raise SystemExit("--seed must be non-negative")
    if args.duration_ms < 1:
        raise SystemExit("--duration-ms must be positive")
    if args.interval_ms < 1:
        raise SystemExit("--interval-ms must be positive")
    if args.command_timeout_ms < 1 or args.connect_timeout_ms < 1:
        raise SystemExit("timeouts must be positive")
    if args.convergence_timeout_ms < 1 or args.snapshot_timeout_ms < 1:
        raise SystemExit("convergence/snapshot timeouts must be positive")
    if args.max_commands_per_client < 0:
        raise SystemExit("--max-commands-per-client must be >= 0")
    if args.slow_rcvbuf < 0 or args.slow_burst_commands < 0:
        raise SystemExit("slow reader options must be >= 0")
    try:
        validate_room_name(args.room)
    except ValueError as exc:
        raise SystemExit(f"--room: {exc}") from exc
    return DriverConfig(
        base_url=args.base_url,
        room=args.room,
        seed=args.seed,
        duration_ms=args.duration_ms,
        interval_ms=args.interval_ms,
        command_timeout_ms=args.command_timeout_ms,
        connect_timeout_ms=args.connect_timeout_ms,
        convergence_timeout_ms=args.convergence_timeout_ms,
        max_commands_per_client=args.max_commands_per_client,
        reconnect_enabled=not args.no_reconnect,
        scenario=args.scenario,
        slow_reader=args.scenario == "slow_reader",
        slow_rcvbuf=args.slow_rcvbuf,
        slow_burst_commands=args.slow_burst_commands,
        snapshot_timeout_ms=args.snapshot_timeout_ms,
    )


async def run_config(config: DriverConfig) -> dict[str, Any]:
    if config.scenario == "snapshot":
        started = time.monotonic()
        snapshot = await capture_consistent_snapshot(
            config.base_url,
            config.room,
            timeout_ms=config.snapshot_timeout_ms,
        )
        snapshot["elapsed_ms"] = round((time.monotonic() - started) * 1000.0, 3)
        snapshot["scenario"] = "snapshot"
        snapshot["room"] = config.room
        return snapshot
    return await run_mixed_scenario(config)


def main(argv: list[str]) -> int:
    config = parse_args(argv)
    try:
        report = asyncio.run(run_config(config))
    except Exception as exc:  # noqa: BLE001
        print(
            json.dumps(
                {"ok": False, "fatal": f"{type(exc).__name__}: {exc}"}, sort_keys=True
            )
        )
        return 1
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
