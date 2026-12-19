"""Dependency-free RFC 6455 WebSocket client used by the game-server driver.

Only the Python standard library is used. The client is intentionally small:
it supports masked client text frames, fragmented server text messages,
ping/pong, close handling and an optional small receive buffer for the slow
spectator scenario.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import os
import socket
import ssl
import struct
from dataclasses import dataclass
from urllib.parse import urlsplit

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
MAX_FRAME_PAYLOAD = 16 * 1024 * 1024

OPCODE_CONTINUATION = 0x0
OPCODE_TEXT = 0x1
OPCODE_BINARY = 0x2
OPCODE_CLOSE = 0x8
OPCODE_PING = 0x9
OPCODE_PONG = 0xA


class WebSocketError(Exception):
    """Base error for driver WebSocket failures."""


class HandshakeError(WebSocketError):
    """The HTTP upgrade did not produce a valid WebSocket connection."""


class ConnectionClosed(WebSocketError):
    """The peer closed the WebSocket or the TCP stream."""

    def __init__(self, message: str, *, code: int | None = None, reason: str = ""):
        super().__init__(message)
        self.code = code
        self.reason = reason


@dataclass(frozen=True)
class Frame:
    fin: bool
    opcode: int
    payload: bytes


@dataclass(frozen=True)
class ParsedUrl:
    scheme: str
    host: str
    port: int
    path: str


def parse_ws_url(url: str) -> ParsedUrl:
    parts = urlsplit(url)
    if parts.scheme not in ("ws", "wss"):
        raise ValueError(f"unsupported WebSocket scheme in {url!r}")
    if not parts.hostname:
        raise ValueError(f"missing host in {url!r}")
    port = parts.port or (443 if parts.scheme == "wss" else 80)
    path = parts.path or "/"
    if parts.query:
        path = f"{path}?{parts.query}"
    return ParsedUrl(parts.scheme, parts.hostname, port, path)


def build_websocket_accept(key: str) -> str:
    digest = hashlib.sha1((key + WS_GUID).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


def encode_frame(
    opcode: int,
    payload: bytes,
    *,
    fin: bool = True,
    mask_key: bytes | None = None,
) -> bytes:
    """Encode a single frame. Client frames are always masked unless mask_key is b''."""
    if opcode not in (
        OPCODE_CONTINUATION,
        OPCODE_TEXT,
        OPCODE_BINARY,
        OPCODE_CLOSE,
        OPCODE_PING,
        OPCODE_PONG,
    ):
        raise ValueError(f"unsupported opcode {opcode}")
    if opcode >= 0x8 and not fin:
        raise ValueError("control frames must not be fragmented")
    if len(payload) > 125 and opcode >= 0x8:
        raise ValueError("control frame payload must be at most 125 bytes")

    masked = mask_key is not None and mask_key != b""
    if mask_key not in (None, b"") and len(mask_key) != 4:
        raise ValueError("mask key must be exactly 4 bytes")

    first = (0x80 if fin else 0) | (opcode & 0x0F)
    length = len(payload)
    if length < 126:
        header = bytearray([first])
        length_field = bytes([(0x80 if masked else 0) | length])
    elif length <= 0xFFFF:
        header = bytearray([first])
        length_field = bytes([(0x80 if masked else 0) | 126]) + struct.pack("!H", length)
    else:
        header = bytearray([first])
        length_field = bytes([(0x80 if masked else 0) | 127]) + struct.pack("!Q", length)
    header.extend(length_field)
    if not masked:
        return bytes(header) + payload
    key = mask_key if mask_key is not None else os.urandom(4)
    header.extend(key)
    masked_payload = bytes(byte ^ key[index % 4] for index, byte in enumerate(payload))
    return bytes(header) + masked_payload


def try_decode_frame(buffer: bytearray) -> Frame | None:
    """Decode one frame from the front of buffer, or return None if incomplete."""
    if len(buffer) < 2:
        return None
    first = buffer[0]
    second = buffer[1]
    fin = bool(first & 0x80)
    if first & 0x70:
        raise WebSocketError("reserved bits are set")
    opcode = first & 0x0F
    if opcode not in (
        OPCODE_CONTINUATION,
        OPCODE_TEXT,
        OPCODE_BINARY,
        OPCODE_CLOSE,
        OPCODE_PING,
        OPCODE_PONG,
    ):
        raise WebSocketError(f"unsupported opcode {opcode}")
    masked = bool(second & 0x80)
    length = second & 0x7F
    index = 2
    if length == 126:
        if len(buffer) < index + 2:
            return None
        length = struct.unpack("!H", bytes(buffer[index : index + 2]))[0]
        index += 2
    elif length == 127:
        if len(buffer) < index + 8:
            return None
        length = struct.unpack("!Q", bytes(buffer[index : index + 8]))[0]
        index += 8
    if opcode >= 0x8 and (not fin or length > 125):
        raise WebSocketError("invalid control frame")
    if length > MAX_FRAME_PAYLOAD:
        raise WebSocketError("frame payload exceeds limit")
    mask_key = None
    if masked:
        if len(buffer) < index + 4:
            return None
        mask_key = bytes(buffer[index : index + 4])
        index += 4
    if len(buffer) < index + length:
        return None
    payload = bytes(buffer[index : index + length])
    if mask_key is not None:
        payload = bytes(byte ^ mask_key[offset % 4] for offset, byte in enumerate(payload))
    del buffer[: index + length]
    return Frame(fin=fin, opcode=opcode, payload=payload)


class WebSocketConnection:
    """Async client WebSocket connection over asyncio streams."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self._reader = reader
        self._writer = writer
        self._buffer = bytearray()
        self._send_lock = asyncio.Lock()
        self._closed = False
        self._close_sent = False

    @property
    def closed(self) -> bool:
        return self._closed

    @classmethod
    async def connect(
        cls,
        url: str,
        *,
        timeout: float = 5.0,
        rcvbuf: int | None = None,
        maxseg: int | None = None,
        extra_headers: dict[str, str] | None = None,
    ) -> "WebSocketConnection":
        """`maxseg` advertises a small TCP MSS (set before connecting, as the
        kernel requires). On loopback the peer sizes its send buffer from the
        MSS, so a client that stops reading is backed by kilobytes of kernel
        buffer instead of megabytes, the way a slow remote client would be."""
        parsed = parse_ws_url(url)
        ssl_context = ssl.create_default_context() if parsed.scheme == "wss" else None
        if maxseg:
            loop = asyncio.get_running_loop()
            raw = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_MAXSEG, int(maxseg))
                if rcvbuf:
                    raw.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, int(rcvbuf))
                raw.setblocking(False)
                await asyncio.wait_for(
                    loop.sock_connect(raw, (parsed.host, parsed.port)), timeout=timeout
                )
            except BaseException:
                raw.close()
                raise
            opened = asyncio.open_connection(sock=raw, ssl=ssl_context,
                                             server_hostname=parsed.host if ssl_context else None)
        else:
            opened = asyncio.open_connection(parsed.host, parsed.port, ssl=ssl_context)
        reader, writer = await asyncio.wait_for(opened, timeout=timeout)
        try:
            sock = writer.get_extra_info("socket")
            if sock is not None:
                try:
                    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                except OSError:
                    pass
                if rcvbuf:
                    try:
                        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, int(rcvbuf))
                    except OSError:
                        pass
            key = base64.b64encode(os.urandom(16)).decode("ascii")
            host_header = parsed.host
            default_port = 443 if parsed.scheme == "wss" else 80
            if parsed.port != default_port:
                host_header = f"{parsed.host}:{parsed.port}"
            headers = {
                "Host": host_header,
                "Upgrade": "websocket",
                "Connection": "Upgrade",
                "Sec-WebSocket-Key": key,
                "Sec-WebSocket-Version": "13",
            }
            if extra_headers:
                headers.update(extra_headers)
            request = (
                f"GET {parsed.path} HTTP/1.1\r\n"
                + "".join(f"{name}: {value}\r\n" for name, value in headers.items())
                + "\r\n"
            )
            writer.write(request.encode("ascii"))
            await asyncio.wait_for(writer.drain(), timeout=timeout)
            try:
                raw_headers = await asyncio.wait_for(
                    reader.readuntil(b"\r\n\r\n"), timeout=timeout
                )
            except (asyncio.IncompleteReadError, asyncio.LimitOverrunError) as exc:
                raise HandshakeError(f"incomplete WebSocket handshake: {exc}") from exc
            lines = raw_headers.decode("iso-8859-1").split("\r\n")
            status_line = lines[0]
            parts = status_line.split(" ", 2)
            if len(parts) < 2 or parts[1] != "101":
                raise HandshakeError(f"WebSocket upgrade rejected: {status_line}")
            response_headers: dict[str, str] = {}
            for line in lines[1:]:
                if ":" in line:
                    name, value = line.split(":", 1)
                    response_headers[name.strip().lower()] = value.strip()
            if response_headers.get("upgrade", "").lower() != "websocket":
                raise HandshakeError("missing Upgrade: websocket header")
            if "upgrade" not in response_headers.get("connection", "").lower():
                raise HandshakeError("missing Connection: Upgrade header")
            expected_accept = build_websocket_accept(key)
            if response_headers.get("sec-websocket-accept") != expected_accept:
                raise HandshakeError("invalid Sec-WebSocket-Accept header")
            return cls(reader, writer)
        except Exception:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
            raise

    async def send_frame(
        self,
        opcode: int,
        payload: bytes = b"",
        *,
        timeout: float | None = None,
        mask_key: bytes | None = None,
        fin: bool = True,
    ) -> None:
        if self._closed and opcode != OPCODE_CLOSE:
            raise ConnectionClosed("connection is closed")
        frame = encode_frame(opcode, payload, fin=fin, mask_key=mask_key or os.urandom(4))
        async with self._send_lock:
            try:
                self._writer.write(frame)
                if timeout is None:
                    await self._writer.drain()
                else:
                    await asyncio.wait_for(self._writer.drain(), timeout=timeout)
            except (ConnectionError, BrokenPipeError, asyncio.IncompleteReadError) as exc:
                self._closed = True
                raise ConnectionClosed(f"write failed: {exc}") from exc
            except asyncio.TimeoutError as exc:
                self._closed = True
                raise ConnectionClosed("write timed out") from exc

    async def send_text(self, text: str, *, timeout: float | None = None) -> None:
        await self.send_frame(OPCODE_TEXT, text.encode("utf-8"), timeout=timeout)

    async def _read_frame(self, deadline: float) -> Frame:
        while True:
            frame = try_decode_frame(self._buffer)
            if frame is not None:
                return frame
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                raise asyncio.TimeoutError()
            try:
                chunk = await asyncio.wait_for(self._reader.read(65536), timeout=remaining)
            except ConnectionError as exc:
                self._closed = True
                raise ConnectionClosed(f"read failed: {exc}") from exc
            if not chunk:
                self._closed = True
                raise ConnectionClosed("peer closed the connection")
            self._buffer.extend(chunk)
            if len(self._buffer) > MAX_FRAME_PAYLOAD + 14:
                self._closed = True
                raise WebSocketError("incoming frame buffer exceeds limit")

    async def recv_text(self, *, timeout: float | None = None) -> str:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + (5.0 if timeout is None else timeout)
        fragments: list[bytes] = []
        fragment_opcode: int | None = None
        while True:
            frame = await self._read_frame(deadline)
            if frame.opcode == OPCODE_PING:
                try:
                    await self.send_frame(OPCODE_PONG, frame.payload)
                except ConnectionClosed:
                    pass
                continue
            if frame.opcode == OPCODE_PONG:
                continue
            if frame.opcode == OPCODE_CLOSE:
                code = None
                reason = ""
                if len(frame.payload) >= 2:
                    code = struct.unpack("!H", frame.payload[:2])[0]
                    reason = frame.payload[2:].decode("utf-8", errors="replace")
                if not self._close_sent:
                    self._close_sent = True
                    try:
                        await self.send_frame(
                            OPCODE_CLOSE, struct.pack("!H", code or 1000)
                        )
                    except Exception:
                        pass
                self._closed = True
                raise ConnectionClosed("peer sent close frame", code=code, reason=reason)
            if frame.opcode == OPCODE_CONTINUATION:
                if fragment_opcode is None:
                    raise WebSocketError("continuation frame without start")
                fragments.append(frame.payload)
                if frame.fin:
                    payload = b"".join(fragments)
                    opcode = fragment_opcode
                    fragments = []
                    fragment_opcode = None
                    if opcode == OPCODE_TEXT:
                        return payload.decode("utf-8")
                    raise WebSocketError("binary messages are not supported")
                continue
            if frame.opcode in (OPCODE_TEXT, OPCODE_BINARY):
                if fragment_opcode is not None:
                    raise WebSocketError("new data frame while fragment is open")
                if not frame.fin:
                    fragment_opcode = frame.opcode
                    fragments = [frame.payload]
                    continue
                if frame.opcode == OPCODE_TEXT:
                    return frame.payload.decode("utf-8")
                raise WebSocketError("binary messages are not supported")
            raise WebSocketError(f"unexpected opcode {frame.opcode}")

    def pause_reading(self) -> None:
        """Stop pulling bytes from the socket. Without this the asyncio
        transport keeps reading into its own buffer (about 128 KiB) even when
        nobody calls recv, so a "stopped" reader is not stopped at TCP level."""
        self._writer.transport.pause_reading()

    def resume_reading(self) -> None:
        self._writer.transport.resume_reading()

    async def close(self, code: int = 1000, *, timeout: float = 1.0) -> None:
        if self._closed and self._writer.is_closing():
            return
        if not self._close_sent:
            self._close_sent = True
            try:
                await self.send_frame(OPCODE_CLOSE, struct.pack("!H", code), timeout=timeout)
            except Exception:
                pass
        self._closed = True
        try:
            self._writer.close()
            await asyncio.wait_for(self._writer.wait_closed(), timeout=timeout)
        except Exception:
            pass
