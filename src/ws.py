"""
RFC 6455 WebSocket server/client and WSGI+WebSocket HTTP server.

Provides real-time task status notifications over WebSocket on the same
host and port as the Bottle WSGI application using Python stdlib.
"""

import base64
import hashlib
import json
import os
import queue
import socket
import socketserver
import struct
import threading
import time
from typing import Any, Callable
from urllib.parse import urlparse
from src.app import verify_auth_header
from src.constants import (
    DEFAULT_PASSWORD,
    DEFAULT_USERNAME,
    HTTP_HEADER_END,
    HTTP_NOT_FOUND,
    HTTP_SWITCHING_PROTOCOLS,
    HTTP_UNAUTHORIZED,
    ONE_VAL,
    STATE_EXCEPTION,
    STATE_OK,
    TWO_VAL,
    WS_BUF_SIZE,
    WS_EXT_16_LEN,
    WS_EXT_64_LEN,
    WS_FIN_CLOSE,
    WS_FIN_TEXT,
    WS_GUID,
    WS_HEADER_BASE_LEN,
    WS_LEN_16BIT_MARKER,
    WS_LEN_64BIT_MARKER,
    WS_LEN_MASK,
    WS_MASK_BIT,
    WS_MASK_KEY_LEN,
    WS_MAX_16BIT_LEN,
    WS_MAX_TINY_LEN,
    WS_NONCE_BYTES,
    WS_OPCODE_CLOSE,
    WS_OPCODE_MASK,
    WS_POLL_STEP_SECONDS,
    WS_TIMEOUT_SECONDS,
    ZERO_VAL,
)
from src.storage import SqliteStorage


def compute_accept_key(client_key: str) -> str:
    """Compute RFC 6455 Sec-WebSocket-Accept header value."""
    digest = hashlib.sha1((client_key.strip() + WS_GUID).encode("utf-8"))
    return base64.b64encode(digest.digest()).decode("ascii")


def encode_frame(payload: str, mask: bool = False) -> bytes:
    """Encode UTF-8 string into an RFC 6455 WebSocket text frame."""
    data = payload.encode("utf-8")
    length = len(data)
    mask_flag = WS_MASK_BIT if mask else ZERO_VAL
    if length <= WS_MAX_TINY_LEN:
        header = struct.pack("!BB", WS_FIN_TEXT, mask_flag | length)
    elif length <= WS_MAX_16BIT_LEN:
        header = struct.pack(
            "!BBH", WS_FIN_TEXT, mask_flag | WS_LEN_16BIT_MARKER, length
        )
    else:
        header = struct.pack(
            "!BBQ", WS_FIN_TEXT, mask_flag | WS_LEN_64BIT_MARKER, length
        )
    if not mask:
        return header + data
    mask_key = os.urandom(WS_MASK_KEY_LEN)
    masked = bytes(
        b ^ mask_key[idx % WS_MASK_KEY_LEN] for idx, b in enumerate(data)
    )
    return header + mask_key + masked


def encode_close_frame(mask: bool = False) -> bytes:
    """Encode an RFC 6455 WebSocket close frame."""
    if not mask:
        return struct.pack("!BB", WS_FIN_CLOSE, ZERO_VAL)
    mask_key = os.urandom(WS_MASK_KEY_LEN)
    return struct.pack("!BB", WS_FIN_CLOSE, WS_MASK_BIT) + mask_key


def recv_exact(sock: socket.socket, count: int) -> bytes:
    """Receive exact number of bytes from socket."""
    chunks: list[bytes] = []
    remaining = count
    while remaining > ZERO_VAL:
        chunk = sock.recv(remaining)
        if not chunk:
            raise ConnectionError("Unexpected EOF on WebSocket")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def decode_frame(sock: socket.socket) -> tuple[int, str]:
    """Decode single RFC 6455 WebSocket frame from socket."""
    b1, b2 = recv_exact(sock, WS_HEADER_BASE_LEN)
    opcode = b1 & WS_OPCODE_MASK
    is_masked = bool(b2 & WS_MASK_BIT)
    length = b2 & WS_LEN_MASK
    if length == WS_LEN_16BIT_MARKER:
        length = struct.unpack("!H", recv_exact(sock, WS_EXT_16_LEN))[ZERO_VAL]
    elif length == WS_LEN_64BIT_MARKER:
        length = struct.unpack("!Q", recv_exact(sock, WS_EXT_64_LEN))[ZERO_VAL]
    mask_key = recv_exact(sock, WS_MASK_KEY_LEN) if is_masked else b""
    payload = recv_exact(sock, length) if length > ZERO_VAL else b""
    if is_masked:
        payload = bytes(
            b ^ mask_key[idx % WS_MASK_KEY_LEN]
            for idx, b in enumerate(payload)
        )
    return opcode, payload.decode("utf-8", errors="replace")


class WsBroadcaster:
    """Thread-safe pub/sub registry for instruction status updates."""

    def __init__(self) -> None:
        """Initialize subscriber map and lock."""
        self._lock = threading.Lock()
        self._subscribers: dict[int, list[queue.Queue]] = {}

    def subscribe(self, iid: int) -> queue.Queue:
        """Register queue for updates of a given instruction ID."""
        sub_queue: queue.Queue = queue.Queue()
        with self._lock:
            self._subscribers.setdefault(iid, []).append(sub_queue)
        return sub_queue

    def unsubscribe(self, iid: int, sub_queue: queue.Queue) -> None:
        """Remove subscriber queue for a given instruction ID."""
        with self._lock:
            queues = self._subscribers.get(iid, [])
            if sub_queue in queues:
                queues.remove(sub_queue)
            if not queues and iid in self._subscribers:
                del self._subscribers[iid]

    def publish(self, iid: int, payload: dict[str, Any]) -> None:
        """Push status update payload to all subscribers of instruction."""
        with self._lock:
            queues = list(self._subscribers.get(iid, []))
        for sub_queue in queues:
            sub_queue.put(payload)


def _fetch_instruction_snapshot(
    storage: SqliteStorage, iid: int
) -> dict[str, Any] | None:
    """Build snapshot payload if instruction exists."""
    inst = storage.get_instruction(iid)
    if not inst:
        return None
    responses = storage.show_responses_by_instruction(iid)
    resp = responses[-ONE_VAL] if responses else None
    return {"instruction": inst, "response": resp}


def _stream_ws_updates(
    conn: socket.socket,
    storage: SqliteStorage,
    broadcaster: WsBroadcaster,
    iid: int,
) -> None:
    """Stream instruction status updates over WebSocket until done."""
    sub_queue = broadcaster.subscribe(iid)
    try:
        snapshot = _fetch_instruction_snapshot(storage, iid)
        if snapshot is not None:
            conn.sendall(encode_frame(json.dumps(snapshot)))
            if snapshot["instruction"]["state"] in (STATE_OK, STATE_EXCEPTION):
                conn.sendall(encode_close_frame())
                return
        deadline = time.time() + WS_TIMEOUT_SECONDS
        while time.time() < deadline:
            try:
                update = sub_queue.get(timeout=WS_POLL_STEP_SECONDS)
            except queue.Empty:
                continue
            conn.sendall(encode_frame(json.dumps(update)))
            if update["instruction"]["state"] in (STATE_OK, STATE_EXCEPTION):
                conn.sendall(encode_close_frame())
                return
    except OSError:
        return
    finally:
        broadcaster.unsubscribe(iid, sub_queue)


class BytesReader:
    """Minimal file-like reader for WSGI input."""

    def __init__(self, data: bytes) -> None:
        """Store byte buffer."""
        self._data = data
        self._pos = ZERO_VAL

    def read(self, size: int = -ONE_VAL) -> bytes:
        """Read up to size bytes from buffer."""
        if size < ZERO_VAL:
            chunk = self._data[self._pos :]
            self._pos = len(self._data)
            return chunk
        chunk = self._data[self._pos : self._pos + size]
        self._pos += len(chunk)
        return chunk


class NullWriter:
    """Minimal error stream for WSGI environ."""

    def write(self, data: str) -> None:
        """Discard WSGI error output."""
        return None


def _parse_http_request(
    sock: socket.socket,
) -> tuple[str, str, str, dict[str, str], bytes] | None:
    """Parse raw HTTP/1.1 request line, headers, and body."""
    buf = b""
    while HTTP_HEADER_END not in buf:
        chunk = sock.recv(WS_BUF_SIZE)
        if not chunk:
            return None
        buf += chunk
    raw_head, rest = buf.split(HTTP_HEADER_END, ONE_VAL)
    lines = raw_head.decode("ascii", errors="replace").split("\r\n")
    parts = lines[ZERO_VAL].split()
    if len(parts) < TWO_VAL:
        return None
    method, target = parts[ZERO_VAL], parts[ONE_VAL]
    proto = parts[TWO_VAL] if len(parts) > TWO_VAL else "HTTP/1.1"
    headers: dict[str, str] = {}
    for line in lines[ONE_VAL:]:
        if ":" in line:
            k, v = line.split(":", ONE_VAL)
            headers[k.strip().lower()] = v.strip()
    content_len = int(headers.get("content-length", ZERO_VAL))
    if len(rest) < content_len:
        rest += recv_exact(sock, content_len - len(rest))
    return method, target, proto, headers, rest[:content_len]


def _build_wsgi_environ(
    srv: "WsgiWebSocketServer",
    method: str,
    target: str,
    proto: str,
    headers: dict[str, str],
    body: bytes,
) -> dict[str, Any]:
    """Construct WSGI environ dictionary."""
    parsed = urlparse(target)
    environ: dict[str, Any] = {
        "REQUEST_METHOD": method,
        "PATH_INFO": parsed.path,
        "QUERY_STRING": parsed.query,
        "SERVER_NAME": srv.server_address[ZERO_VAL],
        "SERVER_PORT": str(srv.server_address[ONE_VAL]),
        "SERVER_PROTOCOL": proto,
        "CONTENT_TYPE": headers.get("content-type", ""),
        "CONTENT_LENGTH": str(len(body)),
        "wsgi.version": (ONE_VAL, ZERO_VAL),
        "wsgi.url_scheme": "http",
        "wsgi.input": BytesReader(body),
        "wsgi.errors": NullWriter(),
        "wsgi.multithread": True,
        "wsgi.multiprocess": False,
        "wsgi.run_once": False,
    }
    for key, val in headers.items():
        norm = "HTTP_" + key.upper().replace("-", "_")
        environ[norm] = val
    return environ


class CombinedRequestHandler(socketserver.BaseRequestHandler):
    """TCP handler routing requests to Bottle WSGI or WebSocket."""

    def _log_request(
        self,
        method: str,
        target: str,
        proto: str,
        status: str,
        size: int,
    ) -> None:
        """Print HTTP/WebSocket access log line to server console."""
        client_ip = self.client_address[ZERO_VAL]
        ts = time.strftime("%d/%b/%Y %H:%M:%S")
        code = status.split()[ZERO_VAL]
        line = (
            f'{client_ip} - - [{ts}] "'
            f'{method} {target} {proto}" {code} {size}'
        )
        print(line, flush=True)

    def _parse_ws_id(self, target: str) -> int | None:
        """Extract instruction ID from WebSocket route path."""
        prefix = "/public/api/v2/ws/instruction/"
        path = urlparse(target).path
        if not path.startswith(prefix):
            return None
        tail = path[len(prefix) :].strip("/")
        return int(tail) if tail.isdigit() else None

    def _send_status(self, code: int, reason: str) -> None:
        """Send simple HTTP status response with empty body."""
        msg = (
            f"HTTP/1.1 {code} {reason}\r\n"
            "Content-Length: 0\r\nConnection: close\r\n\r\n"
        )
        self.request.sendall(msg.encode("ascii"))

    def _handle_ws(
        self, target: str, proto: str, headers: dict[str, str]
    ) -> None:
        """Perform RFC 6455 handshake and stream instruction updates."""
        srv = self.server
        auth_hdr = headers.get("authorization", "")
        if not verify_auth_header(auth_hdr, srv.username, srv.password):
            self._send_status(HTTP_UNAUTHORIZED, "Unauthorized")
            self._log_request(
                "WS", target, proto, str(HTTP_UNAUTHORIZED), ZERO_VAL
            )
            return
        iid = self._parse_ws_id(target)
        if iid is None:
            self._send_status(HTTP_NOT_FOUND, "Not Found")
            self._log_request(
                "WS", target, proto, str(HTTP_NOT_FOUND), ZERO_VAL
            )
            return
        accept_key = compute_accept_key(headers.get("sec-websocket-key", ""))
        handshake = (
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Accept: {accept_key}\r\n\r\n"
        )
        self.request.sendall(handshake.encode("ascii"))
        self._log_request(
            "WS", target, proto, str(HTTP_SWITCHING_PROTOCOLS), ZERO_VAL
        )
        _stream_ws_updates(self.request, srv.storage, srv.broadcaster, iid)

    def handle(self) -> None:
        """Parse incoming HTTP request and dispatch to WS or WSGI."""
        parsed_req = _parse_http_request(self.request)
        if parsed_req is None:
            return
        method, target, proto, headers, body = parsed_req
        if headers.get("upgrade", "").lower() == "websocket":
            self._handle_ws(target, proto, headers)
            return
        srv = self.server
        environ = _build_wsgi_environ(
            srv, method, target, proto, headers, body
        )
        status_holder: list[Any] = ["200 OK", []]

        def start_response(status: str, hdrs: list, exc: Any = None):
            status_holder[ZERO_VAL] = status
            status_holder[ONE_VAL] = hdrs

        payload = b"".join(srv.wsgi_app(environ, start_response))
        hdr_lines = [f"HTTP/1.1 {status_holder[ZERO_VAL]}"]
        for name, val in status_holder[ONE_VAL]:
            if name.lower() != "content-length":
                hdr_lines.append(f"{name}: {val}")
        hdr_lines.append(f"Content-Length: {len(payload)}")
        hdr_lines.append("Connection: close")
        raw_resp = ("\r\n".join(hdr_lines) + "\r\n\r\n").encode("ascii")
        self.request.sendall(raw_resp + payload)
        self._log_request(
            method, target, proto, status_holder[ZERO_VAL], len(payload)
        )


class WsgiWebSocketServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    """Multi-threaded server supporting Bottle WSGI and WebSockets."""

    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        wsgi_app: Callable,
        storage: SqliteStorage,
        broadcaster: WsBroadcaster,
    ) -> None:
        """Configure server with WSGI app, storage, and broadcaster."""
        self.wsgi_app = wsgi_app
        self.storage = storage
        self.broadcaster = broadcaster
        self.username = DEFAULT_USERNAME
        self.password = DEFAULT_PASSWORD
        super().__init__(server_address, CombinedRequestHandler)

    def set_credentials(self, username: str, password: str) -> None:
        """Set expected RFC 7617 Basic Auth credentials."""
        self.username = username
        self.password = password


def _read_ws_handshake(sock: socket.socket, expected_accept: str) -> None:
    """Read HTTP 101 handshake response and verify Sec-WebSocket-Accept."""
    buf = b""
    while HTTP_HEADER_END not in buf:
        chunk = sock.recv(WS_BUF_SIZE)
        if not chunk:
            raise ConnectionError("WebSocket handshake failed")
        buf += chunk
    hdr_text = buf.split(HTTP_HEADER_END, ONE_VAL)[ZERO_VAL].decode(
        "ascii", errors="replace"
    )
    if expected_accept not in hdr_text:
        raise ConnectionError("Invalid WebSocket accept key")


def ws_connect_and_wait(
    host: str,
    port: int,
    path: str,
    auth_header: str,
) -> dict[str, Any]:
    """Connect to WebSocket endpoint and wait for terminal task state."""
    ws_key = base64.b64encode(os.urandom(WS_NONCE_BYTES)).decode("ascii")
    expected_accept = compute_accept_key(ws_key)
    req = (
        f"GET {path} HTTP/1.1\r\n"
        f"Host: {host}:{port}\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {ws_key}\r\n"
        "Sec-WebSocket-Version: 13\r\n"
        f"Authorization: {auth_header}\r\n\r\n"
    )
    sock = socket.create_connection((host, port), timeout=WS_TIMEOUT_SECONDS)
    try:
        sock.sendall(req.encode("ascii"))
        _read_ws_handshake(sock, expected_accept)
        last_payload: dict[str, Any] = {}
        while True:
            opcode, text = decode_frame(sock)
            if opcode == WS_OPCODE_CLOSE:
                break
            last_payload = json.loads(text)
            state = last_payload.get("instruction", {}).get("state")
            if state in (STATE_OK, STATE_EXCEPTION):
                break
        return last_payload
    finally:
        sock.close()
