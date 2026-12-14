# SPDX-License-Identifier: Apache-2.0
"""The held connection: a WebSocket to the Space, from the standard library alone, read by one thread.

While it is ready a command arrives the moment it is sent. While it is away the client asks instead,
so nothing depends on it. Only what the Thing's socket speaks is here: text frames of JSON.
"""
import base64
import hashlib
import json
import os
import random
import socket
import ssl
import struct
import threading
import urllib.parse
from typing import Any, Callable, Mapping, Optional

_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
# Without a word for this long (the server pings every 30 seconds) the connection is taken for dead.
_QUIET = 75.0
# The server closes with 4000 + the HTTP status: these will never work, so do not come back.
_NEVER = (4401, 4403, 4404)


class _Closed(Exception):
    def __init__(self, code: int = 1006) -> None:
        super().__init__("closed %d" % code)
        self.code = code


class _Socket:
    """One WebSocket, blocking. `read()` gives the next text; `send()` may be called from any thread."""

    def __init__(self, url: str, headers: Mapping[str, str], timeout: float) -> None:
        parts = urllib.parse.urlsplit(url)
        secure = parts.scheme == "wss"
        host, port = parts.hostname or "", parts.port or (443 if secure else 80)
        raw = socket.create_connection((host, port), timeout)
        try:
            self._sock: socket.socket = ssl.create_default_context().wrap_socket(raw, server_hostname=host) if secure else raw
            key = base64.b64encode(os.urandom(16)).decode()
            lines = ["GET %s HTTP/1.1" % (parts.path or "/"), "Host: %s" % parts.netloc, "Upgrade: websocket", "Connection: Upgrade", "Sec-WebSocket-Key: %s" % key, "Sec-WebSocket-Version: 13"]
            lines += ["%s: %s" % pair for pair in headers.items()]
            self._sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode())
            self._buffer = b""
            while b"\r\n\r\n" not in self._buffer:
                chunk = self._sock.recv(4096)
                if not chunk or len(self._buffer) > 65536:
                    raise OSError("The connection was not taken.")
                self._buffer += chunk
            head, self._buffer = self._buffer.split(b"\r\n\r\n", 1)
            answer = head.decode("latin-1").split("\r\n")
            accept = base64.b64encode(hashlib.sha1((key + _GUID).encode()).digest()).decode()
            said = {name.strip().lower(): value.strip() for name, _, value in (line.partition(":") for line in answer[1:])}
            if " 101 " not in answer[0] + " " or said.get("sec-websocket-accept") != accept:
                raise OSError("The connection was not taken.")
            self._sock.settimeout(_QUIET)
        except BaseException:
            raw.close()
            raise
        self._write = threading.Lock()

    def _take(self, count: int) -> bytes:
        while len(self._buffer) < count:
            chunk = self._sock.recv(65536)
            if not chunk:
                raise _Closed()
            self._buffer += chunk
        taken, self._buffer = self._buffer[:count], self._buffer[count:]
        return taken

    def _frame(self, opcode: int, payload: bytes) -> None:
        mask = os.urandom(4)
        size = len(payload)
        head = bytes([0x80 | opcode]) + (bytes([0x80 | size]) if size < 126 else bytes([0x80 | 126]) + struct.pack(">H", size) if size < 65536 else bytes([0x80 | 127]) + struct.pack(">Q", size))
        with self._write:
            self._sock.sendall(head + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(payload)))

    def send(self, text: str) -> None:
        self._frame(1, text.encode())

    def read(self) -> str:
        whole = b""
        while True:
            first, second = self._take(2)
            size = second & 0x7F
            if size == 126:
                size = struct.unpack(">H", self._take(2))[0]
            elif size == 127:
                size = struct.unpack(">Q", self._take(8))[0]
            mask = self._take(4) if second & 0x80 else b""
            payload = self._take(size)
            if mask:
                payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
            opcode = first & 0x0F
            if opcode == 8:
                raise _Closed(struct.unpack(">H", payload[:2])[0] if len(payload) >= 2 else 1005)
            if opcode == 9:
                self._frame(10, payload)
            elif opcode in (0, 1):
                whole += payload
                if first & 0x80:
                    return whole.decode("utf-8", "replace")

    def close(self) -> None:
        try:
            self._frame(8, struct.pack(">H", 1000))
        except OSError:
            pass
        try:
            self._sock.close()
        except OSError:
            pass


class Held:
    """Keeps the connection, comes back by itself, and hands each command (a dict) to `on_command`.
    `on_change()` is called when it becomes ready or goes away, so the client can ask at once."""

    def __init__(self, url: str, token: str, agent: str, timeout: float, first: float, longest: float, on_command: Callable[[Mapping[str, Any]], None], on_change: Callable[[], None]) -> None:
        self._url, self._timeout = url, timeout
        self._headers = {"Authorization": "Bearer " + token, "User-Agent": agent}
        self._first, self._longest = first, longest
        self._on_command, self._on_change = on_command, on_change
        self._socket: Optional[_Socket] = None
        self._ready = False
        self._stopping = threading.Event()
        self._bye = threading.Event()
        self._thread = threading.Thread(target=self._run, name="boodskap-held", daemon=True)
        self._thread.start()

    @property
    def ready(self) -> bool:
        return self._ready

    def _run(self) -> None:
        wait = self._first
        while not self._stopping.is_set():
            never = False
            try:
                self._socket = _Socket(self._url, self._headers, self._timeout)
                while True:
                    try:
                        said = json.loads(self._socket.read())
                    except ValueError:
                        continue
                    if not isinstance(said, dict):
                        continue
                    if said.get("type") == "ready":
                        self._ready, wait = True, self._first
                        self._on_change()
                    elif said.get("type") == "command" and isinstance(said.get("id"), str):
                        self._on_command(said)
                    elif said.get("type") == "bye":
                        break
            except _Closed as closed:
                never = closed.code in _NEVER
            except (OSError, ssl.SSLError):
                pass
            was_ready, self._ready = self._ready, False
            sock, self._socket = self._socket, None
            if sock is not None:
                sock.close()
            self._bye.set()
            if self._stopping.is_set() or never:
                return
            if was_ready:
                self._on_change()
            self._stopping.wait(min(self._longest, wait * (0.75 + random.random() * 0.5)))
            wait = min(self._longest, wait * 2)

    def stop(self) -> None:
        """Say goodbye and wait for the answer: the Space hands this connection nothing after that, and
        every command it did hand over has reached `on_command` when this returns."""
        self._stopping.set()
        sock = self._socket
        if sock is not None and self._ready:
            self._bye.clear()
            try:
                sock.send(json.dumps({"type": "bye"}))
                self._bye.wait(2)
            except OSError:
                pass
        sock = self._socket
        if sock is not None:
            sock.close()
        if self._thread is not threading.current_thread():
            self._thread.join(self._timeout + 1)
