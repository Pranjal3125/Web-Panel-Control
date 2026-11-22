import base64
import hashlib
import os
import socket
import ssl
import struct
import threading
import urllib.parse

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


class RFC6455Client:
    """Zero-dependency RFC 6455 compliant WebSocket client over TCP/TLS.

    Highlights:
    - Preserves bytes read past HTTP 101 headers so early server frames are never lost.
    - Verifies Sec-WebSocket-Accept header.
    - Reassembles fragmented text frames (FIN=0 + continuation 0x00) even with
      interleaved control frames.
    - Replies to Ping (0x09) with properly masked Pong (0x0A) frames.
    - Thread-safe send_text/send_ping/close for concurrent command dispatch.
    """

    def __init__(self, sock: socket.socket, initial_buf: bytes = b""):
        self._sock = sock
        self._buf = bytearray(initial_buf)
        self._send_lock = threading.Lock()
        self._closed = False

    @classmethod
    def connect(
        cls,
        ws_url: str,
        origin: str | None = None,
        timeout: float = 10.0,
        read_timeout: float = 25.0,
        extra_headers: dict[str, str] | None = None,
    ) -> "RFC6455Client":
        parsed = urllib.parse.urlparse(ws_url)
        use_tls = parsed.scheme == "wss"
        host = parsed.hostname
        if not host:
            raise ValueError(f"Invalid WebSocket URL: {ws_url}")
        default_port = 443 if use_tls else 80
        port = parsed.port or default_port
        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"

        raw_sock = socket.create_connection((host, port), timeout=timeout)
        sock: socket.socket = raw_sock
        try:
            if use_tls:
                ctx = ssl.create_default_context()
                sock = ctx.wrap_socket(raw_sock, server_hostname=host)
            sock.settimeout(timeout)

            ws_key = base64.b64encode(os.urandom(16)).decode("ascii")
            host_header = host if port == default_port else f"{host}:{port}"
            headers = [
                f"GET {path} HTTP/1.1",
                f"Host: {host_header}",
                "Upgrade: websocket",
                "Connection: Upgrade",
                f"Sec-WebSocket-Key: {ws_key}",
                "Sec-WebSocket-Version: 13",
            ]
            if origin:
                headers.append(f"Origin: {origin.rstrip('/')}")
            if extra_headers:
                for k, v in extra_headers.items():
                    headers.append(f"{k}: {v}")
            handshake = "\r\n".join(headers) + "\r\n\r\n"
            sock.sendall(handshake.encode("utf-8"))

            resp = bytearray()
            while b"\r\n\r\n" not in resp:
                chunk = sock.recv(4096)
                if not chunk:
                    raise EOFError("WebSocket handshake closed before completion")
                resp.extend(chunk)
                if len(resp) > 65536:
                    raise RuntimeError("WebSocket handshake response too large")

            sep_idx = resp.index(b"\r\n\r\n")
            header_bytes = bytes(resp[:sep_idx])
            leftover = bytes(resp[sep_idx + 4 :])

            lines = header_bytes.decode("latin-1", errors="replace").split("\r\n")
            status_line = lines[0] if lines else ""
            if " 101 " not in f"{status_line} ":
                raise RuntimeError(f"WebSocket upgrade rejected: {status_line}")

            resp_headers: dict[str, str] = {}
            for line in lines[1:]:
                if ":" in line:
                    k, v = line.split(":", 1)
                    resp_headers[k.strip().lower()] = v.strip()

            expected_accept = base64.b64encode(
                hashlib.sha1((ws_key + WS_GUID).encode("ascii")).digest()
            ).decode("ascii")
            got_accept = resp_headers.get("sec-websocket-accept", "")
            if got_accept and got_accept != expected_accept:
                raise RuntimeError("WebSocket Sec-WebSocket-Accept mismatch")

            sock.settimeout(read_timeout)
            return cls(sock, initial_buf=leftover)
        except Exception:
            try:
                sock.close()
            except Exception:
                pass
            raise

    @property
    def is_open(self) -> bool:
        return not self._closed

    def _read_exact(self, n: int) -> bytes:
        while len(self._buf) < n:
            chunk = self._sock.recv(max(4096, n - len(self._buf)))
            if not chunk:
                raise EOFError("WebSocket stream closed")
            self._buf.extend(chunk)
        out = bytes(self._buf[:n])
        del self._buf[:n]
        return out

    def _send_frame(self, opcode: int, payload: bytes) -> None:
        with self._send_lock:
            if self._closed:
                raise ConnectionResetError("WebSocket already closed")
            mask_key = os.urandom(4)
            header = bytearray([0x80 | (opcode & 0x0F)])
            length = len(payload)
            if length < 126:
                header.append(0x80 | length)
            elif length < 65536:
                header.append(0x80 | 126)
                header.extend(struct.pack(">H", length))
            else:
                header.append(0x80 | 127)
                header.extend(struct.pack(">Q", length))
            masked = bytes(b ^ mask_key[i & 3] for i, b in enumerate(payload))
            self._sock.sendall(bytes(header) + mask_key + masked)

    def send_text(self, text: str) -> None:
        self._send_frame(0x01, text.encode("utf-8"))

    def send_ping(self, payload: bytes = b"wpc") -> None:
        self._send_frame(0x09, payload[:125])

    def _recv_raw_frame(self) -> tuple[bool, int, bytes]:
        hdr = self._read_exact(2)
        fin = bool(hdr[0] & 0x80)
        opcode = hdr[0] & 0x0F
        masked = bool(hdr[1] & 0x80)
        length = hdr[1] & 0x7F
        if length == 126:
            length = struct.unpack(">H", self._read_exact(2))[0]
        elif length == 127:
            length = struct.unpack(">Q", self._read_exact(8))[0]
        mask = self._read_exact(4) if masked else b""
        data = self._read_exact(length) if length else b""
        if masked and data:
            data = bytes(b ^ mask[i & 3] for i, b in enumerate(data))
        return fin, opcode, data

    def recv_message(self) -> tuple[str | None, bool]:
        """Receives next complete text message.

        Returns:
            (text, closed):
              - (str, False) when a text message is received.
              - (None, True) when the peer closed the connection.
              - raises socket.timeout when read_timeout elapses.
        """
        fragments: list[bytes] | None = None
        while True:
            fin, opcode, data = self._recv_raw_frame()
            # Control frames may be interleaved inside fragmented messages
            if opcode == 0x08:  # Close
                try:
                    self._send_frame(0x08, data[:2] if len(data) >= 2 else b"")
                except Exception:
                    pass
                self.close()
                return None, True
            if opcode == 0x09:  # Ping -> reply with masked Pong
                try:
                    self._send_frame(0x0A, data[:125])
                except Exception:
                    pass
                continue
            if opcode == 0x0A:  # Pong
                continue

            if opcode == 0x01:  # Text frame
                if fin:
                    return data.decode("utf-8", errors="replace"), False
                fragments = [data]
            elif opcode == 0x00 and fragments is not None:  # Continuation
                fragments.append(data)
                if fin:
                    full = b"".join(fragments)
                    return full.decode("utf-8", errors="replace"), False
            elif opcode == 0x02:  # Binary (ignore gracefully)
                if not fin:
                    fragments = None
                continue

    def close(self) -> None:
        with self._send_lock:
            if self._closed:
                return
            self._closed = True
            try:
                self._sock.shutdown(socket.SHUT_RDWR)
            except Exception:
                pass
            try:
                self._sock.close()
            except Exception:
                pass
