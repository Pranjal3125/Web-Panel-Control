import json
import re
import socket
import struct
import time

MC_COLOR_RE = re.compile(r"§(?:#[0-9a-fA-F]{6}|.)")


def pack_varint(val: int) -> bytes:
    if val < 0:
        val &= 0xFFFFFFFF
    out = bytearray()
    while True:
        part = val & 0x7F
        val >>= 7
        if val:
            out.append(part | 0x80)
        else:
            out.append(part)
            break
    return bytes(out)


def read_varint(sock: socket.socket) -> int:
    num = 0
    for i in range(5):
        b = sock.recv(1)
        if not b:
            raise EOFError("EOF reading varint")
        byte = b[0]
        num |= (byte & 0x7F) << (7 * i)
        if not (byte & 0x80):
            return num
    raise ValueError("VarInt overflow")


def recv_exact(sock: socket.socket, length: int) -> bytes:
    buf = bytearray()
    while len(buf) < length:
        chunk = sock.recv(length - len(buf))
        if not chunk:
            raise EOFError("EOF reading payload")
        buf.extend(chunk)
    return bytes(buf)


def _raw_motd(desc) -> str:
    if isinstance(desc, str):
        return desc
    if isinstance(desc, dict):
        parts = [str(desc.get("text", ""))]
        extra = desc.get("extra")
        if isinstance(extra, list):
            for item in extra:
                parts.append(_raw_motd(item))
        return "".join(parts)
    if isinstance(desc, list):
        return "".join(_raw_motd(item) for item in desc)
    return ""


def extract_motd(desc) -> str:
    cleaned = MC_COLOR_RE.sub("", _raw_motd(desc))
    return " ".join(cleaned.split())


def ping_minecraft(host: str, port: int = 25565, timeout: float = 3.5) -> dict:
    """Direct 0-second-cache Minecraft Java Server List Ping (TCP SLP, protocol 767).

    Pure function: never mutates global peak state.
    """
    t0 = time.perf_counter()
    try:
        with socket.create_connection((host, int(port)), timeout=timeout) as sock:
            sock.settimeout(timeout)
            hb = host.encode("utf-8")
            handshake = (
                pack_varint(0x00)
                + pack_varint(767)
                + pack_varint(len(hb))
                + hb
                + struct.pack(">H", int(port))
                + pack_varint(1)
            )
            sock.sendall(pack_varint(len(handshake)) + handshake)
            sock.sendall(b"\x01\x00")

            _pkt_len = read_varint(sock)
            pkt_id = read_varint(sock)
            if pkt_id != 0x00:
                raise ValueError(f"Unexpected packet id: {pkt_id}")
            json_len = read_varint(sock)
            raw = json.loads(recv_exact(sock, json_len).decode("utf-8", errors="replace"))
            ms = int((time.perf_counter() - t0) * 1000)

            players_obj = raw.get("players", {}) if isinstance(raw.get("players"), dict) else {}
            online_now = int(players_obj.get("online", 0))
            players_max = int(players_obj.get("max", 0))
            sample_raw = players_obj.get("sample") or []
            sample_names = [
                MC_COLOR_RE.sub("", str(p.get("name", ""))).strip()
                for p in sample_raw
                if isinstance(p, dict) and p.get("name")
            ][:25]

            version_obj = raw.get("version", {}) if isinstance(raw.get("version"), dict) else {}
            return {
                "online": True,
                "players_online": online_now,
                "players_max": players_max,
                "latency_ms": ms,
                "version": MC_COLOR_RE.sub("", str(version_obj.get("name", ""))).strip(),
                "motd": extract_motd(raw.get("description", "")),
                "icon": str(raw.get("favicon", "") or ""),
                "sample_players": sample_names,
                "error": None,
            }
    except Exception as exc:
        return {
            "online": False,
            "players_online": 0,
            "players_max": 0,
            "latency_ms": None,
            "version": "",
            "motd": "",
            "icon": "",
            "sample_players": [],
            "error": str(exc),
        }
