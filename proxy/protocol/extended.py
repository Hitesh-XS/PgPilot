"""Helpers for the extended query protocol (Parse/Bind/Describe/Close) and DataRow."""
from __future__ import annotations

import hashlib
import struct
from dataclasses import dataclass

from proxy.protocol.messages import Message, ProtocolError


def read_cstr(buf: bytes, pos: int) -> tuple[bytes, int]:
    """Read a NUL-terminated string. Returns (bytes, position after the NUL)."""
    end = buf.find(b"\0", pos)
    if end < 0:
        raise ProtocolError("unterminated string in message")
    return buf[pos:end], end + 1


@dataclass(frozen=True, slots=True)
class ParseSpec:
    name: bytes        # the client's statement name ("" = unnamed)
    sql: bytes         # raw bytes exactly as the client sent them
    param_oids: bytes  # raw: int16 count followed by that many int32 OIDs


def parse_parse(payload: bytes) -> ParseSpec:
    name, pos = read_cstr(payload, 0)
    sql, pos = read_cstr(payload, pos)
    oids = payload[pos:]
    if len(oids) < 2:
        raise ProtocolError("truncated Parse message")
    (n,) = struct.unpack("!H", oids[:2])
    if len(oids) != 2 + 4 * n:
        raise ProtocolError("malformed Parse parameter types")
    return ParseSpec(name, sql, oids)


def build_parse(name: bytes, sql: bytes, param_oids: bytes) -> Message:
    return Message(b"P", name + b"\0" + sql + b"\0" + param_oids)


def backend_statement_name(spec: ParseSpec) -> bytes:
    """Content-addressed name: same SQL + parameter types <=> same name, on every backend.

    Two clients that both call their statement "_pg3_0" but mean different SQL can never
    collide on a shared backend, and identical statements are shared.
    """
    digest = hashlib.sha1(spec.sql + b"\0" + spec.param_oids).hexdigest()[:24]
    return b"pgp_" + digest.encode()


def bind_names(payload: bytes) -> tuple[bytes, bytes]:
    """(portal, statement) of a Bind message."""
    portal, pos = read_cstr(payload, 0)
    stmt, _ = read_cstr(payload, pos)
    return portal, stmt


def rewrite_bind_statement(payload: bytes, new_stmt: bytes) -> bytes:
    portal, pos = read_cstr(payload, 0)
    _, pos = read_cstr(payload, pos)
    return portal + b"\0" + new_stmt + b"\0" + payload[pos:]


def target_of(payload: bytes) -> tuple[bytes, bytes]:
    """(b'S' or b'P', name) of a Describe or Close message."""
    if len(payload) < 2:
        raise ProtocolError("truncated Describe/Close message")
    name, _ = read_cstr(payload, 1)
    return payload[:1], name


def rewrite_target(payload: bytes, new_name: bytes) -> bytes:
    return payload[:1] + new_name + b"\0"


def parse_data_row(payload: bytes) -> list[bytes | None]:
    (n,) = struct.unpack("!H", payload[:2])
    out: list[bytes | None] = []
    pos = 2
    for _ in range(n):
        (length,) = struct.unpack("!i", payload[pos:pos + 4])
        pos += 4
        if length < 0:
            out.append(None)
        else:
            out.append(payload[pos:pos + length])
            pos += length
    return out