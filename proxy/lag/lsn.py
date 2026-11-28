"""LSN helpers. Postgres prints an LSN as "X/Y" (two hex numbers); we compare 64-bit ints."""
from __future__ import annotations

import re

_LSN_RE = re.compile(r"^([0-9A-Fa-f]{1,8})/([0-9A-Fa-f]{1,8})$")
_MAX = 1 << 64


def parse_lsn(text: str) -> int:
    m = _LSN_RE.match(text.strip())
    if not m:
        raise ValueError(f"invalid LSN: {text!r}")
    return (int(m.group(1), 16) << 32) | int(m.group(2), 16)


def format_lsn(value: int) -> str:
    if not 0 <= value < _MAX:
        raise ValueError(f"LSN out of range: {value}")
    return f"{value >> 32:X}/{value & 0xFFFFFFFF:X}"