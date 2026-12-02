"""Parse test_decoding plugin output into (table, is_truncate) pairs per transaction.

Line shapes we care about (test_decoding, default options):
    BEGIN
    table public.accounts: INSERT: id[integer]:1 ...
    table public."My Table": UPDATE: ...
    table public.accounts: TRUNCATE: (no-flags)
    COMMIT
Anything else (DDL has no "table ...:" line at all) is ignored here; see cdc/ddl.py.
"""
from __future__ import annotations

import re
from dataclasses import dataclass

_TABLE_RE = re.compile(
    r'^table (?P<schema>[^.]+|"(?:[^"]|"")*")\.(?P<name>[^:]+|"(?:[^"]|"")*"): '
    r'(?P<op>INSERT|UPDATE|DELETE|TRUNCATE):'
)


def _unquote(ident: str) -> str:
    if ident.startswith('"') and ident.endswith('"'):
        return ident[1:-1].replace('""', '"')
    return ident


@dataclass(frozen=True, slots=True)
class ChangeSet:
    tables: frozenset[str]        # schema-qualified, e.g. "public.accounts"
    truncated: frozenset[str]     # the subset that was TRUNCATEd (no row-level LSN applies)


def parse_transaction(lines: list[str]) -> ChangeSet:
    """lines: everything between one BEGIN and its COMMIT, exclusive."""
    tables: set[str] = set()
    truncated: set[str] = set()
    for line in lines:
        m = _TABLE_RE.match(line)
        if not m:
            continue
        name = f"{_unquote(m.group('schema'))}.{_unquote(m.group('name'))}"
        tables.add(name)
        if m.group("op") == "TRUNCATE":
            truncated.add(name)
    return ChangeSet(frozenset(tables), frozenset(truncated))


def split_transactions(lines: list[str]) -> list[tuple[str, list[str]]]:
    """Split peeked rows' data into [(commit_lsn placeholder unused here, body_lines)].

    Callers pass (lsn, data) pairs instead; see consumer.py. This helper exists for the
    pure-text test cases: it returns a list of (marker, body) where marker is "COMMIT".
    """
    out: list[tuple[str, list[str]]] = []
    body: list[str] = []
    for line in lines:
        if line == "BEGIN":
            body = []
        elif line == "COMMIT":
            out.append(("COMMIT", body))
        else:
            body.append(line)
    return out