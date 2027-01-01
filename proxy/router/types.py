"""Shared routing types. Pure data, no I/O."""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Mapping, Protocol


class QueryKind(str, Enum):
    READ = "read"          # plain SELECT: may run on a replica
    WRITE = "write"        # INSERT/UPDATE/DELETE/MERGE/TRUNCATE, SELECT INTO, writable CTE
    TXN = "txn"            # BEGIN/COMMIT/ROLLBACK/SAVEPOINT
    SESSION = "session"    # SET/SHOW/LISTEN/PREPARE/cursors/DISCARD: tied to one backend session
    COPY = "copy"
    DDL = "ddl"
    OTHER = "other"        # EXPLAIN, VACUUM, LOCK, ... anything not recognised
    EMPTY = "empty"        # only comments / whitespace
    UNPARSED = "unparsed"  # syntax error or parser failure: never guess, use the primary


@dataclass(frozen=True, slots=True)
class QueryInfo:
    fingerprint: str
    kind: QueryKind
    tables: frozenset[str]     # schema-qualified, e.g. "public.accounts"
    primary_only: bool         # must run on the primary
    pins_session: bool = False # may leave state on the backend; keep the session on it
    reason: str = ""           # why primary_only / pinned (for logs and tests)
    may_write: bool = False    # could this (any statement of it) have changed data?
    cache_safe: bool = False   # result depends only on table data: may be cached (fails closed)

    @property
    def replica_eligible(self) -> bool:
        """True only for plain reads that are safe to serve from a replica or the cache."""
        return self.kind is QueryKind.READ and not self.primary_only


@dataclass(frozen=True, slots=True)
class Target:
    name: str
    is_primary: bool


@dataclass(frozen=True)
class RoutingContext:
    """Live load information handed to scorers."""
    inflight: Mapping[str, int] = field(default_factory=dict)
    pool_waiting: Mapping[str, int] = field(default_factory=dict)
    inflight_by_kind: Mapping[str, Mapping[str, int]] = field(default_factory=dict)
    session_id: int = 0   # a stable per-connection id (e.g. id(session)); 0 = unknown/none
    previous_replica: str | None = None
    replica_lag_ms: Mapping[str, float] = field(default_factory=dict)
    latency_us: Mapping[str, float] = field(default_factory=dict)
    latency_age_seconds: Mapping[str, float] = field(default_factory=dict)
    latency_source: Mapping[str, str] = field(default_factory=dict)
    latency_samples: Mapping[str, int] = field(default_factory=dict)

class Scorer(Protocol):
    """Chooses among candidates that are ALREADY consistency-safe (Rule 1)."""

    def score(self, q: QueryInfo, candidates: list[Target], ctx: RoutingContext) -> Target: ...
