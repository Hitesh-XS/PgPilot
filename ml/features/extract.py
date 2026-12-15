
"""Turn raw telemetry events (Phase 5's Redis Stream) into a training table.

Pure, DB-free: takes an iterable of TelemetryEvent and returns rows ready for a DataFrame.
One row per EXECUTED cycle (prepare-only cycles, cache hits, and errors are dropped).
"""
from __future__ import annotations

import time
from dataclasses import dataclass

from proxy.telemetry.events import TelemetryEvent

FEATURE_COLUMNS = [
    "fingerprint",
    "target",
    "hour",
    "inflight",
    "inflight_read",
    "inflight_write",
    "inflight_other",
    "replica_lag_ms",
    "is_replica",
]
LABEL_COLUMN = "latency_us"


@dataclass(frozen=True, slots=True)
class Row:
    fingerprint: str
    target: str
    hour: int
    inflight: int
    replica_lag_ms: int
    is_replica: int
    latency_us: int
    inflight_read: int = 0
    inflight_write: int = 0
    inflight_other: int = 0


def event_to_row(e: TelemetryEvent) -> Row | None:
    if not e.executed or e.error or e.target == "cache" or e.latency_us <= 0:
        return None

    hour = time.localtime(e.ts).tm_hour

    return Row(
        fingerprint=e.fingerprint,
        target=e.target,
        hour=hour,
        inflight=e.inflight,
        inflight_read=e.inflight_read,
        inflight_write=e.inflight_write,
        inflight_other=e.inflight_other,
        replica_lag_ms=e.replica_lag_ms,
        is_replica=0 if e.target == "primary" else 1,
        latency_us=e.latency_us,
    )


def events_to_rows(events) -> list[Row]:
    out = []
    for e in events:
        r = event_to_row(e)
        if r is not None:
            out.append(r)
    return out
