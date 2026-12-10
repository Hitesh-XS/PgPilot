"""Turn raw telemetry events (Phase 5's Redis Stream) into a training table.

Pure, DB-free: takes an iterable of TelemetryEvent and returns rows ready for a DataFrame.
One row per EXECUTED cycle (prepare-only cycles, cache hits, and errors are dropped: they
either never ran against a real backend or don't reflect its true latency).
"""
from __future__ import annotations

import time
from dataclasses import dataclass

from proxy.telemetry.events import TelemetryEvent

FEATURE_COLUMNS = ["fingerprint", "target", "hour", "inflight", "replica_lag_ms", "is_replica"]
LABEL_COLUMN = "latency_us"


@dataclass(frozen=True, slots=True)
class Row:
    fingerprint: str
    target: str
    hour: int             # hour of day, 0-23 (load pattern signal, no wall-clock needed)
    inflight: int
    replica_lag_ms: int
    is_replica: int        # 0/1, kept numeric for LightGBM's sake
    latency_us: int


def event_to_row(e: TelemetryEvent) -> Row | None:
    """None for events that should not be trained on."""
    if not e.executed or e.error or e.target == "cache" or e.latency_us <= 0:
        return None
    hour = time.localtime(e.ts).tm_hour
    return Row(e.fingerprint, e.target, hour, e.inflight, e.replica_lag_ms,
              0 if e.target == "primary" else 1, e.latency_us)


def events_to_rows(events) -> list[Row]:
    out = []
    for e in events:
        r = event_to_row(e)
        if r is not None:
            out.append(r)
    return out