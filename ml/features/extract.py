"""Turn telemetry events into latency-model training rows."""
from __future__ import annotations

import json
import math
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
    "latency_estimate_us",
    "latency_age_seconds",
    "latency_estimate_known",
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
    latency_estimate_us: float = 0.0
    latency_age_seconds: float = -1.0
    latency_estimate_known: int = 0
    policy_version: str = ""
    kind: str = ""
    arm: str = ""
    candidate_state: str = ""
    collection_run_id: str = ""


def _finite_number(value, default: float) -> float:
    try:
        number = float(value)
        return number if math.isfinite(number) else default
    except (TypeError, ValueError):
        return default


def _routing_snapshot(e: TelemetryEvent, required: bool) -> tuple[float, float, int] | None:
    raw = getattr(e, "candidate_state", "")

    if not raw:
        return None if required else (0.0, -1.0, 0)

    try:
        candidates = json.loads(raw)
    except (TypeError, ValueError):
        return None

    if not isinstance(candidates, list):
        return None

    chosen = next(
        (
            item for item in candidates
            if isinstance(item, dict) and item.get("name") == e.target
        ),
        None,
    )
    if chosen is None:
        return None

    known = int(bool(chosen.get("latency_estimate_known", 0)))
    estimate = _finite_number(chosen.get("latency_estimate_us"), 0.0)
    age = _finite_number(chosen.get("latency_age_seconds"), -1.0)

    if not known:
        return 0.0, -1.0, 0

    if estimate <= 0 or age < 0:
        return 0.0, -1.0, 0

    return estimate, age, 1


def event_to_row(
    e: TelemetryEvent,
    require_routing_snapshot: bool = False,
) -> Row | None:
    if not e.executed or e.error or e.target == "cache" or e.latency_us <= 0:
        return None

    snapshot = _routing_snapshot(e, require_routing_snapshot)
    if snapshot is None:
        return None

    hour = time.localtime(e.ts).tm_hour
    estimate, age, known = snapshot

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
        latency_estimate_us=estimate,
        latency_age_seconds=age,
        latency_estimate_known=known,
        policy_version=e.policy_version,
        kind=e.kind,
        arm=e.arm,
        candidate_state=e.candidate_state,
        collection_run_id=e.collection_run_id,
    )


def events_to_rows(
    events,
    require_routing_snapshot: bool = False,
) -> list[Row]:
    out = []
    for event in events:
        row = event_to_row(event, require_routing_snapshot)
        if row is not None:
            out.append(row)
    return out
