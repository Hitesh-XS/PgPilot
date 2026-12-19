"""One telemetry event per completed protocol cycle (what the learning plane trains on)."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping


def _s(v) -> str:
    return v.decode() if isinstance(v, (bytes, bytearray)) else str(v)


@dataclass(slots=True)
class TelemetryEvent:
    ts: float              # unix time the cycle finished
    fingerprint: str       # normalised query shape (same for different literals)
    kind: str              # QueryKind value: read / write / txn / ...
    target: str            # "primary", "replica1", ...
    latency_us: int        # execution: request sent to the backend -> ReadyForQuery relayed
    overhead_us: int       # proxy-side time before that: classify, route, lease
    rows: int              # DataRow messages returned
    bytes: int             # bytes relayed to the client
    cache_hit: bool        # served from the result cache (Phase 6)
    replica_lag_ms: int    # lag of the serving target when it was chosen (0 for the primary)
    inflight: int          # cycles already running on that target
    policy_version: str    # which routing policy/model made the decision
    arm: str               # "static" | "model" | "holdout" | "shadow"
    error: bool            # the backend answered with an ErrorResponse
    reason: str            # coarse routing category, e.g. "scored", "primary_only"
    executed: bool = True  # False for prepare-only cycles (Parse/Describe/Sync, no Execute)
    shadow_target: str = ""  # what a shadow model would have picked (Phase 7); "" = none/n-a
    candidate_state: str = ""  # JSON snapshot of eligible routing candidates
    inflight_read: int = 0
    inflight_write: int = 0
    inflight_other: int = 0
    shadow_predictions_us: str = ""
    shadow_prediction_sources: str = ""
    live_predictions_us: str = ""
    live_prediction_sources: str = ""

    def to_fields(self) -> dict[str, str]:
        """Flat string mapping, as stored in a Redis Stream entry."""
        return {
            "ts": f"{self.ts:.6f}",
            "fingerprint": self.fingerprint,
            "kind": self.kind,
            "target": self.target,
            "latency_us": str(self.latency_us),
            "overhead_us": str(self.overhead_us),
            "rows": str(self.rows),
            "bytes": str(self.bytes),
            "cache_hit": "1" if self.cache_hit else "0",
            "replica_lag_ms": str(self.replica_lag_ms),
            "inflight": str(self.inflight),
            "policy_version": self.policy_version,
            "arm": self.arm,
            "error": "1" if self.error else "0",
            "reason": self.reason,
            "executed": "1" if self.executed else "0",
            "shadow_target": self.shadow_target,
            "candidate_state": self.candidate_state,
            "inflight_read": str(self.inflight_read),
            "inflight_write": str(self.inflight_write),
            "inflight_other": str(self.inflight_other),
            "shadow_predictions_us": self.shadow_predictions_us,
            "shadow_prediction_sources": self.shadow_prediction_sources,
            "live_predictions_us": self.live_predictions_us,
            "live_prediction_sources": self.live_prediction_sources,
        }

    @classmethod
    def from_fields(cls, f: Mapping) -> "TelemetryEvent":
        g = {_s(k): _s(v) for k, v in f.items()}
        return cls(
            ts=float(g["ts"]), fingerprint=g["fingerprint"], kind=g["kind"], target=g["target"],
            latency_us=int(g["latency_us"]), overhead_us=int(g["overhead_us"]),
            rows=int(g["rows"]), bytes=int(g["bytes"]), cache_hit=g["cache_hit"] == "1",
            replica_lag_ms=int(g["replica_lag_ms"]), inflight=int(g["inflight"]),
            policy_version=g["policy_version"], arm=g["arm"], error=g["error"] == "1",
            reason=g["reason"], executed=g.get("executed", "1") == "1",
            shadow_target=g.get("shadow_target", ""),
            candidate_state=g.get("candidate_state", ""),
            inflight_read=int(g.get("inflight_read", "0")),
            inflight_write=int(g.get("inflight_write", "0")),
            inflight_other=int(g.get("inflight_other", "0")),
            shadow_predictions_us=g.get("shadow_predictions_us", ""),
            shadow_prediction_sources=g.get("shadow_prediction_sources", ""),
            live_predictions_us=g.get("live_predictions_us", ""),
            live_prediction_sources=g.get("live_prediction_sources", ""),
        )