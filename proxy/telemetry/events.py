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
    arm_conditional_probability: float | None = None
    exploration_probability: float | None = None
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
    quantile_predictions_us: str = ""
    send_us: int = 0
    backend_read_us: int = 0
    client_drain_us: int = 0
    relay_us: int = 0
    eligibility_state: str = ""
    collection_run_id: str = ""
    primary_lsn_fetches: int = 0
    replica_lsn_refreshes: int = 0
    telemetry_session_id: int = 0
    replica_refresh_targets: str = ""
    primary_lsn_fetch_us: int = 0
    replica_lsn_refresh_us: int = 0
    pool_acquire_us: int = 0
    connection_switch_us: int = 0
    connection_switched: bool = False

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
            "arm_conditional_probability": (
                "" if self.arm_conditional_probability is None
                else str(self.arm_conditional_probability)
            ),
            "exploration_probability": (
                "" if self.exploration_probability is None
                else str(self.exploration_probability)
            ),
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
            "quantile_predictions_us": self.quantile_predictions_us,
            "send_us": str(self.send_us),
            "backend_read_us": str(self.backend_read_us),
            "client_drain_us": str(self.client_drain_us),
            "relay_us": str(self.relay_us),
            "eligibility_state": self.eligibility_state,
            "collection_run_id": self.collection_run_id,
            "primary_lsn_fetches": str(self.primary_lsn_fetches),
            "replica_lsn_refreshes": str(self.replica_lsn_refreshes),
            "telemetry_session_id": str(self.telemetry_session_id),
            "replica_refresh_targets": self.replica_refresh_targets,
            "primary_lsn_fetch_us": str(self.primary_lsn_fetch_us),
            "replica_lsn_refresh_us": str(self.replica_lsn_refresh_us),
            "pool_acquire_us": str(self.pool_acquire_us),
            "connection_switch_us": str(self.connection_switch_us),
            "connection_switched": "1" if self.connection_switched else "0",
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
            arm_conditional_probability=(
                float(g["arm_conditional_probability"])
                if g.get("arm_conditional_probability") else None
            ),
            exploration_probability=(
                float(g["exploration_probability"])
                if g.get("exploration_probability") else None
            ),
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
            quantile_predictions_us=g.get("quantile_predictions_us", ""),
            send_us=int(g.get("send_us", "0")),
            backend_read_us=int(g.get("backend_read_us", "0")),
            client_drain_us=int(g.get("client_drain_us", "0")),
            relay_us=int(g.get("relay_us", "0")),
            eligibility_state=g.get("eligibility_state", ""),
            collection_run_id=g.get("collection_run_id", ""),
            primary_lsn_fetches=int(g.get("primary_lsn_fetches", "0")),
            replica_lsn_refreshes=int(g.get("replica_lsn_refreshes", "0")),
            telemetry_session_id=int(g.get("telemetry_session_id", "0")),
            replica_refresh_targets=g.get("replica_refresh_targets", ""),
            primary_lsn_fetch_us=int(g.get("primary_lsn_fetch_us", "0")),
            replica_lsn_refresh_us=int(g.get("replica_lsn_refresh_us", "0")),
            pool_acquire_us=int(g.get("pool_acquire_us", "0")),
            connection_switch_us=int(g.get("connection_switch_us", "0")),
            connection_switched=g.get("connection_switched", "0") == "1",
        )
