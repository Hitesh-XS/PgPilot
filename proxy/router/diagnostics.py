"""Diagnostic explanations for replica eligibility; does not make routing decisions."""
from __future__ import annotations

from proxy.router.rules import ConsistencyLevel, ReplicaState


def replica_eligibility_reason(
    replica: ReplicaState,
    *,
    pinned: bool,
    in_txn: bool,
    replica_eligible: bool,
    level: ConsistencyLevel,
    avoid: set[str],
    max_lag_ms: float,
    min_lsn: int,
) -> str:
    if pinned:
        return "session_pinned"
    if in_txn:
        return "in_transaction"
    if not replica_eligible:
        return "primary_only_query"
    if level is ConsistencyLevel.STRONG:
        return "strong_consistency"
    if replica.name in avoid:
        return "avoided_after_failure"
    if not replica.healthy:
        return "unhealthy"
    if replica.lag_ms > max_lag_ms:
        return "lag_exceeded"
    if level is ConsistencyLevel.SESSION and replica.replay_lsn < min_lsn:
        return "below_session_lsn"
    return "eligible"
