"""Eligibility rules (Rule 1: correctness by rules). Pure functions."""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Iterable


class ConsistencyLevel(str, Enum):
    STRONG = "strong"      # primary only
    SESSION = "session"    # read-your-writes + monotonic reads (default)
    EVENTUAL = "eventual"  # any healthy replica within the lag bound; opt-in per fingerprint


@dataclass(frozen=True, slots=True)
class ReplicaState:
    name: str
    replay_lsn: int     # last polled value: a LOWER bound of the replica's true replay LSN
    lag_ms: float
    healthy: bool       # breaker closed and recently polled


def usable_replicas(replicas: Iterable[ReplicaState], max_lag_ms: float) -> list[ReplicaState]:
    return [r for r in replicas if r.healthy and r.lag_ms <= max_lag_ms]


def eligible_replicas(replicas: Iterable[ReplicaState], min_lsn: int, max_lag_ms: float,
                      level: ConsistencyLevel) -> list[ReplicaState]:
    """Replicas that may serve this read. The primary is always an additional candidate."""
    if level is ConsistencyLevel.STRONG:
        return []
    out = usable_replicas(replicas, max_lag_ms)
    if level is ConsistencyLevel.SESSION:
        out = [r for r in out if r.replay_lsn >= min_lsn]
    return out