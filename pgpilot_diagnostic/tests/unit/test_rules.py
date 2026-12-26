from proxy.router.rules import ConsistencyLevel as L
from proxy.router.rules import ReplicaState, eligible_replicas, usable_replicas

R = [
    ReplicaState("r1", replay_lsn=100, lag_ms=10, healthy=True),
    ReplicaState("r2", replay_lsn=200, lag_ms=10, healthy=True),
    ReplicaState("r3", replay_lsn=300, lag_ms=900, healthy=True),    # too laggy
    ReplicaState("r4", replay_lsn=400, lag_ms=10, healthy=False),    # ejected
]


def names(rs):
    return [r.name for r in rs]


def test_session_level_requires_floor_lag_and_health():
    assert names(eligible_replicas(R, 150, 500, L.SESSION)) == ["r2"]


def test_floor_is_inclusive():
    assert names(eligible_replicas(R, 100, 500, L.SESSION)) == ["r1", "r2"]


def test_floor_above_everyone_gives_empty():
    assert eligible_replicas(R, 10_000, 500, L.SESSION) == []


def test_strong_level_never_uses_replicas():
    assert eligible_replicas(R, 0, 500, L.STRONG) == []


def test_eventual_ignores_floor_but_not_lag_or_health():
    assert names(eligible_replicas(R, 10_000, 500, L.EVENTUAL)) == ["r1", "r2"]


def test_lag_bound_is_inclusive():
    r = [ReplicaState("x", 5, 500.0, True)]
    assert names(eligible_replicas(r, 0, 500.0, L.SESSION)) == ["x"]


def test_usable_replicas():
    assert names(usable_replicas(R, 500)) == ["r1", "r2"]