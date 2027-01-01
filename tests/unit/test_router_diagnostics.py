import pytest
from hypothesis import given, strategies as st

from proxy.router.rules import ConsistencyLevel as L
from proxy.router.rules import ReplicaState, eligible_replicas
from proxy.router.diagnostics import replica_eligibility_reason


R = [
    ReplicaState("r1", replay_lsn=100, lag_ms=10, healthy=True),
    ReplicaState("r2", replay_lsn=200, lag_ms=10, healthy=True),
    ReplicaState("r3", replay_lsn=300, lag_ms=900, healthy=True),
    ReplicaState("r4", replay_lsn=400, lag_ms=10, healthy=False),
]


@pytest.mark.parametrize(
    "replica,kwargs,expected",
    [
        (R[0], {"pinned": True}, "session_pinned"),
        (R[0], {"in_txn": True}, "in_transaction"),
        (R[0], {"replica_eligible": False}, "primary_only_query"),
        (R[0], {"level": L.STRONG}, "strong_consistency"),
        (R[0], {"avoid": {"r1"}}, "avoided_after_failure"),
        (R[3], {}, "unhealthy"),
        (R[2], {}, "lag_exceeded"),
        (R[0], {"min_lsn": 101}, "below_session_lsn"),
        (R[0], {}, "eligible"),
    ],
)
def test_replica_eligibility_reason(replica, kwargs, expected):
    options = {
        "pinned": False,
        "in_txn": False,
        "replica_eligible": True,
        "level": L.SESSION,
        "avoid": set(),
        "max_lag_ms": 500,
        "min_lsn": 100,
    }
    options.update(kwargs)

    assert replica_eligibility_reason(replica, **options) == expected


from hypothesis import given, strategies as st


@given(
    replay_lsn=st.integers(min_value=0, max_value=2000),
    lag_ms=st.floats(min_value=0, max_value=2000, allow_nan=False),
    healthy=st.booleans(),
    min_lsn=st.integers(min_value=0, max_value=2000),
    max_lag_ms=st.floats(min_value=0, max_value=2000, allow_nan=False),
    level=st.sampled_from(list(L)),
)
def test_diagnostic_eligibility_matches_actual_rule(
    replay_lsn, lag_ms, healthy, min_lsn, max_lag_ms, level
):
    replica = ReplicaState("r1", replay_lsn, lag_ms, healthy)

    actual = replica in eligible_replicas(
        [replica], min_lsn, max_lag_ms, level
    )

    reason = replica_eligibility_reason(
        replica,
        pinned=False,
        in_txn=False,
        replica_eligible=True,
        level=level,
        avoid=set(),
        max_lag_ms=max_lag_ms,
        min_lsn=min_lsn,
    )

    assert (reason == "eligible") == actual