from proxy.router.scorers import LatencyAwareScorer
from proxy.router.types import QueryInfo, QueryKind, RoutingContext, Target


PRIMARY = Target("primary", True)
REPLICA1 = Target("replica1", False)
REPLICA2 = Target("replica2", False)
QUERY = QueryInfo(
    fingerprint="query-a",
    kind=QueryKind.READ,
    tables=frozenset(),
    primary_only=False,
)


def test_selects_backend_with_lowest_latency():
    ctx = RoutingContext(
        latency_us={"replica1": 1000, "replica2": 2000},
    )

    result = LatencyAwareScorer().score(QUERY, [REPLICA1, REPLICA2], ctx)

    assert result == REPLICA1


def test_current_load_adjusts_latency_score():
    ctx = RoutingContext(
        latency_us={"replica1": 1000, "replica2": 1500},
        inflight={"replica1": 1},
    )

    result = LatencyAwareScorer().score(QUERY, [REPLICA1, REPLICA2], ctx)

    assert result == REPLICA2


def test_unknown_backend_gets_slowest_known_latency():
    ctx = RoutingContext(
        latency_us={"replica1": 1000, "replica2": 3000},
    )

    result = LatencyAwareScorer().score(QUERY, [REPLICA1, REPLICA2, PRIMARY], ctx)

    assert result == REPLICA1


def test_no_latency_history_falls_back_to_least_inflight():
    ctx = RoutingContext(
        inflight={"replica1": 3, "replica2": 1},
    )

    result = LatencyAwareScorer().score(QUERY, [REPLICA1, REPLICA2], ctx)

    assert result == REPLICA2


def test_pool_waiting_affects_score():
    ctx = RoutingContext(
        latency_us={"replica1": 1000, "replica2": 1500},
        pool_waiting={"replica1": 1},
    )

    result = LatencyAwareScorer().score(QUERY, [REPLICA1, REPLICA2], ctx)

    assert result == REPLICA2


def test_equal_scores_prefer_replica_then_name():
    ctx = RoutingContext(
        latency_us={"primary": 1000, "replica1": 1000, "replica2": 1000},
    )

    result = LatencyAwareScorer().score(
        QUERY, [PRIMARY, REPLICA2, REPLICA1], ctx
    )

    assert result == REPLICA1
