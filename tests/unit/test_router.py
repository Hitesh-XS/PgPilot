import random

import pytest
from hypothesis import given, settings, strategies as st

from proxy.classify.classifier import Classifier
from proxy.router.router import Router, Step
from proxy.router.rules import ConsistencyLevel as L
from proxy.router.rules import ReplicaState
from proxy.router.types import RoutingContext, Target
from proxy.session.session import Session
from proxy.router.scorers import (
    CollectionScorer,
    EpsilonScorer,
    LeastInFlightScorer,
    LatencyAwareScorer,
    StickyReplicaScorer,
)

clf = Classifier()
PRIMARY = Target("primary", True)
READ = clf.classify("select * from accounts where id = 1")
WRITE = clf.classify("update accounts set balance = 1")
LOCKING = clf.classify("select * from accounts for update")
CTX = RoutingContext()


def rs(name, lsn=1000, lag=5.0, healthy=True):
    return ReplicaState(name, lsn, lag, healthy)


def router(scorer=None, **kw):
    return Router(PRIMARY, scorer or LeastInFlightScorer(), **kw)


REPLICAS = [rs("r1"), rs("r2")]


# ------------------------------------------------------------ simple rules

def test_pinned_session_uses_primary():
    p = router().plan(Session(pinned=True), READ, REPLICAS, CTX)
    assert p.step is Step.USE and p.target == PRIMARY and "pinned" in p.reason


def test_transaction_uses_primary():
    p = router().plan(Session(in_txn=True), READ, REPLICAS, CTX)
    assert p.target == PRIMARY and "transaction" in p.reason


@pytest.mark.parametrize("q", [WRITE, LOCKING])
def test_primary_only_queries_use_primary(q):
    p = router().plan(Session(), q, REPLICAS, CTX)
    assert p.step is Step.USE and p.target == PRIMARY and "primary-only" in p.reason


def test_strong_override_uses_primary():
    r = router(level_overrides={READ.fingerprint: L.STRONG})
    assert r.plan(Session(), READ, REPLICAS, CTX).target == PRIMARY


def test_no_replicas_but_clean_session_uses_primary_without_fetching_lsn():
    p = router().plan(Session(dirty=False), READ, [], CTX)
    assert p.step is Step.USE and p.target == PRIMARY and "no usable replica" in p.reason


def test_dirty_session_fetches_the_floor_even_with_no_replicas_at_all():
    """The floor must be kept current regardless of replica availability: callers (e.g. a
    result cache) may rely on session.min_lsn being accurate even on a primary-only read."""
    p = router().plan(Session(dirty=True), READ, [], CTX)
    assert p.step is Step.FETCH_PRIMARY_LSN


def test_dirty_session_fetches_the_floor_even_when_replicas_are_all_unhealthy():
    reps = [rs("r1", healthy=False), rs("r2", lag=10_000)]
    p = router().plan(Session(dirty=True), READ, reps, CTX)
    assert p.step is Step.FETCH_PRIMARY_LSN


def test_only_unhealthy_or_laggy_replicas_uses_primary():
    reps = [rs("r1", healthy=False), rs("r2", lag=10_000)]
    assert router().plan(Session(), READ, reps, CTX).target == PRIMARY


# --------------------------------------------------------- sticky replica scoring

def test_sticky_static_retains_previous_replica_within_inflight_delta():
    r1 = Target("r1", False)
    r2 = Target("r2", False)
    ctx = RoutingContext(
        inflight={"r1": 0, "r2": 1, "primary": 10},
        previous_replica="r2",
    )
    scorer = StickyReplicaScorer(
        LeastInFlightScorer(),
        strategy="static",
        max_inflight_delta=1,
    )
    assert scorer.score(READ, [r1, r2, PRIMARY], ctx) == r2


def test_sticky_static_does_not_retain_previous_outside_inflight_delta():
    r1 = Target("r1", False)
    r2 = Target("r2", False)
    ctx = RoutingContext(
        inflight={"r1": 0, "r2": 2, "primary": 10},
        previous_replica="r2",
    )
    scorer = StickyReplicaScorer(
        LeastInFlightScorer(),
        strategy="static",
        max_inflight_delta=1,
    )
    assert scorer.score(READ, [r1, r2, PRIMARY], ctx) == r1


def test_sticky_static_prefers_replica_when_close_to_primary():
    r1 = Target("r1", False)
    ctx = RoutingContext(inflight={"primary": 0, "r1": 1})
    scorer = StickyReplicaScorer(
        LeastInFlightScorer(),
        strategy="static",
        max_inflight_delta=1,
    )
    assert scorer.score(READ, [PRIMARY, r1], ctx) == r1


def test_sticky_latency_retains_previous_replica_within_percentage():
    r1 = Target("r1", False)
    r2 = Target("r2", False)
    ctx = RoutingContext(
        latency_us={"primary": 9000, "r1": 1000, "r2": 1040},
        previous_replica="r2",
    )
    scorer = StickyReplicaScorer(
        LatencyAwareScorer(),
        strategy="latency",
        latency_tolerance_pct=5.0,
    )
    assert scorer.score(READ, [PRIMARY, r1, r2], ctx) == r2


def test_sticky_latency_prefers_replica_when_close_to_primary():
    r1 = Target("r1", False)
    ctx = RoutingContext(latency_us={"primary": 1000, "r1": 1040})
    scorer = StickyReplicaScorer(
        LatencyAwareScorer(),
        strategy="latency",
        latency_tolerance_pct=5.0,
    )
    assert scorer.score(READ, [PRIMARY, r1], ctx) == r1


def test_sticky_wrapper_never_selects_previous_replica_outside_candidates():
    r2 = Target("r2", False)
    r1 = Target("r1", False)
    scorer = StickyReplicaScorer(
        LeastInFlightScorer(),
        strategy="static",
        max_inflight_delta=100,
    )
    # r2 is deliberately absent from the eligible candidate list.
    ctx = RoutingContext(
        inflight={"primary": 10, "r1": 0},
        previous_replica="r2",
    )
    assert scorer.score(READ, [PRIMARY, r1], ctx) == r1


@pytest.mark.parametrize(
    "session,q,level,expected_step",
    [
        (Session(pinned=True), READ, L.SESSION, Step.USE),
        (Session(in_txn=True), READ, L.SESSION, Step.USE),
        (Session(), READ, L.STRONG, Step.USE),
        (Session(dirty=True), READ, L.SESSION, Step.FETCH_PRIMARY_LSN),
        (Session(), WRITE, L.SESSION, Step.USE),
    ],
)
def test_sticky_wrapper_preserves_consistency_gates(
    session, q, level, expected_step
):
    sticky = StickyReplicaScorer(
        LeastInFlightScorer(),
        strategy="static",
        max_inflight_delta=100,
    )
    r = Router(PRIMARY, sticky, default_level=level)
    plan = r.plan(session, q, REPLICAS, CTX)
    assert plan.step is expected_step
    if expected_step is Step.USE and (
        session.pinned or session.in_txn or level is L.STRONG or not q.replica_eligible
    ):
        assert plan.target == PRIMARY


def test_sticky_wrapper_preserves_session_lsn_eligibility():
    sticky = StickyReplicaScorer(
        LeastInFlightScorer(),
        strategy="static",
        max_inflight_delta=100,
    )
    r = Router(PRIMARY, sticky)
    session = Session(min_lsn=1500, last_replica=None)
    reps = [rs("r1", lsn=1000), rs("r2", lsn=1600)]
    plan = r.plan(session, READ, reps, CTX)
    assert "r1" not in plan.candidates
    assert plan.target.name == "r2"


# --------------------------------------------------------- normal selection

def test_clean_session_chooses_among_replicas_and_primary():
    p = router().plan(Session(), READ, REPLICAS, CTX)
    assert p.step is Step.USE and set(p.candidates) == {"r1", "r2", "primary"}
    assert p.target == Target("r1", False)          # ties prefer replicas, then name


def test_least_in_flight_wins():
    ctx = RoutingContext(inflight={"r1": 5, "r2": 1, "primary": 3})
    assert router().plan(Session(), READ, REPLICAS, ctx).target.name == "r2"


def test_pool_waiters_count_as_routing_load():
    ctx = RoutingContext(
        inflight={"r1": 1, "r2": 0, "primary": 3},
        pool_waiting={"r2": 2},
    )
    assert router().plan(Session(), READ, REPLICAS, ctx).target.name == "r1"


def test_replica_below_floor_is_not_a_candidate():
    reps = [rs("r1", lsn=500), rs("r2", lsn=2000)]
    p = router().plan(Session(min_lsn=1000), READ, reps, CTX)
    assert "r1" not in p.candidates and p.target.name == "r2"


def test_all_replicas_below_floor_falls_back_to_primary():
    reps = [rs("r1", lsn=500), rs("r2", lsn=600)]
    p = router().plan(Session(min_lsn=1000), READ, reps, CTX)
    assert p.target == PRIMARY and p.candidates == ("primary",)


# ------------------------------------------------- the consistency protocol

def test_dirty_session_must_fetch_primary_lsn_first():
    p = router().plan(Session(dirty=True), READ, REPLICAS, CTX)
    assert p.step is Step.FETCH_PRIMARY_LSN and p.target is None


def test_after_fetch_floor_filters_replicas():
    s = Session(dirty=True)
    s.apply_primary_lsn(1500)
    reps = [rs("r1", lsn=1000), rs("r2", lsn=1600)]
    p = router().plan(s, READ, reps, CTX)
    assert p.step is Step.USE and p.target.name == "r2"


def test_switching_replicas_requires_refreshing_the_old_one():
    s = Session(last_replica="r2")
    ctx = RoutingContext(inflight={"r2": 9})        # scorer wants r1
    p = router().plan(s, READ, REPLICAS, ctx)
    assert p.step is Step.REFRESH_REPLICA and p.replica == "r2"


def test_refresh_plan_preserves_collection_exploration_metadata():
    scorer = CollectionScorer(
        LeastInFlightScorer(),
        epsilon=0.10,
        rng=random.Random(31),
    )
    r = router(scorer)
    session = Session(last_replica="r2")

    plan = r.plan(session, READ, REPLICAS, CTX)

    assert plan.step is Step.REFRESH_REPLICA
    assert plan.replica == "r2"
    assert plan.arm == "explore"
    assert plan.arm_conditional_probability == pytest.approx(1 / 3)
    assert plan.exploration_probability == pytest.approx(0.10)


def test_staying_on_the_same_replica_needs_no_refresh():
    s = Session(last_replica="r1")
    p = router().plan(s, READ, REPLICAS, CTX)       # scorer picks r1 again
    assert p.step is Step.USE and p.target.name == "r1"


def test_going_to_primary_needs_no_refresh():
    s = Session(last_replica="r1", min_lsn=5000)    # replicas are all behind the floor
    p = router().plan(s, READ, REPLICAS, CTX)
    assert p.step is Step.USE and p.target == PRIMARY


def test_refresh_is_resolved_after_one_round():
    s = Session(last_replica="r2")
    ctx = RoutingContext(inflight={"r2": 9})
    r = router()
    assert r.plan(s, READ, REPLICAS, ctx).step is Step.REFRESH_REPLICA
    s.apply_replica_refresh("r2", 900)              # old replica was at 900: below r1 (1000)
    p = r.plan(s, READ, REPLICAS, ctx)
    assert p.step is Step.USE and p.target.name == "r1"


def test_refresh_that_raises_floor_past_all_replicas_goes_to_primary():
    s = Session(last_replica="r2")
    ctx = RoutingContext(inflight={"r2": 9})
    r = router()
    assert r.plan(s, READ, REPLICAS, ctx).step is Step.REFRESH_REPLICA
    s.apply_replica_refresh("r2", 1200)             # old replica had seen more than r1 has
    p = r.plan(s, READ, REPLICAS, ctx)
    assert p.step is Step.USE and p.target == PRIMARY


def test_eventual_level_ignores_floor_dirty_and_refresh():
    r = router(level_overrides={READ.fingerprint: L.EVENTUAL})
    s = Session(min_lsn=10**9, dirty=True, last_replica="r2")
    p = r.plan(s, READ, REPLICAS, RoutingContext(inflight={"r2": 9}))
    assert p.step is Step.USE and p.target.name == "r1"


# ------------------------------------------------------------ bad scorers

class Boom:
    def score(self, q, candidates, ctx):
        raise RuntimeError("model exploded")


class Liar:
    def score(self, q, candidates, ctx):
        return Target("r99", False)


def test_scorer_exception_falls_back_to_least_in_flight():
    p = router(Boom()).plan(Session(), READ, REPLICAS, CTX)
    assert p.step is Step.USE and p.target.name == "r1" and "scorer error" in p.reason


def test_scorer_returning_ineligible_target_is_ignored():
    p = router(Liar()).plan(Session(), READ, REPLICAS, CTX)
    assert p.target.name in {"r1", "r2", "primary"} and "ineligible" in p.reason


def test_scorer_cannot_pick_replica_below_floor():
    class PicksR1:
        def score(self, q, candidates, ctx):
            return Target("r1", False)
    reps = [rs("r1", lsn=10), rs("r2", lsn=5000)]
    p = router(PicksR1()).plan(Session(min_lsn=1000), READ, reps, CTX)
    assert p.target.name != "r1"


def test_router_requires_primary_flag():
    with pytest.raises(ValueError):
        Router(Target("x", False), LeastInFlightScorer())


# ------------------------------------------------------------ epsilon scorer

def test_epsilon_cap_enforced():
    with pytest.raises(ValueError):
        EpsilonScorer(LeastInFlightScorer(), epsilon=0.05)
    with pytest.raises(ValueError):
        EpsilonScorer(LeastInFlightScorer(), epsilon=-0.1)


def test_epsilon_zero_never_explores():
    sc = EpsilonScorer(LeastInFlightScorer(), epsilon=0.0, rng=random.Random(1))
    cands = [Target("r1", False), Target("r2", False), PRIMARY]
    assert {sc.score(READ, cands, CTX).name for _ in range(200)} == {"r1"}


def test_epsilon_explores_rarely_and_only_among_candidates():
    sc = EpsilonScorer(LeastInFlightScorer(), epsilon=0.02, rng=random.Random(7))
    cands = [Target("r1", False), Target("r2", False)]
    picks = [sc.score(READ, cands, CTX) for _ in range(20_000)]
    assert all(p in cands for p in picks)
    explored = sum(1 for p in picks if p.name != "r1")
    assert 0 < explored < 0.02 * 20_000          # exploration only ever lands on r2 (~half)


def test_epsilon_single_candidate_never_explores():
    sc = EpsilonScorer(LeastInFlightScorer(), epsilon=0.02, rng=random.Random(0))
    assert sc.score(READ, [PRIMARY], CTX) == PRIMARY


# ----------------------------------------- property: Rule 1 can never break

replica_states = st.lists(
    st.builds(
        ReplicaState,
        name=st.sampled_from(["r1", "r2", "r3", "r4"]),
        replay_lsn=st.integers(0, 2000),
        lag_ms=st.floats(0, 2000, allow_nan=False),
        healthy=st.booleans(),
    ),
    unique_by=lambda r: r.name, max_size=4,
)
sessions = st.builds(
    Session,
    min_lsn=st.integers(0, 2000),
    dirty=st.booleans(),
    last_replica=st.sampled_from([None, "r1", "r2", "r3", "r4"]),
    in_txn=st.booleans(),
    pinned=st.booleans(),
)
queries = st.sampled_from([READ, WRITE, LOCKING])
levels = st.sampled_from(list(L))


class RandomScorer:
    """An arbitrary, even malicious scorer: random target, a made-up one, or an exception."""

    def __init__(self, seed):
        self.rng = random.Random(seed)

    def score(self, q, candidates, ctx):
        roll = self.rng.random()
        if roll < 0.2:
            raise RuntimeError("boom")
        if roll < 0.4:
            return Target("ghost", False)
        if roll < 0.5:
            return PRIMARY
        return self.rng.choice(candidates)


@settings(max_examples=400, deadline=None)
@given(replica_states, sessions, queries, levels, st.integers(0, 10**6), st.integers(0, 2000))
def test_rule1_chosen_target_is_always_safe(reps, session, q, level, seed, max_lag):
    r = Router(PRIMARY, RandomScorer(seed), max_lag_ms=float(max_lag), default_level=level)
    plan = r.plan(session, q, reps, CTX)

    if plan.step is Step.FETCH_PRIMARY_LSN:
        assert session.dirty and level is L.SESSION and q.replica_eligible
    elif plan.step is Step.REFRESH_REPLICA:
        assert plan.replica == session.last_replica and level is L.SESSION
    else:
        t = plan.target
        assert t is not None
        if not t.is_primary:
            state = next(x for x in reps if x.name == t.name)
            assert not session.pinned and not session.in_txn
            assert q.replica_eligible and level is not L.STRONG
            assert state.healthy and state.lag_ms <= max_lag
            if level is L.SESSION:
                assert state.replay_lsn >= session.min_lsn


class PredictionScorer:
    def __init__(self, prediction):
        self.last_predictions_us = {"primary": prediction}
        self.last_prediction_sources = {"primary": "model"}

    def score(self, q, candidates, ctx):
        return candidates[0]


def test_live_predictions_capture_both_canary_arms():
    from proxy.router.canary import CanaryScorer

    old = PredictionScorer(100_000)
    candidate = PredictionScorer(80_000)
    canary = CanaryScorer(old, candidate, percent=50)

    canary._session_arms[1] = "static"
    canary._session_arms[2] = "model"

    r = router(canary)

    canary.score(READ, [PRIMARY], RoutingContext(session_id=1))
    old_predictions, _ = r._live_predictions()

    canary.score(READ, [PRIMARY], RoutingContext(session_id=2))
    candidate_predictions, _ = r._live_predictions()

    assert '"primary":100000' in old_predictions
    assert '"primary":80000' in candidate_predictions


def test_epsilon_model_arm_captures_live_predictions():
    from proxy.router.scorers import EpsilonScorer

    inner = PredictionScorer(80_000)
    scorer = EpsilonScorer(inner, epsilon=0.0)
    r = router(scorer)

    scorer.score(READ, [PRIMARY], RoutingContext())

    predictions, sources = r._live_predictions()

    assert scorer.last_arm == "model"
    assert '"primary":80000' in predictions
    assert '"primary":"model"' in sources


def test_epsilon_exploration_is_labelled_and_skips_predictions():
    from proxy.router.scorers import EpsilonScorer

    class AlwaysExplore:
        def random(self):
            return 0.0

        def choice(self, candidates):
            return candidates[-1]

    inner = PredictionScorer(80_000)
    scorer = EpsilonScorer(inner, epsilon=0.02, rng=AlwaysExplore())
    r = router(scorer)

    replica = Target("r1", False)
    picked = scorer.score(READ, [PRIMARY, replica], RoutingContext())
    predictions, sources = r._live_predictions()

    assert picked == replica
    assert scorer.last_arm == "explore"
    assert predictions == ""
    assert sources == ""

def test_sticky_switch_still_refreshes_previous_replica():
    sticky = StickyReplicaScorer(
        LeastInFlightScorer(),
        strategy="static",
        max_inflight_delta=0,
    )
    r = router(sticky)
    session = Session(last_replica="r1")
    ctx = RoutingContext(
        inflight={"r1": 9, "r2": 0, "primary": 20},
        previous_replica="r1",
    )

    plan = r.plan(session, READ, REPLICAS, ctx)

    assert plan.step is Step.REFRESH_REPLICA
    assert plan.replica == "r1"
    assert plan.reason == "switching replica"
    assert set(plan.candidates) == {"r1", "r2", "primary"}
