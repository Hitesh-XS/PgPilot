from proxy.classify.classifier import Classifier
from proxy.router.router import Router, Step
from proxy.router.rules import ReplicaState
from proxy.router.scorers import LeastInFlightScorer
from proxy.router.types import RoutingContext, Target
from proxy.session.session import Session

clf = Classifier()
PRIMARY = Target("primary", True)
READ = clf.classify("select * from accounts where id = 1")
CTX = RoutingContext()
REPLICAS = [ReplicaState("r1", 1000, 5.0, True), ReplicaState("r2", 1000, 5.0, True)]


class FixedShadow:
    def __init__(self, name):
        self.name = name

    def score(self, q, candidates, ctx):
        return next(t for t in candidates if t.name == self.name)


class BrokenShadow:
    def score(self, q, candidates, ctx):
        raise RuntimeError("shadow exploded")


def router(shadow=None):
    return Router(PRIMARY, LeastInFlightScorer(), shadow_scorer=shadow)


def test_shadow_disagreement_is_recorded_without_affecting_the_real_pick():
    r = router(shadow=FixedShadow("r2"))
    plan = r.plan(Session(), READ, REPLICAS, CTX)
    assert plan.step is Step.USE
    assert plan.target.name == "r1"          # real pick: ties prefer replicas, then name
    assert plan.shadow_target == "r2"        # shadow disagreed, but did not change anything


def test_shadow_agreement_is_also_recorded():
    r = router(shadow=FixedShadow("r1"))
    plan = r.plan(Session(), READ, REPLICAS, CTX)
    assert plan.target.name == "r1" and plan.shadow_target == "r1"


def test_no_shadow_scorer_means_empty_shadow_target():
    plan = router(shadow=None).plan(Session(), READ, REPLICAS, CTX)
    assert plan.shadow_target == ""


def test_broken_shadow_scorer_never_affects_or_breaks_routing():
    plan = router(shadow=BrokenShadow()).plan(Session(), READ, REPLICAS, CTX)
    assert plan.step is Step.USE and plan.target.name == "r1"
    assert plan.shadow_target == ""


def test_single_candidate_never_asks_the_shadow():
    """With only the primary eligible, there is nothing interesting to shadow-compare."""
    calls = []

    class Counting(FixedShadow):
        def score(self, q, candidates, ctx):
            calls.append(1)
            return super().score(q, candidates, ctx)

    r = router(shadow=Counting("primary"))
    r.plan(Session(min_lsn=10**9), READ, REPLICAS, CTX)   # floor excludes every replica
    assert calls == []


def test_shadow_target_flows_through_to_telemetry_record_cycle_args():
    """Smoke-check that Plan actually carries what routed.py threads into TelemetryEvent."""
    plan = router(shadow=FixedShadow("r1")).plan(Session(), READ, REPLICAS, CTX)
    assert hasattr(plan, "shadow_target") and isinstance(plan.shadow_target, str)