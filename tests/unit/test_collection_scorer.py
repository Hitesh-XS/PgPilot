import random

import pytest

from proxy.router.scorers import CollectionScorer, LeastInFlightScorer
from proxy.router.types import QueryInfo, QueryKind, RoutingContext, Target


PRIMARY = Target("primary", True)
R1 = Target("replica1", False)
R2 = Target("replica2", False)
READ = QueryInfo("fp", QueryKind.READ, frozenset(), primary_only=False, cache_safe=True)


class FixedRandom:
    def __init__(self, value, choice_index=0):
        self.value = value
        self.choice_index = choice_index

    def random(self):
        return self.value

    def choice(self, candidates):
        return candidates[self.choice_index]


def test_exploration_selects_random_eligible_candidate_and_labels_arm():
    scorer = CollectionScorer(
        LeastInFlightScorer(),
        epsilon=0.10,
        rng=FixedRandom(0.05, choice_index=2),
    )

    picked = scorer.score(
        READ, [PRIMARY, R1, R2], RoutingContext(inflight={})
    )

    assert picked == R2
    assert scorer.last_arm == "explore"
    assert scorer.last_arm_conditional_probability == pytest.approx(1 / 3)
    assert scorer.last_exploration_probability == pytest.approx(0.10)


def test_exploitation_uses_inner_scorer_and_labels_arm():
    scorer = CollectionScorer(
        LeastInFlightScorer(),
        epsilon=0.10,
        rng=FixedRandom(0.50),
    )

    picked = scorer.score(
        READ,
        [PRIMARY, R1],
        RoutingContext(inflight={"primary": 5, "replica1": 0}),
    )

    assert picked == R1
    assert scorer.last_arm == "exploit"
    assert scorer.last_arm_conditional_probability == 1.0
    assert scorer.last_exploration_probability == pytest.approx(0.10)


def test_single_candidate_never_explores():
    scorer = CollectionScorer(
        LeastInFlightScorer(),
        epsilon=0.10,
        rng=FixedRandom(0.01),
    )

    assert scorer.score(READ, [R1], RoutingContext(inflight={})) == R1
    assert scorer.last_arm == "exploit"
    assert scorer.last_exploration_probability == 0.0
    assert scorer.last_arm_conditional_probability == 1.0


def test_collection_epsilon_cannot_exceed_ten_percent():
    with pytest.raises(ValueError):
        CollectionScorer(LeastInFlightScorer(), epsilon=0.11)


def test_collection_epsilon_rejects_negative_value():
    with pytest.raises(ValueError):
        CollectionScorer(LeastInFlightScorer(), epsilon=-0.01)
