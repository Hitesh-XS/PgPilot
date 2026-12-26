import pytest

from proxy.router.canary import CanaryScorer, MAX_CANARY_PERCENT
from proxy.router.types import RoutingContext, Target

PRIMARY = Target("primary", True)
R1 = Target("r1", False)


class Fixed:
    def __init__(self, name):
        self.name = name

    def score(self, q, candidates, ctx):
        return next(t for t in candidates if t.name == self.name)


def test_zero_percent_never_uses_the_model():
    c = CanaryScorer(Fixed("primary"), Fixed("r1"), percent=0.0)
    for sid in range(50):
        pick = c.score(None, [PRIMARY, R1], RoutingContext(session_id=sid))
        assert pick.name == "primary" and c.last_arm == "static"


def test_hundred_percent_always_uses_the_model():
    c = CanaryScorer(Fixed("primary"), Fixed("r1"), percent=100.0)
    for sid in range(50):
        pick = c.score(None, [PRIMARY, R1], RoutingContext(session_id=sid))
        assert pick.name == "r1" and c.last_arm == "model"


def test_session_arm_is_sticky_even_if_the_percentage_changes_mid_flight():
    c = CanaryScorer(Fixed("primary"), Fixed("r1"), percent=50.0)
    first = c.score(None, [PRIMARY, R1], RoutingContext(session_id=777))
    c.set_percent(0.0)
    second = c.score(None, [PRIMARY, R1], RoutingContext(session_id=777))
    assert first.name == second.name


def test_different_sessions_can_land_on_different_arms():
    c = CanaryScorer(Fixed("primary"), Fixed("r1"), percent=50.0)
    picks = {c.score(None, [PRIMARY, R1], RoutingContext(session_id=sid)).name
            for sid in range(200)}
    assert picks == {"primary", "r1"}


def test_roughly_the_right_split_across_many_sessions():
    c = CanaryScorer(Fixed("primary"), Fixed("r1"), percent=20.0)
    picks = [c.score(None, [PRIMARY, R1], RoutingContext(session_id=sid)).name
            for sid in range(5000)]
    model_frac = picks.count("r1") / len(picks)
    assert 0.15 < model_frac < 0.25, model_frac


def test_no_session_id_falls_back_to_random_per_call():
    c = CanaryScorer(Fixed("primary"), Fixed("r1"), percent=50.0)
    picks = {c.score(None, [PRIMARY, R1], RoutingContext()).name for _ in range(300)}
    assert picks == {"primary", "r1"}


@pytest.mark.parametrize("bad", [-1, 150, MAX_CANARY_PERCENT + 0.01])
def test_percent_bounds_validated(bad):
    with pytest.raises(ValueError):
        CanaryScorer(Fixed("primary"), Fixed("r1"), percent=bad)


def test_percent_at_the_bounds_is_valid():
    CanaryScorer(Fixed("primary"), Fixed("r1"), percent=0.0)
    CanaryScorer(Fixed("primary"), Fixed("r1"), percent=MAX_CANARY_PERCENT)


def test_forget_session_clears_stickiness():
    c = CanaryScorer(Fixed("primary"), Fixed("r1"), percent=100.0)
    c.score(None, [PRIMARY, R1], RoutingContext(session_id=1))
    c.set_percent(0.0)
    c.forget_session(1)
    pick = c.score(None, [PRIMARY, R1], RoutingContext(session_id=1))
    assert pick.name == "primary"


def test_set_percent_rejects_out_of_range_too():
    c = CanaryScorer(Fixed("primary"), Fixed("r1"), percent=10.0)
    with pytest.raises(ValueError):
        c.set_percent(-5)
    assert c.percent == 10.0   # rejected change leaves the old value in place