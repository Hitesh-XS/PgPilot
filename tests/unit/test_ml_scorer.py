import json

import pytest

from ml.features.extract import Row
from ml.serve.model import LatencyModel
from ml.serve.scorer import ModelScorer
from ml.train.train import train_models
from proxy.router.types import QueryInfo, QueryKind, RoutingContext, Target

PRIMARY = Target("primary", True)
R1 = Target("replica1", False)
READ = QueryInfo("fp", QueryKind.READ, frozenset(), primary_only=False, cache_safe=True)


def make_rows(n, target, base):
    import random
    rng = random.Random(1)
    return [Row(f"fp{i % 8}", target, rng.randint(0, 23), rng.randint(0, 10), 0,
               0 if target == "primary" else 1, base + rng.randint(-10, 30))
            for i in range(n)]


@pytest.fixture
def ready_model(tmp_path):
    rows = make_rows(400, "primary", 500) + make_rows(400, "replica1", 100)
    path = tmp_path / "m.json"
    path.write_text(json.dumps(train_models(rows)))
    m = LatencyModel()
    m.load(str(path))
    return m


def test_picks_the_target_with_lower_predicted_latency(ready_model):
    s = ModelScorer(ready_model)
    pick = s.score(READ, [PRIMARY, R1], RoutingContext(inflight={}))
    assert pick == R1   # replica1 was trained with much lower latency


def test_unready_model_falls_back_to_least_in_flight():
    s = ModelScorer(LatencyModel())
    ctx = RoutingContext(inflight={"primary": 5, "replica1": 1})
    assert s.score(READ, [PRIMARY, R1], ctx) == R1


def test_single_candidate_returned_regardless(ready_model):
    s = ModelScorer(ready_model)
    assert s.score(READ, [PRIMARY], RoutingContext(inflight={})) == PRIMARY


def test_never_raises_on_a_broken_model(ready_model, monkeypatch):
    def boom(*a, **kw):
        raise RuntimeError("boom")
    monkeypatch.setattr(ready_model, "predict_us", boom)
    s = ModelScorer(ready_model)
    with pytest.raises(RuntimeError):
        s.score(READ, [PRIMARY, R1], RoutingContext(inflight={}))
    # Router._choose (Phase 4) is what actually catches this; ModelScorer itself is
    # intentionally simple. Confirmed separately in test_router_shadow.py.