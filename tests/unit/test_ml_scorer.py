import json

import pytest

from ml.features.extract import Row
from ml.serve.model import LatencyModel
from ml.serve.scorer import ModelScorer
from proxy.router.scorers import StickyReplicaScorer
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

    monkeypatch.setattr(ready_model, "predict_many_with_source", boom)
    s = ModelScorer(ready_model)
    with pytest.raises(RuntimeError):
        s.score(READ, [PRIMARY, R1], RoutingContext(inflight={}))


def test_passes_live_replica_lag_to_model(ready_model, monkeypatch):
    received = {}

    def predict(fingerprint, candidates, hour, quantile):
        for target, *features in candidates:
            received[target] = features[1]
        return {target: (100, "model") for target, *_ in candidates}

    monkeypatch.setattr(ready_model, "predict_many_with_source", predict)
    ctx = RoutingContext(
        inflight={},
        replica_lag_ms={"primary": 0.0, "replica1": 12.5},
    )

    ModelScorer(ready_model).score(READ, [PRIMARY, R1], ctx)

    assert received == {"primary": 0.0, "replica1": 12.5}


def test_uses_pool_waiting_when_predicted_latency_ties(ready_model, monkeypatch):
    def predict(fingerprint, candidates, hour, quantile):
        return {target: (100, "model") for target, *_ in candidates}

    monkeypatch.setattr(ready_model, "predict_many_with_source", predict)

    ctx = RoutingContext(
        inflight={},
        pool_waiting={"primary": 3, "replica1": 0},
    )

    assert ModelScorer(ready_model).score(READ, [PRIMARY, R1], ctx) == R1


def test_records_prediction_source_per_candidate(ready_model, monkeypatch):
    def predict(fingerprint, candidates, hour, quantile):
        return {
            target: (
                (200, "model") if target == "primary"
                else (100, "empirical_missing_quantile")
            )
            for target, *_ in candidates
        }

    monkeypatch.setattr(ready_model, "predict_many_with_source", predict)

    scorer = ModelScorer(ready_model, quantile="p95")
    scorer.score(READ, [PRIMARY, R1], RoutingContext(inflight={}))

    assert scorer.last_prediction_sources == {
        "primary": "model",
        "replica1": "empirical_missing_quantile",
    }



def test_sticky_ml_retains_previous_replica_within_percentage(
    ready_model, monkeypatch
):
    r2 = Target("replica2", False)

    def predict(fingerprint, candidates, hour, quantile):
        return {
            "primary": (9000, "model"),
            "replica1": (2000, "model"),
            "replica2": (2100, "model"),
        }

    monkeypatch.setattr(ready_model, "predict_many_with_source", predict)
    ctx = RoutingContext(previous_replica="replica2")

    scorer = StickyReplicaScorer(
        ModelScorer(ready_model),
        strategy="ml",
        latency_tolerance_pct=10.0,
    )
    assert scorer.score(READ, [PRIMARY, R1, r2], ctx) == r2


def test_sticky_ml_does_not_retain_previous_replica_outside_percentage(
    ready_model, monkeypatch
):
    r2 = Target("replica2", False)

    def predict(fingerprint, candidates, hour, quantile):
        return {
            "primary": (9000, "model"),
            "replica1": (2000, "model"),
            "replica2": (2300, "model"),
        }

    monkeypatch.setattr(ready_model, "predict_many_with_source", predict)

    scorer = StickyReplicaScorer(
        ModelScorer(ready_model),
        strategy="ml",
        latency_tolerance_pct=10.0,
    )
    ctx = RoutingContext(previous_replica="replica2")
    assert scorer.score(READ, [PRIMARY, R1, r2], ctx) == R1


def test_sticky_ml_prefers_replica_when_close_to_primary(
    ready_model, monkeypatch
):
    def predict(fingerprint, candidates, hour, quantile):
        return {
            "primary": (1000, "model"),
            "replica1": (1040, "model"),
        }

    monkeypatch.setattr(ready_model, "predict_many_with_source", predict)

    scorer = StickyReplicaScorer(
        ModelScorer(ready_model),
        strategy="ml",
        latency_tolerance_pct=5.0,
    )
    assert scorer.score(READ, [PRIMARY, R1], RoutingContext()) == R1


def test_sticky_ml_does_not_retain_previous_replica_missing_from_candidates(
    ready_model, monkeypatch
):
    def predict(fingerprint, candidates, hour, quantile):
        return {
            "primary": (9000, "model"),
            "replica1": (2000, "model"),
        }

    monkeypatch.setattr(ready_model, "predict_many_with_source", predict)

    scorer = StickyReplicaScorer(
        ModelScorer(ready_model),
        strategy="ml",
        latency_tolerance_pct=10.0,
    )
    ctx = RoutingContext(previous_replica="replica2")
    assert scorer.score(READ, [PRIMARY, R1], ctx) == R1


def test_sticky_ml_forwards_prediction_metadata(ready_model, monkeypatch):
    def predict(fingerprint, candidates, hour, quantile):
        return {
            target: (100 if target == "replica1" else 200, "model")
            for target, *_ in candidates
        }

    monkeypatch.setattr(ready_model, "predict_many_with_source", predict)

    scorer = StickyReplicaScorer(
        ModelScorer(ready_model),
        strategy="ml",
        latency_tolerance_pct=5.0,
    )
    scorer.score(READ, [PRIMARY, R1], RoutingContext())

    assert scorer.last_predictions_us == {
        "primary": 200,
        "replica1": 100,
    }
    assert scorer.last_prediction_sources == {
        "primary": "model",
        "replica1": "model",
    }


def test_passes_live_ewma_features_to_model(ready_model, monkeypatch):
    received = {}

    def predict(fingerprint, candidates, hour, quantile):
        for target, *features in candidates:
            received[target] = tuple(features[5:8])
        return {target: (100, "model") for target, *_ in candidates}

    monkeypatch.setattr(ready_model, "predict_many_with_source", predict)

    ctx = RoutingContext(
        inflight={},
        latency_us={"primary": 12000.0, "replica1": 25000.0},
        latency_age_seconds={"primary": 0.4, "replica1": 1.2},
    )

    ModelScorer(ready_model).score(READ, [PRIMARY, R1], ctx)

    assert received == {
        "primary": (12000.0, 0.4, 1),
        "replica1": (25000.0, 1.2, 1),
    }


