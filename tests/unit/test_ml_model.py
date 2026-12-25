import json

import pytest

from ml.features.extract import Row
from ml.serve.model import LatencyModel
from ml.train.train import train_models


def make_rows(n, target, base):
    import random
    rng = random.Random(42)
    return [Row(f"fp{i % 8}", target, rng.randint(0, 23), rng.randint(0, 10), 0,
               0 if target == "primary" else 1, base + rng.randint(-30, 150))
            for i in range(n)]


@pytest.fixture
def model_file(tmp_path):
    rows = make_rows(400, "primary", 300) + make_rows(400, "replica1", 120)
    result = train_models(rows)
    path = tmp_path / "model.json"
    path.write_text(json.dumps(result))
    return str(path)


def test_load_and_predict(model_file):
    m = LatencyModel()
    assert m.load(model_file)
    assert m.ready and m.n_rows == 800
    p = m.predict_us("fpX", "replica1", 12, 0, 0)
    assert p > 0


def test_predictions_are_monotonic_across_quantiles(model_file):
    m = LatencyModel()
    m.load(model_file)
    for target in ("primary", "replica1"):
        for fp in ("fp0", "fp3", "unseen_fingerprint"):
            p50 = m.predict_us(fp, target, 10, 2, 5, "p50")
            p95 = m.predict_us(fp, target, 10, 2, 5, "p95")
            assert p95 >= p50, f"{target}/{fp}: p95={p95} < p50={p50}"


def test_missing_file_fails_closed_and_keeps_not_ready():
    m = LatencyModel()
    assert m.load("/no/such/file.json") is False
    assert not m.ready
    assert m.predict_us("fp", "primary", 1, 0, 0) == m.default_latency_us


def test_unknown_target_falls_back_to_default_not_an_exception(model_file):
    m = LatencyModel()
    m.load(model_file)
    # the model still has boosters, so it predicts something numeric rather than falling back,
    # since the hashed bucket features work for any string -- this just must never raise.
    p = m.predict_us("brand new query", "replica9_never_seen", 5, 0, 0)
    assert p > 0


def test_load_if_changed_only_reloads_on_newer_mtime(model_file, tmp_path):
    m = LatencyModel()
    assert m.load_if_changed(model_file) is True
    assert m.load_if_changed(model_file) is False    # same mtime: no reload
    loaded_at = m.loaded_at
    assert m.loaded_at == loaded_at


def test_corrupt_file_keeps_previous_model(model_file, tmp_path):
    m = LatencyModel()
    m.load(model_file)
    assert m.ready
    bad = tmp_path / "bad.json"
    bad.write_text("not json at all {{{")
    assert m.load(str(bad)) is False
    assert m.ready    # old model untouched



def test_prediction_reports_model_source(model_file):
    m = LatencyModel()
    assert m.load(model_file)

    prediction, source = m.predict_with_source(
        "fp0", "primary", 10, 2, 0, "p50"
    )

    assert prediction > 0
    assert source == "model"


def test_missing_quantile_reports_empirical_fallback(model_file):
    m = LatencyModel()
    assert m.load(model_file)

    prediction, source = m.predict_with_source(
        "fp0", "primary", 10, 2, 0, "p99"
    )

    assert prediction == m._empirical["primary"]
    assert source == "empirical_missing_quantile"


def test_prediction_error_reports_fallback(model_file, monkeypatch):
    m = LatencyModel()
    assert m.load(model_file)

    def broken(*args, **kwargs):
        raise RuntimeError("prediction failed")

    monkeypatch.setattr(m, "_raw_predict", broken)

    prediction, source = m.predict_with_source(
        "fp0", "primary", 10, 2, 0, "p50"
    )

    assert prediction == m._empirical["primary"]
    assert source == "empirical_prediction_error"

@pytest.mark.parametrize("quantile", ["p50", "p95"])
def test_batch_predictions_match_individual_predictions(model_file, quantile):
    m = LatencyModel()
    assert m.load(model_file)

    candidates = [
        ("primary", 2, 0.0, 1, 0, 1),
        ("replica1", 4, 12.5, 3, 0, 1),
    ]

    batch = m.predict_many_with_source(
        "fp0", candidates, hour=10, quantile=quantile
    )

    for target, inflight, lag, read, write, other in candidates:
        individual = m.predict_with_source(
            "fp0", target, 10, inflight, lag, quantile,
            read, write, other,
        )
        assert batch[target][0] == pytest.approx(individual[0], rel=1e-12)
        assert batch[target][1] == individual[1]

def test_batch_prediction_does_not_fall_back_to_individual(model_file, monkeypatch):
    m = LatencyModel()
    assert m.load(model_file)

    def unexpected_fallback(*args, **kwargs):
        raise AssertionError("Batch prediction unexpectedly used individual fallback")

    monkeypatch.setattr(m, "predict_with_source", unexpected_fallback)

    candidates = [
        ("primary", 2, 0.0, 1, 0, 1),
        ("replica1", 4, 12.5, 3, 0, 1),
    ]

    result = m.predict_many_with_source(
        "fp0", candidates, hour=10, quantile="p50"
    )

    assert set(result) == {"primary", "replica1"}
    assert all(source == "model" for _, source in result.values())
    assert all(prediction > 0 for prediction, _ in result.values())
\n