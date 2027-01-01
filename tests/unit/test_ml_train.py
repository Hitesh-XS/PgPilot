import pytest

from ml.features.extract import Row
from ml.train.train import MIN_TRAINING_ROWS, hash_bucket, rows_to_arrays, train_models


def make_rows(n, target="primary", base_latency=200):
    import random
    rng = random.Random(0)
    return [Row(f"fp{i % 5}", target, rng.randint(0, 23), rng.randint(0, 10),
               rng.randint(0, 100), 0 if target == "primary" else 1,
               base_latency + rng.randint(-20, 100))
            for i in range(n)]


def test_hash_bucket_is_deterministic_and_bounded():
    a, b = hash_bucket("select 1"), hash_bucket("select 1")
    assert a == b and 0 <= a < 1024


def test_different_strings_usually_hash_differently():
    assert len({hash_bucket(f"q{i}") for i in range(50)}) > 40


def test_too_few_rows_returns_none():
    assert train_models(make_rows(MIN_TRAINING_ROWS - 1)) is None


def test_enough_rows_trains_a_model():
    rows = make_rows(MIN_TRAINING_ROWS + 50, "primary") + make_rows(MIN_TRAINING_ROWS + 50, "replica1", 100)
    result = train_models(rows)
    assert result is not None
    assert result["n_rows"] == len(rows)
    assert set(result["targets"]) == {"primary", "replica1"}
    assert set(result["models"]) == {"p50", "p95"}
    assert result["empirical_median_us"]["replica1"] < result["empirical_median_us"]["primary"]


def test_rows_to_arrays_shapes():
    rows = make_rows(10)
    X, y, cols = rows_to_arrays(rows)
    assert X.shape == (10, len(cols)) and y.shape == (10,)
    assert cols == [
        "fingerprint_bucket",
        "target_bucket",
        "hour",
        "inflight",
        "inflight_read",
        "inflight_write",
        "inflight_other",
        "replica_lag_ms",
        "is_replica",
        "latency_estimate_us",
        "latency_age_seconds",
        "latency_estimate_known",
    ]


def test_custom_model_params_are_supported():
    rows = make_rows(MIN_TRAINING_ROWS + 50)
    result = train_models(
        rows,
        model_params={
            "n_estimators": 10,
            "max_depth": 3,
            "num_leaves": 7,
        },
    )
    assert result is not None
    assert set(result["models"]) == {"p50", "p95"}

def test_model_artifact_records_collection_ids_and_policy_versions():
    rows = (
        make_rows(MIN_TRAINING_ROWS + 50, "primary")
        + make_rows(MIN_TRAINING_ROWS + 50, "replica1", 100)
    )

    rows = [
        __import__("dataclasses").replace(
            row,
            collection_run_id="collect-a" if i % 2 == 0 else "collect-b",
            policy_version="static-1",
        )
        for i, row in enumerate(rows)
    ]

    result = train_models(rows)

    assert result is not None
    assert result["run_ids"] == ["collect-a", "collect-b"]
    assert result["policy_versions"] == ["static-1"]
