import json

import pytest

from ml.evaluate_runs import train_evaluation_models, evaluate_models


def make_record(i, target, latency, candidates):
    run_id = "run-train"
    return {
        "run_id": run_id,
        "event": {
            "ts": 1700000000.0 + i,
            "policy_version": run_id,
            "arm": "explore",
            "fingerprint": "select-orders",
            "kind": "read",
            "target": target,
            "latency_us": latency,
            "overhead_us": 10,
            "rows": 1,
            "bytes": 50,
            "cache_hit": "0",
            "error": "0",
            "reason": "scored",
            "inflight": 1,
            "inflight_read": 1,
            "inflight_write": 0,
            "inflight_other": 0,
            "replica_lag_ms": 0,
            "candidate_state": json.dumps(candidates),
        },
    }


def candidates():
    return [
        {"name": "primary", "inflight": 1, "replica_lag_ms": 0,
         "latency_estimate_us": 10000, "latency_age_seconds": 0.2,
         "latency_estimate_known": 1},
        {"name": "replica1", "inflight": 1, "replica_lag_ms": 0,
         "latency_estimate_us": 8000, "latency_age_seconds": 0.2,
         "latency_estimate_known": 1},
    ]


def test_training_requires_enough_randomized_rows():
    with pytest.raises(ValueError, match="Need at least"):
        train_evaluation_models([
            make_record(i, "replica1", 10000, candidates())
            for i in range(10)
        ])


def test_training_and_evaluation_run_end_to_end():
    records = []
    for i in range(240):
        target = "primary" if i % 2 == 0 else "replica1"
        latency = 20000 if target == "primary" else 10000
        records.append(make_record(i, target, latency, candidates()))

    models = train_evaluation_models(records)
    assert set(models) == {0.5, 0.95}

    report = evaluate_models(models, records, min_target_samples=5)
    assert "read" in report
    assert report["read"]["quantile_errors"]["p50"]["samples"] == 240
    assert report["read"]["fastest_ranking"] is not None
    assert set(report["read"]["fastest_ranking"]["targets_compared"]) == {
        "primary", "replica1"
    }




def test_training_uses_recorded_ewma_features():
    from ml.evaluate_runs import train_evaluation_models

    records = []
    for i in range(240):
        target = "primary" if i % 2 == 0 else "replica1"
        snapshot = candidates()
        snapshot[0]["latency_estimate_us"] = 12345.0
        snapshot[0]["latency_age_seconds"] = 0.75
        snapshot[1]["latency_estimate_us"] = 23456.0
        snapshot[1]["latency_age_seconds"] = 1.25
        records.append(make_record(i, target, 15000, snapshot))

    models = train_evaluation_models(records)
    assert set(models) == {0.5, 0.95}


def test_load_snapshots_accepts_matching_collection_id_with_different_policy(tmp_path):
    from ml.evaluate_runs import load_snapshots

    record = make_record(1, "replica1", 10000, candidates())
    record["run_id"] = "collect-run-1"
    record["event"]["collection_run_id"] = "collect-run-1"
    record["event"]["policy_version"] = "static-1"

    path = tmp_path / "snapshot.jsonl"
    path.write_text(json.dumps(record) + "\n", encoding="utf-8")

    loaded = load_snapshots([path])

    assert len(loaded) == 1
    assert loaded[0]["run_id"] == "collect-run-1"


def test_load_snapshots_rejects_collection_id_mismatch(tmp_path):
    from ml.evaluate_runs import load_snapshots

    record = make_record(1, "replica1", 10000, candidates())
    record["run_id"] = "collect-run-1"
    record["event"]["collection_run_id"] = "different-run"
    record["event"]["policy_version"] = "static-1"

    path = tmp_path / "snapshot.jsonl"
    path.write_text(json.dumps(record) + "\n", encoding="utf-8")

    with pytest.raises(ValueError, match="Run ID mismatch"):
        load_snapshots([path])
