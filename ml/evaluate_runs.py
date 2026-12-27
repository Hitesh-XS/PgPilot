"""Run-independent evaluation helpers for immutable collection snapshots."""
from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path


def load_snapshots(paths: list[Path]) -> list[dict]:
    records = []
    for path in paths:
        with path.open(encoding="utf-8") as source:
            for line_number, line in enumerate(source, 1):
                if not line.strip():
                    continue
                try:
                    record = json.loads(line)
                    event = record["event"]
                    run_id = record["run_id"]
                except (ValueError, KeyError, TypeError) as exc:
                    raise ValueError(
                        f"Invalid snapshot record: {path}:{line_number}"
                    ) from exc

                if event.get("arm") != "explore":
                    continue
                if record.get("run_id") != event.get("policy_version"):
                    raise ValueError(
                        f"Run ID mismatch: {path}:{line_number}"
                    )
                records.append(record)

    return records


def split_by_run(records: list[dict], test_fraction: float = 0.2):
    if not 0 < test_fraction < 1:
        raise ValueError("test_fraction must be between 0 and 1")

    run_ids = list(dict.fromkeys(record["run_id"] for record in records))
    if len(run_ids) < 2:
        raise ValueError("At least two distinct collection runs are required")

    test_count = max(1, round(len(run_ids) * test_fraction))
    test_count = min(test_count, len(run_ids) - 1)

    test_runs = set(run_ids[-test_count:])
    train = [r for r in records if r["run_id"] not in test_runs]
    test = [r for r in records if r["run_id"] in test_runs]

    assert {r["run_id"] for r in train}.isdisjoint(test_runs)
    return train, test


def group_by_query_class(records: list[dict]):
    groups = defaultdict(list)
    for record in records:
        event = record["event"]
        groups[event.get("kind", "unknown")].append(record)
    return groups


import time

import lightgbm as lgb
import numpy as np

from ml.train.train import hash_bucket, train_models


def candidate_features(fingerprint: str, hour: int, candidate: dict) -> list[float]:
    target = candidate["name"]
    return [
        hash_bucket(fingerprint),
        hash_bucket(target),
        hour,
        int(candidate.get("inflight", 0)),
        int(candidate.get("inflight_read", 0)),
        int(candidate.get("inflight_write", 0)),
        int(candidate.get("inflight_other", 0)),
        int(candidate.get("replica_lag_ms", 0)),
        0 if target == "primary" else 1,
        float(candidate.get("latency_estimate_us") or 0.0),
        float(candidate.get("latency_age_seconds") if candidate.get("latency_age_seconds") is not None else -1.0),
        int(candidate.get("latency_estimate_known", 0)),
    ]


def train_evaluation_models(train_records: list[dict], return_artifact: bool = False):
    from ml.features.extract import Row, event_to_row
    from proxy.telemetry.events import TelemetryEvent
    from ml.train.train import MIN_TRAINING_ROWS

    rows = []
    for record in train_records:
        event = TelemetryEvent.from_fields(record["event"])
        row = event_to_row(event, require_routing_snapshot=True)
        if row is not None and row.arm == "explore":
            rows.append(row)

    if len(rows) < MIN_TRAINING_ROWS:
        raise ValueError(
            f"Need at least {MIN_TRAINING_ROWS} randomized training events; got {len(rows)}"
        )

    trained = train_models(rows)
    if trained is None:
        raise ValueError("Training did not produce a model")

    models = {}
    for quantile in (0.5, 0.95):
        key = f"p{int(quantile * 100)}"
        models[quantile] = lgb.Booster(model_str=trained["models"][key])
    return (models, trained) if return_artifact else models


def _chosen_latency_features(event: dict) -> list[float]:
    try:
        candidates = json.loads(event["candidate_state"])
        chosen = next(c for c in candidates if c["name"] == event["target"])
    except (ValueError, KeyError, StopIteration, TypeError):
        return [0.0, -1.0, 0]

    known = int(bool(chosen.get("latency_estimate_known", 0)))
    estimate = float(chosen.get("latency_estimate_us") or 0.0)
    age = chosen.get("latency_age_seconds")
    age = float(age) if age is not None else -1.0
    if not known or estimate <= 0 or age < 0:
        return [0.0, -1.0, 0]
    return [estimate, age, 1]



def evaluate_models(models, test_records: list[dict], min_target_samples: int = 5):
    """Evaluate quantile error and fastest-target ranking by query kind."""
    from collections import defaultdict
    from statistics import median

    errors = defaultdict(lambda: defaultdict(list))
    actual_by_class_target = defaultdict(lambda: defaultdict(list))
    predicted_by_class = defaultdict(lambda: defaultdict(list))

    for record in test_records:
        event = record["event"]
        kind = event.get("kind", "unknown")
        target = event["target"]
        fingerprint = event["fingerprint"]
        actual = float(event["latency_us"])

        features = candidate_features(
            fingerprint,
            time.localtime(float(event["ts"])).tm_hour,
            {
                "name": target,
                "inflight": event["inflight"],
                "inflight_read": event.get("inflight_read", 0),
                "inflight_write": event.get("inflight_write", 0),
                "inflight_other": event.get("inflight_other", 0),
                "replica_lag_ms": event["replica_lag_ms"],
                **_chosen_candidate(event),
            },
        )
        matrix = np.asarray([features], dtype=np.float64)

        for quantile, model in models.items():
            prediction = max(1.0, float(model.predict(matrix)[0]))
            errors[kind][quantile].append((prediction, actual))

        actual_by_class_target[kind][target].append(actual)

        try:
            candidates = json.loads(event["candidate_state"])
        except (ValueError, TypeError):
            continue

        for candidate in candidates:
            if not isinstance(candidate, dict) or not candidate.get("name"):
                continue
            x = np.asarray(
                [candidate_features(fingerprint, time.localtime(float(event["ts"])).tm_hour, candidate)],
                dtype=np.float64,
            )
            predicted = max(1.0, float(models[0.5].predict(x)[0]))
            predicted_by_class[kind][candidate["name"]].append(predicted)

    report = {}
    for kind, target_values in actual_by_class_target.items():
        actual_medians = {
            target: median(values)
            for target, values in target_values.items()
            if len(values) >= min_target_samples
        }
        predicted_medians = {
            target: median(values)
            for target, values in predicted_by_class[kind].items()
            if target in actual_medians and values
        }

        common = sorted(set(actual_medians) & set(predicted_medians))
        ranking = None
        if len(common) >= 2:
            actual_fastest = min(common, key=actual_medians.get)
            predicted_fastest = min(common, key=predicted_medians.get)
            ranking = {
                "actual_fastest": actual_fastest,
                "predicted_fastest": predicted_fastest,
                "correct": actual_fastest == predicted_fastest,
                "targets_compared": common,
                "actual_median_us": {t: actual_medians[t] for t in common},
                "predicted_median_us": {t: predicted_medians[t] for t in common},
            }

        quantile_metrics = {}
        for quantile, values in errors[kind].items():
            if not values:
                continue
            absolute = [abs(pred - actual) for pred, actual in values]
            quantile_metrics[f"p{int(quantile * 100)}"] = {
                "samples": len(values),
                "median_absolute_error_us": median(absolute),
                "mean_absolute_error_us": sum(absolute) / len(absolute),
            }

        report[kind] = {
            "quantile_errors": quantile_metrics,
            "fastest_ranking": ranking,
            "actual_samples_by_target": {
                t: len(v) for t, v in target_values.items()
            },
        }

    return report


def _chosen_candidate(event: dict) -> dict:
    try:
        candidates = json.loads(event["candidate_state"])
        return next(c for c in candidates if c.get("name") == event["target"])
    except (ValueError, KeyError, StopIteration, TypeError):
        return {}



def main():
    import argparse
    from pathlib import Path

    parser = argparse.ArgumentParser()
    parser.add_argument("snapshots", nargs="+", type=Path)
    parser.add_argument("--test-fraction", type=float, default=0.2)
    parser.add_argument("--min-target-samples", type=int, default=5)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--model-out", type=Path, required=True)
    args = parser.parse_args()

    records = load_snapshots(args.snapshots)
    train_records, test_records = split_by_run(records, args.test_fraction)
    print(f"Randomized events: {len(records)}")
    print(f"Training runs: {sorted({r['run_id'] for r in train_records})}")
    print(f"Testing runs: {sorted({r['run_id'] for r in test_records})}")
    print(f"Training events: {len(train_records)}")
    print(f"Testing events: {len(test_records)}")

    models, model_artifact = train_evaluation_models(train_records, return_artifact=True)
    report = evaluate_models(models, test_records, args.min_target_samples)

    output = {
        "train_runs": sorted({r["run_id"] for r in train_records}),
        "test_runs": sorted({r["run_id"] for r in test_records}),
        "train_events": len(train_records),
        "test_events": len(test_records),
        "query_class_metrics": report,
    }

    with args.report.open("x", encoding="utf-8") as destination:
        json.dump(output, destination, indent=2)

    with args.model_out.open("x", encoding="utf-8") as destination:
        json.dump(model_artifact, destination)

    print(f"Evaluation report saved: {args.report}")
    print(f"Training-only model saved: {args.model_out}")
    print("Model training rows:", model_artifact["n_rows"])
    print("Model training runs:", model_artifact["run_ids"])
    for kind, metrics in report.items():
        print(f"\n{kind}:")
        print(f"  Quantile errors: {metrics['quantile_errors']}")
        print(f"  Fastest ranking: {metrics['fastest_ranking']}")


if __name__ == "__main__":
    main()
