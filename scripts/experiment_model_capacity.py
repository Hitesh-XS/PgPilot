
from collections import defaultdict
from dataclasses import replace
from statistics import mean
import json

from ml.features.source import read_stream
from ml.features.extract import event_to_row
from ml.train.train import train_models
from ml.serve.model import LatencyModel

REDIS_URL = "redis://127.0.0.1:6379/0"
STREAM = "pgp:telemetry"
REPORT_FP = "bfe84e30a3f1cf0e"

CONFIGS = {
    "baseline": {
        "n_estimators": 60,
        "max_depth": 4,
        "num_leaves": 15,
        "min_child_samples": 20,
        "learning_rate": 0.1,
    },
    "experiment_a": {
        "n_estimators": 120,
        "max_depth": 5,
        "num_leaves": 31,
        "min_child_samples": 20,
        "learning_rate": 0.1,
    },
    "experiment_b": {
        "n_estimators": 180,
        "max_depth": 6,
        "num_leaves": 31,
        "min_child_samples": 20,
        "learning_rate": 0.1,
    },
}


def pinball(actual, predicted, q):
    error = actual - predicted
    return max(q * error, (q - 1) * error)


def percentile(values, p):
    ordered = sorted(values)
    index = int((len(ordered) - 1) * p)
    return ordered[index]


events = read_stream(REDIS_URL, STREAM, 200_000)

eligible = [
    e for e in events
    if e.kind == "read"
    and e.executed
    and not e.error
    and not e.cache_hit
    and e.arm == "static"
    and e.policy_version == "static-1"
    and e.target in {"primary", "replica1", "replica2"}
    and e.latency_us > 0
]
eligible.sort(key=lambda e: e.ts)

split = int(len(eligible) * 0.80)
train_rows = [event_to_row(e) for e in eligible[:split]]
test_rows = [event_to_row(e) for e in eligible[split:]]

train_rows = [r for r in train_rows if r is not None]
test_rows = [r for r in test_rows if r is not None]

train_rows = [replace(r, replica_lag_ms=0) for r in train_rows]
test_rows = [replace(r, replica_lag_ms=0) for r in test_rows]

print("Training rows:", len(train_rows))
print("Test rows:", len(test_rows))

for name, params in CONFIGS.items():
    result = train_models(train_rows, model_params=params)

    if result is None:
        raise RuntimeError("Insufficient training data")

    path = f"ml_capacity_{name}.json"
    with open(path, "w") as f:
        json.dump(result, f)

    model = LatencyModel()
    if not model.load(path):
        raise RuntimeError(f"Could not load {name}")

    target_metrics = defaultdict(lambda: {
        "p50_errors": [],
        "p95_pinball": [],
    })

    report_metrics = defaultdict(lambda: {
        "actual": [],
        "predicted": [],
        "covered": 0,
    })

    for r in test_rows:
        p50 = model.predict_us(
            r.fingerprint, r.target, r.hour, r.inflight, 0, "p50"
        )
        p95 = model.predict_us(
            r.fingerprint, r.target, r.hour, r.inflight, 0, "p95"
        )

        m = target_metrics[r.target]
        m["p50_errors"].append(abs(p50 - r.latency_us))
        m["p95_pinball"].append(pinball(r.latency_us, p95, 0.95))

        if r.fingerprint == REPORT_FP and r.target == "replica2":
            bucket = report_metrics[r.inflight]
            bucket["actual"].append(r.latency_us)
            bucket["predicted"].append(p95)

            if r.latency_us <= p95:
                bucket["covered"] += 1

    print(f"\n{'=' * 75}")
    print("CONFIGURATION:", name, params)
    print("Target       N       p50 MAE       p95 Pinball")

    for target, m in sorted(target_metrics.items()):
        print(
            f"{target:<12} {len(m['p50_errors']):<7} "
            f"{mean(m['p50_errors']) / 1000:>9.2f}ms "
            f"{mean(m['p95_pinball']) / 1000:>10.2f}ms"
        )

    print("\nREPLICA2 REPORT QUERY P95 CALIBRATION")
    print("Inflight   N     Actual p95   Predicted p95   Coverage")

    for inflight, bucket in sorted(report_metrics.items()):
        actual = bucket["actual"]
        predicted = bucket["predicted"]
        n = len(actual)

        if n >= 5:
            actual_p95 = percentile(actual, 0.95) / 1000
            predicted_p95 = mean(predicted) / 1000
            coverage = bucket["covered"] / n * 100

            print(
                f"{inflight:<10} {n:<5} "
                f"{actual_p95:>9.2f}ms "
                f"{predicted_p95:>12.2f}ms "
                f"{coverage:>8.1f}%"
            )
