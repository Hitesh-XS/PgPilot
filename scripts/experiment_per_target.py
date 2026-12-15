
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
TARGETS = ("primary", "replica1", "replica2")


def pinball(actual, predicted, q):
    error = actual - predicted
    return max(q * error, (q - 1) * error)


def evaluate_model(name, model, rows):
    metrics = defaultdict(lambda: {
        "p50_errors": [],
        "p95_pinball": [],
        "p95_covered": 0,
    })

    for r in rows:
        p50 = model.predict_us(
            r.fingerprint, r.target, r.hour, r.inflight, 0, "p50"
        )
        p95 = model.predict_us(
            r.fingerprint, r.target, r.hour, r.inflight, 0, "p95"
        )

        m = metrics[r.target]
        m["p50_errors"].append(abs(p50 - r.latency_us))
        m["p95_pinball"].append(pinball(r.latency_us, p95, 0.95))
        m["p95_covered"] += r.latency_us <= p95

    print(f"\n{name}")
    print("Target       N       p50 MAE    p95 Pinball   Coverage")

    for target, m in sorted(metrics.items()):
        n = len(m["p50_errors"])
        print(
            f"{target:<12} {n:<7} "
            f"{mean(m['p50_errors']) / 1000:>8.2f}ms "
            f"{mean(m['p95_pinball']) / 1000:>10.2f}ms "
            f"{100 * m['p95_covered'] / n:>8.1f}%"
        )


events = read_stream(REDIS_URL, STREAM, 200_000)

eligible = [
    e for e in events
    if e.kind == "read"
    and e.executed
    and not e.error
    and not e.cache_hit
    and e.arm == "static"
    and e.policy_version == "static-1"
    and e.target in TARGETS
    and e.latency_us > 0
]
eligible.sort(key=lambda e: e.ts)

split = int(len(eligible) * 0.80)
train_rows = [event_to_row(e) for e in eligible[:split]]
test_rows = [event_to_row(e) for e in eligible[split:]]

train_rows = [
    replace(r, replica_lag_ms=0)
    for r in train_rows if r is not None
]
test_rows = [
    replace(r, replica_lag_ms=0)
    for r in test_rows if r is not None
]

print("Training rows:", len(train_rows))
print("Test rows:", len(test_rows))

global_result = train_models(train_rows)
if global_result is None:
    raise RuntimeError("Insufficient global training data")

with open("ml_per_target_global.json", "w") as f:
    json.dump(global_result, f)

global_model = LatencyModel()
if not global_model.load("ml_per_target_global.json"):
    raise RuntimeError("Global model load failed")

evaluate_model("GLOBAL MODEL", global_model, test_rows)

for target in TARGETS:
    target_train = [r for r in train_rows if r.target == target]
    target_test = [r for r in test_rows if r.target == target]

    result = train_models(target_train)
    if result is None:
        raise RuntimeError(f"Insufficient rows for {target}")

    path = f"ml_per_target_{target}.json"
    with open(path, "w") as f:
        json.dump(result, f)

    model = LatencyModel()
    if not model.load(path):
        raise RuntimeError(f"Could not load {target}")

    evaluate_model(f"PER-TARGET MODEL: {target}", model, target_test)
