
from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
import os
import statistics

from ml.features.source import read_stream
from ml.features.extract import event_to_row
from ml.train.train import train_models
from ml.serve.model import LatencyModel

REDIS_URL = "redis://127.0.0.1:6379/0"
STREAM = "pgp:telemetry"
MAX_EVENTS = 200_000
TRAIN_FRACTION = 0.80
MIN_GROUP_TEST_ROWS = 10


def percentile(values, p):
    values = sorted(values)
    if not values:
        return float("nan")
    index = min(len(values) - 1, int((len(values) - 1) * p))
    return values[index]


events = read_stream(REDIS_URL, STREAM, MAX_EVENTS)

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

split = int(len(eligible) * TRAIN_FRACTION)
train_events = eligible[:split]
test_events = eligible[split:]

train_rows = [event_to_row(e) for e in train_events]
train_rows = [r for r in train_rows if r is not None]

test_rows = [event_to_row(e) for e in test_events]
test_rows = [r for r in test_rows if r is not None]

print("Total events:", len(events))
print("Eligible read events:", len(eligible))
print("Training rows:", len(train_rows))
print("Test rows:", len(test_rows))

if len(train_rows) < 200 or not test_rows:
    raise SystemExit("Insufficient data for evaluation")

result = train_models(train_rows)
if result is None:
    raise SystemExit("Model training failed")

model_path = "ml_holdout_model.json"
with open(model_path, "w") as f:
    json.dump(result, f)

model = LatencyModel()
if not model.load(model_path):
    raise SystemExit("Could not load holdout model")

groups = defaultdict(list)
for e in test_events:
    groups[(e.fingerprint, e.target)].append(e)

actual_by_target = defaultdict(list)
model_errors = defaultdict(list)
baseline_errors = defaultdict(list)

for e in test_events:
    hour = datetime.fromtimestamp(e.ts).astimezone().hour

    predicted = model.predict_us(
        e.fingerprint, e.target, hour, e.inflight, 0, "p50"
    )

    actual_by_target[e.target].append(e.latency_us)
    model_errors[e.target].append(predicted - e.latency_us)

    key = (e.fingerprint, e.target)
    history = [
        x.latency_us for x in train_events
        if (x.fingerprint, x.target) == key
    ]

    baseline = statistics.median(history) if history else result[
        "empirical_median_us"
    ].get(e.target, model.default_latency_us)

    baseline_errors[e.target].append(baseline - e.latency_us)


print("\nPREDICTION RESULTS")
print("Target       N      Actual p50   Model MAE   Baseline MAE")

for target in sorted(actual_by_target):
    actual = actual_by_target[target]
    errors = model_errors[target]
    base_errors = baseline_errors[target]

    mae = statistics.mean(abs(x) for x in errors)
    base_mae = statistics.mean(abs(x) for x in base_errors)

    print(
        f"{target:<12} {len(actual):<6} "
        f"{percentile(actual, 0.50):>10.0f} "
        f"{mae:>11.0f} "
        f"{base_mae:>13.0f}"
    )


print("\nOBSERVED TARGET LATENCY")
for target, values in sorted(actual_by_target.items()):
    print(
        f"{target:<12} n={len(values):<6} "
        f"p50={percentile(values, 0.50):.0f}us "
        f"p95={percentile(values, 0.95):.0f}us"
    )


print("\nFASTEST OBSERVED TARGET BY FINGERPRINT")
fingerprint_groups = defaultdict(dict)

for (fingerprint, target), rows in groups.items():
    if len(rows) >= MIN_GROUP_TEST_ROWS:
        fingerprint_groups[fingerprint][target] = [
            e.latency_us for e in rows
        ]

comparisons = 0
correct = 0

for fingerprint, target_values in fingerprint_groups.items():
    if len(target_values) < 2:
        continue

    hour = datetime.fromtimestamp(test_events[-1].ts).astimezone().hour

    predicted = {
        target: model.predict_us(fingerprint, target, hour, 0, 0, "p50")
        for target in target_values
    }

    observed = {
        target: statistics.median(values)
        for target, values in target_values.items()
    }

    model_choice = min(predicted, key=predicted.get)
    actual_choice = min(observed, key=observed.get)

    comparisons += 1
    correct += model_choice == actual_choice

print("Comparable fingerprints:", comparisons)
if comparisons:
    print(f"Model fastest-target agreement: {correct / comparisons:.1%}")

print("\nModel trained rows:", model.n_rows)
print("Training cutoff:", datetime.fromtimestamp(
    train_events[-1].ts, timezone.utc
).isoformat())
print("Test start:", datetime.fromtimestamp(
    test_events[0].ts, timezone.utc
).isoformat())

print("\nSaved temporary model:", model_path)
