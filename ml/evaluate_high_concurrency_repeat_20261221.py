from collections import defaultdict
from statistics import median

import lightgbm as lgb
import numpy as np
import redis

from ml.features.extract import events_to_rows
from ml.features.source import read_stream
from proxy.telemetry.events import TelemetryEvent
from ml.train.train import rows_to_arrays, DEFAULT_MODEL_PARAMS

REDIS = "redis://127.0.0.1:6379/0"
TRAIN_STREAM = "pgp:telemetry:collection_20261221"
HIGH_STREAM = "pgp:telemetry:high_concurrency_20261221"
BOUNDARY = "1797836980200-1"

r = redis.Redis.from_url(REDIS, decode_responses=True)

original_events = read_stream(REDIS, TRAIN_STREAM, 200_000)

first_run_entries = r.xrange(
    HIGH_STREAM, min="-", max=BOUNDARY, count=200_000
)
repeat_entries = r.xrange(
    HIGH_STREAM, min=f"({BOUNDARY}", max="+", count=200_000
)

first_run_events = [
    TelemetryEvent.from_fields(fields)
    for _, fields in first_run_entries
]
repeat_events = [
    TelemetryEvent.from_fields(fields)
    for _, fields in repeat_entries
]

train_rows = (
    events_to_rows(original_events)
    + events_to_rows(first_run_events)
)
test_rows = events_to_rows(repeat_events)

train_fingerprints = {row.fingerprint for row in train_rows}
test_rows = [
    row for row in test_rows
    if row.fingerprint in train_fingerprints
]

X_train, y_train, cols = rows_to_arrays(train_rows)
X_test, y_test, _ = rows_to_arrays(test_rows)

models = {}
for q in (0.5, 0.95):
    model = lgb.LGBMRegressor(
        objective="quantile",
        alpha=q,
        verbosity=-1,
        **DEFAULT_MODEL_PARAMS,
    )
    model.fit(X_train, y_train)
    models[q] = model

pred50 = models[0.5].predict(X_test)
pred95 = models[0.95].predict(X_test)

error = pred50 - y_test
absolute_error = np.abs(error)
residual95 = y_test - pred95
pinball95 = np.maximum(0.95 * residual95, -0.05 * residual95)
coverage95 = np.mean(y_test <= pred95)

print("ORIGINAL TRAIN EVENTS:", len(original_events))
print("FIRST HIGH-CONCURRENCY EVENTS:", len(first_run_events))
print("REPEAT HOLDOUT EVENTS:", len(repeat_events))
print("TRAIN ROWS:", len(train_rows))
print("TEST ROWS:", len(test_rows))
print("FEATURES:", cols)

print("\nINDEPENDENT REPEAT HOLDOUT")
print(f"P50 MAE: {np.mean(absolute_error) / 1000:.2f} ms")
print(f"P50 median absolute error: {median(absolute_error) / 1000:.2f} ms")
print(f"P50 bias: {np.mean(error) / 1000:.2f} ms")
print(f"P95 pinball loss: {np.mean(pinball95) / 1000:.2f} ms")
print(f"P95 coverage: {coverage95:.4f}")

groups = defaultdict(list)
for row, p50, p95 in zip(test_rows, pred50, pred95):
    groups[(row.fingerprint, row.target)].append(
        (p50, p95, row.latency_us)
    )

print("\nBY FINGERPRINT AND TARGET")
print(f"{'FINGERPRINT':18} {'TARGET':10} {'N':>6} {'P50 MAE':>10} {'P50 BIAS':>10} {'P95 COV':>9}")

for (fingerprint, target), values in sorted(groups.items()):
    actual = np.array([v[2] for v in values], dtype=float)
    p50 = np.array([v[0] for v in values], dtype=float)
    p95 = np.array([v[1] for v in values], dtype=float)
    print(
        f"{fingerprint:18} {target:10} {len(values):6d} "
        f"{np.mean(np.abs(p50 - actual))/1000:10.2f} "
        f"{np.mean(p50 - actual)/1000:10.2f} "
        f"{np.mean(actual <= p95):9.4f}"
    )
