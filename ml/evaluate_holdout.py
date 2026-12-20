import json
import hashlib
from collections import defaultdict
from pathlib import Path
from statistics import median

import lightgbm as lgb
import numpy as np

DATA = Path("ml/static_high_concurrency_20261219.json")
SPLIT = 0.80

def bucket(value):
    return int(hashlib.sha1(value.encode()).hexdigest(), 16) % 1024

rows = json.loads(DATA.read_text())
split = int(len(rows) * SPLIT)
train_rows = rows[:split]
test_rows = rows[split:]

print(f"Train rows: {len(train_rows)}")
print(f"Test rows:  {len(test_rows)}")
print("Evaluation: chronological row-order proxy (timestamps unavailable)")

cols = [
    "fingerprint_bucket", "target_bucket", "hour", "inflight",
    "inflight_read", "inflight_write", "inflight_other",
    "replica_lag_ms", "is_replica",
]

def features(row):
    return [
        bucket(row["fingerprint"]),
        bucket(row["target"]),
        row["hour"],
        row["inflight"],
        row["inflight_read"],
        row["inflight_write"],
        row["inflight_other"],
        row["replica_lag_ms"],
        row["is_replica"],
    ]

X_train = np.array([features(r) for r in train_rows], dtype=float)
y_train = np.array([r["latency_us"] for r in train_rows], dtype=float)
X_test = np.array([features(r) for r in test_rows], dtype=float)

models = {}
for q in (0.5, 0.95):
    model = lgb.LGBMRegressor(
        objective="quantile",
        alpha=q,
        n_estimators=60,
        max_depth=4,
        num_leaves=15,
        min_child_samples=20,
        learning_rate=0.1,
        verbosity=-1,
    )
    model.fit(X_train, y_train)
    models[q] = model

groups = defaultdict(list)

for row, x in zip(test_rows, X_test):
    pred50 = models[0.5].predict(x.reshape(1, -1))[0]
    pred95 = models[0.95].predict(x.reshape(1, -1))[0]
    actual = row["latency_us"]

    groups[(row["target"], row["inflight"])].append(
        (pred50, pred95, actual)
    )

print(f"\n{'TARGET':10} {'LOAD':>4} {'N':>5} "
      f"{'PRED50':>9} {'ACT50':>9} {'PRED95':>9} {'ACT95':>9}")

for (target, load), values in sorted(groups.items()):
    if len(values) < 5:
        continue

    p50 = sorted(v[0] for v in values)
    p95 = sorted(v[1] for v in values)
    actual = sorted(v[2] for v in values)

    print(
        f"{target:10} {load:4} {len(values):5} "
        f"{median(p50)/1000:9.1f} {median(actual)/1000:9.1f} "
        f"{median(p95)/1000:9.1f} "
        f"{actual[int(len(actual)*0.95)]/1000:9.1f}"
    )
