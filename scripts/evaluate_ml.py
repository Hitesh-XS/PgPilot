
from collections import defaultdict
from dataclasses import replace
from datetime import datetime, timezone
import json
import statistics
import time

import lightgbm as lgb
import numpy as np
import redis

from proxy.telemetry.events import TelemetryEvent
from ml.features.extract import event_to_row
from ml.train.train import (
    DEFAULT_MODEL_PARAMS,
    QUANTILES,
    hash_bucket,
    train_models,
)
from ml.serve.model import LatencyModel

REDIS_URL = "redis://127.0.0.1:6379/0"
STREAM = "pgp:telemetry"
MAX_EVENTS = 200_000

BASELINE_COLUMNS = [
    "fingerprint_bucket",
    "target_bucket",
    "hour",
    "inflight",
    "replica_lag_ms",
    "is_replica",
]


def train_baseline(rows):
    X = np.array([[
        hash_bucket(r.fingerprint),
        hash_bucket(r.target),
        r.hour,
        r.inflight,
        r.replica_lag_ms,
        r.is_replica,
    ] for r in rows], dtype=np.float64)

    y = np.array([r.latency_us for r in rows], dtype=np.float64)

    models = {}

    for q in QUANTILES:
        model = lgb.LGBMRegressor(
            objective="quantile",
            alpha=q,
            verbosity=-1,
            **DEFAULT_MODEL_PARAMS,
        )
        model.fit(X, y)
        models[f"p{int(q * 100)}"] = model.booster_.model_to_string()

    targets = sorted({r.target for r in rows})

    return {
        "trained_at": time.time(),
        "n_rows": len(rows),
        "feature_columns": BASELINE_COLUMNS,
        "hash_buckets": 1024,
        "targets": targets,
        "models": models,
        "empirical_median_us": {
            t: float(statistics.median(
                r.latency_us for r in rows if r.target == t
            ))
            for t in targets
        },
    }



def print_feature_importance(name, result):
    print(f"\\n{name} FEATURE IMPORTANCE")
    for model_name, model_text in result["models"].items():
        booster = lgb.Booster(model_str=model_text)
        gains = booster.feature_importance(importance_type="gain")
        columns = result["feature_columns"]

        print(f"\\n{model_name}")
        ranked = sorted(
            zip(columns, gains),
            key=lambda item: item[1],
            reverse=True,
        )

        for feature, gain in ranked:
            print(f"  {feature:<22} {gain:>12.2f}")

def load_fresh_events():
    client = redis.Redis.from_url(REDIS_URL)
    raw = client.xrevrange(STREAM, count=MAX_EVENTS)

    required = {
        b"inflight_read",
        b"inflight_write",
        b"inflight_other",
    }

    events = []
    skipped = 0

    for _, fields in raw:
        if not required.issubset(fields):
            skipped += 1
            continue

        events.append(TelemetryEvent.from_fields(fields))

    events.sort(key=lambda e: e.ts)

    print("Redis events scanned:", len(raw))
    print("Fresh-schema events:", len(events))
    print("Old-schema events skipped:", skipped)

    return events


def pinball(actual, predicted, q):
    error = actual - predicted
    return max(q * error, (q - 1) * error)


def evaluate(name, model, test_rows, train_rows):
    history = defaultdict(list)

    for r in train_rows:
        history[(r.fingerprint, r.target)].append(r.latency_us)

    metrics = defaultdict(lambda: {
        "n": 0,
        "p50_errors": [],
        "p95_pinball": [],
        "covered": 0,
    })

    for r in test_rows:
        key = (r.fingerprint, r.target)

        p50 = model.predict_us(
            r.fingerprint,
            r.target,
            r.hour,
            r.inflight,
            r.replica_lag_ms,
            "p50",
            r.inflight_read,
            r.inflight_write,
            r.inflight_other,
        )

        p95 = model.predict_us(
            r.fingerprint,
            r.target,
            r.hour,
            r.inflight,
            r.replica_lag_ms,
            "p95",
            r.inflight_read,
            r.inflight_write,
            r.inflight_other,
        )

        m = metrics[r.target]
        m["n"] += 1
        m["p50_errors"].append(abs(p50 - r.latency_us))
        m["p95_pinball"].append(pinball(r.latency_us, p95, 0.95))
        m["covered"] += r.latency_us <= p95

    print(f"\n{name}")
    print(
        f"{'Target':<12} {'N':>6} {'p50 MAE':>12} "
        f"{'p95 Pinball':>14} {'Coverage':>11}"
    )

    total_errors = []
    total_pinball = []
    total_covered = 0
    total_n = 0

    for target, m in sorted(metrics.items()):
        n = m["n"]
        mae = statistics.mean(m["p50_errors"])
        pb = statistics.mean(m["p95_pinball"])
        coverage = 100 * m["covered"] / n

        print(
            f"{target:<12} {n:>6} "
            f"{mae / 1000:>10.2f}ms "
            f"{pb / 1000:>12.2f}ms "
            f"{coverage:>9.1f}%"
        )

        total_errors.extend(m["p50_errors"])
        total_pinball.extend(m["p95_pinball"])
        total_covered += m["covered"]
        total_n += n

    if total_n:
        print(
            f"{'OVERALL':<12} {total_n:>6} "
            f"{statistics.mean(total_errors) / 1000:>10.2f}ms "
            f"{statistics.mean(total_pinball) / 1000:>12.2f}ms "
            f"{100 * total_covered / total_n:>9.1f}%"
        )


events = load_fresh_events()

cutoff_ts = max((e.ts for e in events if e.arm == 'static' and e.kind == 'read' and e.executed and not e.error and not e.cache_hit and e.policy_version == 'static-1' and e.target in {'primary', 'replica1'} and e.latency_us > 0), default=0) - 30 * 60

eligible = [
    e for e in events
    if e.ts >= cutoff_ts
    if e.kind == "read"
    and e.executed
    and not e.error
    and not e.cache_hit
    and e.arm == "static"
    and e.policy_version == "static-1"
    and e.target in {"primary", "replica1"}
    and e.latency_us > 0
]

eligible.sort(key=lambda e: e.ts)

rows = [event_to_row(e) for e in eligible]
rows = [r for r in rows if r is not None]

split = int(len(rows) * 0.80)
train_rows = rows[:split]
test_rows = rows[split:]

print("\nEligible fresh reads:", len(rows))
print("Train:", len(train_rows), "| Test:", len(test_rows))

if len(train_rows) < 200 or not test_rows:
    raise RuntimeError("Not enough fresh telemetry for a reliable comparison")

print(
    "Training cutoff:",
    datetime.fromtimestamp(
        eligible[split - 1].ts, timezone.utc
    ).isoformat(),
)
print(
    "Test start:",
    datetime.fromtimestamp(
        eligible[split].ts, timezone.utc
    ).isoformat(),
)

baseline_result = train_baseline(train_rows)
workload_result = train_models(train_rows)

print_feature_importance("BASELINE SIX-FEATURE", baseline_result)
print_feature_importance("WORKLOAD NINE-FEATURE", workload_result)


if workload_result is None:
    raise RuntimeError("Workload model training failed")

for name, result in (
    ("baseline", baseline_result),
    ("workload", workload_result),
):
    path = f"ml_holdout_{name}.json"
    with open(path, "w") as f:
        json.dump(result, f)

    print(f"Saved {path}")

baseline = LatencyModel()
workload = LatencyModel()

if not baseline.load("ml_holdout_baseline.json"):
    raise RuntimeError("Baseline model load failed")

if not workload.load("ml_holdout_workload.json"):
    raise RuntimeError("Workload model load failed")

print("\n" + "=" * 75)
print("SAME-DATASET COMPARISON")
print("=" * 75)

evaluate("BASELINE: SIX FEATURES", baseline, test_rows, train_rows)
evaluate("WORKLOAD: NINE FEATURES", workload, test_rows, train_rows)



