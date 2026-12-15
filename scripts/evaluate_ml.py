
from collections import defaultdict
from dataclasses import replace
from datetime import datetime, timezone
import json
import statistics

from ml.features.source import read_stream
from ml.features.extract import event_to_row
from ml.train.train import train_models
from ml.serve.model import LatencyModel

REDIS_URL = "redis://127.0.0.1:6379/0"
STREAM = "pgp:telemetry"


def percentile(values, p):
    values = sorted(values)
    return values[min(len(values) - 1, int((len(values) - 1) * p))]


def pinball(actual, predicted, q):
    return max(q * (actual - predicted), (q - 1) * (actual - predicted))


def evaluate(name, train_events, test_events, use_lag):
    train_rows = [event_to_row(e) for e in train_events]
    test_rows = [event_to_row(e) for e in test_events]
    train_rows = [r for r in train_rows if r is not None]
    test_rows = [r for r in test_rows if r is not None]

    if not use_lag:
        train_rows = [replace(r, replica_lag_ms=0) for r in train_rows]
        test_rows = [replace(r, replica_lag_ms=0) for r in test_rows]

    result = train_models(train_rows)
    if result is None:
        raise RuntimeError("Insufficient training rows")

    path = f"ml_holdout_{name}.json"
    with open(path, "w") as f:
        json.dump(result, f)

    model = LatencyModel()
    if not model.load(path):
        raise RuntimeError("Model load failed")

    train_groups = defaultdict(list)
    for r in train_rows:
        train_groups[(r.fingerprint, r.target)].append(r.latency_us)

    groups = defaultdict(lambda: {
        "actual": [],
        "p50_errors": [],
        "baseline_errors": [],
        "p95_pinball": [],
        "p95_covered": 0,
    })

    target_metrics = defaultdict(lambda: {
        "actual": [],
        "p50_errors": [],
        "baseline_errors": [],
        "p95_pinball": [],
        "p95_covered": 0,
    })

    inflight_metrics = defaultdict(lambda: {
        "errors": [],
        "bias": [],
    })

    for r in test_rows:
        lag = r.replica_lag_ms if use_lag else 0
        p50 = model.predict_us(
            r.fingerprint, r.target, r.hour, r.inflight, lag, "p50"
        )
        p95 = model.predict_us(
            r.fingerprint, r.target, r.hour, r.inflight, lag, "p95"
        )

        key = (r.target, r.inflight)
        inflight_metrics[key]["errors"].append(abs(p50 - r.latency_us))
        inflight_metrics[key]["bias"].append(p50 - r.latency_us)

        history = train_groups.get((r.fingerprint, r.target))
        baseline = (
            statistics.median(history)
            if history else result["empirical_median_us"].get(
                r.target, model.default_latency_us
            )
        )

        for bucket in (
            groups[(r.fingerprint, r.target)],
            target_metrics[r.target],
        ):
            bucket["actual"].append(r.latency_us)
            bucket["p50_errors"].append(abs(p50 - r.latency_us))
            bucket["baseline_errors"].append(abs(baseline - r.latency_us))
            bucket["p95_pinball"].append(pinball(r.latency_us, p95, 0.95))
            bucket["p95_covered"] += r.latency_us <= p95

    print(f"\n{'=' * 75}")
    print(f"EXPERIMENT: {name} | lag: {'recorded' if use_lag else 'zero'}")
    print("TARGET SUMMARY")
    print("Target       N     p50 MAE    Baseline MAE   p95 Pinball   Coverage")

    for target, m in sorted(target_metrics.items()):
        n = len(m["actual"])
        print(
            f"{target:<12} {n:<6} "
            f"{statistics.mean(m['p50_errors']) / 1000:>8.2f}ms "
            f"{statistics.mean(m['baseline_errors']) / 1000:>11.2f}ms "
            f"{statistics.mean(m['p95_pinball']) / 1000:>10.2f}ms "
            f"{100 * m['p95_covered'] / n:>8.1f}%"
        )

    print("\nFINGERPRINT BREAKDOWN")
    print(
        "Fingerprint          Target      Train   Test   "
        "Actual p50   Actual p95   Model MAE   Base MAE"
    )

    for (fp, target), m in sorted(groups.items()):
        n = len(m["actual"])
        train_n = len(train_groups.get((fp, target), []))
        print(
            f"{fp:<20} {target:<11} {train_n:<7} {n:<6} "
            f"{percentile(m['actual'], 0.50) / 1000:>8.2f}ms "
            f"{percentile(m['actual'], 0.95) / 1000:>9.2f}ms "
            f"{statistics.mean(m['p50_errors']) / 1000:>8.2f}ms "
            f"{statistics.mean(m['baseline_errors']) / 1000:>8.2f}ms"
        )

    print("\nINFLIGHT PREDICTION DIAGNOSTICS")
    print("Target       Inflight   N      MAE       Bias")

    for (target, inflight), m in sorted(inflight_metrics.items()):
        if len(m["errors"]) < 10:
            continue

        print(
            f"{target:<12} {inflight:<9} {len(m['errors']):<6} "
            f"{statistics.mean(m['errors']) / 1000:>7.2f}ms "
            f"{statistics.mean(m['bias']) / 1000:>+8.2f}ms"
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
    and e.target in {"primary", "replica1", "replica2"}
    and e.latency_us > 0
]
eligible.sort(key=lambda e: e.ts)

split = int(len(eligible) * 0.80)
train_events = eligible[:split]
test_events = eligible[split:]

print("Total events:", len(events))
print("Eligible reads:", len(eligible))
print("Train:", len(train_events), "| Test:", len(test_events))
print(
    "Training cutoff:",
    datetime.fromtimestamp(train_events[-1].ts, timezone.utc).isoformat()
)
print(
    "Test start:",
    datetime.fromtimestamp(test_events[0].ts, timezone.utc).isoformat()
)

evaluate("production", train_events, test_events, False)
evaluate("lag_aware", train_events, test_events, True)
