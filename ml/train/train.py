"""Train per-target latency quantile models (p50, p95) from telemetry events.

One LightGBM quantile regressor per (quantile, target) pair, trained on a handful of cheap,
always-available features. fingerprint and target are hashed (not one-hot) so the feature
space never grows as new query shapes appear.

    python -m ml.train.train --redis-url redis://127.0.0.1:6379/0 --stream pgp:telemetry --out model.json
"""
from __future__ import annotations

import argparse
import hashlib
import json
import time

import lightgbm as lgb
import numpy as np

from ml.features.extract import Row, events_to_rows
from ml.features.source import read_stream

QUANTILES = (0.5, 0.95)
MIN_TRAINING_ROWS = 200     # below this, a model is too unreliable to trust over the fallback
_HASH_BUCKETS = 1024        # keeps the feature space fixed size regardless of how many distinct
                            # fingerprints/targets exist


def hash_bucket(value: str) -> int:
    return int(hashlib.sha1(value.encode()).hexdigest(), 16) % _HASH_BUCKETS


def rows_to_arrays(rows: list[Row]) -> tuple[np.ndarray, np.ndarray, list[str]]:
    cols = ["fingerprint_bucket", "target_bucket", "hour", "inflight", "replica_lag_ms", "is_replica"]
    X = np.array([[
        hash_bucket(r.fingerprint), hash_bucket(r.target), r.hour, r.inflight,
        r.replica_lag_ms, r.is_replica,
    ] for r in rows], dtype=np.float64)
    y = np.array([r.latency_us for r in rows], dtype=np.float64)
    return X, y, cols


def train_models(rows: list[Row], min_rows: int = MIN_TRAINING_ROWS) -> dict | None:
    """Returns a JSON-serializable dict of trained boosters, or None if there isn't enough data."""
    if len(rows) < min_rows:
        return None
    X, y, cols = rows_to_arrays(rows)
    targets = sorted({r.target for r in rows})

    models: dict[str, str] = {}
    for q in QUANTILES:
        params = dict(objective="quantile", alpha=q, n_estimators=60, max_depth=4,
                      num_leaves=15, min_child_samples=20, learning_rate=0.1, verbosity=-1)
        booster = lgb.LGBMRegressor(**params)
        booster.fit(X, y)
        models[f"p{int(q * 100)}"] = booster.booster_.model_to_string()

    # Also record each target's plain empirical median latency, as a dead-simple sanity
    # check and a zero-dependency fallback if LightGBM itself is ever unavailable at serve time.
    empirical = {t: float(np.median([r.latency_us for r in rows if r.target == t])) for t in targets}

    return {
        "trained_at": time.time(),
        "n_rows": len(rows),
        "feature_columns": cols,
        "hash_buckets": _HASH_BUCKETS,
        "targets": targets,
        "models": models,
        "empirical_median_us": empirical,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--redis-url", default="redis://127.0.0.1:6379/0")
    ap.add_argument("--stream", default="pgp:telemetry")
    ap.add_argument("--max-events", type=int, default=200_000)
    ap.add_argument("--out", default="model.json")
    args = ap.parse_args()

    events = read_stream(args.redis_url, args.stream, args.max_events)
    rows = events_to_rows(events)
    print(f"read {len(events)} events, {len(rows)} usable training rows")
    result = train_models(rows)
    if result is None:
        print(f"not enough data to train (need >= {MIN_TRAINING_ROWS} rows); nothing written")
        return
    with open(args.out, "w") as f:
        json.dump(result, f)
    print(f"wrote {args.out}: {result['n_rows']} rows, targets={result['targets']}")
    for t, v in result["empirical_median_us"].items():
        print(f"  {t}: median {v:.0f} us")


if __name__ == "__main__":
    main()