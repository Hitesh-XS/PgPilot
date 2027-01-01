"""Train latency quantile models (p50, p95) from telemetry events."""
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
MIN_TRAINING_ROWS = 200
_HASH_BUCKETS = 1024

MODEL_FEATURE_COLUMNS = [
    "fingerprint_bucket",
    "target_bucket",
    "hour",
    "inflight",
    "inflight_read",
    "inflight_write",
    "inflight_other",
    "replica_lag_ms",
    "is_replica",
    "latency_estimate_us",
    "latency_age_seconds",
    "latency_estimate_known",
]


def hash_bucket(value: str) -> int:
    return int(hashlib.sha1(value.encode()).hexdigest(), 16) % _HASH_BUCKETS


def rows_to_arrays(rows: list[Row]) -> tuple[np.ndarray, np.ndarray, list[str]]:
    cols = MODEL_FEATURE_COLUMNS

    X = np.array([[
        hash_bucket(r.fingerprint),
        hash_bucket(r.target),
        r.hour,
        r.inflight,
        r.inflight_read,
        r.inflight_write,
        r.inflight_other,
        r.replica_lag_ms,
        r.is_replica,
        r.latency_estimate_us,
        r.latency_age_seconds,
        r.latency_estimate_known,
    ] for r in rows], dtype=np.float64)

    y = np.array([r.latency_us for r in rows], dtype=np.float64)
    return X, y, list(cols)


DEFAULT_MODEL_PARAMS = {
    "n_estimators": 60,
    "max_depth": 4,
    "num_leaves": 15,
    "min_child_samples": 20,
    "learning_rate": 0.1,
    "n_jobs": -1,
}


def train_models(
    rows: list[Row],
    min_rows: int = MIN_TRAINING_ROWS,
    model_params: dict | None = None,
) -> dict | None:
    if len(rows) < min_rows:
        return None

    X, y, cols = rows_to_arrays(rows)
    targets = sorted({r.target for r in rows})
    params = {**DEFAULT_MODEL_PARAMS, **(model_params or {})}

    models: dict[str, str] = {}

    for q in QUANTILES:
        booster = lgb.LGBMRegressor(
            objective="quantile",
            alpha=q,
            verbosity=-1,
            **params,
        )
        booster.fit(X, y)
        models[f"p{int(q * 100)}"] = booster.booster_.model_to_string()

    empirical = {
        target: float(np.median([
            row.latency_us for row in rows if row.target == target
        ]))
        for target in targets
    }

    return {
        "trained_at": time.time(),
        "n_rows": len(rows),
        "feature_schema_version": 2,
        "feature_columns": cols,
        "hash_buckets": _HASH_BUCKETS,
        "targets": targets,
        "models": models,
        "empirical_median_us": empirical,
        "run_ids": sorted({
            row.collection_run_id for row in rows if row.collection_run_id
        }),
        "policy_versions": sorted({
            row.policy_version for row in rows if row.policy_version
        }),
        "query_kinds": sorted({
            row.kind for row in rows if row.kind
        }),
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--redis-url", default="redis://127.0.0.1:6379/0")
    ap.add_argument("--stream", default="pgp:telemetry")
    ap.add_argument("--max-events", type=int, default=200_000)
    ap.add_argument("--out", default="model.json")
    ap.add_argument("--num-threads", type=int, default=-1)
    ap.add_argument(
        "--require-routing-snapshot",
        action="store_true",
        help="Exclude events without a valid pre-execution candidate snapshot.",
    )
    args = ap.parse_args()

    events = read_stream(args.redis_url, args.stream, args.max_events)
    rows = events_to_rows(
        events,
        require_routing_snapshot=args.require_routing_snapshot,
    )

    print(f"read {len(events)} events, {len(rows)} usable training rows")

    result = train_models(rows, model_params={"n_jobs": args.num_threads})

    if result is None:
        print(
            f"not enough data to train (need >= {MIN_TRAINING_ROWS} rows); "
            "nothing written"
        )
        return

    with open(args.out, "w", encoding="utf-8") as output:
        json.dump(result, output)

    print(f"wrote {args.out}: {result['n_rows']} rows, targets={result['targets']}")
    print(f"features: {len(result['feature_columns'])}")
    print(f"run IDs: {len(result['run_ids'])}")

    for target, median in result["empirical_median_us"].items():
        print(f"  {target}: median {median:.0f} us")


if __name__ == "__main__":
    main()
