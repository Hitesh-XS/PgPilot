"""Loads a trained model and predicts p50/p95 latency per target."""
from __future__ import annotations

import hashlib
import json
import logging
import os
import threading
import time

import lightgbm as lgb
import numpy as np

from proxy.profiling import StageProfiler

log = logging.getLogger("pgpilot.ml.serve")
_HASH_BUCKETS = 1024

FEATURE_ORDER = (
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
)


class LatencyModel:
    def __init__(
        self,
        default_latency_us: float = 1000.0,
        profiler: StageProfiler | None = None,
    ):
        self.default_latency_us = default_latency_us
        self.profiler = profiler
        self._lock = threading.Lock()
        self._timing_lock = threading.Lock()
        self._pipeline_count = 0
        self._pipeline_total_seconds = 0.0
        self._pipeline_max_seconds = 0.0
        self._inference_count = 0
        self._inference_total_seconds = 0.0
        self._inference_max_seconds = 0.0
        self._boosters: dict[str, lgb.Booster] = {}
        self._empirical: dict[str, float] = {}
        self._targets: set[str] = set()
        self._cols: list[str] = []
        self._feature_positions: tuple[int, ...] = ()
        self._buckets = _HASH_BUCKETS
        self.loaded_at: float | None = None
        self.source_path: str | None = None
        self.trained_at: float | None = None
        self.n_rows = 0
        self._fingerprint_buckets: dict[tuple[str, int], int] = {}
        self._target_buckets: dict[tuple[str, int], int] = {}

    @property
    def ready(self) -> bool:
        return bool(self._boosters)

    def _record_inference(self, elapsed: float) -> None:
        with self._timing_lock:
            self._inference_count += 1
            self._inference_total_seconds += elapsed
            self._inference_max_seconds = max(
                self._inference_max_seconds, elapsed
            )

    def timing_snapshot(self) -> dict:
        with self._timing_lock:
            return {
                "pipeline_count": self._pipeline_count,
                "pipeline_avg_ms": round(
                    self._pipeline_total_seconds * 1000
                    / max(self._pipeline_count, 1), 3
                ),
                "pipeline_max_ms": round(
                    self._pipeline_max_seconds * 1000, 3
                ),
                "inference_count": self._inference_count,
                "inference_avg_ms": round(
                    self._inference_total_seconds * 1000
                    / max(self._inference_count, 1), 3
                ),
                "inference_max_ms": round(
                    self._inference_max_seconds * 1000, 3
                ),
            }

    def _predict_booster(self, booster, matrix):
        if self.profiler is None:
            return booster.predict(matrix, num_threads=1)

        started = time.perf_counter()
        profile_started = self.profiler.start()
        try:
            return booster.predict(matrix, num_threads=1)
        finally:
            elapsed = time.perf_counter() - started
            self._record_inference(elapsed)
            self.profiler.observe_since(
                "model_inference", profile_started,
                kind="exclusive", parent="model_pipeline",
            )

    def load(self, path: str) -> bool:
        try:
            with open(path, encoding="utf-8") as f:
                data = json.load(f)

            boosters = {
                q: lgb.Booster(model_str=s)
                for q, s in data["models"].items()
            }

            cols = data.get("feature_columns", [])
            feature_positions = tuple(FEATURE_ORDER.index(c) for c in cols)
            buckets = data.get("hash_buckets", _HASH_BUCKETS)
            targets = set(data.get("targets", []))
            target_buckets = {
                (target, buckets): int(
                    hashlib.sha1(target.encode()).hexdigest(), 16
                ) % buckets
                for target in targets
            }

        except Exception as e:
            log.warning(
                "failed to load model from %s (%r); keeping previous model",
                path, e,
            )
            return False

        with self._lock:
            self._boosters = boosters
            self._empirical = {
                k: float(v)
                for k, v in data.get("empirical_median_us", {}).items()
            }
            self._targets = targets
            self._cols = cols
            self._feature_positions = feature_positions
            self._buckets = buckets
            self._target_buckets = target_buckets
            self.trained_at = data.get("trained_at")
            self.n_rows = data.get("n_rows", 0)
            self.loaded_at = time.time()
            self.source_path = path
            self._fingerprint_buckets.clear()

        return True

    def load_if_changed(self, path: str) -> bool:
        try:
            mtime = os.path.getmtime(path)
        except OSError:
            return False

        if (
            self.source_path == path
            and self.loaded_at is not None
            and mtime <= self.loaded_at
        ):
            return False

        return self.load(path)

    def _fingerprint_bucket(self, fingerprint: str, buckets: int) -> int:
        key = (fingerprint, buckets)
        with self._lock:
            cached = self._fingerprint_buckets.get(key)
            if cached is not None:
                return cached

        value = int(hashlib.sha1(fingerprint.encode()).hexdigest(), 16) % buckets

        with self._lock:
            if len(self._fingerprint_buckets) >= 4096:
                self._fingerprint_buckets.clear()
            self._fingerprint_buckets[key] = value

        return value

    def _feature_values(
        self,
        fingerprint: str,
        target: str,
        hour: int,
        inflight: int,
        replica_lag_ms: float,
        buckets: int,
        inflight_read: int = 0,
        inflight_write: int = 0,
        inflight_other: int = 0,
        latency_estimate_us: float = 0.0,
        latency_age_seconds: float = -1.0,
        latency_estimate_known: int = 0,
    ) -> dict[str, float]:
        fp_bucket = self._fingerprint_bucket(fingerprint, buckets)
        key = (target, buckets)

        with self._lock:
            target_bucket = self._target_buckets.get(key)

        if target_bucket is None:
            target_bucket = int(
                hashlib.sha1(target.encode()).hexdigest(), 16
            ) % buckets
            with self._lock:
                self._target_buckets[key] = target_bucket

        return {
            "fingerprint_bucket": fp_bucket,
            "target_bucket": target_bucket,
            "hour": hour,
            "inflight": inflight,
            "inflight_read": inflight_read,
            "inflight_write": inflight_write,
            "inflight_other": inflight_other,
            "replica_lag_ms": replica_lag_ms,
            "is_replica": 0 if target == "primary" else 1,
            "latency_estimate_us": latency_estimate_us,
            "latency_age_seconds": latency_age_seconds,
            "latency_estimate_known": latency_estimate_known,
        }

    def _raw_predict(
        self,
        booster,
        fingerprint: str,
        target: str,
        hour: int,
        inflight: int,
        replica_lag_ms: float,
        cols: list[str],
        buckets: int,
        inflight_read: int = 0,
        inflight_write: int = 0,
        inflight_other: int = 0,
        latency_estimate_us: float = 0.0,
        latency_age_seconds: float = -1.0,
        latency_estimate_known: int = 0,
    ) -> float:
        values = self._feature_values(
            fingerprint, target, hour, inflight, replica_lag_ms, buckets,
            inflight_read, inflight_write, inflight_other,
            latency_estimate_us, latency_age_seconds,
            latency_estimate_known,
        )
        x = np.array([[values[c] for c in cols]], dtype=np.float64)
        return max(1.0, float(self._predict_booster(booster, x)[0]))

    def predict_with_source(
        self,
        fingerprint: str,
        target: str,
        hour: int,
        inflight: int,
        replica_lag_ms: int,
        quantile: str = "p50",
        inflight_read: int = 0,
        inflight_write: int = 0,
        inflight_other: int = 0,
        latency_estimate_us: float = 0.0,
        latency_age_seconds: float = -1.0,
        latency_estimate_known: int = 0,
    ) -> tuple[float, str]:
        with self._lock:
            booster = self._boosters.get(quantile)
            p50_booster = self._boosters.get("p50")
            empirical = self._empirical.get(target)
            cols = self._cols
            buckets = self._buckets

        if booster is None:
            if empirical is not None:
                return empirical, "empirical_missing_quantile"
            return self.default_latency_us, "default_missing_quantile"

        args = (
            fingerprint, target, hour, inflight, replica_lag_ms,
            cols, buckets, inflight_read, inflight_write, inflight_other,
            latency_estimate_us, latency_age_seconds,
            latency_estimate_known,
        )

        try:
            pred = self._raw_predict(booster, *args)

            if quantile != "p50" and p50_booster is not None:
                p50 = self._raw_predict(p50_booster, *args)
                pred = max(pred, p50)

            return pred, "model"

        except Exception as e:
            log.warning(
                "prediction failed (%r); falling back to empirical median", e
            )
            if empirical is not None:
                return empirical, "empirical_prediction_error"
            return self.default_latency_us, "default_prediction_error"

    def predict_us(
        self,
        fingerprint: str,
        target: str,
        hour: int,
        inflight: int,
        replica_lag_ms: int,
        quantile: str = "p50",
        inflight_read: int = 0,
        inflight_write: int = 0,
        inflight_other: int = 0,
        latency_estimate_us: float = 0.0,
        latency_age_seconds: float = -1.0,
        latency_estimate_known: int = 0,
    ) -> float:
        prediction, _ = self.predict_with_source(
            fingerprint, target, hour, inflight, replica_lag_ms,
            quantile, inflight_read, inflight_write, inflight_other,
            latency_estimate_us, latency_age_seconds,
            latency_estimate_known,
        )
        return prediction

    @staticmethod
    def _normalize_candidate(candidate):
        if len(candidate) == 6:
            target, inflight, lag, read, write, other = candidate
            return (
                target, inflight, lag, read, write, other,
                0.0, -1.0, 0,
            )
        if len(candidate) == 9:
            return tuple(candidate)
        raise ValueError("candidate must contain 6 or 9 fields")

    def predict_many_with_source(
            self,
            fingerprint: str,
            candidates: list[tuple],
            hour: int,
            quantile: str = "p50",
    ) -> dict[str, tuple[float, str]]:
        if self.profiler is None:
            return self._predict_many_with_source_impl(
                fingerprint, candidates, hour, quantile
            )

        started = time.perf_counter()
        try:
            return self._predict_many_with_source_impl(
                fingerprint, candidates, hour, quantile
            )
        finally:
            elapsed = time.perf_counter() - started
            with self._timing_lock:
                self._pipeline_count += 1
                self._pipeline_total_seconds += elapsed
                self._pipeline_max_seconds = max(
                    self._pipeline_max_seconds, elapsed
                )

    def _predict_many_with_source_impl(
        self,
        fingerprint: str,
        candidates: list[tuple],
        hour: int,
        quantile: str = "p50",
    ) -> dict[str, tuple[float, str]]:
        """Predict candidates using legacy six-field or EWMA nine-field tuples."""
        normalized = [self._normalize_candidate(c) for c in candidates]

        with self._lock:
            booster = self._boosters.get(quantile)
            p50_booster = self._boosters.get("p50")
            empirical = dict(self._empirical)
            buckets = self._buckets

        if not normalized:
            return {}

        if booster is None:
            return {
                row[0]: (
                    empirical[row[0]], "empirical_missing_quantile"
                ) if row[0] in empirical else (
                    self.default_latency_us, "default_missing_quantile"
                )
                for row in normalized
            }

        try:
            feature_started = (
                self.profiler.start() if self.profiler is not None else None
            )
            try:
                rows = []
                cols = self._cols

                for (
                    target, inflight, lag, read, write, other,
                    latency_us, latency_age, latency_known,
                ) in normalized:
                    values = self._feature_values(
                        fingerprint, target, hour, inflight, lag, buckets,
                        read, write, other, latency_us, latency_age,
                        latency_known,
                    )
                    rows.append([values[c] for c in cols])

                matrix = np.asarray(rows, dtype=np.float64)
            finally:
                if feature_started is not None:
                    self.profiler.observe_since(
                        "feature_build", feature_started,
                        kind="exclusive", parent="model_pipeline",
                    )
            predictions = np.maximum(
                1.0, self._predict_booster(booster, matrix)
            )

            if quantile != "p50" and p50_booster is not None:
                p50_predictions = np.maximum(
                    1.0, self._predict_booster(p50_booster, matrix)
                )
                predictions = np.maximum(predictions, p50_predictions)

            return {
                row[0]: (float(pred), "model")
                for row, pred in zip(normalized, predictions)
            }

        except Exception as e:
            log.warning(
                "batch prediction failed (%r); retrying individual predictions",
                e,
            )
            return {
                target: self.predict_with_source(
                    fingerprint,
                    target,
                    hour,
                    inflight,
                    lag,
                    quantile,
                    read,
                    write,
                    other,
                    latency_us,
                    latency_age,
                    latency_known,
                )
                for (
                    target, inflight, lag, read, write, other,
                    latency_us, latency_age, latency_known,
                ) in normalized
            }