"""Bounded rolling quantile latency estimator for shadow evaluation."""
from __future__ import annotations

import threading
import time
from collections import OrderedDict, deque
from dataclasses import dataclass

from proxy.router.latency import LatencyEstimate


@dataclass
class _Window:
    values: deque
    updated_at: float


class QuantileLatencyTracker:
    """Tracks rolling per-target/fingerprint latency quantiles."""

    def __init__(
        self,
        quantile: float = 0.90,
        window_size: int = 64,
        max_fingerprints: int = 20_000,
        max_age_seconds: float = 300.0,
        min_samples: int = 8,
    ) -> None:
        if not 0.0 < quantile < 1.0:
            raise ValueError("quantile must be within (0, 1)")
        if window_size < 1 or min_samples < 1:
            raise ValueError("window_size and min_samples must be positive")
        if max_fingerprints < 1 or max_age_seconds <= 0:
            raise ValueError("invalid tracker limits")

        self.quantile = quantile
        self.window_size = window_size
        self.max_fingerprints = max_fingerprints
        self.max_age_seconds = max_age_seconds
        self.min_samples = min_samples
        self._samples: OrderedDict[tuple[str, str], _Window] = OrderedDict()
        self._lock = threading.Lock()

    def observe(
        self,
        target: str,
        fingerprint: str,
        latency_us: float,
        now: float | None = None,
    ) -> None:
        if not target or not fingerprint or latency_us <= 0:
            return

        timestamp = time.monotonic() if now is None else now
        key = (target, fingerprint)

        with self._lock:
            sample = self._samples.get(key)

            if (
                sample is None
                or not 0 <= timestamp - sample.updated_at <= self.max_age_seconds
            ):
                sample = _Window(deque(maxlen=self.window_size), timestamp)
                self._samples[key] = sample

            sample.values.append(float(latency_us))
            sample.updated_at = timestamp
            self._samples.move_to_end(key)

            while len(self._samples) > self.max_fingerprints:
                self._samples.popitem(last=False)

    def get(
        self,
        target: str,
        fingerprint: str,
        now: float | None = None,
    ) -> LatencyEstimate | None:
        timestamp = time.monotonic() if now is None else now
        key = (target, fingerprint)

        with self._lock:
            sample = self._samples.get(key)

            if sample is None:
                return None

            age = timestamp - sample.updated_at
            if age < 0 or age > self.max_age_seconds:
                return None

            if len(sample.values) < self.min_samples:
                return None

            ordered = sorted(sample.values)
            index = min(
                len(ordered) - 1,
                max(0, int(self.quantile * len(ordered) + 0.999999) - 1),
            )

            self._samples.move_to_end(key)

            return LatencyEstimate(
                latency_us=ordered[index],
                age_seconds=age,
                samples=len(ordered),
                source="fingerprint_quantile",
            )
