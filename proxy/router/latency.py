"""Bounded, in-memory execution-latency observations for routing."""
from __future__ import annotations

import threading
import time
from collections import OrderedDict
from dataclasses import dataclass


@dataclass(frozen=True)
class LatencyEstimate:
    latency_us: float
    age_seconds: float
    samples: int
    source: str


@dataclass
class _Sample:
    latency_us: float
    updated_at: float
    samples: int = 1


class LatencyTracker:
    """Tracks successful execution latency by target/fingerprint and target."""

    def __init__(
        self,
        alpha: float = 0.2,
        max_fingerprints: int = 20_000,
        max_age_seconds: float = 300.0,
    ) -> None:
        if not 0.0 < alpha <= 1.0:
            raise ValueError("alpha must be within (0, 1]")
        if max_fingerprints < 1:
            raise ValueError("max_fingerprints must be positive")
        if max_age_seconds <= 0:
            raise ValueError("max_age_seconds must be positive")

        self.alpha = alpha
        self.max_fingerprints = max_fingerprints
        self.max_age_seconds = max_age_seconds
        self._by_fingerprint: OrderedDict[tuple[str, str], _Sample] = OrderedDict()
        self._by_target: dict[str, _Sample] = {}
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
            self._update(self._by_target, target, latency_us, timestamp)

            sample = self._by_fingerprint.get(key)
            if sample is None or not self._fresh(sample, timestamp):
                self._by_fingerprint[key] = _Sample(latency_us, timestamp)
            else:
                sample.latency_us = self._ewma(sample.latency_us, latency_us)
                sample.updated_at = timestamp
                sample.samples += 1
                self._by_fingerprint.move_to_end(key)

            while len(self._by_fingerprint) > self.max_fingerprints:
                self._by_fingerprint.popitem(last=False)

    def get(
        self,
        target: str,
        fingerprint: str,
        now: float | None = None,
    ) -> LatencyEstimate | None:
        timestamp = time.monotonic() if now is None else now
        key = (target, fingerprint)

        with self._lock:
            sample = self._by_fingerprint.get(key)
            if self._fresh(sample, timestamp):
                self._by_fingerprint.move_to_end(key)
                return self._estimate(sample, timestamp, "fingerprint")

            sample = self._by_target.get(target)
            if self._fresh(sample, timestamp):
                return self._estimate(sample, timestamp, "target_fallback")

        return None

    def _ewma(self, previous: float, current: float) -> float:
        return self.alpha * current + (1.0 - self.alpha) * previous

    def _update(self, samples: dict, key: str, latency_us: float, now: float) -> None:
        sample = samples.get(key)
        if sample is None or not self._fresh(sample, now):
            samples[key] = _Sample(latency_us, now)
        else:
            sample.latency_us = self._ewma(sample.latency_us, latency_us)
            sample.updated_at = now
            sample.samples += 1

    def _fresh(self, sample: _Sample | None, now: float) -> bool:
        return sample is not None and 0 <= now - sample.updated_at <= self.max_age_seconds

    @staticmethod
    def _estimate(
        sample: _Sample, now: float, source: str
    ) -> LatencyEstimate:
        return LatencyEstimate(
            latency_us=sample.latency_us,
            age_seconds=max(0.0, now - sample.updated_at),
            samples=sample.samples,
            source=source,
        )
