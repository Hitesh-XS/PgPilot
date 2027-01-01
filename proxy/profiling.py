"""Opt-in, in-memory stage profiling for PgPilot.

Uses a monotonic high-resolution clock. No per-request logging or I/O.
"""
from __future__ import annotations

from collections import deque
from threading import Lock
from time import perf_counter_ns


class StageProfiler:
    """Bounded stage-duration samples with explicit overlap metadata."""

    def __init__(self, max_samples: int = 20_000) -> None:
        if max_samples < 1:
            raise ValueError("max_samples must be positive")
        self.max_samples = max_samples
        self._samples: dict[str, deque[int]] = {}
        self._metadata: dict[str, dict[str, str | None]] = {}
        self._lock = Lock()

    @staticmethod
    def start() -> int:
        return perf_counter_ns()

    def observe_ns(
        self,
        name: str,
        elapsed_ns: int,
        *,
        kind: str = "exclusive",
        parent: str | None = None,
    ) -> None:
        if elapsed_ns < 0:
            return
        with self._lock:
            samples = self._samples.get(name)
            if samples is None:
                samples = deque(maxlen=self.max_samples)
                self._samples[name] = samples
                self._metadata[name] = {"kind": kind, "parent": parent}
            samples.append(elapsed_ns)

    def observe_since(
        self,
        name: str,
        started_ns: int,
        *,
        kind: str = "exclusive",
        parent: str | None = None,
    ) -> None:
        self.observe_ns(
            name,
            perf_counter_ns() - started_ns,
            kind=kind,
            parent=parent,
        )

    def snapshot(self) -> dict:
        with self._lock:
            captured = {
                name: (list(samples), dict(self._metadata[name]))
                for name, samples in self._samples.items()
            }

        stages = {}
        for name, (samples, metadata) in captured.items():
            if not samples:
                continue
            ordered = sorted(samples)
            count = len(ordered)

            def percentile(fraction: float) -> float:
                index = max(0, min(count - 1, int((count - 1) * fraction)))
                return ordered[index] / 1_000_000

            stages[name] = {
                "count": count,
                "mean_ms": round(sum(ordered) / count / 1_000_000, 4),
                "p50_ms": round(percentile(0.50), 4),
                "p95_ms": round(percentile(0.95), 4),
                "max_ms": round(ordered[-1] / 1_000_000, 4),
                **metadata,
                "sample_limit": self.max_samples,
            }

        return {"enabled": True, "stages": stages}
