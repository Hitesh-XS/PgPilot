"""Everything the per-client handlers share, built once by ProxyServer."""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field

from proxy.cache.result_cache import ResultCache
from proxy.cache.table_lsn import TableLSNMap
from proxy.classify.classifier import Classifier
from proxy.config import Settings
from proxy.lag.tracker import LagTracker
from proxy.router.latency import LatencyTracker
from proxy.router.quantile_latency import QuantileLatencyTracker
from proxy.pool.pool import Pool
from proxy.router.router import Router
from proxy.router.types import Target
from proxy.session.registry import SessionRegistry
from proxy.telemetry.telemetry import Telemetry
from proxy.profiling import StageProfiler
import time
from itertools import count

class TimingStats:
    def __init__(self):
        self._values = {}

    def observe(self, name: str, elapsed: float) -> None:
        count, total, maximum = self._values.get(name, (0, 0.0, 0.0))
        self._values[name] = (
            count + 1,
            total + elapsed,
            max(maximum, elapsed),
        )

    def snapshot(self) -> dict:
        return {
            name: {
                "count": count,
                "total_ms": round(total * 1000, 2),
                "avg_ms": round(total * 1000 / count, 3),
                "max_ms": round(maximum * 1000, 2),
            }
            for name, (count, total, maximum) in self._values.items()
        }


@dataclass
class Runtime:
    settings: Settings
    pools: dict[str, Pool]
    primary: Target
    registry: SessionRegistry
    classifier: Classifier
    tracker: LagTracker | None = None
    latency: LatencyTracker = field(default_factory=LatencyTracker)
    shadow_latency: QuantileLatencyTracker = field(default_factory=QuantileLatencyTracker)
    shadow_latency: QuantileLatencyTracker = field(default_factory=QuantileLatencyTracker)
    router: Router | None = None
    telemetry: Telemetry | None = None            # always set by ProxyServer
    table_lsn: TableLSNMap | None = None
    result_cache: ResultCache | None = None
    latency_model: object | None = None   # ml.serve.model.LatencyModel, if Phase 7 is on
    control_client: object | None = None   # proxy.control_client.ControlPlaneClient, if configured
    inflight: dict[str, int] = field(default_factory=dict)   # running cycles per target
    inflight_by_kind: dict[str, Counter] = field(default_factory=dict)
    served: Counter = field(default_factory=Counter)         # completed cycles per target
    timings: TimingStats = field(default_factory=TimingStats)
    profiler: StageProfiler | None = None
    telemetry_session_ids: object = field(default_factory=lambda: count(1))

    @property
    def routed(self) -> bool:
        return self.tracker is not None and self.router is not None

    @property
    def primary_pool(self) -> Pool:
        return self.pools[self.primary.name]
