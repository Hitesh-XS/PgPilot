"""Everything the per-client handlers share, built once by ProxyServer."""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field

from proxy.cache.result_cache import ResultCache
from proxy.cache.table_lsn import TableLSNMap
from proxy.classify.classifier import Classifier
from proxy.config import Settings
from proxy.lag.tracker import LagTracker
from proxy.pool.pool import Pool
from proxy.router.router import Router
from proxy.router.types import Target
from proxy.session.registry import SessionRegistry
from proxy.telemetry.telemetry import Telemetry


@dataclass
class Runtime:
    settings: Settings
    pools: dict[str, Pool]
    primary: Target
    registry: SessionRegistry
    classifier: Classifier
    tracker: LagTracker | None = None
    router: Router | None = None
    telemetry: Telemetry | None = None            # always set by ProxyServer
    table_lsn: TableLSNMap | None = None
    result_cache: ResultCache | None = None
    latency_model: object | None = None   # ml.serve.model.LatencyModel, if Phase 7 is on
    control_client: object | None = None   # proxy.control_client.ControlPlaneClient, if configured
    inflight: dict[str, int] = field(default_factory=dict)   # running cycles per target
    inflight_by_kind: dict[str, Counter] = field(default_factory=dict)
    served: Counter = field(default_factory=Counter)         # completed cycles per target

    @property
    def routed(self) -> bool:
        return self.tracker is not None and self.router is not None

    @property
    def primary_pool(self) -> Pool:
        return self.pools[self.primary.name]