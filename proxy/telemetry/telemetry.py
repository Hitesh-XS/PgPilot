"""What the query path calls: record one finished cycle. Synchronous and non-blocking."""
from __future__ import annotations

import time

from proxy.config import Settings
from proxy.metrics import Metrics
from proxy.router.types import QueryInfo, QueryKind
from proxy.telemetry.events import TelemetryEvent
from proxy.telemetry.ring import RingBuffer
from proxy.telemetry.sinks import Sink
from proxy.telemetry.writer import TelemetryWriter

_MAX_LAG_MS = 10**9


def pin_reason(infos: list[QueryInfo]) -> str:
    """Why did a session just get pinned? (small fixed vocabulary, for a metric label)"""
    for i in infos:
        if not i.pins_session:
            continue
        if i.kind is QueryKind.SESSION:
            return "session_state"
        if i.kind is QueryKind.COPY:
            return "copy"
        if i.kind is QueryKind.DDL:
            return "temp_table"
        if i.kind is QueryKind.READ:
            return "function"
        return "other"
    return "other"


class Telemetry:
    def __init__(self, settings: Settings, metrics: Metrics, sink: Sink | None = None):
        self.metrics = metrics
        self.sink = sink
        self.ring: RingBuffer[TelemetryEvent] = RingBuffer(settings.telemetry_ring)
        self.batch_size = settings.telemetry_batch
        self.policy_version = settings.policy_version
        self.collection_run_id = settings.collection_run_id
        self.arm = "static"
        self.writer: TelemetryWriter | None = None
        if sink is not None:
            self.writer = TelemetryWriter(self.ring, sink, batch_size=settings.telemetry_batch,
                                          flush_interval=settings.telemetry_flush_interval)

    @property
    def events_enabled(self) -> bool:
        return self.writer is not None

    def record_cycle(self, info: QueryInfo, target: str, latency_s: float, overhead_s: float,
                     rows: int, nbytes: int, lag_ms: float, inflight: int, error: bool,
                     reason: str, executed: bool = True, shadow_target: str = "",
                     inflight_read: int = 0, inflight_write: int = 0,
                     shadow_predictions_us: str = "",
                     shadow_prediction_sources: str = "",
                     inflight_other: int = 0, candidate_state: str = "",
                     arm: str | None = None,
                     arm_conditional_probability: float | None = None,
                     exploration_probability: float | None = None,
                     live_predictions_us: str = "",
                     live_prediction_sources: str = "",
                     quantile_predictions_us: str = "",
                     send_us: int = 0, backend_read_us: int = 0,
                     client_drain_us: int = 0, relay_us: int = 0,
                     eligibility_state: str = "",
                     primary_lsn_fetches: int = 0,
                     replica_lsn_refreshes: int = 0,
                     telemetry_session_id: int = 0,
                     replica_refresh_targets: str = "",
                     primary_lsn_fetch_us: int = 0,
                     replica_lsn_refresh_us: int = 0,
                     pool_acquire_us: int = 0,
                     connection_switch_us: int = 0,
                     connection_switched: bool = False) -> None:
        self.metrics.observe_query(target, info.kind.value, error, latency_s, overhead_s,
                                   rows, nbytes)
        if shadow_target:
            self.metrics.shadow_prediction(shadow_target, target)

        writer = self.writer
        if writer is None:
            return

        self.ring.push(TelemetryEvent(
            ts=time.time(), fingerprint=info.fingerprint, kind=info.kind.value, target=target,
            latency_us=int(latency_s * 1e6), overhead_us=int(overhead_s * 1e6), rows=rows,
            bytes=nbytes, cache_hit=False, replica_lag_ms=int(min(lag_ms, _MAX_LAG_MS)),
            inflight=inflight, policy_version=self.policy_version, arm=arm or self.arm, error=error,
            reason=reason, executed=executed, shadow_target=shadow_target,
            arm_conditional_probability=arm_conditional_probability,
            exploration_probability=exploration_probability,
            inflight_read=inflight_read, inflight_write=inflight_write,
            shadow_predictions_us=shadow_predictions_us,
            shadow_prediction_sources=shadow_prediction_sources,
            live_predictions_us=live_predictions_us,
            live_prediction_sources=live_prediction_sources,
            quantile_predictions_us=quantile_predictions_us,
            inflight_other=inflight_other, candidate_state=candidate_state,
            send_us=send_us, backend_read_us=backend_read_us,
            client_drain_us=client_drain_us, relay_us=relay_us,
            eligibility_state=eligibility_state,
            collection_run_id=self.collection_run_id,
            primary_lsn_fetches=primary_lsn_fetches,
            replica_lsn_refreshes=replica_lsn_refreshes,
            telemetry_session_id=telemetry_session_id,
            replica_refresh_targets=replica_refresh_targets,
            primary_lsn_fetch_us=primary_lsn_fetch_us,
            replica_lsn_refresh_us=replica_lsn_refresh_us,
            pool_acquire_us=pool_acquire_us,
            connection_switch_us=connection_switch_us,
            connection_switched=connection_switched,
        ))

        if len(self.ring) >= self.batch_size:
            writer.wake()

    async def start(self) -> None:
        if self.writer is not None:
            await self.writer.start()

    async def stop(self) -> None:
        if self.writer is not None:
            await self.writer.stop()
