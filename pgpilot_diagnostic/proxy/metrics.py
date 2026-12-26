
"""Prometheus metrics. One registry per proxy (not the global one), so tests can create many.

Hot-path instruments are plain Counters/Histograms with their label children cached.
Everything that can be READ from live state (pools, replica lag, cache sizes, telemetry
counters) is exposed through a collector that runs only when Prometheus scrapes.
"""
from __future__ import annotations

import time

from prometheus_client import (
    CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Gauge, Histogram, generate_latest,
)
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily

CONTENT_TYPE = CONTENT_TYPE_LATEST

_LATENCY_BUCKETS = (
    50e-6, 100e-6, 250e-6, 500e-6, 1e-3, 2.5e-3, 5e-3, 10e-3, 25e-3,
    50e-3, 100e-3, 250e-3, 500e-3, 1.0, 2.5, 5.0, 10.0,
)


def reason_category(reason: str) -> str:
    """Collapse the router's free-text reasons into a small fixed set (bounded cardinality)."""
    if reason.startswith("session pinned"):
        return "pinned"
    if reason.startswith("in transaction"):
        return "in_txn"
    if reason.startswith("primary-only"):
        return "primary_only"
    if reason.startswith("strong"):
        return "strong"
    if reason.startswith("no usable replica"):
        return "no_replica"
    if reason.startswith("scored"):
        return "scored"
    if reason.startswith("fallback"):
        return "fallback"
    return "other"


class Metrics:
    def __init__(self, registry: CollectorRegistry | None = None):
        self.registry = registry or CollectorRegistry()
        r = self.registry

        self.queries = Counter(
            "pgpilot_queries", "Completed protocol cycles.",
            ["target", "kind", "outcome"], registry=r,
        )
        self.duration = Histogram(
            "pgpilot_query_duration_seconds",
            "Backend execution time per cycle.",
            ["target"], buckets=_LATENCY_BUCKETS, registry=r,
        )
        self.overhead = Histogram(
            "pgpilot_proxy_overhead_seconds",
            "Proxy time per cycle before execution (classify, route, lease).",
            buckets=_LATENCY_BUCKETS, registry=r,
        )

        self.backend_send = Histogram(
            "pgpilot_backend_send_seconds",
            "Time spent draining requests to the backend.",
            ["target"], buckets=_LATENCY_BUCKETS, registry=r,
        )
        self.backend_read = Histogram(
            "pgpilot_backend_read_seconds",
            "Cumulative time waiting for backend protocol messages per cycle.",
            ["target"], buckets=_LATENCY_BUCKETS, registry=r,
        )
        self.client_drain = Histogram(
            "pgpilot_client_drain_seconds",
            "Cumulative time draining client responses per cycle.",
            buckets=_LATENCY_BUCKETS, registry=r,
        )
        self.relay_duration = Histogram(
            "pgpilot_relay_seconds",
            "Total backend response relay time per cycle.",
            ["target"], buckets=_LATENCY_BUCKETS, registry=r,
        )
        self.backend_messages = Counter(
            "pgpilot_backend_messages",
            "Backend protocol messages processed per cycle.",
            ["target"], registry=r,
        )

        self.rows = Counter(
            "pgpilot_rows_returned", "DataRows relayed to clients.",
            ["target"], registry=r,
        )
        self.bytes = Counter(
            "pgpilot_bytes_returned", "Bytes relayed to clients.",
            ["target"], registry=r,
        )
        self.decisions = Counter(
            "pgpilot_routing_decisions", "Routing decisions by reason.",
            ["reason"], registry=r,
        )
        self.lsn_fetches = Counter(
            "pgpilot_lsn_fetches", "On-demand LSN fetches.",
            ["type", "outcome"], registry=r,
        )
        self.primary_lsn_lock_wait = Histogram(
            "pgpilot_primary_lsn_lock_wait_seconds",
            "Time waiting to acquire the primary LSN lock.",
            ["source"], buckets=_LATENCY_BUCKETS, registry=r,
        )
        self.primary_lsn_query = Histogram(
            "pgpilot_primary_lsn_query_seconds",
            "Time executing and parsing the primary LSN query.",
            ["source"], buckets=_LATENCY_BUCKETS, registry=r,
        )
        self.retries = Counter(
            "pgpilot_retries", "Cycles retried on another target.",
            ["target"], registry=r,
        )
        self.pins = Counter(
            "pgpilot_session_pins", "Sessions pinned to the primary.",
            ["reason"], registry=r,
        )
        self.relay_switches = Counter(
            "pgpilot_relay_mode_switches",
            "Sessions switched to message-for-message relay (Flush).",
            registry=r,
        )
        self.clients = Counter(
            "pgpilot_client_connections", "Client connections accepted.",
            registry=r,
        )
        self.clients_active = Gauge(
            "pgpilot_client_connections_active",
            "Client connections open right now.",
            registry=r,
        )
        self.auth_failures = Counter(
            "pgpilot_auth_failures", "Rejected client logins.",
            registry=r,
        )
        self.shadow = Counter(
            "pgpilot_shadow_predictions",
            "Shadow-model agreement with the scorer actually used to route (Phase 7, observes only).",
            ["agree"], registry=r,
        )

        self.active_clients = 0
        self._qc: dict[tuple, tuple] = {}
        self._tc: dict[str, tuple] = {}
        self._stage_metrics: dict[str, tuple] = {}

    # -------------------------------------------------------------- hot path
    def observe_query(
        self, target: str, kind: str, error: bool, latency_s: float,
        overhead_s: float, rows: int, nbytes: int,
    ) -> None:
        key = (target, kind, error)
        c = self._qc.get(key)
        if c is None:
            c = self._qc[key] = (
                self.queries.labels(target, kind, "error" if error else "ok"),
            )
        c[0].inc()

        t = self._tc.get(target)
        if t is None:
            t = self._tc[target] = (
                self.duration.labels(target),
                self.rows.labels(target),
                self.bytes.labels(target),
            )

        t[0].observe(latency_s)
        self.overhead.observe(overhead_s)

        if rows:
            t[1].inc(rows)
        t[2].inc(nbytes)

    def observe_stages(
        self, target: str, send_s: float, read_s: float,
        client_drain_s: float, relay_s: float, messages: int,
    ) -> None:
        instruments = self._stage_metrics.get(target)
        if instruments is None:
            instruments = self._stage_metrics[target] = (
                self.backend_send.labels(target),
                self.backend_read.labels(target),
                self.client_drain,
                self.relay_duration.labels(target),
                self.backend_messages.labels(target),
            )

        instruments[0].observe(send_s)
        instruments[1].observe(read_s)
        instruments[2].observe(client_drain_s)
        instruments[3].observe(relay_s)
        instruments[4].inc(messages)

    def routing_decision(self, category: str) -> None:
        self.decisions.labels(category).inc()

    def lsn_fetch(self, which: str, ok: bool) -> None:
        self.lsn_fetches.labels(which, "ok" if ok else "error").inc()

    def retry(self, target: str) -> None:
        self.retries.labels(target).inc()

    def session_pin(self, reason: str) -> None:
        self.pins.labels(reason).inc()

    def relay_switch(self) -> None:
        self.relay_switches.inc()

    def client_connected(self) -> None:
        self.clients.inc()
        self.clients_active.inc()
        self.active_clients += 1

    def client_disconnected(self) -> None:
        self.clients_active.dec()
        self.active_clients -= 1

    def auth_failure(self) -> None:
        self.auth_failures.inc()

    def shadow_prediction(self, shadow_target: str, actual_target: str) -> None:
        self.shadow.labels("yes" if shadow_target == actual_target else "no").inc()

    # ---------------------------------------------------------------- export
    def attach(self, runtime) -> None:
        """Register the scrape-time collector that reads live state from runtime."""
        self.registry.register(_RuntimeCollector(runtime))

    def render(self) -> bytes:
        return generate_latest(self.registry)


class _RuntimeCollector:
    def __init__(self, runtime):
        self.rt = runtime
        self.started = time.time()

    def describe(self):
        return []

    def collect(self):
        rt = self.rt

        info = GaugeMetricFamily(
            "pgpilot_info", "Build and mode information.",
            labels=["mode", "policy_version"],
        )
        info.add_metric(
            ["routed" if rt.routed else "pass-through", rt.settings.policy_version], 1,
        )
        yield info

        yield GaugeMetricFamily(
            "pgpilot_uptime_seconds", "Seconds since start.",
            value=time.time() - self.started,
        )

        pools = GaugeMetricFamily(
            "pgpilot_pool_connections", "Backend connections per pool.",
            labels=["target", "state"],
        )
        wait_events = CounterMetricFamily(
            "pgpilot_pool_wait_events", "Number of pool acquisition wait events.",
            labels=["target"],
        )
        wait_seconds = CounterMetricFamily(
            "pgpilot_pool_wait_seconds", "Cumulative time spent waiting for pool connections.",
            labels=["target"],
        )
        waiting_peak = GaugeMetricFamily(
            "pgpilot_pool_waiting_peak", "Maximum simultaneous pool acquisition waiters.",
            labels=["target"],
        )
        for name, pool in rt.pools.items():
            stats = pool.stats()
            for state in ("total", "idle", "leased", "waiting"):
                pools.add_metric([name, state], stats.get(state, 0))
            wait_events.add_metric([name], stats.get("wait_events", 0))
            wait_seconds.add_metric([name], stats.get("wait_seconds", 0.0))
            waiting_peak.add_metric([name], stats.get("peak_waiting", 0))

        yield pools
        yield wait_events
        yield wait_seconds
        yield waiting_peak

        if rt.tracker is not None:
            lag = GaugeMetricFamily(
                "pgpilot_replica_lag_seconds",
                "Estimated replay lag per replica.",
                labels=["replica"],
            )
            healthy = GaugeMetricFamily(
                "pgpilot_replica_healthy",
                "1 if the replica currently receives traffic.",
                labels=["replica"],
            )
            lsn = GaugeMetricFamily(
                "pgpilot_replica_replay_lsn_bytes",
                "Last polled WAL replay position.",
                labels=["replica"],
            )

            for s in rt.tracker.replica_states():
                if s.lag_ms != float("inf"):
                    lag.add_metric([s.name], s.lag_ms / 1000.0)
                healthy.add_metric([s.name], 1 if s.healthy else 0)
                lsn.add_metric([s.name], float(s.replay_lsn))

            yield lag
            yield healthy
            yield lsn

        cache = rt.classifier.cache
        yield GaugeMetricFamily(
            "pgpilot_classifier_cache_entries",
            "Parsed queries held in the LRU.",
            value=len(cache),
        )

        hits = CounterMetricFamily(
            "pgpilot_classifier_cache_hits", "Parse cache hits.",
        )
        hits.add_metric([], cache.hits)
        yield hits

        misses = CounterMetricFamily(
            "pgpilot_classifier_cache_misses", "Parse cache misses.",
        )
        misses.add_metric([], cache.misses)
        yield misses

        tel = rt.telemetry
        yield GaugeMetricFamily(
            "pgpilot_telemetry_ring_size",
            "Events waiting to be written.",
            value=len(tel.ring),
        )

        events = CounterMetricFamily(
            "pgpilot_telemetry_events",
            "Telemetry events by fate.",
            labels=["result"],
        )
        events.add_metric(["dropped_overflow"], tel.ring.dropped)

        if tel.writer is not None:
            events.add_metric(["written"], tel.writer.written)
            events.add_metric(["dropped_error"], tel.writer.dropped_on_error)

            errs = CounterMetricFamily(
                "pgpilot_telemetry_write_errors",
                "Failed sink writes.",
            )
            errs.add_metric([], tel.writer.write_errors)
            yield errs

            yield GaugeMetricFamily(
                "pgpilot_telemetry_sink_healthy",
                "1 if the last sink write succeeded.",
                value=1 if tel.writer.healthy else 0,
            )

        yield events
