"""TCP server: accepts clients and runs a ClientHandler for each."""
from __future__ import annotations

import asyncio
import logging

from proxy.admin import AdminServer
from proxy.classify.classifier import Classifier
from proxy.config import Settings
from proxy.control_client import ControlPlaneClient
from proxy.lag.tracker import LagTracker
from proxy.metrics import Metrics
from proxy.profiling import StageProfiler
from proxy.pool.pool import Pool
from proxy.protocol import messages as m
from proxy.protocol.codec import send
from proxy.router.canary import CanaryScorer
from proxy.router.router import Router
from proxy.router.scorers import (
    CollectionScorer, EpsilonScorer, LatencyAwareScorer, LeastInFlightScorer,
    StickyReplicaScorer,
)
from proxy.router.types import Scorer, Target
from proxy.runtime import Runtime
from proxy.session.handler import ClientHandler
from proxy.session.registry import SessionRegistry
from proxy.telemetry.sinks import RedisStreamSink
from proxy.telemetry.telemetry import Telemetry
from proxy.cache.result_cache import ResultCache
from proxy.cache.table_lsn import TableLSNMap
from cdc.consumer import LogicalConsumer
from ml.serve.model import LatencyModel
from ml.serve.reloader import ModelReloader
from ml.serve.scorer import ModelScorer

log = logging.getLogger("pgpilot.server")

PRIMARY = Target("primary", True)


class ProxyServer:
    def __init__(self, settings: Settings, scorer: Scorer | None = None):
        self.settings = settings
        profiler = StageProfiler() if settings.profiling_enabled else None
        pools = {
            PRIMARY.name: Pool(
                PRIMARY.name,
                settings.primary_host,
                settings.primary_port,
                settings.backend_user,
                settings.backend_password,
                settings.pool_max_size,
                settings.pool_acquire_timeout,
                profiler=profiler,
            )
        }

        for r in settings.replicas:
            pools[r.name] = Pool(
                r.name,
                r.host,
                r.port,
                settings.backend_user,
                settings.backend_password,
                settings.pool_max_size,
                settings.pool_acquire_timeout,
                profiler=profiler,
            )

        control_client = None
        if settings.control_plane_url:
            kw = {"poll_interval": settings.control_plane_poll_interval}
            if settings.control_plane_local_file:
                kw["local_file"] = settings.control_plane_local_file
            control_client = ControlPlaneClient(settings.control_plane_url, **kw)

        latency_model = None
        self.model_reloader: ModelReloader | None = None
        static_scorer = scorer or LeastInFlightScorer()
        sticky_static_scorer = (
            StickyReplicaScorer(
                static_scorer,
                strategy="static",
                max_inflight_delta=settings.sticky_max_inflight_delta,
                latency_tolerance_pct=settings.sticky_latency_tolerance_pct,
            )
            if settings.sticky_routing_enabled
            else static_scorer
        )
        live_scorer = sticky_static_scorer
        canary = None

        mode = settings.routing_mode
        legacy_auto_ml = mode == "auto" and bool(settings.model_path)
        if mode == "auto":
            mode = "ml" if settings.model_path else "static"

        if mode == "latency":
            latency_scorer = LatencyAwareScorer()
            if settings.sticky_routing_enabled:
                latency_scorer = StickyReplicaScorer(
                    latency_scorer,
                    strategy="latency",
                    max_inflight_delta=settings.sticky_max_inflight_delta,
                    latency_tolerance_pct=settings.sticky_latency_tolerance_pct,
                )
            live_scorer = EpsilonScorer(latency_scorer, epsilon=0.02)

        elif mode == "collect":
            live_scorer = CollectionScorer(static_scorer, epsilon=0.10)
            shadow_quantile = settings.model_shadow_quantile

        elif mode == "ml":
            latency_model = LatencyModel(profiler=profiler)
            self.model_reloader = ModelReloader(
                latency_model,
                settings.model_path,
                settings.model_reload_interval,
            )

            live_quantile = settings.model_live_quantile or settings.model_quantile
            shadow_quantile = settings.model_shadow_quantile

            model_scorer = ModelScorer(
                latency_model,
                live_quantile,
            )
            sticky_model_scorer = (
                StickyReplicaScorer(
                    model_scorer,
                    strategy="ml",
                    max_inflight_delta=settings.sticky_max_inflight_delta,
                    latency_tolerance_pct=settings.sticky_latency_tolerance_pct,
                )
                if settings.sticky_routing_enabled
                else model_scorer
            )
            if legacy_auto_ml:
                canary = CanaryScorer(
                    sticky_static_scorer,
                    sticky_model_scorer,
                    percent=100.0,
                )
                live_scorer = canary
            else:
                live_scorer = EpsilonScorer(
                    sticky_model_scorer,
                    epsilon=0.02,
                )

        else:
            shadow_quantile = settings.model_shadow_quantile

        metrics = Metrics()
        tracker = router = None

        if settings.replicas:
            tracker = LagTracker(settings, metrics=metrics)

            shadow_scorer = (
                ModelScorer(latency_model, shadow_quantile)
                if latency_model is not None and shadow_quantile
                else None
            )

            router = Router(
                PRIMARY,
                live_scorer,
                max_lag_ms=settings.max_lag_ms,
                shadow_scorer=shadow_scorer,
                profiler=profiler,
            )

        self._static_scorer = sticky_static_scorer
        self._canary = canary

        sink = (
            RedisStreamSink(
                settings.redis_url,
                settings.telemetry_stream,
                settings.telemetry_maxlen,
                profiler=profiler,
            )
            if settings.redis_url
            else None
        )

        table_lsn = result_cache = None
        self.cdc: LogicalConsumer | None = None

        if settings.redis_url and settings.cache_enabled:
            table_lsn = TableLSNMap(settings.redis_url)
            result_cache = ResultCache(
                settings.redis_url,
                table_lsn,
                settings.cache_l1_size,
                settings.cache_ttl_seconds,
            )

            pg_dsn = (
                f"host={settings.primary_host} port={settings.primary_port} "
                f"user={settings.backend_user} password={settings.backend_password} "
                f"dbname={settings.cdc_database}"
            )

            self.cdc = LogicalConsumer(
                pg_dsn,
                settings.redis_url,
                settings.cdc_slot_name,
                settings.cdc_poll_interval,
            )

        self.runtime = Runtime(
            settings=settings,
            pools=pools,
            primary=PRIMARY,
            registry=SessionRegistry(),
            classifier=Classifier(profiler=profiler),
            tracker=tracker,
            router=router,
            telemetry=Telemetry(settings, metrics, sink),
            table_lsn=table_lsn,
            result_cache=result_cache,
            latency_model=latency_model,
            control_client=control_client,
            profiler=profiler,
        )

        metrics.attach(self.runtime)

        self.admin: AdminServer | None = None
        if settings.admin_port is not None:
            self.admin = AdminServer(
                self.runtime,
                settings.admin_host,
                settings.admin_port,
            )

        self.pool = pools[PRIMARY.name]
        self.registry = self.runtime.registry
        self.active = 0
        self.port = settings.listen_port
        self._server: asyncio.Server | None = None
        self._tasks: set[asyncio.Task] = set()
        self._control_poll_task: asyncio.Task | None = None
        self._loop_monitor_task: asyncio.Task | None = None

    @property
    def stats(self):
        """Completed cycles per target, e.g. Counter({'primary': 3, 'replica1': 12})."""
        return self.runtime.served

    @property
    def admin_port(self) -> int | None:
        return self.admin.port if self.admin else None

    def _apply_control_config(self, cfg) -> None:
        """Re-point the live router at whatever the control plane's config says."""
        router = self.runtime.router
        if router is None:
            return

        try:
            router.max_lag_ms = cfg.max_lag_ms
            from proxy.router.rules import ConsistencyLevel

            router.default_level = ConsistencyLevel(cfg.default_level)
            router.level_overrides = {
                fp: ConsistencyLevel(o.level)
                for fp, o in cfg.fingerprint_overrides.items()
                if o.level
            }
        except Exception:
            log.warning(
                "ignoring malformed routing config from control plane",
                exc_info=True,
            )

        if self._canary is None:
            return

        try:
            if cfg.kill_switch or cfg.rollout_stage == "shadow":
                self._canary.set_percent(0.0)
            elif cfg.rollout_stage == "canary":
                self._canary.set_percent(cfg.canary_percent)
            elif cfg.rollout_stage == "full":
                self._canary.set_percent(100.0)

            router.scorer = self._canary
        except Exception:
            log.warning(
                "ignoring malformed rollout config from control plane",
                exc_info=True,
            )

    async def _watch_control_config(self) -> None:
        """Re-apply the control plane's config whenever its version changes."""
        seen_version = self.runtime.control_client.config.version

        while True:
            await asyncio.sleep(1.0)
            cfg = self.runtime.control_client.config

            if cfg.version != seen_version:
                seen_version = cfg.version
                self._apply_control_config(cfg)

    async def start(self) -> None:
        await self.runtime.telemetry.start()

        if self.runtime.table_lsn is not None:
            await self.runtime.table_lsn.start()
            await self.runtime.table_lsn.wait_ready()

        if self.runtime.result_cache is not None:
            await self.runtime.result_cache.start()

        if self.cdc is not None:
            await self.cdc.start()

        if self.model_reloader is not None:
            await self.model_reloader.start()

        if self.runtime.control_client is not None:
            await self.runtime.control_client.start()
            self._apply_control_config(self.runtime.control_client.config)
            self._control_poll_task = asyncio.create_task(
                self._watch_control_config()
            )

        if self.runtime.tracker is not None:
            await self.runtime.tracker.start()

        self._server = await asyncio.start_server(
            self._on_client,
            self.settings.listen_host,
            self.settings.listen_port,
        )
        self._loop_monitor_task = asyncio.create_task(
            self._monitor_event_loop()
        )

        self.port = self._server.sockets[0].getsockname()[1]

        mode = (
            f"routed across {len(self.settings.replicas)} replica(s)"
            if self.runtime.routed
            else "pass-through"
        )

        log.info(
            "PgPilot listening on %s:%s -> primary %s:%s (%s)",
            self.settings.listen_host,
            self.port,
            self.settings.primary_host,
            self.settings.primary_port,
            mode,
        )

        if self.admin is not None:
            await self.admin.start()

        if not self.settings.redis_url:
            log.info(
                "telemetry events are off "
                "(set REDIS_URL to write them to a Redis Stream)"
            )

    async def _monitor_event_loop(self, interval: float = 0.02) -> None:
        loop = asyncio.get_running_loop()
        expected = loop.time() + interval

        while True:
            await asyncio.sleep(interval)
            now = loop.time()
            lag = max(0.0, now - expected)
            self.runtime.timings.observe("event_loop_lag", lag)
            expected = now + interval

    async def serve_forever(self) -> None:
        assert self._server is not None
        await self._server.serve_forever()

    async def stop(self) -> None:
        if self._server:
            self._server.close()

        for t in list(self._tasks):
            t.cancel()

        await asyncio.gather(*self._tasks, return_exceptions=True)

        if self.admin is not None:
            await self.admin.stop()

        if self.runtime.tracker is not None:
            await self.runtime.tracker.stop()

        if self._control_poll_task is not None:
            self._control_poll_task.cancel()
            await asyncio.gather(
                self._control_poll_task,
                return_exceptions=True,
            )

        if self.runtime.control_client is not None:
            await self.runtime.control_client.stop()

        if self.cdc is not None:
            await self.cdc.stop()

        if self.model_reloader is not None:
            await self.model_reloader.stop()

        if self.runtime.result_cache is not None:
            await self.runtime.result_cache.stop()

        if self.runtime.table_lsn is not None:
            await self.runtime.table_lsn.stop()

        await self.runtime.telemetry.stop()

        for pool in self.runtime.pools.values():
            await pool.close()

        if self._server:
            await self._server.wait_closed()

        if self._loop_monitor_task is not None:
            self._loop_monitor_task.cancel()
            await asyncio.gather(
                self._loop_monitor_task,
                return_exceptions=True,
            )

    async def _on_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        task = asyncio.current_task()

        if task:
            self._tasks.add(task)

        try:
            if self.active >= self.settings.max_client_connections:
                await send(
                    writer,
                    m.error_response(
                        "too many client connections",
                        "53300",
                        "FATAL",
                    ),
                )
                writer.close()
                return

            self.active += 1
            self.runtime.telemetry.metrics.client_connected()

            try:
                await ClientHandler(reader, writer, self.runtime).run()
            finally:
                self.active -= 1
                self.runtime.telemetry.metrics.client_disconnected()

        except asyncio.CancelledError:
            writer.close()

        except Exception:
            log.exception("unexpected error in client handler")
            writer.close()

        finally:
            if task:
                self._tasks.discard(task)
