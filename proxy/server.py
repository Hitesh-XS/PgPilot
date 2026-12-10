"""TCP server: accepts clients and runs a ClientHandler for each."""
from __future__ import annotations

import asyncio
import logging

from proxy.admin import AdminServer
from proxy.classify.classifier import Classifier
from proxy.config import Settings
from proxy.lag.tracker import LagTracker
from proxy.metrics import Metrics
from proxy.pool.pool import Pool
from proxy.protocol import messages as m
from proxy.protocol.codec import send
from proxy.router.router import Router
from proxy.router.scorers import LeastInFlightScorer
from proxy.router.types import Scorer, Target
from proxy.runtime import Runtime
from proxy.session.handler import ClientHandler
from proxy.session.registry import SessionRegistry
from proxy.telemetry.sinks import RedisStreamSink
from proxy.cache.result_cache import ResultCache
from proxy.cache.table_lsn import TableLSNMap
from cdc.consumer import LogicalConsumer
from ml.serve.model import LatencyModel
from ml.serve.reloader import ModelReloader
from ml.serve.scorer import ModelScorer
from proxy.telemetry.telemetry import Telemetry

log = logging.getLogger("pgpilot.server")

PRIMARY = Target("primary", True)


class ProxyServer:
    def __init__(self, settings: Settings, scorer: Scorer | None = None):
        self.settings = settings
        pools = {
            PRIMARY.name: Pool(PRIMARY.name, settings.primary_host, settings.primary_port,
                               settings.backend_user, settings.backend_password,
                               settings.pool_max_size, settings.pool_acquire_timeout)
        }
        for r in settings.replicas:
            pools[r.name] = Pool(r.name, r.host, r.port, settings.backend_user,
                                 settings.backend_password, settings.pool_max_size,
                                 settings.pool_acquire_timeout)
        latency_model = None
        self.model_reloader: ModelReloader | None = None
        shadow_scorer = None
        if settings.model_path:
            latency_model = LatencyModel()
            self.model_reloader = ModelReloader(latency_model, settings.model_path,
                                                settings.model_reload_interval)
            shadow_scorer = ModelScorer(latency_model, settings.model_quantile)

        tracker = router = None
        if settings.replicas:
            tracker = LagTracker(settings)
            router = Router(PRIMARY, scorer or LeastInFlightScorer(),
                            max_lag_ms=settings.max_lag_ms, shadow_scorer=shadow_scorer)
        if settings.replicas:
            tracker = LagTracker(settings)
            router = Router(PRIMARY, scorer or LeastInFlightScorer(),
                            max_lag_ms=settings.max_lag_ms)
        metrics = Metrics()
        sink = (RedisStreamSink(settings.redis_url, settings.telemetry_stream,
                                settings.telemetry_maxlen) if settings.redis_url else None)

        table_lsn = result_cache = None
        self.cdc: LogicalConsumer | None = None
        if settings.redis_url and settings.cache_enabled:
            table_lsn = TableLSNMap(settings.redis_url)
            result_cache = ResultCache(settings.redis_url, table_lsn, settings.cache_l1_size,
                                       settings.cache_ttl_seconds)
            pg_dsn = (f"host={settings.primary_host} port={settings.primary_port} "
                     f"user={settings.backend_user} password={settings.backend_password} "
                     f"dbname={settings.cdc_database}")
            self.cdc = LogicalConsumer(pg_dsn, settings.redis_url, settings.cdc_slot_name,
                                       settings.cdc_poll_interval)

        self.runtime = Runtime(settings=settings, pools=pools, primary=PRIMARY,
                               registry=SessionRegistry(), classifier=Classifier(),
                               latency_model=latency_model,
                               tracker=tracker, router=router,
                               telemetry=Telemetry(settings, metrics, sink),
                               table_lsn=table_lsn, result_cache=result_cache)
        metrics.attach(self.runtime)
        self.admin: AdminServer | None = None
        if settings.admin_port is not None:
            self.admin = AdminServer(self.runtime, settings.admin_host, settings.admin_port)
        self.pool = pools[PRIMARY.name]       # kept for callers that only care about the primary
        self.registry = self.runtime.registry
        self.active = 0
        self.port = settings.listen_port
        self._server: asyncio.Server | None = None
        self._tasks: set[asyncio.Task] = set()

    @property
    def stats(self):
        """Completed cycles per target, e.g. Counter({'primary': 3, 'replica1': 12})."""
        return self.runtime.served

    @property
    def admin_port(self) -> int | None:
        return self.admin.port if self.admin else None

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
        if self.runtime.tracker is not None:
            await self.runtime.tracker.start()
        self._server = await asyncio.start_server(
            self._on_client, self.settings.listen_host, self.settings.listen_port)
        self.port = self._server.sockets[0].getsockname()[1]
        mode = (f"routed across {len(self.settings.replicas)} replica(s)"
                if self.runtime.routed else "pass-through")
        log.info("PgPilot listening on %s:%s -> primary %s:%s (%s)",
                 self.settings.listen_host, self.port,
                 self.settings.primary_host, self.settings.primary_port, mode)
        if self.admin is not None:
            await self.admin.start()
        if not self.settings.redis_url:
            log.info("telemetry events are off (set REDIS_URL to write them to a Redis Stream)")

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
        if self.model_reloader is not None:
            await self.model_reloader.stop()
        if self.runtime.tracker is not None:
            await self.runtime.tracker.stop()
        await self.runtime.telemetry.stop()
        for pool in self.runtime.pools.values():
            await pool.close()
        if self._server:
            await self._server.wait_closed()

    async def _on_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        if task:
            self._tasks.add(task)
        try:
            if self.active >= self.settings.max_client_connections:
                await send(writer, m.error_response("too many client connections", "53300", "FATAL"))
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