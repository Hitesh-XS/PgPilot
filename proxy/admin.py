"""Tiny HTTP server for operators: /metrics (Prometheus), /stats (JSON), /healthz.

Plain asyncio streams, no extra dependencies. Binds to localhost by default and has NO
authentication: do not expose it beyond a trusted network.
"""
from __future__ import annotations

import asyncio
import json
import logging
import time

from proxy.lag.lsn import format_lsn
from proxy.metrics import CONTENT_TYPE

log = logging.getLogger("pgpilot.admin")

_MAX_REQUEST_BYTES = 16 * 1024
_REASONS = {200: "OK", 400: "Bad Request", 404: "Not Found", 405: "Method Not Allowed",
            431: "Request Header Fields Too Large"}


def build_stats(runtime, started_at: float) -> dict:
    tel = runtime.telemetry
    cache = runtime.classifier.cache
    model = getattr(runtime, "latency_model", None)
    stats = {
        "mode": "routed" if runtime.routed else "pass-through",
        "uptime_s": round(time.time() - started_at, 1),
        "clients_active": runtime.telemetry.metrics.active_clients,
        "served": dict(runtime.served),
        "inflight": {k: v for k, v in runtime.inflight.items()},
        "replicas": [],
        "pools": {name: pool.stats() for name, pool in runtime.pools.items()},
        "tracker_pool": runtime.tracker._request_pool.stats()
        if runtime.tracker is not None else {},
        "classifier": {"entries": len(cache), "hits": cache.hits, "misses": cache.misses},
        "timings": runtime.timings.snapshot() if hasattr(runtime, "timings") else {},
        "profiling": runtime.profiler.snapshot() if getattr(runtime, "profiler", None) else {"enabled": False},
        "scoring": {
            "count": getattr(runtime.router, "score_count", 0),
            "total_ms": round(getattr(runtime.router, "score_total_seconds", 0.0) * 1000, 2),
            "avg_ms": round(
                getattr(runtime.router, "score_total_seconds", 0.0) * 1000
                / max(getattr(runtime.router, "score_count", 0), 1), 3),
            "max_ms": round(getattr(runtime.router, "score_max_seconds", 0.0) * 1000, 2),
            "shadow_enabled": getattr(runtime.router, "shadow_scorer", None) is not None,
            "stages": runtime.router.stage_timings_snapshot(),
        } if getattr(runtime, "router", None) is not None else {},
        "collection": {
            "score_calls": getattr(
                getattr(runtime, "router", None).scorer, "score_calls", 0
            ) if getattr(runtime, "router", None) is not None else 0,
            "exploration_calls": getattr(
                getattr(runtime, "router", None).scorer, "exploration_calls", 0
            ) if getattr(runtime, "router", None) is not None else 0,
            "exploration_targets": dict(
                getattr(
                    getattr(runtime, "router", None).scorer,
                    "exploration_targets", {}
                )
            ) if getattr(runtime, "router", None) is not None else {},
        },
        "telemetry": {
            "events_enabled": tel.events_enabled,
            "stream": getattr(tel.sink, "stream", None),
            "maxlen": getattr(tel.sink, "maxlen", None),
            "ring_size": len(tel.ring),
            "ring_capacity": tel.ring.capacity,
            "dropped_overflow": tel.ring.dropped,
            "written": tel.writer.written if tel.writer else 0,
            "write_errors": tel.writer.write_errors if tel.writer else 0,
            "sink_healthy": tel.writer.healthy if tel.writer else None,
        },
        "model": {
            "enabled": model is not None,
            "ready": model.ready if model else False,
            "source": model.source_path if model else None,
            "rows": model.n_rows if model else 0,
            "timings": model.timing_snapshot() if model else {},
        },
    }
    if runtime.tracker is not None:
        for s in runtime.tracker.replica_states():
            stats["replicas"].append({
                "name": s.name, "healthy": s.healthy, "replay_lsn": format_lsn(s.replay_lsn),
                "lag_ms": None if s.lag_ms == float("inf") else round(s.lag_ms, 1)})
    return stats


class AdminServer:
    def __init__(self, runtime, host: str, port: int):
        self.rt = runtime
        self.host = host
        self.port = port
        self.started_at = time.time()
        self._server: asyncio.Server | None = None

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle, self.host, self.port)
        self.port = self._server.sockets[0].getsockname()[1]
        log.info("admin endpoint on http://%s:%s  (/metrics /stats /healthz)", self.host, self.port)

    async def stop(self) -> None:
        if self._server:
            self._server.close()
            await self._server.wait_closed()

    # ------------------------------------------------------------------ http
    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            status, ctype, body, head_only = await self._respond(reader)
        except (asyncio.TimeoutError, ConnectionError, asyncio.IncompleteReadError):
            writer.close()
            return
        try:
            head = (f"HTTP/1.1 {status} {_REASONS.get(status, '')}\r\n"
                    f"Content-Type: {ctype}\r\nContent-Length: {len(body)}\r\n"
                    f"Connection: close\r\n\r\n").encode()
            writer.write(head if head_only else head + body)
            await writer.drain()
        except ConnectionError:
            pass
        finally:
            writer.close()

    async def _respond(self, reader):
        text = "text/plain; charset=utf-8"
        try:
            async with asyncio.timeout(5):
                request_line = await reader.readline()
                total = len(request_line)
                while True:
                    line = await reader.readline()
                    total += len(line)
                    if total > _MAX_REQUEST_BYTES:
                        return 431, text, b"request too large\n", False
                    if line in (b"\r\n", b"\n", b""):
                        break
        except (asyncio.LimitOverrunError, ValueError):
            return 431, text, b"request too large\n", False
        parts = request_line.decode("latin-1").split()
        if len(parts) < 2:
            return 400, text, b"bad request\n", False
        method, path = parts[0], parts[1].split("?", 1)[0]
        if method not in ("GET", "HEAD"):
            return 405, text, b"method not allowed\n", False
        head_only = method == "HEAD"
        if path == "/metrics":
            return 200, CONTENT_TYPE, self.rt.telemetry.metrics.render(), head_only
        if path == "/healthz":
            return 200, text, b"ok\n", head_only
        if path == "/stats":
            body = json.dumps(build_stats(self.rt, self.started_at), indent=2).encode()
            return 200, "application/json", body, head_only
        return 404, text, b"not found\n", head_only