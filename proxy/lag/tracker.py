"""Polls the primary and every replica; answers "who is fresh enough?" for the router.

One dedicated connection per replica and separate primary connections for polling and
client-triggered freshness checks, so background polling never competes with client traffic. `replay_lsn` values are LOWER bounds (they are a little old by the time they
are used); the router's rules are built around that.
"""
from __future__ import annotations

import asyncio
import logging
import time
from typing import Callable

from proxy.config import ReplicaConfig, Settings
from proxy.lag.breaker import CircuitBreaker
from proxy.lag.lsn import parse_lsn
from proxy.pool.backend import BackendConn
from proxy.pool.pool import Pool
from proxy.router.rules import ReplicaState

log = logging.getLogger("pgpilot.tracker")

PRIMARY_SQL = "select pg_current_wal_lsn()::text"
REPLICA_SQL = (
    "select pg_last_wal_replay_lsn()::text, "
    "coalesce(extract(epoch from clock_timestamp() - pg_last_xact_replay_timestamp()) * 1000, 0)::float8::text"
)
_TRACKER_PARAMS = {"application_name": "pgpilot-tracker"}


class _Probe:
    def __init__(self, cfg: ReplicaConfig, breaker: CircuitBreaker):
        self.cfg = cfg
        self.breaker = breaker
        self.conn: BackendConn | None = None
        self.lock = asyncio.Lock()
        self.replay_lsn = 0
        self.lag_ms = float("inf")
        self.last_ok: float | None = None


class LagTracker:
    def __init__(
        self, settings: Settings, clock: Callable[[], float] = time.monotonic,
        metrics=None,
    ):
        self.settings = settings
        self.metrics = metrics
        self._clock = clock
        self.interval = settings.poll_interval
        self.timeout = settings.probe_timeout
        self.staleness = max(1.0, settings.poll_interval * 5)
        self._probes = {
            r.name: _Probe(r, CircuitBreaker(failure_threshold=3, reset_timeout=2.0, clock=clock))
            for r in settings.replicas
        }
        self._request_pool = Pool(
            "tracker-primary-lsn", settings.primary_host, settings.primary_port,
            settings.backend_user, settings.backend_password,
            max_size=settings.tracker_pool_max_size,
            acquire_timeout=settings.pool_acquire_timeout,
        )
        self._primary_conn: BackendConn | None = None
        self._primary_lock = asyncio.Lock()
        self._poll_primary_conn: BackendConn | None = None
        self._poll_primary_lock = asyncio.Lock()
        self._primary_sample = 0
        self._tasks: list[asyncio.Task] = []

    # ---------------------------------------------------------------- lifecycle
    async def start(self) -> None:
        """Take one reading of everything, then keep polling in the background."""
        try:
            async with asyncio.timeout(self.timeout * 3):
                await self._poll_primary_lsn()
                await asyncio.gather(*(self._poll_once(p) for p in self._probes.values()))
        except TimeoutError:
            log.warning("initial replica poll timed out; continuing")
        self._tasks.append(asyncio.create_task(self._primary_loop()))
        for p in self._probes.values():
            self._tasks.append(asyncio.create_task(self._replica_loop(p)))

    async def stop(self) -> None:
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        for p in self._probes.values():
            await self._drop(p)
        await self._request_pool.close()
        await self._drop_primary()
        await self._drop_poll_primary()

    # --------------------------------------------------------------- public API
    def replica_states(self) -> list[ReplicaState]:
        now = self._clock()
        return [
            ReplicaState(
                p.cfg.name, p.replay_lsn, p.lag_ms,
                healthy=(p.breaker.is_closed and p.last_ok is not None
                         and now - p.last_ok <= self.staleness),
            )
            for p in self._probes.values()
        ]

    def report_failure(self, name: str) -> None:
        """A client-facing connection to this replica just failed."""
        p = self._probes.get(name)
        if p is not None:
            p.breaker.record_failure()
            p.last_ok = None

    @property
    def last_known_primary_lsn(self) -> int:
        """The primary's most recently fetched LSN (a safe lower bound; may be a bit stale)."""
        return self._primary_sample

    async def primary_lsn(self) -> int | None:
        """Fetch the primary's CURRENT write LSN for a client request."""
        return await self._fetch_primary_lsn(polling=False)

    async def _poll_primary_lsn(self) -> int | None:
        """Fetch the primary's CURRENT write LSN using the polling connection."""
        return await self._fetch_primary_lsn(polling=True)

    async def _fetch_primary_lsn(self, *, polling: bool) -> int | None:
        source = "poll" if polling else "request"
        wait_started = time.perf_counter()
        query_started = None
        conn = None
        reusable = False
        poll_lock_acquired = False

        try:
            if polling:
                await self._poll_primary_lock.acquire()
                poll_lock_acquired = True
                if self.metrics is not None:
                    self.metrics.primary_lsn_lock_wait.labels(source).observe(
                        time.perf_counter() - wait_started
                    )
                query_started = time.perf_counter()
                conn = self._poll_primary_conn
                if conn is None or conn.closed:
                    conn = await self._connect(
                        self.settings.primary_host, self.settings.primary_port
                    )
                    self._poll_primary_conn = conn
            else:
                conn = await self._request_pool.acquire(
                    self.settings.tracker_database, dict(_TRACKER_PARAMS)
                )
                if self.metrics is not None:
                    self.metrics.primary_lsn_lock_wait.labels(source).observe(
                        time.perf_counter() - wait_started
                    )
                query_started = time.perf_counter()

            rows = await conn.simple_query(PRIMARY_SQL, timeout=self.timeout)
            lsn = parse_lsn(rows[0][0].decode())
            self._primary_sample = max(self._primary_sample, lsn)
            reusable = True
            return lsn
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("primary LSN fetch failed: %r", e)
            if polling:
                await self._drop_poll_primary()
            return None
        finally:
            if query_started is not None and self.metrics is not None:
                self.metrics.primary_lsn_query.labels(source).observe(
                    time.perf_counter() - query_started
                )
            if poll_lock_acquired:
                self._poll_primary_lock.release()
            elif not polling and conn is not None:
                await self._request_pool.release(
                    conn, reusable=reusable, reset=False
                )

    async def fresh_replay_lsn(self, name: str) -> int | None:
        """A replica's CURRENT replay LSN, fetched now. None if it cannot be asked."""
        p = self._probes.get(name)
        if p is None or not p.breaker.is_closed:
            return None
        try:
            async with p.lock:
                conn = await self._ensure(p)
                rows = await conn.simple_query(REPLICA_SQL, timeout=self.timeout)
            self._record(p, rows)
            return p.replay_lsn
        except Exception as e:
            log.warning("fresh LSN fetch from %s failed: %r", name, e)
            await self._drop(p)
            p.breaker.record_failure()
            return None

    # ----------------------------------------------------------------- internals
    async def _connect(self, host: str, port: int) -> BackendConn:
        async with asyncio.timeout(self.timeout * 3):
            return await BackendConn.connect(
                host, port, self.settings.backend_user, self.settings.backend_password,
                self.settings.tracker_database, dict(_TRACKER_PARAMS), key=("tracker",))

    async def _ensure(self, p: _Probe) -> BackendConn:
        if p.conn is None or p.conn.closed:
            p.conn = await self._connect(p.cfg.host, p.cfg.port)
        return p.conn

    async def _drop(self, p: _Probe) -> None:
        conn, p.conn = p.conn, None
        if conn is not None:
            try:
                await conn.close()
            except Exception:
                pass

    async def _drop_primary(self) -> None:
        conn, self._primary_conn = self._primary_conn, None
        if conn is not None:
            try:
                await conn.close()
            except Exception:
                pass

    async def _drop_poll_primary(self) -> None:
        conn, self._poll_primary_conn = self._poll_primary_conn, None
        if conn is not None:
            try:
                await conn.close()
            except Exception:
                pass

    def _record(self, p: _Probe, rows) -> None:
        if not rows or rows[0][0] is None:
            raise RuntimeError("not a standby (pg_last_wal_replay_lsn() is NULL)")
        replay = parse_lsn(rows[0][0].decode())
        replay_age_ms = float(rows[0][1].decode())
        # Caught up with the primary's last known position: no lag, however old the last
        # replayed commit is (an idle primary makes that timestamp grow forever).
        p.lag_ms = 0.0 if replay >= self._primary_sample else replay_age_ms
        p.replay_lsn = replay
        p.last_ok = self._clock()
        p.breaker.record_success()

    async def _poll_once(self, p: _Probe) -> None:
        if not p.breaker.allow_probe():
            return
        try:
            async with p.lock:
                conn = await self._ensure(p)
                rows = await conn.simple_query(REPLICA_SQL, timeout=self.timeout)
            self._record(p, rows)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("poll of %s failed: %r", p.cfg.name, e)
            await self._drop(p)
            p.breaker.record_failure()

    async def _replica_loop(self, p: _Probe) -> None:
        while True:
            await self._poll_once(p)
            await asyncio.sleep(self.interval)

    async def _primary_loop(self) -> None:
        while True:
            await self._poll_primary_lsn()
            await asyncio.sleep(self.interval)
