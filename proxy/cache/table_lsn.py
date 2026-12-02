"""Local, per-process view of "when was each table last changed", kept fresh by pub/sub.

Rule 3 (README): the cache is a virtual replica. table_lsn[t] is the commit LSN of the most
recent change to table t that the CDC consumer has SEEN (not necessarily published yet, by
the time a proxy process's own poll catches up, but pub/sub closes that gap in the common
case). A missing key means "never changed since the consumer started": treated as 0.
"""
from __future__ import annotations

import asyncio
import logging

import redis.asyncio as aioredis

from cdc.consumer import HEARTBEAT_KEY, TABLE_LSN_KEY, UPDATES_CHANNEL

log = logging.getLogger("pgpilot.table_lsn")

ALL_TABLES = "*"          # sentinel: a DDL change invalidates the whole cache


class TableLSNMap:
    def __init__(self, redis_url: str, heartbeat_staleness: float = 10.0):
        self.redis_url = redis_url
        self.heartbeat_staleness = heartbeat_staleness
        self._local: dict[str, int] = {}
        self._ddl_lsn = 0           # any entry with entry.lsn < this is invalid
        self._redis: aioredis.Redis | None = None
        self._pubsub = None
        self._task: asyncio.Task | None = None
        self._ready = asyncio.Event()
        self.connected = False

    def get(self, table: str) -> int:
        if self._ddl_lsn:
            return max(self._ddl_lsn, self._local.get(table, 0))
        return self._local.get(table, 0)

    async def wait_ready(self, timeout: float = 5.0) -> bool:
        try:
            await asyncio.wait_for(self._ready.wait(), timeout)
            return True
        except TimeoutError:
            return False

    async def heartbeat_fresh(self) -> bool:
        """Rule 3: stop serving cache if the CDC consumer's heartbeat has gone stale."""
        if self._redis is None:
            return False
        try:
            return bool(await self._redis.exists(HEARTBEAT_KEY))
        except Exception:
            return False

    async def start(self) -> None:
        self._redis = aioredis.from_url(self.redis_url, decode_responses=True,
                                        socket_timeout=1.5, socket_connect_timeout=1.0)
        self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        if self._pubsub is not None:
            try:
                await self._pubsub.aclose()
            except Exception:
                pass
        if self._redis is not None:
            try:
                await self._redis.aclose()
            except Exception:
                pass

    # ----------------------------------------------------------------- internals
    async def _run(self) -> None:
        while True:
            try:
                await self._load_snapshot()
                self._pubsub = self._redis.pubsub()
                await self._pubsub.subscribe(UPDATES_CHANNEL)
                self._ready.set()
                self.connected = True
                async for msg in self._pubsub.listen():
                    if msg["type"] != "message":
                        continue
                    table, _, lsn = msg["data"].partition("\n")
                    self._apply(table, int(lsn))
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.connected = False
                log.warning("table_lsn pub/sub connection lost (%r); reloading and retrying", e)
                await asyncio.sleep(0.5)

    async def _load_snapshot(self) -> None:
        data = await self._redis.hgetall(TABLE_LSN_KEY)
        for table, lsn in data.items():
            self._apply(table, int(lsn))

    def _apply(self, table: str, lsn: int) -> None:
        if table == ALL_TABLES:
            self._ddl_lsn = max(self._ddl_lsn, lsn)
        else:
            if lsn > self._local.get(table, 0):
                self._local[table] = lsn