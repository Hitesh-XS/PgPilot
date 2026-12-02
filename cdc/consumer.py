"""Logical-decoding consumer: polls a test_decoding slot, publishes commit LSNs per table.

Design, matching the README (Rule 3):
  - Poll pg_logical_slot_get_changes (reads AND advances the slot) on an interval.
  - Parse each transaction's "table ...:" lines into the set of tables it touched.
  - For every touched table, set table_lsn[table] = this transaction's commit LSN in Redis,
    and publish {table, lsn} on a pub/sub channel so every proxy process updates its local map
    immediately, without waiting for its own poll.
  - A heartbeat key with a short TTL tells every proxy "the consumer is alive, recently". If it
    expires, Rule 3 says: stop serving cache (handled by the reader, not here).
  - DDL (tracked via an event trigger into pgpilot.ddl_log) invalidates EVERY table: we do not
    know what a DDL statement changed, so the safe answer is "all of it".
  - TRUNCATE invalidates its table the same way a row change does: a later entry.lsn check
    against table_lsn is enough, since no cache entry can have been computed from the
    post-truncate data yet.

Uses the SYNC psycopg API inside asyncio.to_thread, not psycopg.AsyncConnection: psycopg's
async connection requires a SelectorEventLoop, which isn't available on Windows (the default
asyncio loop there is ProactorEventLoop). Running sync calls in a thread works on every platform.
"""
from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass

import psycopg
import redis.asyncio as aioredis

from cdc.ddl import DDL_LOG_TABLE
from cdc.decode import parse_transaction
from proxy.lag.lsn import parse_lsn

log = logging.getLogger("pgpilot.cdc")

TABLE_LSN_KEY = "pgp:table_lsn"
UPDATES_CHANNEL = "pgp:tablelsn:updates"
HEARTBEAT_KEY = "pgp:cdc:heartbeat"
HEARTBEAT_TTL_S = 5

_GET_CHANGES_SQL = (
    "select lsn::text, data from pg_logical_slot_get_changes(%s, NULL, NULL, "
    "'skip-empty-xacts', '1', 'include-xids', '0')"
)
_PLUGIN = "test_decoding"


@dataclass(frozen=True, slots=True)
class ConsumerStats:
    transactions: int = 0
    table_updates: int = 0
    ddl_events: int = 0
    poll_errors: int = 0
    last_poll_at: float = 0.0


class LogicalConsumer:
    """Owns one Postgres connection (for the slot) and one Redis connection (for publishing).

    The Postgres connection is a plain sync psycopg connection, only ever touched from inside
    asyncio.to_thread, so a single connection object is safe to reuse across polls (there is
    never more than one in-flight call on it).
    """

    def __init__(self, pg_dsn: str, redis_url: str, slot_name: str = "pgpilot",
                 poll_interval: float = 0.1, batch_rows: int = 5000):
        self.pg_dsn = pg_dsn
        self.redis_url = redis_url
        self.slot_name = slot_name
        self.poll_interval = poll_interval
        self.batch_rows = batch_rows
        self.transactions = 0
        self.table_updates = 0
        self.ddl_events = 0
        self.poll_errors = 0
        self.last_poll_at = 0.0
        self._pg: psycopg.Connection | None = None
        self._redis: aioredis.Redis | None = None
        self._task: asyncio.Task | None = None
        self._stopping = False

    @property
    def stats(self) -> ConsumerStats:
        return ConsumerStats(self.transactions, self.table_updates, self.ddl_events,
                             self.poll_errors, self.last_poll_at)

    # -------------------------------------------------------------- lifecycle
    def _ensure_slot_sync(self) -> None:
        """Create the replication slot if it doesn't exist yet. Idempotent."""
        with psycopg.connect(self.pg_dsn, autocommit=True) as conn:
            exists = conn.execute(
                "select 1 from pg_replication_slots where slot_name = %s", (self.slot_name,)
            ).fetchone()
            if not exists:
                conn.execute(
                    "select pg_create_logical_replication_slot(%s, %s)",
                    (self.slot_name, _PLUGIN))
                log.info("created logical replication slot %r", self.slot_name)

    async def ensure_slot(self) -> None:
        await asyncio.to_thread(self._ensure_slot_sync)

    async def start(self) -> None:
        await self.ensure_slot()
        self._pg = await asyncio.to_thread(psycopg.connect, self.pg_dsn, autocommit=True)
        self._redis = aioredis.from_url(self.redis_url, decode_responses=True)
        self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        self._stopping = True
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        if self._pg is not None:
            await asyncio.to_thread(self._pg.close)
        if self._redis is not None:
            try:
                await self._redis.aclose()
            except Exception:
                pass

    # ------------------------------------------------------------------ loop
    async def _loop(self) -> None:
        while not self._stopping:
            try:
                await self.poll_once()
                self.poll_errors = 0
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.poll_errors += 1
                log.warning("CDC poll failed (%r); will retry", e)
            await asyncio.sleep(self.poll_interval)

    def _fetch_changes_sync(self) -> list[tuple[str, str]]:
        assert self._pg is not None
        return self._pg.execute(_GET_CHANGES_SQL, (self.slot_name,)).fetchall()

    async def poll_once(self) -> None:
        assert self._redis is not None
        rows = await asyncio.to_thread(self._fetch_changes_sync)
        self.last_poll_at = time.monotonic()
        if not rows:
            await self._heartbeat()
            return

        pipe = self._redis.pipeline(transaction=False)
        any_table = False
        body: list[str] = []
        for lsn_text, data in rows:
            if data == "BEGIN":
                body = []
            elif data == "COMMIT":
                lsn = parse_lsn(lsn_text)
                changed = parse_transaction(body)
                tables = changed.tables
                if DDL_LOG_TABLE in tables:
                    self.ddl_events += 1
                    tables = frozenset({"*"})     # "*" below means "invalidate everything"
                for t in tables:
                    pipe.hset(TABLE_LSN_KEY, t, lsn)
                    pipe.publish(UPDATES_CHANNEL, f"{t}\n{lsn}")
                    any_table = True
                if tables:
                    self.table_updates += len(tables)
                    self.transactions += 1
            else:
                body.append(data)
        if any_table:
            await pipe.execute()
        await self._heartbeat()

    async def _heartbeat(self) -> None:
        await self._redis.set(HEARTBEAT_KEY, str(time.time()), ex=HEARTBEAT_TTL_S)