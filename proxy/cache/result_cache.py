"""Result cache: raw backend bytes in Redis, keyed by (fingerprint, bound params), with a
small in-process L1. Validity follows Rule 3 exactly:

    entry is valid  iff  entry.lsn >= session.min_lsn
                     and  table_lsn[t] <= entry.lsn  for every table t the query touches

v1 scope (README): table-level invalidation only, no caching for views, functions, or
anything the classifier didn't mark cache_safe (CURRENT_DATE, ctid, pg_catalog, ...).
"""
from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass

import redis.asyncio as aioredis

from proxy.cache.table_lsn import TableLSNMap
from proxy.classify.parse_cache import LRUCache

log = logging.getLogger("pgpilot.cache")

KEY_PREFIX = "pgp:cache:"
MAX_CACHE_BYTES = 256 * 1024     # size cap: don't cache huge result sets (README: size-capped)


@dataclass(frozen=True, slots=True)
class CacheEntry:
    payload: bytes            # concatenated raw backend messages for this cycle's result
    lsn: int                  # a safe lower bound of the snapshot this result reflects
    tables: frozenset[str]


def cache_key(fingerprint: str, params_digest: str) -> str:
    return f"{KEY_PREFIX}{fingerprint}:{params_digest}"


def digest_params(raw_param_bytes: bytes) -> str:
    """Bound-parameter bytes (or the raw simple-query SQL) -> a short, stable digest."""
    return hashlib.sha1(raw_param_bytes).hexdigest()[:20]


class ResultCache:
    def __init__(self, redis_url: str, table_lsn: TableLSNMap, l1_size: int = 2000,
                 ttl_seconds: int = 300):
        self.redis_url = redis_url
        self.table_lsn = table_lsn
        self.ttl_seconds = ttl_seconds
        self.l1: LRUCache[CacheEntry] = LRUCache(l1_size)
        self._redis: aioredis.Redis | None = None
        self.hits = 0
        self.misses = 0
        self.bypass = 0           # heartbeat stale, or Redis unavailable: counted, never raised

    async def start(self) -> None:
        self._redis = aioredis.from_url(self.redis_url, socket_timeout=0.5,
                                        socket_connect_timeout=0.5)

    async def stop(self) -> None:
        if self._redis is not None:
            try:
                await self._redis.aclose()
            except Exception:
                pass

    def _valid(self, entry: CacheEntry, min_lsn: int) -> bool:
        if entry.lsn < min_lsn:
            return False
        return all(self.table_lsn.get(t) <= entry.lsn for t in entry.tables)

    async def get(self, key: str, min_lsn: int) -> CacheEntry | None:
        if not await self.table_lsn.heartbeat_fresh():
            self.bypass += 1
            return None
        entry = self.l1.get(key)
        if entry is not None:
            if self._valid(entry, min_lsn):
                self.hits += 1
                return entry
            self.misses += 1
            return None
        if self._redis is None:
            self.misses += 1
            return None
        try:
            raw = await self._redis.hgetall(key)
        except Exception as e:
            log.warning("cache read failed (%r); treating as a miss", e)
            self.bypass += 1
            return None
        if not raw:
            self.misses += 1
            return None
        entry = CacheEntry(
            payload=raw[b"payload"], lsn=int(raw[b"lsn"]),
            tables=frozenset(raw[b"tables"].decode().split(",")) if raw[b"tables"] else frozenset())
        if not self._valid(entry, min_lsn):
            self.misses += 1
            return None
        self.l1.put(key, entry)
        self.hits += 1
        return entry

    async def put(self, key: str, payload: bytes, lsn: int, tables: frozenset[str]) -> None:
        if len(payload) > MAX_CACHE_BYTES:
            return
        entry = CacheEntry(payload, lsn, tables)
        self.l1.put(key, entry)
        if self._redis is None:
            return
        try:
            await self._redis.hset(key, mapping={
                "payload": payload, "lsn": str(lsn), "tables": ",".join(sorted(tables))})
            await self._redis.expire(key, self.ttl_seconds)
        except Exception as e:
            log.warning("cache write failed (%r); entry stays in L1 only", e)