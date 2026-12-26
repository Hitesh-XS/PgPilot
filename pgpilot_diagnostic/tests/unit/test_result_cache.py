"""Result cache validity logic, with a fake table_lsn map (no network)."""
import pytest

from proxy.cache.result_cache import CacheEntry, ResultCache, cache_key, digest_params


class FakeTableLSN:
    def __init__(self, lsns=None):
        self._lsns = dict(lsns or {})

    def get(self, table):
        return self._lsns.get(table, 0)

    async def heartbeat_fresh(self):
        return True


@pytest.fixture
def cache():
    c = ResultCache("redis://unused", FakeTableLSN())
    return c


async def test_fresh_entry_in_l1_is_a_hit(cache):
    cache.l1.put("k", CacheEntry(b"rows", lsn=100, tables=frozenset({"t"})))
    cache.table_lsn._lsns["t"] = 50
    assert (await cache.get("k", min_lsn=0)).payload == b"rows"
    assert cache.hits == 1 and cache.misses == 0


async def test_table_changed_after_entry_was_computed_is_a_miss(cache):
    cache.l1.put("k", CacheEntry(b"rows", lsn=100, tables=frozenset({"t"})))
    cache.table_lsn._lsns["t"] = 150          # table changed AFTER the entry's snapshot
    assert await cache.get("k", min_lsn=0) is None
    assert cache.misses == 1


async def test_entry_below_session_floor_is_a_miss_even_if_tables_are_unchanged(cache):
    cache.l1.put("k", CacheEntry(b"rows", lsn=100, tables=frozenset({"t"})))
    cache.table_lsn._lsns["t"] = 50
    assert await cache.get("k", min_lsn=200) is None


async def test_entry_at_exactly_the_floor_is_valid(cache):
    cache.l1.put("k", CacheEntry(b"rows", lsn=100, tables=frozenset({"t"})))
    assert (await cache.get("k", min_lsn=100)) is not None


async def test_entry_with_table_changed_at_exactly_its_own_lsn_is_valid(cache):
    """table_lsn[t] <= entry.lsn: equality means the entry WAS computed at/after that change."""
    cache.l1.put("k", CacheEntry(b"rows", lsn=100, tables=frozenset({"t"})))
    cache.table_lsn._lsns["t"] = 100
    assert (await cache.get("k", min_lsn=0)) is not None


async def test_any_one_of_several_tables_changing_invalidates(cache):
    cache.l1.put("k", CacheEntry(b"rows", lsn=100, tables=frozenset({"a", "b"})))
    cache.table_lsn._lsns = {"a": 50, "b": 150}
    assert await cache.get("k", min_lsn=0) is None


async def test_missing_key_is_a_clean_miss(cache):
    cache.table_lsn._lsns["t"] = 50
    assert await cache.get("nope", min_lsn=0) is None
    assert cache.misses == 1


async def test_put_rejects_oversized_payloads(cache):
    from proxy.cache.result_cache import MAX_CACHE_BYTES
    await cache.put("k", b"x" * (MAX_CACHE_BYTES + 1), lsn=1, tables=frozenset({"t"}))
    assert "k" not in cache.l1


async def test_put_then_get_round_trips_through_l1_without_redis(cache):
    await cache.put("k", b"hello", lsn=42, tables=frozenset({"t"}))
    got = await cache.get("k", min_lsn=0)
    assert got.payload == b"hello" and got.lsn == 42


class StaleHeartbeat(FakeTableLSN):
    async def heartbeat_fresh(self):
        return False


async def test_stale_heartbeat_bypasses_the_cache_entirely():
    cache = ResultCache("redis://unused", StaleHeartbeat())
    cache.l1.put("k", CacheEntry(b"rows", lsn=100, tables=frozenset({"t"})))
    assert await cache.get("k", min_lsn=0) is None
    assert cache.bypass == 1 and cache.hits == 0


def test_cache_key_is_deterministic_and_distinguishes_params():
    a = cache_key("fp1", digest_params(b"\x00\x00\x00\x01"))
    b = cache_key("fp1", digest_params(b"\x00\x00\x00\x02"))
    c = cache_key("fp2", digest_params(b"\x00\x00\x00\x01"))
    assert len({a, b, c}) == 3
    assert a == cache_key("fp1", digest_params(b"\x00\x00\x00\x01"))