import pytest

from proxy.classify.classifier import Classifier, decode_sql
from proxy.classify.parse_cache import LRUCache
from proxy.router.types import QueryKind

K = QueryKind


@pytest.fixture
def clf():
    return Classifier()


# ------------------------------------------------------------------ reads

@pytest.mark.parametrize("sql", [
    "select 1",
    "select * from accounts where id = 5",
    "SELECT COUNT(*) AS \"__count\" FROM \"accounts\" WHERE \"accounts\".\"balance\" > 5",
    "select account_id, sum(amount) from orders group by account_id order by 2 desc limit 20",
    "select lower(name), upper(name) from accounts",
    "select * from generate_series(1, 10)",
    "select pg_catalog.lower(name) from accounts",
    "select a.id from accounts a join orders o on o.account_id = a.id",
    "select id from accounts union select id from orders",
    "select date_trunc('day', created_at), count(*) from orders group by 1",
    "select coalesce(balance, 0), now(), current_timestamp from accounts",
])
def test_plain_reads_are_replica_eligible(clf, sql):
    info = clf.classify(sql)
    assert info.kind is K.READ
    assert info.replica_eligible, info.reason
    assert not info.pins_session


def test_tables_are_schema_qualified(clf):
    assert clf.classify("select * from accounts").tables == {"public.accounts"}
    assert clf.classify("select * from app.accounts").tables == {"app.accounts"}


def test_join_and_subquery_tables(clf):
    q = ("select a.id from accounts a join orders o on o.account_id = a.id "
         "where a.id in (select account_id from audit.log)")
    assert clf.classify(q).tables == {"public.accounts", "public.orders", "audit.log"}


def test_cte_names_are_not_tables(clf):
    q = "with c as (select * from orders) select * from c"
    assert clf.classify(q).tables == {"public.orders"}


def test_quoted_identifiers_keep_case(clf):
    assert clf.classify('select * from "Accounts"').tables == {"public.Accounts"}


def test_default_schema_is_configurable():
    assert Classifier(default_schema="app").classify("select * from t").tables == {"app.t"}


# ------------------------------------------------------------ fingerprints

def test_same_query_different_literals_same_fingerprint(clf):
    a = clf.classify("select * from accounts where id = 1")
    b = clf.classify("select * from accounts where id = 2")
    assert a.fingerprint == b.fingerprint


def test_psycopg2_literals_and_psycopg3_placeholders_match(clf):
    a = clf.classify("select * from accounts where id = 42")
    b = clf.classify("select * from accounts where id = $1")
    assert a.fingerprint == b.fingerprint


def test_different_queries_different_fingerprints(clf):
    a = clf.classify("select * from accounts where id = 1")
    b = clf.classify("select * from orders where id = 1")
    c = clf.classify("select id from accounts where id = 1")
    assert len({a.fingerprint, b.fingerprint, c.fingerprint}) == 3


# ---------------------------------------------------- primary-only SELECTs

@pytest.mark.parametrize("sql", [
    "select * from accounts for update",
    "select * from accounts for share",
    "select * from accounts for no key update",
    "select * from accounts where id = 1 for update skip locked",
])
def test_locking_selects_are_primary_only(clf, sql):
    info = clf.classify(sql)
    assert info.kind is K.READ and info.primary_only and not info.replica_eligible
    assert "locking" in info.reason


@pytest.mark.parametrize("sql", [
    "select random()",
    "select gen_random_uuid()",
    "select my_udf(1)",
    "select myschema.count(x) from t",
    "select pg_current_wal_lsn()",
    "select pg_sleep(1)",
    "select current_setting('x')",
])
def test_unknown_or_volatile_functions_are_primary_only(clf, sql):
    info = clf.classify(sql)
    assert info.primary_only and not info.replica_eligible
    assert "function:" in info.reason


@pytest.mark.parametrize("sql", [
    "select nextval('s')", "select currval('s')", "select lastval()",
    "select setval('s', 5)", "select set_config('a', 'b', false)",
    "select pg_advisory_lock(1)", "select pg_try_advisory_lock(1)",
    "select pg_advisory_unlock(1)", "select pg_advisory_xact_lock(1)",
])
def test_session_state_functions_pin_the_session(clf, sql):
    info = clf.classify(sql)
    assert info.primary_only and info.pins_session


def test_any_unsafe_function_among_safe_ones_forces_primary(clf):
    assert clf.classify("select count(*), random() from accounts").primary_only


# ------------------------------------------------------------------ writes

@pytest.mark.parametrize("sql", [
    "insert into accounts(name) values ('x')",
    "update accounts set balance = 1 where id = 2",
    "delete from accounts where id = 2",
    "insert into accounts(name) values ('x') returning id",
    "truncate accounts",
    "select * into newt from old",
    "with ins as (insert into t values (1) returning *) select * from ins",
    "merge into t using s on t.id = s.id when matched then delete",
])
def test_writes(clf, sql):
    info = clf.classify(sql)
    assert info.kind is K.WRITE and info.primary_only and not info.replica_eligible


def test_write_tables_are_reported(clf):
    assert clf.classify("update accounts set balance = 1").tables == {"public.accounts"}
    assert clf.classify("truncate orders").tables == {"public.orders"}


# ----------------------------------------------- transactions and sessions

@pytest.mark.parametrize("sql", [
    "begin", "commit", "rollback", "savepoint a", "start transaction",
    "release savepoint a", "rollback to savepoint a",
])
def test_transaction_control(clf, sql):
    info = clf.classify(sql)
    assert info.kind is K.TXN and info.primary_only


@pytest.mark.parametrize("sql", [
    "set statement_timeout = 5", "set local x = 1", "reset all", "show server_version",
    "listen chan", "unlisten chan", "notify chan",
    "prepare p as select 1", "execute p", "deallocate p",
    "declare c cursor for select 1", "fetch 1 from c", "close c", "discard all",
])
def test_session_statements_pin_and_go_to_primary(clf, sql):
    info = clf.classify(sql)
    assert info.kind is K.SESSION and info.primary_only and info.pins_session


def test_copy(clf):
    info = clf.classify("copy accounts to stdout")
    assert info.kind is K.COPY and info.primary_only and info.pins_session
    assert info.tables == {"public.accounts"}


# --------------------------------------------------------------------- ddl

@pytest.mark.parametrize("sql", [
    "create table t (a int)", "create index i on t(a)", "drop table t",
    "alter table t add column b int", "create view v as select 1",
])
def test_ddl_is_primary_only(clf, sql):
    info = clf.classify(sql)
    assert info.kind is K.DDL and info.primary_only and not info.pins_session


@pytest.mark.parametrize("sql", [
    "create temp table x (a int)",
    "create temporary table y as select 1",
])
def test_temp_tables_pin_the_session(clf, sql):
    info = clf.classify(sql)
    assert info.primary_only and info.pins_session


def test_explain_goes_to_primary(clf):
    info = clf.classify("explain select * from accounts")
    assert info.kind is K.OTHER and info.primary_only


@pytest.mark.parametrize("sql", ["vacuum accounts", "lock table accounts"])
def test_unrecognised_statements_default_to_primary(clf, sql):
    info = clf.classify(sql)
    assert info.primary_only and not info.replica_eligible


# --------------------------------------------------------------- edge cases

@pytest.mark.parametrize("sql", ["", "   ", "-- just a comment", ";"])
def test_empty_queries(clf, sql):
    info = clf.classify(sql)
    assert info.kind is K.EMPTY and info.primary_only


def test_syntax_error_goes_to_primary_and_never_raises(clf):
    info = clf.classify("selec * form accounts")
    assert info.kind is K.UNPARSED and info.primary_only
    assert info.fingerprint.startswith("unparsed:")
    assert clf.classify("selec * form accounts").fingerprint == info.fingerprint


def test_multi_statement_read_only(clf):
    info = clf.classify("select 1; select * from accounts")
    assert info.kind is K.READ and info.replica_eligible
    assert info.tables == {"public.accounts"}


def test_multi_statement_with_write_is_a_write(clf):
    info = clf.classify("select 1; update accounts set balance = 1")
    assert info.kind is K.WRITE and info.primary_only


def test_multi_statement_with_unsafe_select_is_primary_only(clf):
    info = clf.classify("select 1; select nextval('s')")
    assert info.primary_only and info.pins_session


def test_begin_then_select_is_txn(clf):
    assert clf.classify("begin; select 1").kind is K.TXN


def test_query_info_is_immutable(clf):
    info = clf.classify("select 1")
    with pytest.raises(Exception):
        info.primary_only = True


def test_decode_sql_strips_nul_terminator():
    assert decode_sql(b"select 1\0") == "select 1"
    assert decode_sql("select é\0".encode()) == "select é"
    assert decode_sql(b"select 1") == "select 1"


# -------------------------------------------------------------------- cache

def test_parse_cache_hits(clf):
    clf.classify("select * from accounts where id = 1")
    clf.classify("select * from accounts where id = 1")
    assert clf.cache.hits == 1 and clf.cache.misses == 1


def test_parse_cache_returns_same_object(clf):
    a = clf.classify("select 1")
    assert clf.classify("select 1") is a


def test_lru_evicts_oldest():
    c = LRUCache[int](2)
    c.put("a", 1)
    c.put("b", 2)
    c.get("a")          # "a" is now most recent
    c.put("c", 3)       # evicts "b"
    assert "a" in c and "c" in c and "b" not in c


def test_classifier_cache_is_bounded():
    clf = Classifier(cache_size=3)
    for i in range(10):
        clf.classify(f"select {i} from t{i}")
    assert len(clf.cache) == 3


def test_lru_rejects_bad_capacity():
    with pytest.raises(ValueError):
        LRUCache(0)