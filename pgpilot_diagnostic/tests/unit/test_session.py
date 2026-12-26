import pytest
from hypothesis import given, strategies as st

from proxy.classify.classifier import Classifier
from proxy.router.types import Target
from proxy.session.session import Session, may_write

clf = Classifier()
PRIMARY = Target("primary", True)
R1 = Target("r1", False)


def q(sql):
    return clf.classify(sql)


@pytest.mark.parametrize("sql, expected", [
    ("select * from accounts", False),
    ("select 1", False),
    ("begin", False),
    ("commit", False),
    ("", False),
    ("set x = 1", False),
    ("show x", False),
    ("listen c", False),
    ("discard all", False),
    ("insert into t values (1)", True),
    ("update t set a = 1", True),
    ("create table t (a int)", True),
    ("truncate t", True),
    ("copy t from stdin", True),
    ("select * from t for update", True),
    ("select nextval('s')", True),
    ("select my_udf(1)", True),
    ("execute p", True),
    ("fetch 1 from c", True),
    ("vacuum t", True),
    ("selec 1", True),
    ("set x = 1; insert into t values (1)", True),
    ("select 1; select 2", False),
])
def test_may_write(sql, expected):
    assert may_write(q(sql)) is expected


def test_autocommit_write_marks_dirty_when_idle():
    s = Session()
    s.note_statement(q("insert into t values (1)"))
    assert not s.dirty                      # not committed until ReadyForQuery says idle
    s.on_ready_for_query(b"I")
    assert s.dirty and not s.in_txn


def test_write_inside_transaction_dirties_only_after_commit():
    s = Session()
    s.note_statement(q("begin"))
    s.on_ready_for_query(b"T")
    s.note_statement(q("update t set a = 1"))
    s.on_ready_for_query(b"T")
    assert s.in_txn and not s.dirty
    s.note_statement(q("commit"))
    s.on_ready_for_query(b"I")
    assert s.dirty and not s.in_txn


def test_rollback_after_write_is_conservatively_dirty():
    s = Session()
    s.note_statement(q("begin")); s.on_ready_for_query(b"T")
    s.note_statement(q("update t set a = 1")); s.on_ready_for_query(b"T")
    s.note_statement(q("rollback")); s.on_ready_for_query(b"I")
    assert s.dirty


def test_failed_transaction_state_counts_as_in_txn():
    s = Session()
    s.on_ready_for_query(b"E")
    assert s.in_txn


def test_read_only_transaction_does_not_dirty():
    s = Session()
    s.note_statement(q("begin")); s.on_ready_for_query(b"T")
    s.note_statement(q("select * from accounts")); s.on_ready_for_query(b"T")
    s.note_statement(q("commit")); s.on_ready_for_query(b"I")
    assert not s.dirty


def test_session_statements_pin():
    s = Session()
    s.note_statement(q("set statement_timeout = 5"))
    assert s.pinned
    s2 = Session()
    s2.note_statement(q("select nextval('s')"))
    assert s2.pinned
    s3 = Session()
    s3.note_statement(q("select * from accounts"))
    assert not s3.pinned


def test_apply_primary_lsn_raises_floor_and_clears_dirty():
    s = Session(min_lsn=10, dirty=True)
    s.apply_primary_lsn(50)
    assert s.min_lsn == 50 and not s.dirty


def test_apply_primary_lsn_never_lowers_floor():
    s = Session(min_lsn=100)
    s.apply_primary_lsn(50)
    assert s.min_lsn == 100


def test_replica_refresh_raises_floor_and_forgets_replica():
    s = Session(min_lsn=10, last_replica="r1")
    s.apply_replica_refresh("r1", 80)
    assert s.min_lsn == 80 and s.last_replica is None and not s.dirty


def test_replica_refresh_failure_falls_back_to_primary_lsn():
    s = Session(min_lsn=10, last_replica="r1")
    s.apply_replica_refresh("r1", None)
    assert s.min_lsn == 10 and s.dirty and s.last_replica is None


def test_observe_read_on_replica_sets_affinity():
    s = Session()
    s.observe_read(R1)
    assert s.last_replica == "r1" and not s.dirty


def test_observe_read_on_primary_dirties_and_clears_affinity():
    s = Session(last_replica="r1")
    s.observe_read(PRIMARY)
    assert s.dirty and s.last_replica is None


EVENTS = st.one_of(
    st.tuples(st.just("primary_lsn"), st.integers(0, 10**6)),
    st.tuples(st.just("refresh"), st.integers(0, 10**6) | st.none()),
    st.tuples(st.just("read_replica"), st.just(None)),
    st.tuples(st.just("read_primary"), st.just(None)),
    st.tuples(st.just("write"), st.just(None)),
    st.tuples(st.just("ready_i"), st.just(None)),
    st.tuples(st.just("ready_t"), st.just(None)),
)


@given(st.lists(EVENTS, max_size=60))
def test_floor_never_decreases(events):
    s = Session()
    floor = 0
    for name, arg in events:
        if name == "primary_lsn":
            s.apply_primary_lsn(arg)
        elif name == "refresh":
            s.apply_replica_refresh("r1", arg)
        elif name == "read_replica":
            s.observe_read(R1)
        elif name == "read_primary":
            s.observe_read(PRIMARY)
        elif name == "write":
            s.note_statement(q("update t set a = 1"))
        elif name == "ready_i":
            s.on_ready_for_query(b"I")
        elif name == "ready_t":
            s.on_ready_for_query(b"T")
        assert s.min_lsn >= floor
        floor = s.min_lsn