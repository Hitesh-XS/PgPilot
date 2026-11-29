"""Classifier properties that the routed proxy depends on (added in Phase 4B)."""
import pytest

from proxy.classify.classifier import Classifier, combine
from proxy.router.types import QueryKind as K

clf = Classifier()


def c(sql):
    return clf.classify(sql)


@pytest.mark.parametrize("sql", [
    "set x = 1; insert into t values (1)",
    "select 1; update t set a = 1",
    "begin; delete from t",
    "select * from t; select nextval('s')",
])
def test_multi_statement_may_write_looks_at_every_statement(sql):
    assert c(sql).may_write


@pytest.mark.parametrize("sql", [
    "select 1; select 2", "set x = 1; show x", "begin; commit", "select * from accounts",
])
def test_multi_statement_without_writes(sql):
    assert not c(sql).may_write


@pytest.mark.parametrize("sql", [
    "do $$ begin perform 1; end $$",
    "call my_proc()",
    "explain analyze select 1",
    "vacuum t",
    "selec 1",
    "select my_udf(1)",
    "select myschema.f(1)",
    "set x = 1",
    "select set_config('a','b',false)",
])
def test_statements_that_may_leave_backend_state_pin_the_session(sql):
    assert c(sql).pins_session


@pytest.mark.parametrize("sql", [
    "select * from accounts",
    "select count(*) from accounts",
    "select * from accounts for update",     # primary-only but leaves no session state
    "insert into t values (1)",
    "begin", "commit",
    "create table t (a int)",
])
def test_ordinary_statements_do_not_pin(sql):
    assert not c(sql).pins_session


def test_combine_empty():
    assert combine([]).kind is K.EMPTY


def test_combine_all_reads_stays_replica_eligible():
    info = combine([c("select * from accounts"), c("select * from orders")])
    assert info.replica_eligible and info.tables == {"public.accounts", "public.orders"}


def test_combine_one_write_makes_the_cycle_primary_only():
    info = combine([c("select * from accounts"), c("update accounts set balance = 1")])
    assert info.primary_only and info.may_write and info.kind is K.WRITE


def test_combine_unions_pins_and_tables():
    info = combine([c("select * from accounts"), c("set x = 1")])
    assert info.pins_session and not info.replica_eligible
    assert "public.accounts" in info.tables
