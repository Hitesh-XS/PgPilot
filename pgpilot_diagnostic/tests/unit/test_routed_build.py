"""Statement rewriting for routed sessions: no database needed.

Checks what is sent to a backend for a client's extended-protocol cycle, and which responses
must be swallowed because the proxy (not the client) asked for them.
"""
import struct
from types import SimpleNamespace

from proxy.protocol.extended import backend_statement_name, parse_parse
from proxy.protocol.messages import Message
from proxy.session.routed import RoutedSession


def session():
    s = RoutedSession.__new__(RoutedSession)
    s.prepared = {}
    return s


def backend(prepared=()):
    return SimpleNamespace(prepared=set(prepared))


def P(name, sql, oids=()):
    body = name + b"\0" + sql + b"\0" + struct.pack("!H", len(oids)) + b"".join(
        struct.pack("!I", o) for o in oids)
    return Message(b"P", body)


def B(stmt, portal=b""):
    return Message(b"B", portal + b"\0" + stmt + b"\0" + b"\x00\x00\x00\x00\x00\x00\x00\x00")


def D(kind, name):
    return Message(b"D", kind + name + b"\0")


def C(kind, name):
    return Message(b"C", kind + name + b"\0")


E = Message(b"E", b"\0\x00\x00\x00\x00")
S = Message(b"S", b"")


def build(sess, msgs, be):
    steps = sess._analyze(msgs)
    return sess._build_extended(steps, be)


def types(out):
    return [m.type for m in out]


def pname_of(name, sql, oids=()):
    return backend_statement_name(parse_parse(P(name, sql, oids).payload))


def stmt_in_bind(msg):
    return msg.payload.split(b"\0")[1]


def test_fresh_parse_bind_execute_is_renamed_not_injected():
    sess = session()
    out, parse_q, close_q = build(sess, [P(b"_pg3_0", b"select 1"), B(b"_pg3_0"), E, S], backend())
    pn = pname_of(b"_pg3_0", b"select 1")
    assert types(out) == [b"P", b"B", b"E", b"S"]
    assert out[0].payload.startswith(pn + b"\0")
    assert stmt_in_bind(out[1]) == pn
    assert list(parse_q) == [(False, pn)] and not close_q


def test_bind_only_is_preceded_by_an_injected_parse_when_backend_lacks_it():
    sess = session()
    build(sess, [P(b"s", b"select 1"), S], backend())            # client prepares "s"
    out, parse_q, _ = build(sess, [B(b"s"), E, S], backend())     # different backend, no statement
    pn = pname_of(b"s", b"select 1")
    assert types(out) == [b"P", b"B", b"E", b"S"]
    assert out[0].payload.startswith(pn + b"\0")
    assert list(parse_q) == [(True, pn)]                          # its ParseComplete is swallowed


def test_no_injection_when_the_backend_already_has_the_statement():
    sess = session()
    build(sess, [P(b"s", b"select 1"), S], backend())
    pn = pname_of(b"s", b"select 1")
    out, parse_q, _ = build(sess, [B(b"s"), E, S], backend({pn}))
    assert types(out) == [b"B", b"E", b"S"] and not parse_q


def test_describe_statement_also_triggers_injection():
    sess = session()
    build(sess, [P(b"s", b"select 1"), S], backend())
    out, parse_q, _ = build(sess, [D(b"S", b"s"), S], backend())
    assert types(out) == [b"P", b"D", b"S"] and list(parse_q)[0][0] is True
    assert out[1].payload == b"S" + pname_of(b"s", b"select 1") + b"\0"


def test_parse_of_a_name_the_backend_already_has_closes_it_first():
    sess = session()
    pn = pname_of(b"s", b"select 1")
    out, parse_q, close_q = build(sess, [P(b"s", b"select 1"), B(b"s"), E, S], backend({pn}))
    assert types(out) == [b"C", b"P", b"B", b"E", b"S"]
    assert list(close_q) == [(True, pn)]          # CloseComplete swallowed
    assert list(parse_q) == [(False, pn)]         # the client's own ParseComplete is delivered


def test_same_client_name_different_sql_never_collides():
    a, b = session(), session()
    out_a, _, _ = build(a, [P(b"_pg3_0", b"select 1"), S], backend())
    out_b, _, _ = build(b, [P(b"_pg3_0", b"select 2"), S], backend())
    assert out_a[0].payload.split(b"\0")[0] != out_b[0].payload.split(b"\0")[0]


def test_same_sql_different_client_names_share_one_backend_statement():
    a, b = session(), session()
    out_a, _, _ = build(a, [P(b"x", b"select 1"), S], backend())
    out_b, _, _ = build(b, [P(b"y", b"select 1"), S], backend())
    assert out_a[0].payload.split(b"\0")[0] == out_b[0].payload.split(b"\0")[0]


def test_pipeline_of_binds_parses_once():
    sess = session()
    out, parse_q, _ = build(sess, [P(b"s", b"insert into t values ($1)", (23,)),
                                   B(b"s"), E, B(b"s"), E, B(b"s"), E, S], backend())
    assert types(out).count(b"P") == 1 and len(parse_q) == 1


def test_unnamed_statement_in_same_cycle_is_forwarded_as_is():
    sess = session()
    out, parse_q, _ = build(sess, [P(b"", b"select 1"), B(b""), E, S], backend())
    assert types(out) == [b"P", b"B", b"E", b"S"]
    assert out[0].payload.startswith(b"\0select 1\0") and list(parse_q) == [(False, None)]


def test_unnamed_bind_in_a_later_cycle_re_sends_the_parse():
    sess = session()
    build(sess, [P(b"", b"select 1"), S], backend())
    out, parse_q, _ = build(sess, [B(b""), E, S], backend())
    assert types(out) == [b"P", b"B", b"E", b"S"]
    assert out[0].payload.startswith(b"\0select 1\0") and list(parse_q) == [(True, None)]


def test_close_statement_is_renamed_and_forgotten():
    sess = session()
    build(sess, [P(b"s", b"select 1"), S], backend())
    pn = pname_of(b"s", b"select 1")
    out, _, close_q = build(sess, [C(b"S", b"s"), S], backend({pn}))
    assert out[0].payload == b"S" + pn + b"\0"
    assert list(close_q) == [(False, pn)]
    assert b"s" not in sess.prepared


def test_portal_describe_and_close_pass_through_untouched():
    sess = session()
    out, parse_q, close_q = build(sess, [D(b"P", b"p1"), C(b"P", b"p1"), S], backend())
    assert out[0].payload == b"Pp1\0" and out[1].payload == b"Pp1\0"
    assert not parse_q and list(close_q) == [(False, None)]


def test_bind_to_an_unknown_statement_is_forwarded_so_the_backend_reports_the_error():
    sess = session()
    msg = B(b"nope")
    out, parse_q, _ = build(sess, [msg, E, S], backend())
    assert out[0].payload == msg.payload and not parse_q


def test_param_types_are_part_of_statement_identity():
    assert pname_of(b"s", b"select $1", (23,)) != pname_of(b"s", b"select $1", (25,))