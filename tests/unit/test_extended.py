import struct

import pytest

from proxy.config import ReplicaConfig, parse_replicas
from proxy.protocol import extended as x
from proxy.protocol.messages import ProtocolError


def parse_payload(name=b"s1", sql=b"select $1", oids=(23,)):
    return name + b"\0" + sql + b"\0" + struct.pack("!H", len(oids)) + b"".join(
        struct.pack("!I", o) for o in oids)


def test_parse_roundtrip():
    payload = parse_payload()
    spec = x.parse_parse(payload)
    assert spec.name == b"s1" and spec.sql == b"select $1"
    assert x.build_parse(spec.name, spec.sql, spec.param_oids).payload == payload


def test_unnamed_statement_and_no_params():
    spec = x.parse_parse(parse_payload(name=b"", sql=b"select 1", oids=()))
    assert spec.name == b"" and spec.param_oids == b"\x00\x00"


@pytest.mark.parametrize("payload", [
    b"s1\0select 1",                                # missing terminator
    b"s1\0select 1\0",                              # missing parameter count
    b"s1\0select 1\0" + struct.pack("!H", 2) + b"\0\0\0\x17",   # count says 2, one given
])
def test_malformed_parse_rejected(payload):
    with pytest.raises(ProtocolError):
        x.parse_parse(payload)


def test_backend_name_is_deterministic_and_content_addressed():
    a = x.parse_parse(parse_payload(name=b"_pg3_0", sql=b"select 1"))
    b = x.parse_parse(parse_payload(name=b"other", sql=b"select 1"))
    c = x.parse_parse(parse_payload(name=b"_pg3_0", sql=b"select 2"))
    d = x.parse_parse(parse_payload(name=b"_pg3_0", sql=b"select 1", oids=(25,)))
    assert x.backend_statement_name(a) == x.backend_statement_name(b)   # same meaning
    assert x.backend_statement_name(a) != x.backend_statement_name(c)   # same name, other SQL
    assert x.backend_statement_name(a) != x.backend_statement_name(d)   # other param types
    assert len(x.backend_statement_name(a)) <= 63                       # Postgres name limit


def bind_payload(portal=b"", stmt=b"s1", tail=b"\x00\x00\x00\x00\x00\x00\x00\x00"):
    return portal + b"\0" + stmt + b"\0" + tail


def test_bind_names_and_rewrite():
    p = bind_payload(portal=b"p", stmt=b"s1")
    assert x.bind_names(p) == (b"p", b"s1")
    rewritten = x.rewrite_bind_statement(p, b"pgp_abc")
    assert x.bind_names(rewritten) == (b"p", b"pgp_abc")
    assert rewritten.endswith(p[-8:])                # the rest of the message is untouched


def test_describe_and_close_targets():
    assert x.target_of(b"Sstmt\0") == (b"S", b"stmt")
    assert x.target_of(b"P\0") == (b"P", b"")
    assert x.rewrite_target(b"Sstmt\0", b"pgp_1") == b"Spgp_1\0"
    with pytest.raises(ProtocolError):
        x.target_of(b"S")


def test_data_row_with_null_and_empty_values():
    payload = struct.pack("!H", 3) + struct.pack("!i", 2) + b"ab" + struct.pack("!i", -1) \
        + struct.pack("!i", 0)
    assert x.parse_data_row(payload) == [b"ab", None, b""]


def test_read_cstr_requires_terminator():
    assert x.read_cstr(b"abc\0def", 0) == (b"abc", 4)
    with pytest.raises(ProtocolError):
        x.read_cstr(b"abc", 0)


# ----------------------------------------------------------------- config

def test_parse_replicas():
    got = parse_replicas("replica1=127.0.0.1:5434, replica2=db2.internal:5435")
    assert got == (ReplicaConfig("replica1", "127.0.0.1", 5434),
                   ReplicaConfig("replica2", "db2.internal", 5435))


def test_parse_replicas_empty_means_passthrough():
    assert parse_replicas("") == () and parse_replicas("  ") == ()


@pytest.mark.parametrize("bad", ["replica1", "replica1=host", "replica1=host:abc",
                                 "a=h:1,a=h:2", "primary=h:1"])
def test_parse_replicas_rejects_bad_input(bad):
    with pytest.raises(ValueError):
        parse_replicas(bad)