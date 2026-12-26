import pytest
from hypothesis import given, strategies as st

from proxy.lag.lsn import format_lsn, parse_lsn


def test_parse_known_values():
    assert parse_lsn("0/0") == 0
    assert parse_lsn("0/16B3748") == 0x16B3748
    assert parse_lsn("1/0") == 1 << 32
    assert parse_lsn("A/FF") == (0xA << 32) | 0xFF


def test_parse_is_case_insensitive_and_trims():
    assert parse_lsn("0/ab") == parse_lsn("0/AB") == parse_lsn(" 0/AB\n")


def test_format_known_values():
    assert format_lsn(0) == "0/0"
    assert format_lsn(0x16B3748) == "0/16B3748"
    assert format_lsn((1 << 32) | 5) == "1/5"


@given(st.integers(min_value=0, max_value=(1 << 64) - 1))
def test_roundtrip(n):
    assert parse_lsn(format_lsn(n)) == n


@given(st.integers(0, (1 << 64) - 1), st.integers(0, (1 << 64) - 1))
def test_numeric_order_matches_lsn_order(a, b):
    assert (a < b) == (parse_lsn(format_lsn(a)) < parse_lsn(format_lsn(b)))


@pytest.mark.parametrize("bad", ["", "abc", "1/", "/1", "1", "g/1", "123456789/0", "0/123456789", "1/2/3"])
def test_parse_rejects_garbage(bad):
    with pytest.raises(ValueError):
        parse_lsn(bad)


@pytest.mark.parametrize("bad", [-1, 1 << 64])
def test_format_rejects_out_of_range(bad):
    with pytest.raises(ValueError):
        format_lsn(bad)