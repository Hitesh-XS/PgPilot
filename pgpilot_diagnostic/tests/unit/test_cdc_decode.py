from cdc.decode import parse_transaction, split_transactions


def tx(*lines):
    return parse_transaction(list(lines))


def test_single_insert():
    cs = tx("table public.accounts: INSERT: id[integer]:1 v[text]:'a'")
    assert cs.tables == {"public.accounts"} and cs.truncated == frozenset()


def test_multiple_tables_in_one_transaction():
    cs = tx("table public.accounts: INSERT: id[integer]:1",
            "table public.orders: UPDATE: id[integer]:2",
            "table audit.log: DELETE: id[integer]:3")
    assert cs.tables == {"public.accounts", "public.orders", "audit.log"}


def test_same_table_twice_is_one_entry():
    cs = tx("table public.accounts: INSERT: id[integer]:1",
            "table public.accounts: UPDATE: id[integer]:1")
    assert cs.tables == {"public.accounts"}


def test_truncate_is_tracked_separately():
    cs = tx("table public.accounts: TRUNCATE: (no-flags)")
    assert cs.tables == {"public.accounts"} and cs.truncated == {"public.accounts"}


def test_truncate_and_insert_of_different_tables():
    cs = tx("table public.a: TRUNCATE: (no-flags)", "table public.b: INSERT: id[integer]:1")
    assert cs.tables == {"public.a", "public.b"} and cs.truncated == {"public.a"}


def test_quoted_identifiers_with_dots_and_spaces():
    cs = tx('table public."My Table": INSERT: id[integer]:1')
    assert cs.tables == {"public.My Table"}


def test_quoted_identifier_with_embedded_quote():
    cs = tx('table public."Weird""Name": INSERT: id[integer]:1')
    assert cs.tables == {'public.Weird"Name'}


def test_quoted_schema_name():
    cs = tx('table "My Schema".accounts: INSERT: id[integer]:1')
    assert cs.tables == {"My Schema.accounts"}


def test_values_containing_the_word_table_are_not_confused():
    cs = tx("table public.accounts: INSERT: id[integer]:1 v[text]:'table public.other: INSERT'")
    assert cs.tables == {"public.accounts"}


def test_empty_transaction():
    assert tx().tables == frozenset()


def test_non_dml_lines_are_ignored():
    cs = tx("some unrelated log line", "table public.accounts: INSERT: id[integer]:1")
    assert cs.tables == {"public.accounts"}


def test_split_transactions_groups_by_begin_commit():
    lines = ["BEGIN", "table public.a: INSERT: id[integer]:1", "COMMIT",
             "BEGIN", "table public.b: INSERT: id[integer]:2", "COMMIT"]
    out = split_transactions(lines)
    assert len(out) == 2
    assert parse_transaction(out[0][1]).tables == {"public.a"}
    assert parse_transaction(out[1][1]).tables == {"public.b"}