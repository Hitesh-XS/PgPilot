"""Which SQL functions are safe to run on a replica (and to cache).

Policy (from the README): volatile and unknown functions are primary-only.
So this is an ALLOWLIST of known read-only, non-volatile built-ins. Anything not
listed, including every user-defined function, forces the primary.
"""
from __future__ import annotations

SAFE_FUNCTIONS: frozenset[str] = frozenset("""
count sum avg min max array_agg string_agg bool_and bool_or every
json_agg jsonb_agg json_object_agg jsonb_object_agg
stddev stddev_pop stddev_samp variance var_pop var_samp
percentile_cont percentile_disc mode corr covar_pop covar_samp
row_number rank dense_rank ntile lag lead first_value last_value nth_value
cume_dist percent_rank

lower upper initcap length char_length character_length octet_length bit_length
substr substring trim ltrim rtrim btrim replace concat concat_ws left right
position strpos split_part regexp_replace regexp_match regexp_matches
regexp_split_to_array regexp_split_to_table lpad rpad repeat reverse translate
ascii chr md5 encode decode quote_ident quote_literal format starts_with

abs ceil ceiling floor round trunc mod power sqrt cbrt exp ln log log10 sign
div degrees radians pi sin cos tan atan atan2 width_bucket

now transaction_timestamp statement_timestamp date_trunc date_part extract age
to_char to_date to_timestamp to_number make_date make_time make_timestamp
make_interval justify_days justify_hours justify_interval isfinite date timezone

json_build_object jsonb_build_object json_build_array jsonb_build_array
json_extract_path json_extract_path_text jsonb_extract_path jsonb_extract_path_text
jsonb_array_elements jsonb_array_elements_text json_array_elements
json_array_elements_text jsonb_each jsonb_each_text json_each json_each_text
jsonb_typeof json_typeof jsonb_array_length json_array_length jsonb_object_keys
jsonb_pretty to_json to_jsonb row_to_json jsonb_path_query jsonb_path_exists
jsonb_strip_nulls

array_length array_to_string string_to_array unnest generate_series cardinality
array_position array_positions array_dims array_lower array_upper array_cat
array_append array_prepend array_remove array_replace

to_tsvector to_tsquery plainto_tsquery phraseto_tsquery websearch_to_tsquery
ts_rank ts_rank_cd ts_headline setweight

num_nonnulls num_nulls
""".split())

# Functions that change or depend on per-session state: they force the primary AND
# the session must stay on the same backend afterwards.
SESSION_STATE_FUNCTIONS: frozenset[str] = frozenset({
    "nextval", "currval", "lastval", "setval", "set_config",
})

ADVISORY_PREFIXES = ("pg_advisory_", "pg_try_advisory_")


def is_safe(schema: str | None, name: str) -> bool:
    """schema is None for unqualified calls. Only pg_catalog-qualified names are trusted."""
    if schema is not None and schema != "pg_catalog":
        return False
    return name in SAFE_FUNCTIONS


def pins_session(name: str) -> bool:
    return name in SESSION_STATE_FUNCTIONS or name.startswith(ADVISORY_PREFIXES)