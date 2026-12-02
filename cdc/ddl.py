"""Detect schema changes (DDL) the hot path must react to: cache them out entirely.

test_decoding emits no row for DDL itself. We detect it with an event trigger that logs into
a small table, which DOES show up as an ordinary INSERT and is decoded like any other change.
"""
from __future__ import annotations

SCHEMA_SQL = """
create schema if not exists pgpilot;

create table if not exists pgpilot.ddl_log (
    id   bigserial primary key,
    at   timestamptz not null default now(),
    tag  text not null
);

create or replace function pgpilot.log_ddl() returns event_trigger
language plpgsql security definer set search_path = pg_catalog as $$
begin
    insert into pgpilot.ddl_log(tag) values (tg_tag);
end
$$;

do $$
begin
    if not exists (select 1 from pg_event_trigger where evtname = 'pgpilot_ddl') then
        create event trigger pgpilot_ddl on ddl_command_end execute function pgpilot.log_ddl();
    end if;
end
$$;
"""

DDL_LOG_TABLE = "pgpilot.ddl_log"