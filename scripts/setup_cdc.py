"""One-time setup: the DDL event trigger, run once per database.

    python scripts/setup_cdc.py
"""
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import psycopg
from dotenv import load_dotenv

from cdc.ddl import SCHEMA_SQL

load_dotenv()


def main() -> None:
    dsn = (f"host={os.getenv('PRIMARY_HOST', '127.0.0.1')} "
           f"port={os.getenv('PRIMARY_PORT', 5433)} dbname=app user=postgres "
           f"password={os.getenv('PG_PASSWORD', 'postgres')}")
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(SCHEMA_SQL)
    print("CDC event trigger and pgpilot.ddl_log are set up.")


if __name__ == "__main__":
    main()