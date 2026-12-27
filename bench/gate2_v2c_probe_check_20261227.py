import time
import psycopg
from statistics import median

dsn = "host=127.0.0.1 port=5434 dbname=app user=postgres password=postgres"
values = []

with psycopg.connect(dsn, autocommit=True) as conn:
    for _ in range(30):
        start = time.perf_counter_ns()
        conn.execute("SELECT id FROM accounts WHERE id=1").fetchone()
        values.append((time.perf_counter_ns() - start) / 1e6)
        time.sleep(0.2)

print("SAMPLES:", len(values))
print("MEDIAN MS:", round(median(values), 3))
print("MIN MS:", round(min(values), 3))
print("MAX MS:", round(max(values), 3))
