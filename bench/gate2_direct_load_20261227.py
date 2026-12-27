import csv
import statistics
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

import psycopg

DSN = "host=127.0.0.1 port=5434 dbname=app user=postgres password=postgres"
SQL = """
SELECT account_id, sum(amount)
FROM orders
GROUP BY account_id
ORDER BY 2 DESC
LIMIT 20
"""
RATE = 10
DURATION = 30
WORKERS = 8
local = threading.local()
results = []

def connection():
    if not hasattr(local, "conn"):
        local.conn = psycopg.connect(DSN, autocommit=True)
    return local.conn

def run_query(scheduled):
    started = time.perf_counter_ns()
    try:
        connection().execute(SQL).fetchall()
        error = ""
    except Exception as exc:
        error = repr(exc)
    elapsed = (time.perf_counter_ns() - started) / 1_000_000
    return {
        "scheduled_offset_s": round(scheduled, 4),
        "timestamp": datetime.now().astimezone().isoformat(),
        "latency_ms": round(elapsed, 3),
        "error": error,
    }

def probe():
    values = []
    with psycopg.connect(DSN, autocommit=True) as conn:
        for _ in range(10):
            start = time.perf_counter_ns()
            conn.execute("SELECT id FROM accounts WHERE id=1").fetchone()
            values.append((time.perf_counter_ns() - start) / 1_000_000)
    return round(statistics.median(values), 3), values

def cpu_sample():
    result = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{.CPUPerc}}",
         "pgpilot-pg-replica1-1"],
        capture_output=True, text=True, check=True
    )
    return float(result.stdout.strip().replace("%", ""))

print("DIRECT PROBE BEFORE (median ms):", probe()[0])

futures = []
cpu_rows = []
dropped = 0
interval = 1 / RATE
start = time.monotonic()
end = start + DURATION
next_arrival = start
next_cpu = start

with ThreadPoolExecutor(max_workers=WORKERS) as pool:
    while time.monotonic() < end:
        now = time.monotonic()

        while next_arrival <= now and next_arrival < end:
            offset = next_arrival - start
            pending = sum(not f.done() for f in futures)
            if pending < WORKERS * 2:
                futures.append(pool.submit(run_query, offset))
            else:
                dropped += 1
            next_arrival += interval

        if now >= next_cpu:
            try:
                cpu_rows.append({
                    "timestamp": datetime.now().astimezone().isoformat(),
                    "cpu_percent": cpu_sample(),
                })
            except Exception as exc:
                print("CPU SAMPLE ERROR:", repr(exc))
            next_cpu += 1

        time.sleep(0.005)

    results = [f.result() for f in futures]

print("DIRECT PROBE AFTER (median ms):", probe()[0])

Path("bench").mkdir(exist_ok=True)
latency_path = "bench/gate2_tune_10qps_raw_20261227.csv"
cpu_path = "bench/gate2_tune_10qps_cpu_20261227.csv"

with open(latency_path, "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=[
        "scheduled_offset_s", "timestamp", "latency_ms", "error"
    ])
    writer.writeheader()
    writer.writerows(results)

with open(cpu_path, "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=["timestamp", "cpu_percent"])
    writer.writeheader()
    writer.writerows(cpu_rows)

valid = [x["latency_ms"] for x in results if not x["error"]]
cpu = [x["cpu_percent"] for x in cpu_rows]

print("\nRATE:", RATE, "queries/sec")
print("DURATION:", DURATION, "seconds")
print("ATTEMPTED:", len(results), "SKIPPED:", dropped)
print("ERRORS:", sum(bool(x["error"]) for x in results))
if valid:
    print("LOAD LATENCY P50/P95/P99 ms:",
          *(round(sorted(valid)[min(int((len(valid)-1)*p), len(valid)-1)], 3)
            for p in (0.50, 0.95, 0.99)))
if cpu:
    print("CPU SAMPLES:", len(cpu))
    print("CPU MEDIAN/MIN/MAX %:",
          round(statistics.median(cpu), 1), round(min(cpu), 1), round(max(cpu), 1))
print("RAW:", latency_path)
print("CPU:", cpu_path)
