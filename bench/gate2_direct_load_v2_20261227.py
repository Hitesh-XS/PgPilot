import csv, statistics, subprocess, threading, time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import psycopg

DSN = "host=127.0.0.1 port=5434 dbname=app user=postgres password=postgres"
SQL = """SELECT account_id, sum(amount) FROM orders
         GROUP BY account_id ORDER BY 2 DESC LIMIT 20"""
RATE, DURATION, WORKERS = 12, 30, 12
local = threading.local()
results, cpu_rows, probe_rows = [], [], []
stop = threading.Event()

def conn():
    if not hasattr(local, "conn"):
        local.conn = psycopg.connect(DSN, autocommit=True)
    return local.conn

def load_query(offset):
    t = time.perf_counter_ns()
    error = ""
    try:
        conn().execute(SQL).fetchall()
    except Exception as e:
        error = repr(e)
    return [round(offset, 4), datetime.now().astimezone().isoformat(),
            round((time.perf_counter_ns()-t)/1e6, 3), error]

def cpu_sampler():
    p = subprocess.Popen(
        ["docker", "stats", "--format", "{{.CPUPerc}}",
         "pgpilot-pg-replica1-1"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, bufsize=1
    )
    try:
        while not stop.is_set():
            line = p.stdout.readline()
            if not line:
                break
            try:
                cpu_rows.append([
                    datetime.now().astimezone().isoformat(),
                    float(line.strip().replace("%", ""))
                ])
            except ValueError:
                pass
    finally:
        p.terminate()
        p.wait(timeout=5)

def probe_during_load():
    with psycopg.connect(DSN, autocommit=True) as c:
        while not stop.is_set():
            t = time.perf_counter_ns()
            try:
                c.execute("SELECT id FROM accounts WHERE id=1").fetchone()
                ms = (time.perf_counter_ns()-t)/1e6
                probe_rows.append([
                    datetime.now().astimezone().isoformat(), round(ms, 3), ""
                ])
            except Exception as e:
                probe_rows.append([
                    datetime.now().astimezone().isoformat(), 0, repr(e)
                ])
            stop.wait(2)

# Warm the probe connection before the measured window.
with psycopg.connect(DSN, autocommit=True) as c:
    for _ in range(5):
        c.execute("SELECT id FROM accounts WHERE id=1").fetchone()

cpu_thread = threading.Thread(target=cpu_sampler, daemon=True)
probe_thread = threading.Thread(target=probe_during_load, daemon=True)
cpu_thread.start()
probe_thread.start()

futures, skipped = [], 0
interval = 1 / RATE
start = time.monotonic()
next_arrival = start

with ThreadPoolExecutor(max_workers=WORKERS) as pool:
    while time.monotonic() < start + DURATION:
        now = time.monotonic()
        while next_arrival <= now and next_arrival < start + DURATION:
            pending = sum(not f.done() for f in futures)
            if pending < WORKERS * 2:
                futures.append(pool.submit(load_query, next_arrival-start))
            else:
                skipped += 1
            next_arrival += interval
        time.sleep(0.002)
    results = [f.result() for f in futures]

stop.set()
cpu_thread.join(timeout=5)
probe_thread.join(timeout=5)

def percentile(values, p):
    values = sorted(values)
    return values[max(0, __import__("math").ceil(p*len(values))-1)]

with open("bench/gate2_tune_12qps_raw_20261227.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["scheduled_offset_s", "timestamp", "latency_ms", "error"])
    w.writerows(results)

with open("bench/gate2_tune_12qps_cpu_20261227.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["timestamp", "cpu_percent"])
    w.writerows(cpu_rows)

with open("bench/gate2_tune_12qps_probe_20261227.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["timestamp", "latency_ms", "error"])
    w.writerows(probe_rows)

valid = [x[2] for x in results if not x[3]]
cpu = [x[1] for x in cpu_rows]
probes = [x[1] for x in probe_rows if not x[2]]

print("RATE:", RATE, "QPS; DURATION:", DURATION, "s; WORKERS:", WORKERS)
print("COMPLETED:", len(results), "SKIPPED:", skipped,
      "ERRORS:", len(results)-len(valid))
if valid:
    print("LOAD P50/P95/P99 ms:",
          *(round(percentile(valid, p), 3) for p in (.50, .95, .99)))
if cpu:
    print("CPU SAMPLES:", len(cpu), "MEDIAN/MIN/MAX:",
          round(statistics.median(cpu), 1), round(min(cpu), 1), round(max(cpu), 1))
if probes:
    print("PROBE DURING LOAD samples:", len(probes),
          "P50/P95 ms:", round(percentile(probes, .50), 3),
          round(percentile(probes, .95), 3))
print("FILES: gate2_tune_12qps_{raw,cpu,probe}_20261227.csv")
