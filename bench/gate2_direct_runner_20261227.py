import csv
import math
import os
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from statistics import median

import psycopg

RUN = os.environ["GATE2_RUN_ID"]
DSN = "host=127.0.0.1 port=5434 dbname=app user=postgres password=postgres"
SQL = """SELECT account_id, sum(amount) FROM orders
         GROUP BY account_id ORDER BY 2 DESC LIMIT 20"""
PROBE_SQL = "SELECT id FROM accounts WHERE id=1"
RATE, DURATION, WORKERS = 2, 30, 12

def stamp():
    return datetime.now().astimezone().isoformat()

def percentile(values, p):
    values = sorted(values)
    return values[max(0, math.ceil(p * len(values)) - 1)]

def probes(count):
    result = []
    with psycopg.connect(DSN, autocommit=True) as c:
        for _ in range(count):
            t = time.perf_counter_ns()
            error = ""
            try:
                c.execute(PROBE_SQL).fetchone()
            except Exception as e:
                error = repr(e)
            result.append([stamp(), round((time.perf_counter_ns()-t)/1e6, 3), error])
            time.sleep(0.15)
    return result

# Establish connections and collect the unloaded baseline first.
before = probes(10)

cpu_rows = []
cpu_errors = []

def sample_cpu():
    cmd = [
        "docker", "exec", "pgpilot-pg-replica1-1", "sh", "-c",
        "i=0; while [ $i -lt 36 ]; do "
        "cat /sys/fs/cgroup/cpu.stat; "
        "echo END_SAMPLE; i=$((i+1)); sleep 1; done"
    ]
    try:
        p = subprocess.Popen(cmd, stdout=subprocess.PIPE,
                             stderr=subprocess.PIPE, text=True, bufsize=1)
        previous = None
        while True:
            block = []
            for line in p.stdout:
                line = line.strip()
                if line == "END_SAMPLE":
                    break
                block.append(line)
            else:
                break

            usage_line = next((x for x in block if x.startswith("usage_usec ")), None)
            if not usage_line:
                continue

            now = time.monotonic()
            usage = int(usage_line.split()[1])
            cpu = ""
            if previous:
                old_time, old_usage = previous
                cpu = round((usage-old_usage)/((now-old_time)*10000), 2)
            cpu_rows.append([stamp(), cpu, usage])
            previous = (now, usage)

        p.wait()
        if p.returncode:
            cpu_errors.append(p.stderr.read())
    except Exception as e:
        cpu_errors.append(repr(e))

stop = threading.Event()
during = []

def probe_loop():
    with psycopg.connect(DSN, autocommit=True) as c:
        while not stop.is_set():
            t = time.perf_counter_ns()
            error = ""
            try:
                c.execute(PROBE_SQL).fetchone()
            except Exception as e:
                error = repr(e)
            during.append([stamp(), round((time.perf_counter_ns()-t)/1e6, 3), error])
            stop.wait(2)

cpu_thread = threading.Thread(target=sample_cpu, daemon=True)
probe_thread = threading.Thread(target=probe_loop, daemon=True)
cpu_thread.start()
probe_thread.start()

results = []
skipped = 0
interval = 1 / RATE
start_mono = time.monotonic()
start_wall = datetime.now().astimezone()
next_arrival = start_mono

def load_query(offset):
    t = time.perf_counter_ns()
    error = ""
    try:
        with psycopg.connect(DSN, autocommit=True) as c:
            c.execute(SQL).fetchall()
    except Exception as e:
        error = repr(e)
    return [round(offset, 4), stamp(),
            round((time.perf_counter_ns()-t)/1e6, 3), error]

with ThreadPoolExecutor(max_workers=WORKERS) as pool:
    futures = []
    while time.monotonic() < start_mono + DURATION:
        now = time.monotonic()
        while next_arrival <= now and next_arrival < start_mono + DURATION:
            pending = sum(not f.done() for f in futures)
            if pending < WORKERS * 2:
                futures.append(pool.submit(load_query, next_arrival-start_mono))
            else:
                skipped += 1
            next_arrival += interval
        time.sleep(0.002)
    results = [f.result() for f in futures]

end_wall = datetime.now().astimezone()
stop.set()
probe_thread.join(timeout=5)
cpu_thread.join(timeout=45)
after = probes(10)

def write_csv(suffix, header, rows):
    path = Path(f"bench/gate2_{RUN}_{suffix}.csv")
    with path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    print("FILE:", path)

write_csv("direct", ["scheduled_offset_s","timestamp","latency_ms","error"], results)
write_csv("probe_before", ["timestamp","latency_ms","error"], before)
write_csv("probe_during", ["timestamp","latency_ms","error"], during)
write_csv("probe_after", ["timestamp","latency_ms","error"], after)
write_csv("cpu", ["timestamp","cpu_percent","usage_usec"], cpu_rows)

load_times = [datetime.fromisoformat(r[1]) for r in results]
cpu_window = [
    float(r[1]) for r in cpu_rows if r[1] != ""
    and load_times and load_times[0] <= datetime.fromisoformat(r[0]) <= load_times[-1]
]
valid = [r[2] for r in results if not r[3]]

print("RUN:", RUN)
print("LOAD WINDOW:", start_wall.isoformat(), "to", end_wall.isoformat())
print("DIRECT:", len(results), "SKIPPED:", skipped, "ERRORS:", len(results)-len(valid))
if valid:
    print("DIRECT P50/P95/P99 ms:",
          *(round(percentile(valid,p),3) for p in (.50,.95,.99)))
print("CPU SAMPLES:", len(cpu_rows), "IN LOAD WINDOW:", len(cpu_window))
if cpu_window:
    print("CPU MEDIAN/MIN/MAX:",
          round(median(cpu_window),2), round(min(cpu_window),2), round(max(cpu_window),2))
print("PROBE BEFORE P50:", round(median([r[1] for r in before]),3))
print("PROBE DURING P50:", round(median([r[1] for r in during]),3) if during else "none")
print("PROBE AFTER P50:", round(median([r[1] for r in after]),3))
print("CPU ERRORS:", cpu_errors)
