import csv
import math
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from statistics import median

import psycopg

DSN = "host=127.0.0.1 port=5434 dbname=app user=postgres password=postgres"
SQL = """SELECT account_id, sum(amount) FROM orders
         GROUP BY account_id ORDER BY 2 DESC LIMIT 20"""
PROBE_SQL = "SELECT id FROM accounts WHERE id=1"
OUT = Path("bench")
OUT.mkdir(exist_ok=True)

def stamp():
    return datetime.now().astimezone().isoformat()

def pct(values, p):
    values = sorted(values)
    return values[max(0, math.ceil(p * len(values)) - 1)]

def save(name, header, rows):
    path = OUT / name
    with path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    print("FILE:", path)

print("UNLOADED PROBE BASELINE")
baseline = []
with psycopg.connect(DSN, autocommit=True) as c:
    for _ in range(30):
        t = time.perf_counter_ns()
        error = ""
        try:
            c.execute(PROBE_SQL).fetchone()
        except Exception as e:
            error = repr(e)
        baseline.append([stamp(), round((time.perf_counter_ns()-t)/1e6, 3), error])
        time.sleep(0.1)

base_values = [r[1] for r in baseline if not r[2]]
if len(base_values) < 20:
    raise SystemExit("STOP: fewer than 20 valid unloaded probe samples")

base_median = median(base_values)
save("gate2_closed_unloaded_probe_20261227.csv",
     ["timestamp", "latency_ms", "error"], baseline)
print("UNLOADED PROBE SAMPLES:", len(base_values))
print("UNLOADED PROBE MEDIAN MS:", round(base_median, 3))

for n in (1, 2, 4):
    print(f"\n===== CLOSED-LOOP CALIBRATION N={n} =====")
    ready = threading.Barrier(n + 1)
    stop = threading.Event()
    lock = threading.Lock()
    direct_rows = []
    probe_rows = []
    cpu_rows = []
    cpu_errors = []

    def worker(worker_id):
        try:
            with psycopg.connect(DSN, autocommit=True) as c:
                ready.wait()
                while not stop.is_set():
                    t = time.perf_counter_ns()
                    error = ""
                    try:
                        c.execute(SQL).fetchall()
                    except Exception as e:
                        error = repr(e)
                    row = [worker_id, stamp(),
                           round((time.perf_counter_ns()-t)/1e6, 3), error]
                    with lock:
                        direct_rows.append(row)
        except Exception as e:
            with lock:
                direct_rows.append([worker_id, stamp(), "", repr(e)])

    def probe_worker():
        try:
            with psycopg.connect(DSN, autocommit=True) as c:
                while not stop.is_set():
                    t = time.perf_counter_ns()
                    error = ""
                    try:
                        c.execute(PROBE_SQL).fetchone()
                    except Exception as e:
                        error = repr(e)
                    with lock:
                        probe_rows.append([
                            stamp(),
                            round((time.perf_counter_ns()-t)/1e6, 3),
                            error
                        ])
                    stop.wait(0.5)
        except Exception as e:
            probe_rows.append([stamp(), "", repr(e)])

    def cpu_worker():
        cmd = [
            "docker", "exec", "pgpilot-pg-replica1-1", "sh", "-c",
            "i=0; while [ $i -lt 75 ]; do "
            "awk '/^usage_usec / {print $2}' /sys/fs/cgroup/cpu.stat; "
            "echo END_SAMPLE; i=$((i+1)); sleep 1; done"
        ]
        try:
            p = subprocess.Popen(cmd, stdout=subprocess.PIPE,
                                 stderr=subprocess.PIPE, text=True,
                                 bufsize=1)
            previous = None
            for line in p.stdout:
                line = line.strip()
                if line == "END_SAMPLE":
                    continue
                if not line.isdigit():
                    continue
                now = time.monotonic()
                usage = int(line)
                cpu = ""
                if previous:
                    old_time, old_usage = previous
                    elapsed = now - old_time
                    if elapsed > 0:
                        cpu = round((usage-old_usage)/(elapsed*10000), 2)
                with lock:
                    cpu_rows.append([stamp(), cpu, usage])
                previous = (now, usage)
            p.wait()
            if p.returncode:
                cpu_errors.append(p.stderr.read())
        except Exception as e:
            cpu_errors.append(repr(e))

    with ThreadPoolExecutor(max_workers=n + 2) as pool:
        worker_futures = [pool.submit(worker, i) for i in range(n)]

        # Wait until every worker has opened its persistent connection.
        ready.wait(timeout=30)
        start = time.monotonic()
        start_wall = stamp()

        cpu_future = pool.submit(cpu_worker)
        probe_future = pool.submit(probe_worker)

        deadline = start + 60
        while time.monotonic() < deadline:
            time.sleep(0.05)

        end_wall = stamp()
        stop.set()

        for f in worker_futures:
            f.result()
        probe_future.result(timeout=20)
        cpu_future.result(timeout=90)

    start_dt = datetime.fromisoformat(start_wall)
    end_dt = datetime.fromisoformat(end_wall)

    valid_direct = [r for r in direct_rows if r[2] != "" and not r[3]]
    valid_probe = [
        r for r in probe_rows if r[1] != "" and not r[2]
        and start_dt <= datetime.fromisoformat(r[0]) <= end_dt
    ]
    valid_cpu = [
        float(r[1]) for r in cpu_rows if r[1] != ""
        and start_dt <= datetime.fromisoformat(r[0]) <= end_dt
    ]

    prefix = f"gate2_closed_N{n}_20261227"
    save(prefix + "_direct.csv",
         ["worker", "timestamp", "latency_ms", "error"], direct_rows)
    save(prefix + "_probe.csv",
         ["timestamp", "latency_ms", "error"], probe_rows)
    save(prefix + "_cpu.csv",
         ["timestamp", "cpu_percent_of_one_cpu", "usage_usec"], cpu_rows)

    direct_lat = [r[2] for r in valid_direct]
    probe_lat = [r[1] for r in valid_probe]

    print("WINDOW:", start_wall, "to", end_wall)
    print("DIRECT COMPLETED:", len(valid_direct),
          "ERRORS:", len(direct_rows)-len(valid_direct))
    if direct_lat:
        print("DIRECT P50/P95/P99 MS:",
              *(round(pct(direct_lat, q), 3) for q in (.50, .95, .99)))
        print("DIRECT THROUGHPUT QPS:", round(len(valid_direct)/60, 3))
    print("PROBE SAMPLES:", len(probe_lat))
    if probe_lat:
        probe_median = median(probe_lat)
        print("PROBE MEDIAN MS:", round(probe_median, 3))
        print("PROBE MULTIPLE OF UNLOADED:",
              round(probe_median/base_median, 3))
    print("CPU SAMPLES:", len(valid_cpu))
    if valid_cpu:
        print("CPU MEDIAN/MIN/MAX:",
              round(median(valid_cpu), 2),
              round(min(valid_cpu), 2),
              round(max(valid_cpu), 2))
    print("CPU ERRORS:", cpu_errors)

print("\nCALIBRATION COMPLETE. No N selected automatically.")
