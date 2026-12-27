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

BASELINE = OUT / "gate2_v2_unloaded_probe_20261227.csv"
SUMMARY = OUT / "gate2_v2_calibration_B_20261227.csv"

def stamp():
    return datetime.now().astimezone().isoformat()

def percentile(values, p):
    values = sorted(values)
    return values[max(0, math.ceil(p * len(values)) - 1)]

def save(path, header, rows):
    with path.open("x", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    print("SAVED:", path)

if not BASELINE.exists():
    raise SystemExit(f"STOP: required existing baseline missing: {BASELINE}")

with BASELINE.open(newline="", encoding="utf-8") as f:
    baseline_rows = list(csv.DictReader(f))

baseline_values = [
    float(r["latency_ms"]) for r in baseline_rows
    if r["latency_ms"] and not r["error"]
]
if len(baseline_values) < 20:
    raise SystemExit("STOP: existing unloaded baseline has fewer than 20 valid samples")

baseline_median = median(baseline_values)
print("REUSING UNLOADED BASELINE:", BASELINE)
print("BASELINE SAMPLES:", len(baseline_values))
print("BASELINE MEDIAN MS:", round(baseline_median, 3))
print("NO PROXY TRAFFIC WILL BE GENERATED")

summary = []

def run_trial(n, trial):
    prefix = f"gate2_v2B_N{n}_R{trial}_20261227"
    paths = [
        OUT / f"{prefix}_direct.csv",
        OUT / f"{prefix}_probe.csv",
        OUT / f"{prefix}_cpu.csv",
    ]
    for path in paths:
        if path.exists():
            raise SystemExit(f"STOP: preserving existing file: {path}")

    print(f"\n===== N={n}, TRIAL={trial}/3 =====")

    ready = threading.Barrier(n + 1)
    stop = threading.Event()
    lock = threading.Lock()
    direct_rows, probe_rows, cpu_rows, cpu_errors = [], [], [], []

    def worker(worker_id):
        try:
            with psycopg.connect(DSN, autocommit=True) as conn:
                ready.wait(timeout=60)
                while not stop.is_set():
                    started = time.perf_counter_ns()
                    error = ""
                    try:
                        conn.execute(SQL).fetchall()
                    except Exception as exc:
                        error = repr(exc)
                    with lock:
                        direct_rows.append([
                            worker_id, stamp(),
                            round((time.perf_counter_ns() - started) / 1e6, 3),
                            error
                        ])
        except Exception as exc:
            with lock:
                direct_rows.append([worker_id, stamp(), "", repr(exc)])

    def probe_worker():
        try:
            with psycopg.connect(DSN, autocommit=True) as conn:
                while not stop.is_set():
                    started = time.perf_counter_ns()
                    error = ""
                    try:
                        conn.execute(PROBE_SQL).fetchone()
                    except Exception as exc:
                        error = repr(exc)
                    with lock:
                        probe_rows.append([
                            stamp(),
                            round((time.perf_counter_ns() - started) / 1e6, 3),
                            error
                        ])
                    stop.wait(0.5)
        except Exception as exc:
            with lock:
                probe_rows.append([stamp(), "", repr(exc)])

    def cpu_worker():
        cmd = [
            "docker", "exec", "pgpilot-pg-replica1-1", "sh", "-c",
            "i=0; while [ $i -lt 130 ]; do "
            "awk '/^usage_usec / {print $2}' /sys/fs/cgroup/cpu.stat; "
            "echo END_SAMPLE; i=$((i+1)); sleep 0.5; done"
        ]
        try:
            proc = subprocess.Popen(
                cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True, bufsize=1
            )
            previous = None
            for line in proc.stdout:
                line = line.strip()
                if line == "END_SAMPLE" or not line.isdigit():
                    continue
                now = time.monotonic()
                usage = int(line)
                cpu = ""
                if previous is not None:
                    old_time, old_usage = previous
                    elapsed = now - old_time
                    if elapsed > 0:
                        cpu = round((usage - old_usage) / (elapsed * 10000), 2)
                with lock:
                    cpu_rows.append([stamp(), cpu, usage])
                previous = (now, usage)
            proc.wait()
            if proc.returncode:
                cpu_errors.append(proc.stderr.read())
        except Exception as exc:
            cpu_errors.append(repr(exc))

    with ThreadPoolExecutor(max_workers=n + 2) as pool:
        worker_futures = [pool.submit(worker, i) for i in range(n)]

        try:
            ready.wait(timeout=60)
        except threading.BrokenBarrierError:
            stop.set()
            raise SystemExit("STOP: not all direct-load connections started")

        start_wall = stamp()
        start_dt = datetime.fromisoformat(start_wall)

        cpu_future = pool.submit(cpu_worker)
        probe_future = pool.submit(probe_worker)

        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            time.sleep(0.05)

        end_wall = stamp()
        end_dt = datetime.fromisoformat(end_wall)
        stop.set()

        for future in worker_futures:
            future.result()
        probe_future.result(timeout=20)
        cpu_future.result(timeout=90)

    valid_direct = [
        r for r in direct_rows
        if r[2] != "" and not r[3]
        and start_dt <= datetime.fromisoformat(r[1]) <= end_dt
    ]
    direct_errors = [
        r for r in direct_rows
        if r[3] and start_dt <= datetime.fromisoformat(r[1]) <= end_dt
    ]
    valid_probe = [
        r for r in probe_rows
        if r[1] != "" and not r[2]
        and start_dt <= datetime.fromisoformat(r[0]) <= end_dt
    ]
    valid_cpu = [
        float(r[1]) for r in cpu_rows
        if r[1] != ""
        and start_dt <= datetime.fromisoformat(r[0]) <= end_dt
    ]

    save(paths[0], ["worker", "timestamp", "latency_ms", "error"], direct_rows)
    save(paths[1], ["timestamp", "latency_ms", "error"], probe_rows)
    save(paths[2], ["timestamp", "cpu_percent_of_one_cpu", "usage_usec"], cpu_rows)

    probe_values = [r[1] for r in valid_probe]
    cpu_median = median(valid_cpu) if valid_cpu else None
    probe_median = median(probe_values) if probe_values else None

    enough = len(valid_cpu) >= 60 and len(valid_probe) >= 20
    passed = (
        enough
        and cpu_median >= 95
        and probe_median >= 8.913
        and len(direct_errors) == 0
        and not cpu_errors
    )

    print("WINDOW:", start_wall, "to", end_wall)
    print("DIRECT COMPLETED:", len(valid_direct))
    print("DIRECT ERRORS:", len(direct_errors))
    print("PROBE SAMPLES:", len(valid_probe))
    print("PROBE MEDIAN MS:",
          round(probe_median, 3) if probe_median is not None else "N/A")
    print("CPU SAMPLES:", len(valid_cpu))
    print("CPU MEDIAN:",
          round(cpu_median, 2) if cpu_median is not None else "N/A")
    print("CPU ERRORS:", cpu_errors)
    print("TRIAL PASS:", passed)

    summary.append([
        n, trial, start_wall, end_wall,
        len(valid_cpu), round(cpu_median, 3) if cpu_median is not None else "",
        len(valid_probe), round(probe_median, 3) if probe_median is not None else "",
        round(probe_median / baseline_median, 3) if probe_median is not None else "",
        len(valid_direct), len(direct_errors), int(passed)
    ])
    return passed

selected_n = None

for n in (8, 16, 32):
    print(f"\n######## N={n}: THREE 60-SECOND TRIALS ########")
    results = [run_trial(n, trial) for trial in (1, 2, 3)]

    n_rows = [r for r in summary if r[0] == n]
    probe_medians = [r[7] for r in n_rows if r[7] != ""]

    all_pass = (
        len(results) == 3
        and all(results)
        and len(probe_medians) == 3
        and min(probe_medians) >= 15
    )

    print(f"N={n} QUALIFIES:", all_pass)
    if all_pass:
        selected_n = n
        break

save(
    SUMMARY,
    ["N", "trial", "start", "end", "cpu_samples", "cpu_median",
     "probe_samples", "probe_median_ms", "probe_vs_unloaded",
     "direct_completed", "direct_errors", "trial_pass"],
    summary
)

print("\nCALIBRATION SUMMARY:", SUMMARY)
if selected_n is None:
    print("NO N QUALIFIED. STOP. DO NOT RUN PILOTS.")
else:
    print("SELECTED N:", selected_n)
    print("FREEZE N. DO NOT START PILOTS UNTIL REVIEWED.")
