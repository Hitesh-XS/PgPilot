import csv
import json
import math
import os
import subprocess
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from statistics import median

import psycopg

ROOT = Path.cwd()
OUT = ROOT / "bench"
PREFIX = "gate2_v2_repeat_latency_report_r1"
DSN = "host=127.0.0.1 port=5434 dbname=app user=postgres password=postgres"
SQL = """SELECT account_id, sum(amount) FROM orders
         GROUP BY account_id ORDER BY 2 DESC LIMIT 20"""
PROBE_SQL = "SELECT id FROM accounts WHERE id=1"
CONTAINER = "pgpilot-pg-replica1-1"
ADMIN = "http://127.0.0.1:9197/stats"
EXPECTED_MODE = "latency"
EXPECTED_MODEL_SOURCE = "ml/artifacts/phase3_model_ordered_20261227.json"
BASELINE_MS = 3.138
PROBE_THRESHOLD_MS = 8.913
CPU_THRESHOLD = 95.0
N = 8

files = {
    "raw": OUT / f"{PREFIX}_raw_20261227.csv",
    "direct": OUT / f"{PREFIX}_direct_20261227.csv",
    "probe": OUT / f"{PREFIX}_probe_20261227.csv",
    "cpu": OUT / f"{PREFIX}_cpu_20261227.csv",
    "summary": OUT / f"{PREFIX}_summary_20261227.json",
    "locust_out": OUT / f"{PREFIX}_locust_20261227.log",
    "locust_err": OUT / f"{PREFIX}_locust_error_20261227.log",
}
existing = [str(p) for p in files.values() if p.exists()]
if existing:
    raise SystemExit("STOP: these output files already exist:\n" + "\n".join(existing))

def stamp():
    return datetime.now().astimezone().isoformat()

def pct(values, p):
    values = sorted(values)
    return values[max(0, math.ceil(p * len(values)) - 1)]

def stats():
    req = urllib.request.Request(ADMIN)
    with urllib.request.urlopen(req, timeout=5) as r:
        return json.loads(r.read().decode())

def save_csv(path, header, rows):
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)

OUT.mkdir(exist_ok=True)

# Confirm the proxy is still healthy and correctly configured.
initial_stats = stats()
if initial_stats.get("mode") != "routed":
    raise SystemExit("STOP: proxy is not in routed mode")
model_state = initial_stats.get("model", {})
if EXPECTED_MODE == "ml":
    if not model_state.get("enabled") or not model_state.get("ready"):
        raise SystemExit("STOP: ML model is not enabled and ready")
    if model_state.get("source") != EXPECTED_MODEL_SOURCE:
        raise SystemExit("STOP: unexpected ML model source: " + str(model_state.get("source")))
else:
    if model_state.get("enabled"):
        raise SystemExit("STOP: ML unexpectedly enabled for " + EXPECTED_MODE)

env = os.environ.copy()
env.update({
    "TARGET_PORT": "6437",
    "WORKLOAD_PROFILE": "report",
    "GATE2_RUN_ID": PREFIX,
    "GATE2_RAW_CSV": str(files["raw"]),
})

print("Starting Locust: 8 users, report workload, target port 6437.")
locust_out = files["locust_out"].open("w", encoding="utf-8")
locust_err = files["locust_err"].open("w", encoding="utf-8")
locust = subprocess.Popen(
    [sys.executable, "-m", "locust",
     "-f", "bench/gate2_locustfile_20261227.py",
     "--headless", "-u", "8", "-r", "8", "-t", "140s"],
    cwd=str(ROOT), env=env,
    stdout=locust_out, stderr=locust_err
)

direct_rows = []
probe_rows = []
cpu_rows = []
errors = []
lock = threading.Lock()
stop = threading.Event()
ready = threading.Barrier(N + 1)

def direct_worker(worker_id):
    try:
        with psycopg.connect(DSN, autocommit=True) as conn:
            ready.wait(timeout=30)
            while not stop.is_set():
                started = time.perf_counter_ns()
                error = ""
                try:
                    conn.execute(SQL).fetchall()
                except Exception as e:
                    error = repr(e)
                completed = stamp()
                elapsed = (time.perf_counter_ns() - started) / 1e6
                with lock:
                    direct_rows.append([
                        worker_id, completed, round(elapsed, 3), error
                    ])
    except Exception as e:
        with lock:
            errors.append(f"direct worker {worker_id}: {e!r}")

def probe_worker():
    try:
        with psycopg.connect(DSN, autocommit=True) as conn:
            while not stop.is_set():
                started = time.perf_counter_ns()
                error = ""
                try:
                    conn.execute(PROBE_SQL).fetchone()
                except Exception as e:
                    error = repr(e)
                with lock:
                    probe_rows.append([
                        stamp(),
                        round((time.perf_counter_ns() - started) / 1e6, 3),
                        error
                    ])
                stop.wait(0.5)
    except Exception as e:
        with lock:
            errors.append(f"probe worker: {e!r}")

def cpu_worker():
    cmd = [
        "docker", "exec", CONTAINER, "sh", "-c",
        "while :; do "
        "awk '/^usage_usec / {print $2}' /sys/fs/cgroup/cpu.stat; "
        "sleep 1; done"
    ]
    p = None
    previous = None
    try:
        p = subprocess.Popen(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, bufsize=1
        )
        for line in p.stdout:
            line = line.strip()
            if not line.isdigit():
                continue
            usage = int(line)
            now = time.monotonic()
            cpu = ""
            if previous is not None:
                old_time, old_usage = previous
                elapsed = now - old_time
                if elapsed > 0:
                    cpu = round((usage - old_usage) / (elapsed * 10000), 2)
            with lock:
                cpu_rows.append([stamp(), cpu, usage])
            previous = (now, usage)
            if stop.is_set():
                break
    except Exception as e:
        with lock:
            errors.append(f"CPU sampler: {e!r}")
    finally:
        if p is not None:
            p.terminate()
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait(timeout=5)

executor = None
futures = []
try:
    # First 30 seconds: foreground Locust warm-up only.
    time.sleep(30)
    if locust.poll() is not None:
        raise RuntimeError("Locust exited during warm-up; inspect its logs.")

    print("Applying replica1 CPU cap: 1 CPU.")
    subprocess.run(
        ["docker", "update", "--cpus", "1", CONTAINER],
        check=True, capture_output=True, text=True
    )
    cpu_max = subprocess.check_output(
        ["docker", "exec", CONTAINER, "cat", "/sys/fs/cgroup/cpu.max"],
        text=True, timeout=5
    ).strip()
    print("Replica1 cpu.max:", cpu_max)
    if cpu_max != "100000 100000":
        raise RuntimeError(f"Unexpected CPU cap: {cpu_max}")

    executor = ThreadPoolExecutor(max_workers=N + 2)
    futures = [
        executor.submit(direct_worker, i) for i in range(N)
    ]
    # Wait until all four persistent direct connections are ready.
    ready.wait(timeout=30)
    probe_future = executor.submit(probe_worker)
    cpu_future = executor.submit(cpu_worker)

    # Both background load and cap are active during settling.
    time.sleep(10)

    measured_start = stamp()
    stats_start = stats()
    print("MEASURED START:", measured_start)

    time.sleep(90)

    measured_end = stamp()
    stats_end = stats()
    print("MEASURED END:", measured_end)

finally:
    stop.set()
    if executor is not None:
        executor.shutdown(wait=True, cancel_futures=True)

    if locust.poll() is None:
        try:
            locust.wait(timeout=20)
        except subprocess.TimeoutExpired:
            locust.terminate()
            try:
                locust.wait(timeout=10)
            except subprocess.TimeoutExpired:
                locust.kill()
                locust.wait(timeout=10)

    locust_out.close()
    locust_err.close()

if "measured_start" not in globals() or "measured_end" not in globals():
    raise SystemExit("STOP: measured window did not complete; inspect logs.")

start_dt = datetime.fromisoformat(measured_start)
end_dt = datetime.fromisoformat(measured_end)

def in_window(timestamp):
    dt = datetime.fromisoformat(timestamp)
    return start_dt <= dt <= end_dt

# Keep only completions/samples whose timestamps fall in the measured window.
direct_measured = [r for r in direct_rows if in_window(r[1])]
probe_measured = [r for r in probe_rows if in_window(r[0])]
cpu_measured = [r for r in cpu_rows if r[1] != "" and in_window(r[0])]

def read_locust():
    if not files["raw"].exists():
        return []
    with files["raw"].open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))

locust_all = read_locust()
locust_measured = [
    r for r in locust_all if in_window(r["timestamp"])
]
locust_lat = [float(r["response_time_ms"]) for r in locust_measured]
locust_errors = [r for r in locust_measured if r["exception"]]
direct_valid = [r for r in direct_measured if not r[3]]
direct_errors = [r for r in direct_measured if r[3]]
probe_valid = [r for r in probe_measured if not r[2]]
cpu_values = [float(r[1]) for r in cpu_measured]
direct_lat = [float(r[2]) for r in direct_valid]
probe_lat = [float(r[1]) for r in probe_valid]

save_csv(files["direct"],
         ["worker", "completion_timestamp", "latency_ms", "error"],
         direct_rows)
save_csv(files["probe"],
         ["timestamp", "latency_ms", "error"], probe_rows)
save_csv(files["cpu"],
         ["timestamp", "cpu_percent_of_one_cpu", "usage_usec"],
         cpu_rows)

served_start = stats_start.get("served", {})
served_end = stats_end.get("served", {})
served_delta = {
    key: served_end.get(key, 0) - served_start.get(key, 0)
    for key in set(served_start) | set(served_end)
}

cpu_median = median(cpu_values) if cpu_values else None
probe_median = median(probe_lat) if probe_lat else None
locust_summary = {
    "requests": len(locust_measured),
    "throughput_rps": round(len(locust_measured) / 90, 3),
    "errors": len(locust_errors),
    "p50_ms": round(pct(locust_lat, .50), 3) if locust_lat else None,
    "p95_ms": round(pct(locust_lat, .95), 3) if locust_lat else None,
    "p99_ms": round(pct(locust_lat, .99), 3) if locust_lat else None,
}
direct_summary = {
    "completed": len(direct_valid),
    "errors": len(direct_errors),
    "throughput_qps": round(len(direct_valid) / 90, 3),
    "p50_ms": round(pct(direct_lat, .50), 3) if direct_lat else None,
    "p95_ms": round(pct(direct_lat, .95), 3) if direct_lat else None,
    "p99_ms": round(pct(direct_lat, .99), 3) if direct_lat else None,
}
probe_summary = {
    "valid_samples": len(probe_valid),
    "errors": len(probe_measured) - len(probe_valid),
    "median_ms": round(probe_median, 3) if probe_median is not None else None,
    "multiple_of_unloaded": round(probe_median / BASELINE_MS, 3)
        if probe_median is not None else None,
}
cpu_summary = {
    "samples": len(cpu_values),
    "median_percent": round(cpu_median, 2) if cpu_median is not None else None,
    "min_percent": round(min(cpu_values), 2) if cpu_values else None,
    "max_percent": round(max(cpu_values), 2) if cpu_values else None,
}

valid_samples = len(probe_valid) >= 20 and len(cpu_values) >= 60
passed = (
    valid_samples
    and cpu_median is not None and cpu_median >= CPU_THRESHOLD
    and probe_median is not None and probe_median >= PROBE_THRESHOLD_MS
    and not errors
    and not locust_errors
    and not direct_errors
    and locust.returncode == 0
)

summary = {
    "run": PREFIX,
    "mode": "latency",
    "workload": "report",
    "repetition": 1,
    "background_connections": N,
    "cpu_cap": cpu_max,
    "measured_start": measured_start,
    "measured_end": measured_end,
    "duration_seconds": 90,
    "thresholds": {
        "cpu_median_percent_min": CPU_THRESHOLD,
        "probe_median_ms_min": PROBE_THRESHOLD_MS,
        "unloaded_probe_median_ms": BASELINE_MS,
        "minimum_valid_probe_samples": 20,
    },
    "locust": locust_summary,
    "background_direct": direct_summary,
    "probe": probe_summary,
    "cpu": cpu_summary,
    "served_backend_deltas": served_delta,
    "worker_errors": errors,
    "locust_process_returncode": locust.returncode,
    "pass": passed,
}
files["summary"].write_text(
    json.dumps(summary, indent=2), encoding="utf-8"
)

print("\n========== GATE 2 PILOT SUMMARY ==========")
print(json.dumps(summary, indent=2))
print("\nFILES:")
for key, path in files.items():
    print(f"{key}: {path}")
print("\nPILOT PASS" if passed else "\nPILOT FAIL / INVALID — STOP HERE")
