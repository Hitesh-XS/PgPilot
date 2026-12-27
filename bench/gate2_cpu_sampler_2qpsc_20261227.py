import csv
import subprocess
import time
from datetime import datetime
from pathlib import Path

cmd = [
    "docker", "exec", "pgpilot-pg-replica1-1", "sh", "-c",
    "i=0; while [ $i -lt 36 ]; do "
    "date +%s; cat /sys/fs/cgroup/cpu.stat; "
    "echo END_SAMPLE; i=$((i+1)); sleep 1; done"
]

time.sleep(5)`np = subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True, bufsize=1)
rows = []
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
    timestamp = datetime.now().astimezone().isoformat()
    cpu = ""

    if previous:
        old_time, old_usage = previous
        cpu = round((usage - old_usage) / ((now - old_time) * 10000), 2)

    rows.append([timestamp, cpu, usage])
    previous = (now, usage)

p.wait()

out = Path("bench/gate2_cpu_cgroup_2qpsc_20261227.csv")
with out.open("w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(["timestamp", "cpu_percent", "usage_usec"])
    writer.writerows(rows)

print("Samples:", len(rows))
print("First:", rows[:3])
print("Last:", rows[-3:])

