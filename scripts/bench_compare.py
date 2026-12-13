"""Benchmark: direct-to-primary vs. pass-through vs. routed proxy, read-only and mixed.

    python scripts/bench_compare.py

Always states the hardware up front, per the README's own benchmarking rule: absolute numbers
from one machine aren't production numbers, but before/after on the SAME machine are.
"""
import os
import platform
import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import psutil
import psycopg
from dotenv import load_dotenv

load_dotenv()
PW = os.getenv("PG_PASSWORD", "postgres")
PRIMARY_PORT = int(os.getenv("PRIMARY_PORT", 5433))


def run(dsn: str, n: int, write_frac: float) -> list[float]:
    c = psycopg.connect(dsn, autocommit=True)
    for _ in range(100):   # warm up connection pools / prepared-statement caches
        c.execute("select balance from accounts where id = %s", (7,)).fetchone()
    lat = []
    import random
    for i in range(n):
        t0 = time.perf_counter()
        if random.random() < write_frac:
            j = random.randint(1, 900)
            c.execute("update accounts set balance = balance + 1 where id = %s", (j,))
        else:
            c.execute("select balance from accounts where id = %s",
                     (random.randint(1, 900),)).fetchone()
        lat.append((time.perf_counter() - t0) * 1e6)
    c.close()
    return lat


def summarize(name: str, lat: list[float], seconds: float) -> None:
    lat.sort()
    p50 = lat[len(lat) // 2]
    p99 = lat[int(len(lat) * 0.99)]
    print(f"{name:<28} {len(lat) / seconds:8.0f} q/s   p50 {p50:7.0f} us   p99 {p99:7.0f} us")


def main() -> None:
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 2000
    print(f"host: {platform.system()} {platform.release()}, "
         f"{psutil.cpu_count(logical=False)} physical cores, "
         f"{psutil.virtual_memory().total / 1e9:.1f} GB RAM\n")

    targets = {"direct to primary": PRIMARY_PORT,
              "proxy (set TARGET_PORT)": int(os.getenv("TARGET_PORT", PRIMARY_PORT))}
    for label, port in targets.items():
        dsn = f"host=127.0.0.1 port={port} dbname=app user=postgres password={PW}"
        for write_frac, tag in ((0.0, "reads only"), (0.25, "25% writes")):
            t0 = time.perf_counter()
            lat = run(dsn, n, write_frac)
            summarize(f"{label} ({tag})", lat, time.perf_counter() - t0)
        print()


if __name__ == "__main__":
    main()
