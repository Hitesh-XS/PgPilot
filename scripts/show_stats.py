"""Live view of the proxy's /stats endpoint.

    python scripts/show_stats.py            # print once
    python scripts/show_stats.py --watch    # refresh every second, with per-second rates
"""
import argparse
import json
import os
import sys
import time
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dotenv import load_dotenv  # noqa: E402

load_dotenv()


def fetch(url: str) -> dict:
    with urllib.request.urlopen(url, timeout=3) as r:
        return json.load(r)


def render(stats: dict, prev: dict | None, dt: float) -> str:
    out = [f"mode: {stats['mode']}   uptime: {stats['uptime_s']}s   clients: {stats['clients_active']}"]
    out.append("")
    out.append(f"{'target':<12}{'cycles':>10}{'per sec':>10}{'in-flight':>11}   pool(total/idle/leased)")
    for name in sorted(set(stats["served"]) | set(stats["pools"])):
        n = stats["served"].get(name, 0)
        rate = (n - prev["served"].get(name, 0)) / dt if prev and dt > 0 else 0.0
        pool = stats["pools"].get(name, {})
        out.append(f"{name:<12}{n:>10}{rate:>10.1f}{stats['inflight'].get(name, 0):>11}   "
                   f"{pool.get('total', '-')}/{pool.get('idle', '-')}/{pool.get('leased', '-')}")
    if stats["replicas"]:
        out.append("")
        out.append(f"{'replica':<12}{'healthy':>9}{'lag ms':>10}   replay LSN")
        for r in stats["replicas"]:
            out.append(f"{r['name']:<12}{str(r['healthy']):>9}{str(r['lag_ms']):>10}   {r['replay_lsn']}")
    c, t = stats["classifier"], stats["telemetry"]
    hit = c["hits"] / max(1, c["hits"] + c["misses"]) * 100
    out.append("")
    out.append(f"classifier cache: {c['entries']} entries, {hit:.0f}% hit rate")
    out.append(f"telemetry: events {'on' if t['events_enabled'] else 'off'}, written {t['written']}, "
               f"buffered {t['ring_size']}/{t['ring_capacity']}, dropped {t['dropped_overflow']}, "
               f"write errors {t['write_errors']}, sink healthy: {t['sink_healthy']}")
    return "\n".join(out)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default=f"http://127.0.0.1:{os.getenv('ADMIN_PORT', '9187')}/stats")
    ap.add_argument("--watch", action="store_true")
    args = ap.parse_args()
    try:
        prev, t_prev = None, time.time()
        while True:
            stats = fetch(args.url)
            now = time.time()
            text = render(stats, prev, now - t_prev)
            if args.watch:
                print("\033[2J\033[H" + text, flush=True)
            else:
                print(text)
                return
            prev, t_prev = stats, now
            time.sleep(1)
    except OSError as e:
        sys.exit(f"cannot reach {args.url}: {e}\nIs the proxy running with the admin endpoint enabled (ADMIN_PORT)?")
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()