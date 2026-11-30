"""Look at the telemetry events in the Redis Stream.

    python scripts/tail_events.py                 # last 15 events + a summary of the last 5000
    python scripts/tail_events.py --count 40
    python scripts/tail_events.py --stream pgp:telemetry --summary-size 20000
"""
import argparse
import os
import statistics
import sys
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import redis  # noqa: E402
from dotenv import load_dotenv  # noqa: E402

from proxy.telemetry.events import TelemetryEvent  # noqa: E402

load_dotenv()


def pct(values: list[int], p: float) -> int:
    values = sorted(values)
    return values[min(len(values) - 1, int(len(values) * p))]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default=os.getenv("REDIS_URL", f"redis://127.0.0.1:{os.getenv('REDIS_PORT', 6379)}/0"))
    ap.add_argument("--stream", default=os.getenv("TELEMETRY_STREAM", "pgp:telemetry"))
    ap.add_argument("--count", type=int, default=15)
    ap.add_argument("--summary-size", type=int, default=5000)
    args = ap.parse_args()

    r = redis.Redis.from_url(args.url, decode_responses=True, socket_connect_timeout=2)
    try:
        total = r.xlen(args.stream)
    except redis.RedisError as e:
        sys.exit(f"cannot read {args.stream} from {args.url}: {e}")
    print(f"stream {args.stream}: {total} entries\n")
    if not total:
        print("nothing yet. Run some queries through the proxy (with REDIS_URL set).")
        return

    entries = r.xrevrange(args.stream, count=max(args.count, args.summary_size))
    events = [TelemetryEvent.from_fields(f) for _, f in reversed(entries)]

    print(f"{'time':<13}{'target':<10}{'kind':<8}{'exec':<6}{'lat us':>8}{'ovh us':>8}{'rows':>6}{'lag ms':>8}  {'reason':<13}fingerprint")
    for e in events[-args.count:]:
        t = datetime.fromtimestamp(e.ts).strftime("%H:%M:%S.%f")[:-3]
        flag = " ERR" if e.error else ""
        print(f"{t:<13}{e.target:<10}{e.kind:<8}{'y' if e.executed else 'n':<6}{e.latency_us:>8}{e.overhead_us:>8}"
              f"{e.rows:>6}{e.replica_lag_ms:>8}  {e.reason:<13}{e.fingerprint}{flag}")

    sample = events[-args.summary_size:]
    run = [e for e in sample if e.executed]
    print(f"\nsummary of the last {len(sample)} events ({len(run)} executed statements)")
    by_target = defaultdict(list)
    for e in run:
        by_target[e.target].append(e.latency_us)
    print(f"{'target':<12}{'count':>8}{'share':>8}{'p50 us':>9}{'p95 us':>9}{'p99 us':>9}")
    for t, lats in sorted(by_target.items()):
        print(f"{t:<12}{len(lats):>8}{len(lats) / len(run) * 100:>7.0f}%{pct(lats, .5):>9}{pct(lats, .95):>9}{pct(lats, .99):>9}")
    if run:
        print(f"\nproxy overhead (routing + leasing): median {statistics.median(e.overhead_us for e in run):.0f} us, "
              f"p99 {pct([e.overhead_us for e in run], .99)} us")
        print("routing reasons:", dict(Counter(e.reason for e in run).most_common()))
        top = Counter(e.fingerprint for e in run).most_common(5)
        print("busiest query shapes:", ", ".join(f"{fp} x{n}" for fp, n in top))
        errors = sum(e.error for e in run)
        print(f"errors: {errors}")


if __name__ == "__main__":
    main()