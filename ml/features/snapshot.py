"""Create immutable JSONL snapshots from one collection run."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from ml.features.source import read_stream, stream_length


def valid_collection_event(event, run_id: str) -> bool:
    if event.collection_run_id != run_id:
        return False
    if not event.executed or event.error or event.latency_us <= 0:
        return False
    if event.arm not in {"explore", "exploit"}:
        return False

    try:
        candidates = json.loads(event.candidate_state)
    except (TypeError, ValueError):
        return False

    if not isinstance(candidates, list) or len(candidates) < 1:
        return False

    return any(
        isinstance(candidate, dict)
        and candidate.get("name") == event.target
        for candidate in candidates
    )


def export_snapshot(events, run_id: str, output_path: Path) -> int:
    if not run_id.strip():
        raise ValueError("run_id must not be empty")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    count = 0

    # Exclusive creation: never overwrite an existing dataset snapshot.
    with output_path.open("x", encoding="utf-8", newline="\n") as output:
        for event in events:
            if not valid_collection_event(event, run_id):
                continue

            record = {
                "run_id": run_id,
                "event": event.to_fields(),
            }
            output.write(json.dumps(record, separators=(",", ":")) + "\n")
            count += 1

    return count


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--redis-url", default="redis://127.0.0.1:6379/0")
    parser.add_argument("--stream", default="pgp:telemetry")
    parser.add_argument("--max-events", type=int, default=200_000)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()

    events = read_stream(args.redis_url, args.stream, args.max_events)
    output = Path(args.out)

    count = export_snapshot(events, args.run_id, output)
    print(f"Run: {args.run_id}")
    print(f"Snapshot: {output}")
    print(f"Exported events: {count}")
    print("Snapshot creation is exclusive; existing files are never overwritten.")


if __name__ == "__main__":
    main()
