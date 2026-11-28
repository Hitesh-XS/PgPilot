"""Try the classifier on any SQL.

Usage (project root):
    python scripts/classify_sql.py "select * from accounts where id = 1 for update"
    python scripts/classify_sql.py            # interactive: type SQL, empty line to quit
"""
import sys
import time

from proxy.classify.classifier import Classifier


def show(clf: Classifier, sql: str) -> None:
    t0 = time.perf_counter()
    info = clf.classify(sql)
    cold_us = (time.perf_counter() - t0) * 1e6
    t0 = time.perf_counter()
    clf.classify(sql)
    warm_us = (time.perf_counter() - t0) * 1e6
    print(f"  kind          : {info.kind.value}")
    print(f"  replica_ok    : {info.replica_eligible}")
    print(f"  primary_only  : {info.primary_only}")
    print(f"  pins_session  : {info.pins_session}")
    print(f"  tables        : {sorted(info.tables)}")
    print(f"  fingerprint   : {info.fingerprint}")
    if info.reason:
        print(f"  reason        : {info.reason}")
    print(f"  time          : {cold_us:.0f} us parsed, {warm_us:.1f} us cached")


def main() -> None:
    clf = Classifier()
    if len(sys.argv) > 1:
        show(clf, " ".join(sys.argv[1:]))
        return
    print("Type SQL and press Enter (empty line to quit).")
    while True:
        sql = input("sql> ").strip()
        if not sql:
            return
        show(clf, sql)


if __name__ == "__main__":
    main()