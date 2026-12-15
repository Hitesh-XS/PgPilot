# PgPilot: build write-up

This is the retrospective the README points to: what got built, how it was validated, what
the numbers looked like, and — just as important — what v1 deliberately leaves out.

## What "done" means here

Every phase was built against **real infrastructure** before being handed over: a real
Postgres primary and two streaming replicas, real replication lag (via
`pg_wal_replay_pause()`), a real Redis, and in the later phases a real logical-replication
slot and a real trained LightGBM model. Nothing in this project was accepted on the strength
of mocks alone. Where a bug was found live, it's called out below rather than smoothed over,
because those bugs are the most useful part of this document for anyone building something
similar.

## Results, with the caveats that matter

Run on your own machine with:
```
python scripts/bench_compare.py 3000
```

Measured on: Windows 11, 12 physical cores, 16.9 GB RAM, all services (Postgres primary,
2 replicas, Redis, Prometheus, Grafana) running in Docker Desktop. This run was taken shortly
after all containers restarted, so absolute numbers include some startup noise — the
*relative* gap between direct and routed is the number that matters here.

| | q/s | p50 | p99 |
|---|---|---|---|
| direct to primary, reads only | 1,131 | 747 µs | 2,074 µs |
| proxy, routed across 2 replicas, reads only | 819 | 1,030 µs | 2,843 µs |
| direct to primary, 25% writes | 741 | 1,094 µs | 3,356 µs |
| proxy, routed across 2 replicas, 25% writes | 398 | 1,973 µs | 6,547 µs |

**Read this correctly:** the proxy adds roughly 280 µs at p50 on pure reads (~38% slower
per query) and roughly 880 µs at p50 once 25% of traffic is writes (~80% slower), because
every write dirties the session and forces a fresh primary-LSN fetch before the session's
next read can be safely routed to a replica — the cost of Rule 2 (read-your-writes), paid in
Python rather than in a lower-level language. This is large next to a single point lookup and
small next to a report query that would otherwise run on the primary. The architecture's own
stated goal — offloading heavy, replica-safe reads from the primary — is where this is meant
to pay off, not on trivial point lookups done one at a time. The README's benchmarking rule
applies doubly here: before/after on the *same* machine (as above) is the only number that
means anything; it should not be read as "PgPilot costs X µs" in any universal sense.

## What each phase actually proved

- **Phase 4 (routing):** a model-based state machine (`test_consistency_model.py`) simulates
  writes, stale polls, replica crashes, and an adversarial scorer, and checks read-your-writes
  and monotonic reads after every single simulated read. A companion test runs a deliberately
  flawed earlier design (tagging a session's floor with a replica's *polled* LSN from *before*
  a query, rather than refreshing it when switching replicas) through the same model and
  requires it to fail — proof that the test can actually catch the class of bug it exists for.
- **Phase 6 (cache):** the cache's validity rule (`entry.lsn >= session.min_lsn` and
  `table_lsn[t] <= entry.lsn` for every touched table) was validated under concurrent writers
  and lagging replicas through the *real* proxy, not just the cache module in isolation. Two
  real bugs were found this way (below) that no amount of isolated unit testing would have
  surfaced.
- **Phase 7 (model):** shadow mode never affects routing; a `ModelScorer`'s predictions are
  logged alongside the real decision (`pgpilot_shadow_predictions_total`) so there's real data
  to decide whether canary is worth turning on, rather than assuming the model is good.
- **Phase 8 (control plane):** the kill switch is one Django Admin action, takes effect within
  one poll interval (default 5s), and needs no proxy restart or redeploy.

## Real bugs found while building this, and why they mattered

These are the ones worth remembering if you build something like this yourself:

1. **A router ordering bug that was invisible for three phases.** `Router.plan()` checked "are
   any replicas usable?" before checking "does this session's floor need raising?". Without a
   cache, this was harmless — a primary read is always fully fresh regardless of internal
   bookkeeping. The moment the cache started trusting `session.min_lsn` for validity, the bug
   became a real staleness hole: a dirty session's floor could go un-raised exactly when
   replicas were momentarily all ineligible, letting a stale cache entry look valid. This is
   the textbook case for the architecture's own stated principle — the bug didn't become
   *dangerous* until a second system started depending on state the first system was supposed
   to guarantee but, in one edge case, didn't.
2. **Tagging a cache entry with an LSN fetched *after* the query ran**, to improve hit rate.
   This felt reasonable and tested fine under light load. Under concurrent writers it was
   actively wrong: a query's result reflects an MVCC snapshot taken when execution *started*,
   so any LSN read *afterward* can already include a write the payload doesn't reflect —
   silently overstating freshness. The fix was to go back to tagging with the LSN known
   *before* execution, accepting more conservative (but always safe) cache behavior.
3. **A CDC consumer watching the wrong database.** `tracker_database` (used by the lag
   tracker, which only needs `pg_current_wal_lsn()` and deliberately points at the `postgres`
   database to avoid touching app data) got reused for the CDC consumer's connection string.
   Logical replication slots are per-database, so the consumer silently never saw a single
   write. The fix was a dedicated `cdc_database` setting, defaulting to the actual app
   database.
4. **Windows' `ProactorEventLoop` can't run psycopg's async connection API.** The CDC
   consumer originally used `psycopg.AsyncConnection`. The fix was to use the ordinary sync
   API inside `asyncio.to_thread`, which is what the rest of the project already did for
   blocking I/O and works identically on every platform.

## What v1 deliberately does not do

Stated plainly, matching the honesty of the caveats given throughout the build:

- **`SET`, `LISTEN`, temp tables, advisory locks, user-defined functions, and any Flush-mode
  protocol usage (`executemany`, pipeline mode) pin a session to the primary for its whole
  lifetime.** Correct, but conservative — a Django app that issues `SET` on every connection
  checkout would see little replica offload. The natural fix (replaying `SET` statements on
  whichever backend a session lands on) is a reasonable next step once real workload data says
  it matters.
- **Cache entries are tagged with a provably safe but sometimes conservative LSN.** A freshly
  filled entry can occasionally need a read or two before it's recognized as valid again — never
  the other way around. If hit rate on hot, rarely-changing data turns out to matter, a tighter
  bound via a synchronized CDC/tracker handshake is the next thing to try.
- **The latency model's features are minimal on purpose**: query fingerprint, target, hour of
  day, in-flight count, and replica lag. No row/byte-size history, no moving averages. This was
  enough to prove the pipeline — training, serving, shadow, canary — works end to end. Whether
  richer features actually improve routing decisions is an open question that needs real
  shadow-mode data to answer, not guesswork.
- **No automatic failover, no sharding, no auto-applied index recommendations** — exactly as
  scoped out in the original design, and still out of scope.
- **The admin HTTP endpoint (`/metrics`, `/stats`) has no authentication.** It binds to
  `127.0.0.1` by default; exposing it more broadly needs a reverse proxy with auth in front of
  it, which this project does not provide.

## Suggested next steps, in priority order

1. Run `scripts/bench_compare.py` on real target hardware and record the numbers in this file.
2. Turn on shadow mode in production for a week, then look at `pgpilot_shadow_predictions_total`
   and the per-fingerprint latency data in the telemetry stream before deciding whether canary
   is worth it.
3. If replica offload matters for a `SET`-heavy app, implement session-state replay on backend
   switch.
4. If cache hit rate on hot rows matters, revisit the LSN-tagging bound with a synchronized
   handshake between the tracker and the CDC consumer.


## Concurrent Load Benchmark — Direct PostgreSQL vs PgPilot

Both systems were benchmarked using the same Locust workload configuration.

**Configuration:**
- Virtual users: 20
- Spawn rate: 5 users/second
- Duration: 30 seconds
- Direct PostgreSQL target: port 5433
- PgPilot proxy target: port 6432
- Workloads: Point reads, report queries, and write-then-read operations.
- Infrastructure: Windows 11, Docker Desktop, PostgreSQL primary and two replicas, Redis.

### Aggregate Results

| Metric | Direct PostgreSQL | PgPilot |
|---|---:|---:|
| Total requests | 5,433 | 3,452 |
| Throughput | 180.09 req/s | 114.60 req/s |
| Average latency | 43 ms | 92 ms |
| p50 | 10 ms | 53 ms |
| p95 | 210 ms | 280 ms |
| p99 | 360 ms | 770 ms |
| Failed requests | 0 | 0 |

### Workload Breakdown

| Operation | Direct Avg | PgPilot Avg | Direct p50 | PgPilot p50 |
|---|---:|---:|---:|---:|
| Point read | 10 ms | 51 ms | 7 ms | 49 ms |
| Report query | 187 ms | 255 ms | 160 ms | 140 ms |
| Write then read | 27 ms | 101 ms | 18 ms | 100 ms |

### Interpretation

In this particular concurrent benchmark, direct PostgreSQL achieved approximately 180 requests per second, compared with approximately 115 requests per second through PgPilot.

The proxy therefore exhibited approximately 36.4% lower throughput and higher aggregate response times.

This overhead is expected to some extent because PgPilot performs SQL classification, consistency checks, routing decisions, backend management, and protocol handling before returning results.

The results also show that the overhead is not uniform across workloads. Point reads and write-then-read operations experienced substantial latency increases. Report queries had a slightly lower median through PgPilot, although their average and tail latencies were higher.

Both runs completed with zero failed requests.

**Important limitations:** These are individual benchmark runs, not averages across repeated trials. The results should therefore be treated as initial measurements rather than definitive performance characteristics. Furthermore, successful proxy execution does not independently prove that queries were distributed across both replicas. Replica traffic and primary-load reduction must be verified separately using PgPilot telemetry and PostgreSQL statistics.

The primary architectural benefit being investigated is not lower latency for every individual query, but the ability to offload expensive, replica-safe reads while preserving read-your-writes and monotonic-read guarantees.
