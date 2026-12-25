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

Both systems were tested using the corrected Locust workload, with a separate account ID assigned to each virtual user for read-your-writes validation.

**Configuration:**
- Virtual users: 20
- Spawn rate: 5 users/second
- Duration: 30 seconds
- Direct PostgreSQL: port 5433
- PgPilot: port 6432
- Workloads: Point reads, report queries, write-then-read.
- Environment: Windows 11, Docker Desktop, PostgreSQL primary and two replicas, Redis.

### Aggregate Results

| Metric | Direct PostgreSQL | PgPilot |
|---|---:|---:|
| Total requests | 6,043 | 3,616 |
| Throughput | 202.80 req/s | 124.02 req/s |
| Average latency | 35 ms | 82 ms |
| p50 | 8 ms | 52 ms |
| p95 | 180 ms | 200 ms |
| p99 | 360 ms | 710 ms |
| Failed requests | 0 | 0 |

### Workload Breakdown

| Operation | Direct Avg | PgPilot Avg | Direct p50 | PgPilot p50 |
|---|---:|---:|---:|---:|
| Point read | 7 ms | 47 ms | 5 ms | 49 ms |
| Report query | 165 ms | 219 ms | 140 ms | 110 ms |
| Write then read | 19 ms | 98 ms | 15 ms | 98 ms |

### Interpretation

Direct PostgreSQL achieved approximately 202.80 requests per second, compared with 124.02 requests per second through PgPilot. The proxy therefore exhibited approximately 38.85% lower throughput in these individual runs.

Average latency increased from 35 ms to 82 ms. Point reads and write-then-read operations showed substantial additional latency through the proxy. Report queries had a lower median through PgPilot, but higher average and tail latency.

Both runs completed without failed requests. The corrected benchmark assigns a separate account row to each virtual user, avoiding false read-your-writes failures caused by concurrent updates to shared rows.

The earlier PgPilot routing statistics confirmed that both replicas received backend traffic and that telemetry operated without dropped events.

These measurements demonstrate functional replica routing and consistency-check execution under concurrent load, but do not establish a throughput advantage over direct PostgreSQL.

**Limitations:** These are individual 30-second runs, not averages across repeated trials. Warm-up, cache state, and workload variation can affect results. Further repeated measurements and replica-specific query statistics are needed before drawing definitive performance conclusions.

## Benchmark Snapshot 1 - Report Workload (2026-12-24)

This benchmark compares direct PostgreSQL, static PgPilot routing, and ML-based PgPilot routing using the same Locust report workload.

### Configuration

- Workload profile: `report`
- Virtual users: 8
- Spawn rate: 1 user/second
- Duration: 45 seconds
- Direct PostgreSQL: port 5433
- Static PgPilot: port 6436
- ML PgPilot: port 6435
- PostgreSQL primary and two replicas running through Docker Desktop.
- Three repetitions per configuration.
- All runs completed with zero failed requests.

### Results

The following values are arithmetic means across three runs per configuration.

| Metric | Direct Primary | Static PgPilot | ML PgPilot |
|---|---:|---:|---:|
| Requests | 1,520 | 1,423 | 1,192 |
| Throughput | 34.28 req/s | 31.80 req/s | 26.49 req/s |
| Average latency | 144 ms | 161 ms | 202 ms |
| P50 | 140 ms | 157 ms | 197 ms |
| P95 | 230 ms | 290 ms | 327 ms |
| P99 | 373 ms | 390 ms | 503 ms |
| Failed requests | 0 | 0 | 0 |

Percentiles are arithmetic averages of each run's approximated Locust percentiles. They are not percentiles calculated from pooled request-level observations.

### ML Inference Optimization

The ML serving path initially showed excessive inference overhead. Investigation identified unnecessary LightGBM thread creation for small prediction batches.

Two changes were made:

- Limit LightGBM prediction to one thread using `num_threads=1`.
- Batch candidate-target predictions instead of making separate prediction calls for each candidate.

After these changes, ML report throughput increased substantially and tail latency improved in earlier measurements. The complete test suite passed: **510 tests in 73.68 seconds**.

### Interpretation

- Direct PostgreSQL achieved the highest mean throughput and lowest mean latency across the three configurations in this snapshot.
- Static PgPilot was slower than direct PostgreSQL on this workload.
- ML PgPilot was slower than both direct PostgreSQL and static PgPilot in these three repetitions.
- These results do not demonstrate an ML routing performance advantage under this workload.
- The inference optimization improved the ML serving path compared with its earlier measurements, but that improvement does not establish an end-to-end advantage over direct PostgreSQL.

### CPU Measurement Caveat

Earlier CPU measurements used different mechanisms: Docker container CPU percentage for direct PostgreSQL and Windows process CPU time for the proxy. These values are not directly comparable. A consistent measurement method is required for a valid end-to-end CPU comparison.

### Limitations

This is a small benchmark snapshot, not a statistically conclusive performance study. Each configuration has three sequential runs. Run-to-run variation was substantial, including slower runs in all configurations. The workload is limited to eight virtual users and report queries. Run order was not randomized, and warm-up, cache state, and background activity may have affected results. Further randomized repetitions, controlled warm-up, and consistent CPU measurement are needed before making broad performance claims.

## Benchmark Snapshot 2 - Latest Single-Run Follow-up (2026-12-24)

This follow-up records one additional report-workload run per configuration. It does not replace Snapshot 1.

| Metric | Direct PostgreSQL | Static PgPilot | ML PgPilot |
|---|---:|---:|---:|
| Target port | 5433 | 6436 | 6435 |
| Requests | 1,657 | 1,674 | 1,670 |
| Throughput | 37.18 req/s | 37.56 req/s | 36.40 req/s |
| Average latency | 127 ms | 126 ms | 125 ms |
| P50 | 130 ms | 130 ms | 130 ms |
| P95 | 190 ms | 220 ms | 220 ms |
| P99 | 320 ms | 290 ms | 290 ms |
| Failed requests | 0 | 0 | 0 |
| Mean combined database CPU | 420.99% | 208.13% | 209.61% |
| Peak combined database CPU | 1195.30% | 1133.14% | 1229.19% |
| Proxy CPU time | N/A | 9.734 s | 11.172 s |

### Interpretation

- Throughput and P50 were similar across all three configurations in this run.
- Direct PostgreSQL had lower P95 latency.
- Static and ML PgPilot had lower P99 latency.
- All configurations completed without failed requests.
- The database CPU measurements suggest lower mean CPU during the proxy runs, but this is preliminary evidence only.

### Measurement Caveats

The Locust workload lasted 45 seconds, while database CPU sampling lasted 55 seconds. The CPU sampling therefore includes some time outside the workload. Combined database CPU is the sum of CPU percentages from the three PostgreSQL containers. Proxy CPU is process CPU time, not a directly comparable percentage.

These are single-run observations, not statistically conclusive results. They do not establish an overall performance advantage for PgPilot or ML routing. More repeated runs with controlled warm-up and consistent measurement windows are required.

## Benchmark Snapshot 3 - Three Repetitions (2026-12-24)

This snapshot compares three report-workload repetitions per configuration using eight Locust users and a 45-second run duration.

| Metric | Direct PostgreSQL | Static PgPilot | ML PgPilot |
|---|---:|---:|---:|
| Target port | 5433 | 6436 | 6435 |
| Mean requests/run | 1,603 | 1,594 | 1,594 |
| Mean throughput | 35.93 req/s | 35.69 req/s | 35.37 req/s |
| Mean average latency | 134 ms | 136 ms | 138 ms |
| Mean P50 | 133 ms | 140 ms | 137 ms |
| Mean P95 | 223 ms | 223 ms | 230 ms |
| Mean P99 | 343 ms | 353 ms | 290 ms |
| Failed requests | 0 | 0 | 0 |

### Individual Run Results

| Run | Configuration | Requests | Throughput | Avg | P50 | P95 | P99 |
|---|---|---:|---:|---:|---:|---:|---:|
| 1 | Direct | 1,657 | 37.18 | 127 | 130 | 190 | 320 |
| 1 | Static | 1,674 | 37.56 | 126 | 130 | 220 | 290 |
| 1 | ML | 1,670 | 36.40 | 125 | 130 | 220 | 290 |
| 2 | Direct | 1,652 | 36.96 | 128 | 130 | 190 | 270 |
| 2 | Static | 1,484 | 33.14 | 149 | 150 | 240 | 470 |
| 2 | ML | 1,794 | 40.03 | 115 | 110 | 180 | 210 |
| 3 | ML | 1,319 | 29.68 | 174 | 170 | 290 | 370 |
| 3 | Static | 1,623 | 36.36 | 132 | 140 | 210 | 300 |
| 3 | Direct | 1,499 | 33.65 | 146 | 140 | 290 | 440 |

### Interpretation

- Direct PostgreSQL had the highest mean throughput and lowest mean average latency.
- Static PgPilot was close to direct PostgreSQL on throughput and P95.
- ML PgPilot had the lowest mean P99, but did not lead in throughput, average latency, or P95.
- All configurations completed all three runs without failed requests.
- The results do not establish an overall performance advantage for either PgPilot routing strategy.

### Limitations

Values are arithmetic means of three individual runs, including each run's approximated Locust percentiles. They are not pooled request-level percentiles. Run-to-run variation was substantial. The third repetition reversed the configuration order, but the experiment still lacks randomized scheduling and controlled warm-up. CPU was not measured consistently during these three repetitions. More repetitions and controlled conditions are needed before making broad performance claims.


## Benchmark Snapshot 4 - Three-Run Comparison (2026-12-24)

Configuration:
- Workload: report
- Users: 8
- Spawn rate: 1 user/second
- Duration: 45 seconds per run
- Repetitions: 3 per configuration
- Targets: Direct PostgreSQL (5433), Static PgPilot (6436), ML PgPilot (6435)
- Result folder: `bench/results/comparison_20261224_153815`

### Three-Run Mean Results

| Metric | Direct PostgreSQL | Static PgPilot | ML PgPilot |
|---|---:|---:|---:|
| Mean requests | 1,784 | 1,439 | 1,514 |
| Throughput (req/s) | 39.85 | 32.44 | 33.88 |
| Average latency (ms) | 115.4 | 157.4 | 148.8 |
| P50 (ms) | 108.7 | 153.3 | 156.7 |
| P95 (ms) | 206.7 | 266.7 | 220.0 |
| P99 (ms) | 313.3 | 386.7 | 276.7 |
| Failed requests | 0 | 0 | 0 |

### Interpretation

- Direct PostgreSQL led in throughput, average latency, P50, and P95.
- ML PgPilot outperformed static PgPilot in mean throughput, average latency, P95, and P99.
- ML PgPilot recorded the lowest mean P99 latency among the three configurations.
- Compared with direct PostgreSQL, ML throughput was 15.0% lower and P95 was 6.4% higher.
- All nine runs completed without failed requests.
- These results suggest ML routing improves tail latency relative to static routing, but do not establish an overall performance advantage over direct PostgreSQL.

### Limitations

These are arithmetic means of three individual runs, not pooled request-level percentiles. The results show run-to-run variation. The experiment used a rotating execution order, but did not include randomized scheduling or a separately controlled warm-up phase. CPU measurements were not consistently collected. More repetitions and controlled conditions are required before making broad performance claims.

## Benchmark Snapshot 5 - Five-Run Comparison (2026-12-25)

Configuration:
- Workload: report
- Users: 8
- Spawn rate: 1 user/second
- Duration: 45 seconds per run
- Repetitions: 5 per configuration
- Targets: Direct PostgreSQL (5433), Static PgPilot (6436), ML PgPilot (6435)
- Result folder: `bench/results/comparison_20261225_094619`
- Locust: 2.48.0

### Median Results Across Five Runs

| Metric | Direct PostgreSQL | Static PgPilot | ML PgPilot |
|---|---:|---:|---:|
| Throughput (req/s) | 39.61 | 34.22 | 31.60 |
| Average latency (ms) | 115.5 | 144.2 | 161.1 |
| P50 (ms) | 110 | 130 | 140 |
| P95 (ms) | 220 | 280 | 340 |
| P99 (ms) | 420 | 460 | 530 |
| Failed requests | 0 | 0 | 0 |

These values are medians of five per-run summary measurements. They are not pooled request-level percentiles.

### Run-to-Run Variation

| Metric | Direct PostgreSQL | Static PgPilot | ML PgPilot |
|---|---:|---:|---:|
| Throughput range (req/s) | 24.37?41.48 | 31.67?36.33 | 27.51?38.56 |
| Average latency range (ms) | 107.9?222.7 | 133.2?159.0 | 120.6?192.4 |
| P50 range (ms) | 100?210 | 120?140 | 120?170 |
| P95 range (ms) | 150?400 | 210?390 | 180?380 |
| P99 range (ms) | 210?630 | 280?530 | 390?540 |

### Interpretation

- Direct PostgreSQL had the highest median throughput and lowest median average latency, P50, P95, and P99.
- Static PgPilot performed better than ML PgPilot on the median measurements in this experiment.
- Neither PgPilot strategy demonstrated a performance advantage over direct PostgreSQL for this report workload.
- All 15 runs recorded zero failed requests, and all 15 exception files were empty apart from their headers.
- Run-to-run variation was substantial, particularly for direct PostgreSQL.
- The results do not establish that PgPilot is universally slower; they apply only to this workload, configuration, and test environment.
- ML routing should remain experimental until repeated, controlled benchmarks demonstrate a consistent benefit.

### Resource Measurement Limitations

Resource CSV files were generated for all runs, but three files were incomplete: `r2_direct_resources.csv`, `r2_static_resources.csv`, and `r3_ml_resources.csv`. Resource measurements are therefore not suitable for a reliable cross-configuration CPU or memory comparison in this snapshot. Do not use these incomplete samples to claim a resource-efficiency advantage.

### Limitations

The reported percentiles are medians of individual Locust run summaries, not pooled request-level percentiles. The test used five repetitions and a rotating configuration order, but did not use randomized scheduling or a separately controlled warm-up phase. Significant run-to-run variation remains. Resource sampling was incomplete for three runs. Further controlled repetitions are needed before making broad performance claims.


## Benchmark Snapshot 6 - Five-Run Resource Comparison (2026-12-25)

Configuration:
- Workload: report
- Users: 8
- Spawn rate: 1 user/second
- Duration: 45 seconds per run
- Repetitions: 5 per configuration
- Targets: Direct PostgreSQL (5433), Static PgPilot (6436), ML PgPilot (6435)
- Result folder: `bench/results/comparison_20261225_102521`
- Resource sampler: 1-second sampling interval

### Resource Collection Validation

- All 15 resource CSV files were generated.
- Every file contained 70 to 75 samples.
- Every file included all five monitored components: primary, replica1, replica2, static proxy, and ML proxy.
- No header-only resource files were found.

### Median Resource Measurements

| Metric | Direct PostgreSQL | Static PgPilot | ML PgPilot |
|---|---:|---:|---:|
| Median sampled database CPU (%) | 749.17 | 742.75 | 701.13 |
| Median proxy CPU time (seconds) | N/A | 8.09 | 9.97 |

Database CPU is calculated by averaging the sampled CPU percentage for each PostgreSQL container, summing the three container averages for each run, and taking the median across five runs.

Proxy CPU time is estimated from the difference between the first and last recorded process CPU-time samples. Direct PostgreSQL has no PgPilot proxy in its request path.

### Interpretation

- Static PgPilot showed approximately 0.9% lower sampled aggregate database CPU than direct PostgreSQL.
- ML PgPilot showed approximately 6.4% lower sampled aggregate database CPU than direct PostgreSQL.
- ML consumed more proxy CPU time than static in this experiment.
- Routing distributed database activity across the primary and replicas, whereas direct PostgreSQL concentrated activity on the primary.
- Lower sampled database CPU did not translate into better throughput or latency in the separate Snapshot 5 comparison.

### Measurement Limitations

The resource measurements belong to a separate five-run execution from the latency and throughput measurements in Snapshot 5. They must not be presented as measurements from the same individual runs.

Docker CPU percentages are sampled averages, not total CPU-seconds. Proxy CPU-time differences are approximate and depend on the sampling window. These measurements are indicative and do not establish a definitive resource-efficiency advantage.

### Current Conclusion

Direct PostgreSQL remains the strongest performer in the measured report workload based on the Snapshot 5 throughput and latency medians. Static and ML routing distribute database activity, but neither has demonstrated an overall performance advantage. ML routing remains experimental pending further controlled benchmarks.

## Benchmark Snapshot 6 - Five-Run Resource Comparison (2026-12-25)

Configuration:
- Workload: report
- Users: 8
- Spawn rate: 1 user/second
- Duration: 45 seconds per run
- Repetitions: 5 per configuration
- Targets: Direct PostgreSQL (5433), Static PgPilot (6436), ML PgPilot (6435)
- Result folder: `bench/results/comparison_20261225_102521`
- Resource sampler: 1-second sampling interval

### Resource Collection Validation

- All 15 resource CSV files were generated.
- Every file contained 70 to 75 samples.
- Every file included all five monitored components: primary, replica1, replica2, static proxy, and ML proxy.
- No header-only resource files were found.

### Median Resource Measurements

| Metric | Direct PostgreSQL | Static PgPilot | ML PgPilot |
|---|---:|---:|---:|
| Median sampled database CPU (%) | 749.17 | 742.75 | 701.13 |
| Median proxy CPU time (seconds) | N/A | 8.09 | 9.97 |

Database CPU is calculated by averaging the sampled CPU percentage for each PostgreSQL container, summing the three container averages for each run, and taking the median across five runs.

Proxy CPU time is estimated from the difference between the first and last recorded process CPU-time samples. Direct PostgreSQL has no PgPilot proxy in its request path.

### Interpretation

- Static PgPilot showed approximately 0.9% lower sampled aggregate database CPU than direct PostgreSQL.
- ML PgPilot showed approximately 6.4% lower sampled aggregate database CPU than direct PostgreSQL.
- ML consumed more proxy CPU time than static in this experiment.
- Routing distributed database activity across the primary and replicas, whereas direct PostgreSQL concentrated activity on the primary.
- Lower sampled database CPU did not translate into better throughput or latency in the separate Snapshot 5 comparison.

### Measurement Limitations

The resource measurements belong to a separate five-run execution from the latency and throughput measurements in Snapshot 5. They must not be presented as measurements from the same individual runs.

Docker CPU percentages are sampled averages, not total CPU-seconds. Proxy CPU-time differences are approximate and depend on the sampling window. These measurements are indicative and do not establish a definitive resource-efficiency advantage.

### Current Conclusion

Direct PostgreSQL remains the strongest performer in the measured report workload based on the Snapshot 5 throughput and latency medians. Static and ML routing distribute database activity, but neither has demonstrated an overall performance advantage. ML routing remains experimental pending further controlled benchmarks.

## Benchmark Snapshot 7 - Warmed, Randomized Five-Run Comparison (2026-12-25)

Configuration:
- Workload: report
- Users: 8
- Spawn rate: 1 user/second
- Measured duration: 45 seconds per target
- Warm-up: 15 seconds per target, once before measured repetitions
- Repetitions: 5 per configuration
- Cooldown: 10 seconds
- Target order: randomized independently for each measured repetition
- Targets: Direct PostgreSQL (5433), Static PgPilot (6436), ML PgPilot (6435)
- Result folder: `bench/results/comparison_20261225_105630`

### Run Validation

- All 15 measured stats, resource, console, failure, and exception CSV files were generated.
- All 15 console logs confirmed that all users spawned.
- All 15 failure CSVs and exception CSVs were empty.
- Every resource CSV contained 70 to 75 samples.
- Every resource CSV included all five monitored components: primary, replica1, replica2, static proxy, and ML proxy.
- The benchmark runner completed all measured runs successfully.

### Median Performance Measurements

| Metric | Direct PostgreSQL | Static PgPilot | ML PgPilot |
|---|---:|---:|---:|
| Requests per 45 seconds | 1,972 | 1,749 | 1,796 |
| Throughput (requests/second) | 43.82 | 38.87 | 39.91 |
| Average latency (ms) | 99.23 | 118.96 | 114.24 |
| P50 latency (ms) | 100 | 120 | 120 |
| P95 latency (ms) | 170 | 190 | 190 |
| P99 latency (ms) | 250 | 300 | 330 |
| Failed requests | 0 | 0 | 0 |

### Median Resource Measurements

| Metric | Direct PostgreSQL | Static PgPilot | ML PgPilot |
|---|---:|---:|---:|
| Sampled aggregate database CPU (%) | 718.21 | 768.05 | 713.26 |
| Proxy CPU time (seconds) | N/A | 8.25 | 9.53 |

Database CPU is calculated by averaging the sampled CPU percentage for each PostgreSQL container, summing the three container averages for each run, and taking the median across five runs.

Proxy CPU time is estimated from the difference between the first and last recorded process CPU-time samples. Direct PostgreSQL has no PgPilot proxy in its request path.

### Interpretation

- Direct PostgreSQL achieved the highest median throughput and the lowest median average, P50, P95, and P99 latency.
- ML PgPilot performed better than static PgPilot in median throughput and average latency, while static had a lower median P99.
- ML PgPilot's sampled aggregate database CPU was approximately 0.7% lower than direct PostgreSQL. Static PgPilot's was approximately 6.9% higher.
- ML proxy CPU time was approximately 15.5% higher than static proxy CPU time.
- All configurations completed the workload without failed requests.
- These results do not demonstrate a performance advantage for PgPilot over direct PostgreSQL in this report workload.

### Measurement Limitations

This benchmark used a 15-second warm-up for each target before the five measured repetitions and randomized target order independently for each repetition. Warm-up was performed once per target, not before every repetition.

Docker CPU percentages are sampled averages, not total CPU-seconds. Proxy CPU-time differences are approximate and depend on the sampling window. Five repetitions under one workload are not sufficient to establish general performance or resource-efficiency conclusions.

### Current Conclusion

Direct PostgreSQL remains the strongest performer for the measured report workload. ML routing showed better throughput and average latency than static routing, but neither PgPilot configuration outperformed direct PostgreSQL on the median latency and throughput measures. ML's database CPU usage was close to direct PostgreSQL, with additional proxy CPU overhead.

Further workload profiles and repeated controlled experiments are needed before claiming a general performance advantage for ML routing.

## Benchmark Snapshot 8 - Warmed, Randomized Five-Run Read Comparison (2026-12-25)

Configuration:
- Workload: read
- Users: 8
- Spawn rate: 1 user/second
- Measured duration: 45 seconds per target
- Warm-up: 15 seconds per target, once before measured repetitions
- Repetitions: 5 per configuration
- Cooldown: 10 seconds
- Target order: randomized independently for each measured repetition
- Targets: Direct PostgreSQL (5433), Static PgPilot (6436), ML PgPilot (6435)
- Result folder: `bench/results/comparison_20261225_112455`

### Run Validation
- All 15 measured stats and resource CSV files were generated.
- All 30 failure and exception CSV files were empty.
- Every resource CSV contained 75 to 80 samples.
- Every resource CSV included all five monitored components.
- All 15 measured runs completed successfully.

### Median Performance Measurements

| Metric | Direct PostgreSQL | Static PgPilot | ML PgPilot |
|---|---:|---:|---:|
| Requests per 45 seconds | 4,529 | 4,309 | 4,283 |
| Throughput (requests/second) | 101.50 | 97.20 | 96.25 |
| Average latency (ms) | 9.47 | 12.70 | 13.06 |
| P50 latency (ms) | 3 | 6 | 7 |
| P95 latency (ms) | 38 | 43 | 43 |
| P99 latency (ms) | 52 | 60 | 58 |
| Failed requests | 0 | 0 | 0 |

### Median Resource Measurements

| Metric | Direct PostgreSQL | Static PgPilot | ML PgPilot |
|---|---:|---:|---:|
| Sampled aggregate database CPU (%) | 130.85 | 119.60 | 117.95 |
| Proxy CPU time (seconds) | N/A | 8.16 | 10.17 |

### Interpretation
- Direct PostgreSQL achieved the highest median throughput and lowest median average, P50, P95, and P99 latency.
- Static PgPilot performed slightly better than ML PgPilot in throughput and average latency.
- ML PgPilot had a slightly lower P99 latency than Static PgPilot.
- Both PgPilot configurations showed lower sampled aggregate database CPU than Direct PostgreSQL.
- ML PgPilot used the least sampled database CPU, but its proxy CPU time was approximately 24.6% higher than Static PgPilot.
- All configurations completed all five runs without failed requests or recorded exceptions.

### Limitations
- Warm-up was performed once per target before the five measured repetitions, not before every repetition.
- Docker CPU percentages are sampled averages, not total CPU consumption.
- Proxy CPU time is estimated from process CPU-time deltas.
- Five repetitions of one read workload are insufficient to establish general performance claims.

### Conclusion
Direct PostgreSQL remains the strongest configuration for read-workload latency and throughput. PgPilot showed lower sampled database CPU, but neither static nor ML routing outperformed the direct baseline. ML routing did not demonstrate a clear performance advantage over static routing for this workload.

## Benchmark Snapshot 9 - Warmed, Randomized Five-Run Mixed Comparison (2026-12-25)

Configuration:
- Workload: mixed
- Users: 8
- Spawn rate: 1 user/second
- Measured duration: 45 seconds per target
- Warm-up: 15 seconds per target, once before measured repetitions
- Repetitions: 5 per configuration
- Cooldown: 10 seconds
- Target order: randomized independently for each measured repetition
- Targets: Direct PostgreSQL (5433), Static PgPilot (6436), ML PgPilot (6435)
- Result folder: `bench/results/comparison_20261225_114649`

### Run Validation
- All 15 measured stats and resource CSV files were generated.
- All 15 failure CSV files and all 15 exception CSV files were empty.
- Every resource CSV contained 75 to 80 samples.
- All 15 measured runs completed successfully.

### Median Performance Measurements

| Metric | Direct PostgreSQL | Static PgPilot | ML PgPilot |
|---|---:|---:|---:|
| Requests per 45 seconds | 4,897 | 4,718 | 4,712 |
| Throughput (requests/second) | 108.82 | 104.84 | 104.71 |
| Average latency (ms) | 4.06 | 6.69 | 6.95 |
| P50 latency (ms) | 3 | 6 | 6 |
| P95 latency (ms) | 9 | 14 | 14 |
| P99 latency (ms) | 12 | 19 | 20 |
| Failed requests | 0 | 0 | 0 |

### Median Resource Measurements

| Metric | Direct PostgreSQL | Static PgPilot | ML PgPilot |
|---|---:|---:|---:|
| Sampled aggregate database CPU (%) | 12.02 | 10.66 | 10.54 |
| Proxy CPU time (seconds) | N/A | 7.66 | 8.31 |

### Interpretation
- Direct PostgreSQL achieved the highest median throughput and lowest median average, P50, P95, and P99 latency.
- Static PgPilot performed marginally better than ML PgPilot in throughput and latency.
- Both PgPilot configurations showed lower sampled aggregate database CPU than Direct PostgreSQL.
- ML PgPilot showed slightly lower sampled database CPU than Static PgPilot, but used more proxy CPU time.
- All configurations completed all five runs without failed requests or recorded exceptions.

### Limitations
- Warm-up was performed once per target before the five measured repetitions, not before every repetition.
- Docker CPU percentages are sampled averages, not total CPU consumption.
- Proxy CPU time is estimated from process CPU-time deltas.
- Five repetitions of one mixed workload are insufficient to establish general performance claims.

### Conclusion
Direct PostgreSQL remains the strongest configuration for mixed-workload throughput and latency. PgPilot showed lower sampled database CPU, but neither static nor ML routing outperformed the direct baseline. ML routing did not demonstrate a clear performance advantage over static routing for this workload.

## Snapshot 10 - Controlled write workload comparison

**Protocol**
- Targets: direct PostgreSQL, static PgPilot, and ML PgPilot.
- 5 measured repetitions per target; 8 users; 45 seconds per run.
- 15-second warm-up once per target, 10-second cooldown, randomized target order per repetition.
- Results use the Locust `Aggregated` row.

**Median performance**

| Metric | Direct PostgreSQL | Static PgPilot | ML PgPilot |
|---|---:|---:|---:|
| Requests / 45s | 4688 | 4338 | 4331 |
| Throughput (RPS) | 104.18 | 96.40 | 96.24 |
| Average latency (ms) | 7.13 | 13.34 | 13.79 |
| P50 (ms) | 6 | 11 | 12 |
| P95 (ms) | 13 | 25 | 26 |
| P99 (ms) | 18 | 43 | 42 |

**Median resource measurements**

| Metric | Direct | Static | ML |
|---|---:|---:|---:|
| Aggregate sampled DB CPU (%) | 21.38 | 25.44 | 24.62 |
| Proxy CPU time (seconds) | N/A | 13.33 | 14.06 |

**Reliability and observations**
- All 15 runs reported zero failed requests.
- All 15 failure CSVs and all 15 exception CSVs were empty.
- Resource sampling captured 75 to 80 samples per run.
- Direct PostgreSQL led all measured performance metrics.
- Static PgPilot was marginally ahead of ML in throughput, average latency, P50, and P95. ML had a 1 ms lower P99.
- Both PgPilot configurations had higher sampled aggregate database CPU than direct PostgreSQL. ML also used slightly more proxy CPU time than static.
- ML showed noticeable run-to-run latency variation, particularly in repetitions 3 and 4.

**Conclusion:** This write workload does not demonstrate a performance advantage for PgPilot over direct PostgreSQL or a clear advantage for ML routing over static routing.


# Final Benchmark Summary - Four Workloads

## Experimental Scope

The controlled comparison covered four workload profiles: report, read, mixed, and write.

- Configurations: direct PostgreSQL, static PgPilot, and ML PgPilot.
- Five measured repetitions per configuration per workload.
- 8 users, 45 seconds per measured run, 15-second warm-up once per target, and 10-second cooldown.
- Target order randomized independently for each measured repetition.
- Total: 60 measured runs across four workloads.

## Cross-Workload Performance Summary

The following table compares the median results recorded in Snapshots 7-10. Workloads are kept separate because their request patterns and latency levels differ.

| Workload | Configuration | Throughput (RPS) | Average (ms) | P95 (ms) | P99 (ms) |
|---|---|---:|---:|---:|---:|
| Report | Direct | 43.82 | 99.23 | 170 | 250 |
| Report | Static | 38.87 | 118.96 | 190 | 300 |
| Report | ML | 39.91 | 114.24 | 190 | 330 |
| Read | Direct | 101.50 | 9.47 | 38 | 52 |
| Read | Static | 97.20 | 12.70 | 43 | 60 |
| Read | ML | 96.25 | 13.06 | 43 | 58 |
| Mixed | Direct | 108.82 | 4.06 | 9 | 12 |
| Mixed | Static | 104.84 | 6.69 | 14 | 19 |
| Mixed | ML | 104.71 | 6.95 | 14 | 20 |
| Write | Direct | 104.18 | 7.13 | 13 | 18 |
| Write | Static | 96.40 | 13.34 | 25 | 43 |
| Write | ML | 96.24 | 13.79 | 26 | 42 |

## Cross-Workload Findings

1. Direct PostgreSQL achieved the highest median throughput and lowest median average latency and P95 latency in all four workloads.
2. Direct PostgreSQL also had the lowest median P99 latency in all four workloads.
3. Static PgPilot was ahead of ML PgPilot in most read, mixed, and write performance measures. ML had some isolated wins, including report-workload throughput and average latency, and write-workload P99.
4. The measurements do not establish a consistent performance advantage for ML routing over static routing.
5. PgPilot's sampled database CPU was lower than direct PostgreSQL in the read and mixed workloads, but higher in the report and write workloads. This is not evidence of a general database CPU reduction.
6. Proxy CPU time was measurable overhead for both PgPilot configurations. ML proxy CPU time was higher than static in all four recorded snapshots.
7. All 60 measured runs reported zero failed requests. The validated failure and exception CSV files were empty.

## Interpretation and Project Conclusion

The experiments demonstrate that PgPilot can route the tested workloads without recorded request failures under this benchmark setup. However, the current results do not show that adding the proxy improves throughput or latency over a direct PostgreSQL connection.

The ML routing policy also does not yet demonstrate a reliable performance advantage over static routing. Its isolated wins are not consistent across workloads, and the proxy incurs additional CPU overhead.

The evidence therefore supports a careful conclusion: PgPilot is a working learned-latency routing prototype, but its performance benefit has not been established by these experiments. The original design principle, correctness by rules and performance optimization by machine learning, remains a design objective rather than a proven performance result.

## Limitations and Next Evaluation

- Each workload used five measured repetitions under one fixed user count and duration.
- Warm-up was performed once per target before the measured repetitions, not before every repetition.
- Docker CPU percentages are sampled averages, not total CPU-seconds or a complete measure of system resource consumption.
- Proxy CPU time is estimated from process CPU-time deltas.
- Results are specific to the tested hardware, database configuration, workload implementation, and concurrency level.
- The benchmark does not establish performance under different concurrency levels, longer sustained loads, changing replica lag, failures, or production traffic distributions.
- Further optimization should be driven by measured bottlenecks. Any claimed ML benefit should be validated with additional controlled repetitions and workload conditions before being presented as a performance improvement.

## PostgreSQL Parallelism Investigation - December 25, 2026

### Purpose

After the four-workload PgPilot comparison, a separate diagnostic investigation examined whether PostgreSQL parallel query execution contributes to report-query latency under eight concurrent clients.

The tested report query aggregates the `orders` table by account and sorts the results by aggregate amount.

### Method

- Direct PostgreSQL connection to port 5433.
- Eight Locust users, ramp-up of one user per second.
- 25-second diagnostic runs.
- Compared `max_parallel_workers_per_gather` values of 0, 1, and the default 2.
- Also compared serial and default execution with the mixed workload.
- PostgreSQL CPU was sampled using Docker statistics during the runs.

These were short diagnostic experiments, not part of the formal five-repetition benchmark.

### Report Workload Results

| Workers per query | Repetitions | Median RPS | Median average latency | Median P95 | Median P99 |
|---|---:|---:|---:|---:|---:|
| 0 | 2 | 46.71 | 70.5 ms | 97.5 ms | 115 ms |
| 1 | 2 | 44.69 | 78 ms | 124 ms | 175 ms |
| 2 (default) | 2 | 44.01 | 79.5 ms | 160 ms | 240 ms |

Serial execution performed best in these samples, particularly for tail latency. One-worker execution was variable between repetitions.

### Mixed Workload Results

| Setting | Requests | Throughput | Average | P95 | P99 |
|---|---:|---:|---:|---:|---:|
| Serial (0 workers) | 2,392 | 98.51 RPS | 4 ms | 9 ms | 11 ms |
| Default (2 workers) | 2,354 | 96.30 RPS | 3 ms | 9 ms | 11 ms |

The mixed workload showed little meaningful latency difference between the two settings.

### Interpretation

1. Parallel execution may add contention or scheduling overhead for the report aggregation workload at this concurrency level.
2. The lightweight mixed workload does not show a meaningful benefit from disabling parallel execution.
3. CPU samples during report tests showed substantially higher peaks than during mixed tests.
4. The experiments do not establish that disabling parallelism globally is beneficial.
5. The results are preliminary because there were only two short repetitions per report setting and one mixed repetition per setting.

### Decision

No global PostgreSQL configuration was changed. The default parallel-worker settings remain in place.

Serial execution is a candidate for further investigation with report-heavy workloads, but it should not be adopted as a general database optimization based on these samples alone.

The next optimization work should focus on measured report-query execution costs and PgPilot's consistency/LSN path, while preserving the existing benchmark results as the baseline.

## ML vs Static Report Repeatability Check - December 25, 2026

### Purpose

A follow-up experiment compared the current ML and static PgPilot configurations over three interleaved repetitions of the report workload. The goal was to check whether the earlier report-workload observations were repeatable.

This is a separate diagnostic experiment. It does not replace or modify the formal five-repetition, four-workload benchmark above.

### Method

- ML proxy: port 6435.
- Static proxy: port 6436.
- Report workload, eight Locust users, ramp-up of one user per second.
- Each run lasted 45 seconds.
- Runs were interleaved: ML, Static, ML, Static, ML, Static.
- Three repetitions per configuration.
- All six runs recorded zero failed requests.

### Individual Run Results

| Configuration | Run | Requests | RPS | Average (ms) | P50 (ms) | P95 (ms) | P99 (ms) | Max (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| ML | 1 | 1,436 | 32.13 | 153 | 130 | 460 | 1,200 | 1,629 |
| Static | 1 | 1,499 | 33.50 | 145 | 110 | 370 | 1,300 | 2,758 |
| ML | 2 | 1,892 | 42.43 | 105 | 120 | 160 | 190 | 376 |
| Static | 2 | 1,769 | 39.47 | 117 | 120 | 170 | 240 | 586 |
| ML | 3 | 1,742 | 39.08 | 119 | 120 | 160 | 190 | 396 |
| Static | 3 | 1,775 | 39.64 | 116 | 120 | 170 | 200 | 559 |

### Three-Run Summary

The following values are medians across the three runs. Percentiles are medians of run-level percentiles, not pooled request-level percentiles.

| Metric | ML median | Static median |
|---|---:|---:|
| Requests | 1,742 | 1,769 |
| Throughput (RPS) | 39.08 | 39.47 |
| Average latency | 119 ms | 116 ms |
| P50 | 120 ms | 120 ms |
| P95 | 160 ms | 170 ms |
| P99 | 190 ms | 240 ms |
| Maximum latency | 396 ms | 586 ms |

### Interpretation

1. Throughput was effectively tied across the three repetitions. The median was slightly higher for static routing.
2. Median average latency and P50 were also very close.
3. ML had lower median P95 and P99 latency in this small sample, suggesting a possible tail-latency advantage.
4. Both configurations showed substantial run-to-run variation, especially in the first repetition.
5. All six runs completed without failed requests.

### Decision

This report-only repeatability check suggests a possible ML tail-latency benefit, but it does not establish a general performance advantage. The sample contains only three repetitions of one workload at one concurrency level.

No code or configuration changes are justified by this result alone. The original four-workload benchmark remains the primary performance baseline. Further claims about ML performance require broader controlled evaluation.
