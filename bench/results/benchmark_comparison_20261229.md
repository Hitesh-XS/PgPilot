# PgPilot Benchmark Comparison
Date: 2026-12-29

## Objective
Compare direct PostgreSQL access, PgPilot static routing, and PgPilot ML routing under the same report workload.

## Workload configuration
- Locust: 2.48.0
- Profile: report
- Users: 8
- Spawn rate: 1 user/second
- Duration: 45 seconds per run
- Runs: 3 per mode
- Direct primary port: 5433
- PgPilot proxy port: 6432
- Failures: 0 in all reported performance runs

## Throughput and latency

| Metric | Direct primary | Static PgPilot | ML PgPilot |
|---|---:|---:|---:|
| Requests/sec | 42.40 | 41.26 | 37.33 |
| Average latency (ms) | 104.3 | 109.3 | 127.0 |
| P50 (ms) | 102.3 | 107.0 | 126.7 |
| P95 (ms) | 173.3 | 163.3 | 190.0 |
| P99 (ms) | 233.3 | 220.0 | 236.7 |
| Failures | 0 | 0 | 0 |

## Individual throughput runs

| Mode | Run | Requests | Requests/sec | Avg (ms) | P95 (ms) | P99 (ms) |
|---|---:|---:|---:|---:|---:|---:|
| Direct | 1 | 1787 | 40.11 | 114 | 200 | 280 |
| Direct | 2 | 1865 | 41.83 | 106 | 160 | 210 |
| Direct | 3 | 2019 | 45.27 | 93 | 160 | 210 |
| Static | 1 | 1721 | 38.67 | 120 | 170 | 240 |
| Static | 2 | 1851 | 41.60 | 107 | 160 | 210 |
| Static | 3 | 1945 | 43.51 | 101 | 160 | 210 |
| ML | 1 | 1685 | 38.17 | 122 | 180 | 210 |
| ML | 2 | 1734 | 38.81 | 119 | 190 | 240 |
| ML | 3 | 1546 | 35.01 | 140 | 200 | 260 |

## Database container CPU

CPU percentages are Docker container CPU percentages. Each run used 11 workload samples after excluding the first two startup samples and final shutdown sample.

| Mode | Run 1 | Run 2 | Run 3 | Three-run average |
|---|---:|---:|---:|---:|
| Direct | 961.98% | 881.82% | 905.65% | 916.48% |
| Static | 913.41% | 873.92% | 936.02% | 907.78% |
| ML | 926.49% | 897.75% | 900.27% | 908.17% |

### Average CPU by container

| Mode | Primary | Replica 1 | Replica 2 |
|---|---:|---:|---:|
| Direct | 892.86% | 22.85% | 0.77% |
| Static | 577.44% | 181.91% | 148.43% |
| ML | 581.05% | 179.23% | 147.88% |

## Interpretation

1. Static routing achieved 41.26 requests/sec, approximately 2.7% below direct primary.
2. ML routing achieved 37.33 requests/sec, approximately 12.0% below direct primary.
3. Static routing had the lowest measured P95 and P99 latency.
4. ML had the highest average latency and lowest throughput in this comparison.
5. Combined database CPU was close across all modes: static 907.78%, ML 908.17%, direct 916.48%.
6. The CPU differences are small relative to run-to-run variation and should not be treated as conclusive efficiency improvements.

## Limitations

- Only three runs per mode.
- CPU measurements cover PostgreSQL containers, not the host-side proxy process.
- The benchmark does not isolate proxy CPU, network overhead, or routing/scoring overhead.
- Results are specific to this report workload, concurrency, and machine configuration.
- No confidence intervals or statistical significance tests have been calculated.

## Preliminary conclusion

Static routing is the strongest PgPilot result in this workload: its throughput is close to direct primary and its measured tail latency is lower. ML routing has not demonstrated a performance advantage yet.

Do not claim that ML improves performance or that PgPilot reduces total system CPU based on these measurements alone.

## Recommended next investigation

Measure host-side proxy CPU and isolate ML scoring/routing overhead under the same workload. Preserve the current routing behavior until that investigation identifies a measurable bottleneck.

## Host-side proxy CPU measurement

Two runs per routing mode were sampled using the Windows proxy process CPU time and working set. Each run used the same 8-user, 45-second report workload.

### Average proxy CPU

| Mode | Run 1 | Run 2 | Two-run average |
|---|---:|---:|---:|
| Static | 22.52% | 24.05% | 23.29% |
| ML | 28.06% | 29.36% | 28.71% |

ML used approximately 23.3% more host-side proxy CPU than static routing in these measurements.

### Memory observations

- Static run 2: approximately 178.16–178.18 MB.
- ML run 2: approximately 177.48–180.01 MB.
- Memory measurements are preliminary; process working set is not equivalent to per-request memory usage.

### Verification and limitations

- ML mode was confirmed enabled and ready, with 6,367 model rows.
- After the corrected ML run, proxy serving counters showed 1,746 served requests: primary 1,081, replica 1 359, replica 2 306.
- Locust was launched as a background process and returned exit code 0. Its request failure count was not captured in these CPU sampling runs.
- Two runs per mode are insufficient for strong statistical conclusions.
- CPU percentages are host-process measurements, separate from PostgreSQL container CPU measurements above.
- The initial ML run 2 attempt had very low CPU activity and was repeated after explicitly setting the target port and workload profile. Only the corrected run is included above.

## Updated conclusion

The host-side measurements show higher proxy CPU usage for ML routing than static routing under this report workload. Combined with the earlier throughput and latency results, ML has not demonstrated a performance advantage over static routing in this experiment.

These results are preliminary and workload-specific. They do not establish that ML routing is universally less efficient.


## ML scoring overhead investigation

Date: 2026-12-29

### Instrumentation

Added timing instrumentation around the ML prediction pipeline and LightGBM inference. No routing behavior was changed.

The full test suite passed: 576 tests.

### Two repeated diagnostic runs

Workload: report profile, 8 users, 30 seconds per run.

| Metric | Run 1 | Run 2 |
|---|---:|---:|
| Requests | 1,248 | 1,247 |
| Requests/sec | 42.32 | 42.28 |
| Average latency (ms) | 91 | 91 |
| P50 (ms) | 95 | 96 |
| P95 (ms) | 120 | 120 |
| P99 (ms) | 140 | 130 |
| Failures | 0 | 0 |

### ML scoring instrumentation

Cumulative measurements across both runs:

| Metric | Count | Average (ms) |
|---|---:|---:|
| Prediction pipeline | 2,722 | 0.589 |
| LightGBM inference | 2,722 | 0.440 |
| Router scoring | 2,783 | 0.662 |

Shadow scoring was disabled.

LightGBM inference represented approximately 74.7% of measured prediction pipeline time.

### Interpretation

1. ML scoring overhead was consistently below 1 ms on average.
2. LightGBM inference was the largest measured component of prediction pipeline time.
3. Repeated 30-second workloads produced nearly identical throughput and latency.
4. The measurements do not establish that inference explains the lower throughput or higher proxy CPU observed in the original 45-second comparison.
5. The diagnostic runs are separate from the original three-run benchmark and must not be mixed into its aggregate figures.

### Updated investigation conclusion

ML scoring instrumentation is complete. The measured scoring cost is small, and no optimization is justified by these measurements alone.

The original benchmark conclusion remains unchanged: static routing is currently the strongest PgPilot result for this report workload. ML has not demonstrated a performance advantage.

