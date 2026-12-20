# PgPilot Benchmark Report --- 2026-12-20

## Executive summary

Under the tested 32-user, 90-second `report` workload, static routing
outperformed the current ML routing configuration in both benchmark
pairs. All four runs recorded zero request failures.

**Decision:** retain static routing as the default. Keep ML routing
experimental; do not promote the current model based on these results.

The repeat pair reversed the order of the first pair (ML first, then
static), and static still won. This reduces concern that the first
result was caused solely by run order, although two pairs are not enough
to establish broad statistical significance.

## Test methodology

-   Date: 2026-12-20
-   Load generator: Locust 2.48.0
-   Workload profile: `report`
-   Target: PgPilot proxy on port `6434`
-   Concurrency: 32 users
-   Spawn rate: 4 users/second
-   Run duration: 90 seconds
-   Compared modes: static least-in-flight routing and current ML
    latency-model routing
-   Result source: Locust CSV statistics generated for each run

### Run order

  Pair      First run   Second run
  --------- ----------- ------------
  Initial   Static      ML
  Repeat    ML          Static

## Results

All response times are milliseconds.

  ----------------------------------------------------------------------------------------------------
  Run       Routing     Requests   Failures   Throughput        Avg     P50     P95     P99        Max
                                                 (req/s)                                    
  --------- --------- ---------- ---------- ------------ ---------- ------- ------- ------- ----------
  Initial   Static         3,319          0        37.02     750.29     690   1,400   1,800      2,360

  Initial   ML             2,427          0        27.05   1,048.35     950   2,100   2,800   3,539.74

  Repeat    Static         3,526          0        39.36     702.40     640   1,400   1,700   2,262.05

  Repeat    ML             2,044          0        22.85   1,250.52   1,200   2,500   3,100   4,132.06
  ----------------------------------------------------------------------------------------------------

## Repeat-pair comparison

The repeat pair is the order-reversed run and is useful as a check
against a simple run-order explanation.

  Metric                   Static            ML      Static advantage
  ----------------- ------------- ------------- ---------------------
  Requests                  3,526         2,044   72.5% more requests
  Throughput          39.36 req/s   22.85 req/s          72.2% higher
  Average latency       702.40 ms   1,250.52 ms           43.8% lower
  P50                      640 ms      1,200 ms           46.7% lower
  P95                    1,400 ms      2,500 ms           44.0% lower
  P99                    1,700 ms      3,100 ms           45.2% lower
  Failures                      0             0                 Equal

## Telemetry and correctness checks

For the static repeat run, the proxy `/stats` endpoint reported:

-   Mode: `routed`
-   Served requests: primary 1,896; replica1 1,663
-   Replica1 healthy with reported lag of 0 ms
-   Telemetry events written: 3,559
-   Telemetry write errors: 0
-   Dropped telemetry events: 0
-   Telemetry sink healthy

The full automated test suite completed successfully:

``` text
508 passed in 78.22s
```

## Interpretation

1.  Static routing delivered higher throughput and lower average and
    tail latency in both measured pairs.
2.  The repeat pair reversed execution order and still favored static
    routing.
3.  Zero request failures were observed in all four runs.
4.  The results apply to this workload, machine, database setup, proxy
    configuration, and model version. They do not prove static routing
    is universally better for every workload.
5.  The ML model's prediction quality metrics alone are not sufficient
    to establish routing benefit. The end-to-end benchmark is the
    relevant operational comparison.

## Limitations

-   Only two benchmark pairs were run; there are not enough repetitions
    for a robust statistical significance claim.
-   No CPU or memory comparison is included in this report because a
    complete, synchronized set of per-run resource measurements was not
    provided.
-   The benchmark measures the `report` workload at 32 concurrent users;
    other read/write mixes and concurrency levels may behave
    differently.
-   The initial and repeat pairs were run at different times. Reversing
    order helps, but does not eliminate environmental drift.
-   This comparison evaluates the current ML model/configuration, not
    every possible ML routing strategy.

## Conclusion and next decision

**Keep static least-in-flight routing as the default. Do not promote the
current ML model.**

The ML work remains useful as an experimental path. Any future ML
promotion should require repeatable end-to-end gains over static routing
on the same workload, with throughput, P50/P95/P99, failures, and CPU
measured under controlled conditions.

## Source artifacts

The following Locust result files are the source of the reported
statistics:

-   `ml/static_high_concurrency_20261220_stats.csv`
-   `ml/ml_high_concurrency_20261220_stats.csv`
-   `ml/ml_repeat_20261220_stats.csv`
-   `ml/static_repeat_20261220_stats.csv`

Corresponding `*_stats_history.csv`, `*_failures.csv`, and
`*_exceptions.csv` files are also retained in the `ml/` directory.
