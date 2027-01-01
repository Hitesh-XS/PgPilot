# PgPilot benchmark evidence

This document separates experiments and records their conditions and limitations.

## 1. Profiling comparison — 2026-12-31

Source: [profiling report](../bench/results/profiling_overhead_20261231.md).

The experiment contained 36 accepted runs: 3 modes × 2 workloads × 2 concurrency levels × 3 repetitions. Modes were static, latency, and ML. Workloads were point read and report. Concurrency was 1 and 8 users. Each run lasted 45 seconds; the first 10 seconds were excluded as warmup. Profiling was disabled and telemetry enabled. All 36 streams were present with no error events.

### Latency-aware versus static P95

At 8 users, these are recorded total-event P95 values (`latency_us + overhead_us`). Each is the arithmetic average of three run-level P95 values, not a pooled event percentile.

| Workload | Mode | Events across 3 runs | Mean run-level P95 |
|---|---|---:|---:|
| Point read | Static | 13,196 | 9,809.35 µs |
| Point read | Latency | 13,296 | 8,325.63 µs |
| Report | Static | 3,947 | 265,696.40 µs |
| Report | Latency | 4,137 | 220,245.98 µs |

Latency-aware P95 was 15.1% lower for point reads and 17.1% lower for reports in these cells. These are descriptive results from three repetitions, not proof of general superiority.

### Proxy overhead share

At 8 users, overhead share is the sum of measured `overhead_us` divided by the sum of measured total latency.

| Workload | Static | Latency | ML |
|---|---:|---:|---:|
| Point read | 45.36% | 47.71% | 50.01% |
| Report | 3.57% | 3.69% | 6.06% |

Proxy overhead is a larger fraction of measured point-read time than report time. The telemetry definition excludes work after backend relay completion; it is not a complete accounting of all proxy cost.

## 2. Independent ML holdout H

Sources: [findings](../ml/artifacts/independent_holdout_findings_20261231.md) and [reassessment](../ml/artifacts/independent_holdout_reassessment_20261231.md).

Training collections A, B, D, E, F, and G were collected on 2026-12-28. Independent holdout H was collected on 2026-12-29 and contained 124 successful events.

| Predictor | Holdout n | MAE |
|---|---:|---:|
| ML P50 | 124 | 9.482 ms |
| EWMA | 124 | 9.188 ms |

The paired mean error difference (ML minus EWMA) was +0.293 ms. Its 95% moving-block bootstrap interval was −0.697 to +1.635 ms and included zero. The evidence does not demonstrate an ML improvement; ML was not promoted.

Actual latency is observed for the selected backend. Predictions for unselected backends are not verified counterfactual outcomes.

## 3. Sticky replica routing — 2027-01-01

Sticky routing is an opt-in scorer wrapper and remains disabled by default.

### Point-read comparison

Across 10 paired runs:

- Sticky off mean measured overhead: 1,941.89 µs.
- Sticky on mean measured overhead: 1,329.57 µs.
- Paired reduction: 31.39%.
- 95% interval: 28.13%–34.66%.
- Replica refresh rate: 38% off versus 18% on.

This is a point-read telemetry-overhead result, not a claim of equivalent end-to-end latency improvement.

Raw telemetry:
- Point-read off baseline (`sticky_static_off_point_read_20270101_telemetry.json`, kept locally)
- Point-read on baseline (`sticky_static_n0_point_read_20270101_telemetry.json`, kept locally)
- Paired files use `sticky_static_off_point_read_pairNN_20270101_telemetry.json` and `sticky_static_n0_point_read_pairNN_20270101_telemetry.json`, pairs 02–10, in `bench/results/`.

### Normal report comparison

There are nine usable telemetry pairs. Pair 6 is excluded from both sides because on-side telemetry is missing and the original off-side file is only 7 bytes.

Across nine valid pairs:

- Off mean measured overhead: 4,736.2 µs.
- On mean measured overhead: 3,980.2 µs.
- Paired overhead reduction: 14.90%.
- 95% interval: 5.69%–24.12%.
- Replica refresh rate: 26.75% off versus 15.89% on.

Report P95 comparisons were mixed. Exact retained values are available for pairs 1–5 and 10, but not all nine valid pairs. A complete nine-pair report P95 interval cannot be calculated from the retained exact-value summary.

Raw report files are in `bench/results/`:
- `sticky_static_off_report_pairNN_20270101*`
- `sticky_static_on_report_pairNN_20270101*`

Pair 6 is excluded. The off-side retry is `sticky_static_off_report_pair06_retry1_20270101.json`.

### Slowed-replica experiment

A separate 10-pair experiment applied 30 ms egress delay to replica 1. This affected all egress traffic, including SQL responses and replication acknowledgements; it was not a pure query-response delay.

Mean paired Locust P95 percentage change was +25.17%, with a 95% paired t interval of −5.43% to +55.77%. The interval crosses the +5% acceptance boundary, so the result is inconclusive.

Telemetry overhead improved by 13.54%, with a 95% interval of 4.98%–22.11%. That does not override the inconclusive P95 result.

Raw files are in `bench/results/`:
- `sticky_static_off_slow30_pairNN_20270101.json`
- `sticky_static_on_slow30_pairNN_20270101.json`

Retries: off pair 9 uses `sticky_static_off_slow30_pair09_retry1_20270101.json`; on pair 8 uses `sticky_static_on_slow30_pair08_retry2_20270101.json`.

### Decision

**Keep sticky routing disabled by default.** Point-read overhead improved, but normal report P95 evidence is incomplete and mixed, and the slowed-replica P95 interval crosses the acceptance boundary. Global enablement is not justified.

## 4. Earlier comparison — superseded/exploratory

Source: [benchmark comparison](../bench/results/benchmark_comparison_20261229.md).

This earlier report used a report workload, 8 users, 45-second runs, and three repetitions per mode.

| Mode | Requests | Throughput | Mean latency | P95 |
|---|---:|---:|---:|---:|
| Direct | 5,671 | 42.40 req/s | 104.3 ms | 173.3 ms |
| Static | 5,517 | 41.26 req/s | 109.3 ms | 163.3 ms |
| ML | 4,965 | 37.33 req/s | 127.0 ms | 190.0 ms |

No workload failures were reported in those performance runs. These historical results are not proof that one strategy is generally best. The source also contains separate preliminary CPU measurements and an ML instrumentation diagnostic; do not combine those diagnostics with this table.

## 5. Reporting rules

1. Record mode, model artifact/hash, workload, concurrency, duration, warmup, and run IDs.
2. Preserve raw Locust results and telemetry.
3. Keep paired comparisons paired; exclude incomplete pairs from both sides.
4. Put sample counts next to reported values.
5. Distinguish pooled event percentiles from averages of run-level percentiles.
6. State the scope of overhead measurements.
7. Do not treat unselected-backend predictions as observed latency.
8. Do not promote an experimental feature based on one favorable workload metric.
