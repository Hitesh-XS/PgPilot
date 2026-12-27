# PgPilot — Gate 2 Benchmark Report

**Date:** 27 December 2026  
**Project:** PgPilot — Learned-Latency PostgreSQL Proxy  
**Benchmark:** Gate 2 v2 Repeat Experiment

## 1. Project Overview

PgPilot is a PostgreSQL proxy designed to improve database query routing for applications such as Django.

Its design principle is:

> Correctness by rules, performance optimization by machine learning.

PgPilot uses deterministic routing rules to protect correctness and consistency. Eligible queries can then be routed using different performance strategies:

- **Static:** Rule-based static routing.
- **Latency-aware:** Routing based on observed latency and backend conditions.
- **ML:** Machine-learning-based routing using predicted query latency.
- **Direct primary:** A control that sends application traffic directly to PostgreSQL primary without passing through PgPilot.

## 2. Benchmark Objectives

The experiment evaluates:

1. Query throughput.
2. P50, P95, and P99 response latency.
3. Routing distribution across PostgreSQL backends.
4. Behavior under constrained replica resources.
5. Foreground request failures.
6. Differences between static, latency-aware, ML, and direct-primary execution.

Two workloads were evaluated:

- **Read:** 80% point reads and 20% report queries.
- **Report:** Report query workload.

## 3. Experimental Setup

| Parameter | Configuration |
|---|---|
| Foreground concurrency | 8 Locust users |
| Ramp-up | 8 users |
| Warm-up | 30 seconds |
| Settling period | 10 seconds |
| Measurement duration | 90 seconds |
| Background connections | 8 direct connections |
| Background target | Replica1 |
| Replica1 CPU limit | 1 CPU |
| Database primary port | 5433 |
| Replica1 port | 5434 |
| Replica2 port | 5435 |
| Proxy benchmark port | 6439 |
| Benchmark repetitions | 2 per strategy/workload |

The direct-primary control used the same Locust workload and timing configuration, with the foreground target changed to primary port 5433.

The background workload continued to stress replica1 during the direct-primary control.

### Measurement procedure

Each run:

1. Started the foreground Locust workload.
2. Allowed 30 seconds for warm-up.
3. Applied the replica1 CPU limit.
4. Started eight background database connections.
5. Started replica probing and CPU sampling.
6. Allowed a 10-second settling period.
7. Collected measurements for 90 seconds.
8. Recorded request latency, throughput, failures, probe latency, CPU usage, and backend statistics where available.

## 4. Benchmark Validation

| Validation | Result |
|---|---:|
| Total valid runs | 14 |
| Passed runs | 14 |
| Failed runs | 0 |
| Foreground Locust errors | 0 |
| Background query errors | 0 |
| Worker errors | 0 |

All 14 benchmark summaries reported successful completion.

The ML Report repetition 2 uses the successful retry1 result. The incomplete original attempt was excluded.

The experiment's stress gate required sufficient CPU and probe samples, replica1 CPU median of at least 95%, and probe median of at least 8.913 ms.

These checks establish that the runs passed the experiment's validation criteria; they do not establish production readiness.

## 5. Read Workload Results

Values below are arithmetic means of the two run-level results.

| Strategy | Mean RPS | P50 (ms) | P95 (ms) | P99 (ms) |
|---|---:|---:|---:|---:|
| Direct primary | 106.994 | 3.786 | 68.472 | 104.188 |
| Static | 81.684 | 6.909 | 92.637 | 1018.764 |
| Latency-aware | 103.333 | 7.976 | 59.065 | 89.979 |
| ML | 104.017 | 7.583 | 62.063 | 83.840 |

### Read workload observations

- Direct primary achieved the highest mean throughput and lowest mean P50 latency.
- Latency-aware routing achieved the lowest mean P95 latency.
- ML achieved the lowest mean P99 latency.
- Static routing had substantially lower throughput and a much higher mean P99 latency.
- ML and latency-aware routing delivered throughput close to the direct-primary control.

The results suggest that intelligent routing can improve tail latency compared with static routing under this experiment's conditions.

However, the direct-primary control had only two repetitions and is not a complete substitute for a broader matched benchmark campaign.

## 6. Report Workload Results

Values below are arithmetic means of the two run-level results.

| Strategy | Mean RPS | P50 (ms) | P95 (ms) | P99 (ms) |
|---|---:|---:|---:|---:|
| Static | 32.950 | 88.082 | 255.950 | 2940.932 |
| Latency-aware | 33.267 | 137.619 | 331.394 | 572.217 |
| ML | 35.472 | 127.886 | 236.282 | 687.312 |

### Report workload observations

- ML achieved the highest mean throughput.
- ML achieved the lowest mean P95 latency.
- Latency-aware routing achieved the lowest mean P99 latency.
- Static routing achieved the lowest mean P50 latency but had substantially worse tail latency.
- The difference between P95 and P99 behavior shows why average latency alone is insufficient for evaluating a database proxy.

No direct-primary report control was included in this experiment.

## 7. Backend Routing Distribution

The following percentages are calculated from the aggregated backend served-counter deltas across the two repetitions.

### Read workload

| Strategy | Primary | Replica1 | Replica2 |
|---|---:|---:|---:|
| Static | 34.04% | 6.46% | 59.51% |
| Latency-aware | 48.68% | 0.34% | 50.98% |
| ML | 47.09% | 0.35% | 52.56% |

### Report workload

| Strategy | Primary | Replica1 | Replica2 |
|---|---:|---:|---:|
| Static | 42.27% | 3.22% | 54.51% |
| Latency-aware | 53.26% | 0.37% | 46.38% |
| ML | 96.37% | 0.61% | 3.02% |

### Routing observations

The read workload shows that latency-aware and ML routing distribute activity between primary and replica2, while replica1 receives very little traffic under the imposed resource constraint.

The Report workload reveals a significant ML routing imbalance:

- Approximately 96.37% of backend activity went to primary.
- Only approximately 3.02% went to replica2.
- Replica1 received approximately 0.61%.

This behavior requires further investigation.

Potential investigation areas include:

- Per-query model predictions.
- Candidate-state and candidate eligibility.
- Predicted latency differences between targets.
- Actual latency versus predicted latency.
- Query fingerprint distribution.
- Model training data coverage and generalization.
- Routing decisions under replica resource pressure.

The aggregate benchmark results identify the imbalance but do not establish its underlying cause.

## 8. Interpretation and Findings

### Finding 1 — Static routing has weaker tail latency

Static routing performed reasonably at P50 but showed substantially worse P99 latency, particularly for the read and report workloads.

This indicates that median performance alone does not adequately describe routing quality.

### Finding 2 — Latency-aware routing performs competitively

Latency-aware routing achieved the lowest mean P95 for the read workload and the lowest mean P99 for the report workload.

This suggests that observed system conditions are useful signals for routing decisions.

### Finding 3 — ML performs competitively, but needs further validation

ML achieved the highest mean read throughput among proxy strategies and the lowest mean read P99.

It also achieved the highest report throughput and lowest report P95.

However, the report workload's strong primary preference is a significant limitation requiring investigation.

### Finding 4 — Resource pressure materially affects the experiment

Replica1 was deliberately constrained to one CPU and stressed with eight background connections.

The replica probe medians were approximately 89–93 ms in the proxy runs and approximately 91 ms in the direct-primary controls.

This represents a heavily constrained environment, not a typical unloaded database deployment.

## 9. Experimental Limitations

The results must be interpreted within the following limitations:

1. Only two repetitions were performed for each strategy/workload combination.
2. The benchmark used one machine and one concurrency level.
3. Replica1 was constrained to one CPU.
4. The experiment used a fixed execution order rather than randomized strategy order.
5. The direct-primary control was performed only for the read workload.
6. Direct-primary foreground traffic does not exercise PgPilot's proxy overhead or routing decisions.
7. CPU sampling was performed on replica1; it does not provide a complete comparison of primary and replica CPU usage.
8. The reported P50, P95, and P99 values are arithmetic means of run-level percentiles, not percentiles calculated from all pooled requests.
9. Backend served-counter deltas are not necessarily equal to Locust request counts.
10. Results under this resource-constrained workload should not be generalized directly to production.

## 10. Conclusion

The Gate 2 v2 repeat experiment successfully evaluated static, latency-aware, and ML routing under constrained replica conditions.

All 14 valid runs passed the benchmark validation criteria, with zero foreground Locust errors.

The results show that:

- Static routing has weaker tail-latency behavior in this experiment.
- Latency-aware routing provides strong P95 and P99 results.
- ML routing performs competitively in throughput and tail latency.
- ML's report workload behavior reveals a substantial primary-routing bias.

The evidence supports continued development and investigation of PgPilot's latency-aware and ML routing strategies.

It does not yet establish a universally superior strategy or production readiness.

## 11. Recommended Next Steps

Priority order:

1. Investigate ML Report primary-routing bias using per-query telemetry and candidate predictions.
2. Repeat benchmarks with randomized strategy order and more repetitions.
3. Add a direct-primary report control.
4. Compare CPU usage across primary and both replicas.
5. Validate prediction accuracy under resource pressure.
6. Test correctness across transactions, session state, prepared statements, replica lag, and failures.
7. Evaluate performance at multiple concurrency levels.
8. Document deployment and failure-recovery behavior.

## 12. Benchmark Artifacts

The experiment's source data is preserved in the `bench` directory.

The 14 summary files follow this naming pattern:

`gate2_v2_repeat_*_summary_20261227.json`

Additional artifacts include:

- Locust raw request CSV files.
- Background direct-query CSV files.
- Replica probe CSV files.
- CPU sampling CSV files.
- Locust standard output and error logs.
- Individual benchmark scripts.

These artifacts provide the underlying evidence for the reported measurements and allow the experiment to be inspected and repeated.

---

**Final status:** Gate 2 v2 repeat benchmark completed successfully. Further ML investigation and broader benchmark validation remain outstanding.