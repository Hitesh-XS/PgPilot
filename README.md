# PgPilot

**Correctness by rules, performance optimization by machine learning.**

PgPilot is a learned-latency PostgreSQL proxy designed to sit between an application and PostgreSQL. It classifies incoming queries, applies conservative routing rules, and selects suitable database backends for eligible reads.

The project explores whether latency-aware and machine-learning-based routing can improve application performance while preserving PostgreSQL correctness.

---

## 1. Project objectives

PgPilot aims to:

- Route eligible read queries across PostgreSQL replicas.
- Keep writes and correctness-sensitive operations on the primary.
- Monitor replica health and replication lag.
- Maintain connection pools for database backends.
- Measure query latency and routing behavior.
- Learn backend latency patterns and use predictions to select a destination.
- Compare direct PostgreSQL access with static, latency-aware, and ML-based routing.

The central design principle is:

**Correctness is enforced by rules; performance optimization is guided by measured and predicted latency.**

## 2. Architecture

The application connects to PgPilot, which communicates with the PostgreSQL primary and read replicas.

```text
             Django Application
                     |
                     v
                PgPilot Proxy
                     |
          +----------+----------+
          |                     |
          v                     v
    Query Classifier       Session Manager
          |                     |
          +----------+----------+
                     |
                     v
               Routing Engine
                     |
          +----------+----------+
          |          |          |
          v          v          v
       Primary    Replica 1  Replica 2
          |          |          |
          +----------+----------+
                     |
                     v
             PostgreSQL Cluster

       Redis: telemetry and supporting data
       Admin API: health, statistics and metrics
```

### Main components

- **Query classifier:** Identifies reads, writes, transactions, session operations, DDL, COPY, and other query types.
- **Routing rules:** Enforces primary-only behavior for operations that may affect correctness or session state.
- **Replica monitoring:** Tracks replica health and replication lag.
- **Consistency handling:** Uses primary LSN information and replica refresh checks where required.
- **Connection pooling:** Reuses backend connections.
- **Telemetry:** Records routing decisions, latency, overhead, and backend activity.
- **Admin API:** Exposes health and runtime statistics.
- **Latency model:** Estimates backend latency to support ML-based routing.

## 3. Routing strategies

The benchmark evaluates four configurations.

| Configuration | Description |
|---|---|
| Direct primary | Application connects directly to the PostgreSQL primary. |
| Static routing | PgPilot routes eligible reads using a static load-aware strategy. |
| Latency routing | PgPilot uses measured latency information to select a backend. |
| ML routing | PgPilot uses model-predicted latency to select a backend. |

The classifier and correctness rules remain responsible for deciding which operations are eligible for replica routing.

Unknown queries, parsing failures, writes, DDL, COPY, session-sensitive operations, and other correctness-sensitive cases are handled conservatively.

## 4. Benchmark methodology

The Gate 2 benchmark compared the four configurations under controlled replica contention.

### Test environment

- PostgreSQL primary with two read replicas.
- Replica 1 CPU limit: 1 CPU.
- Eight background connections used to create contention.
- Each benchmark run lasted 90 seconds.
- Read and report workloads were evaluated separately.
- Each configuration was repeated twice.
- ML report's second repetition used the recorded retry run.

### Contention validation

The unloaded probe baseline was approximately **3.138 ms**.

During the benchmark, the median probe latency was approximately **91 ms**, indicating substantial contention.

The benchmark validation gate required:

- Median CPU utilization of at least 95%.
- Probe latency of at least 8.913 ms.
- At least 20 valid probe samples.
- No Locust errors.
- No background-worker errors.
- No probe errors.

All 14 recorded benchmark runs passed their validation gates.

Passing the validation gate confirms that the run met the test conditions. It does not establish that a particular routing strategy is statistically superior.

## 5. Benchmark results

The following values are averages across the two recorded repetitions. Latency values are in milliseconds.

### Read workload

| Configuration | Throughput (req/s) | P50 | P95 | P99 |
|---|---:|---:|---:|---:|
| Direct primary | 107.00 | 3.79 | 68.47 | 104.19 |
| Static | 81.68 | 6.91 | 92.64 | 1018.76 |
| Latency | 103.33 | 7.98 | 59.06 | 89.98 |
| ML | 104.02 | 7.58 | 62.06 | 83.84 |

**Read workload observations**

- Direct primary achieved the highest throughput and lowest P50 latency.
- Latency routing achieved a lower average P95 than direct primary.
- ML routing achieved throughput close to direct primary.
- ML routing produced the lowest average P99 among the four configurations.
- Static routing showed substantially weaker throughput and highly variable P99 latency.

### Report workload

| Configuration | Throughput (req/s) | P50 | P95 | P99 |
|---|---:|---:|---:|---:|
| Static | 32.95 | 88.08 | 255.95 | 2940.93 |
| Latency | 33.27 | 137.62 | 331.39 | 572.22 |
| ML | 35.47 | 127.89 | 236.28 | 687.31 |

**Report workload observations**

- ML routing achieved the highest average throughput.
- ML routing achieved the lowest average P95.
- Latency routing achieved the lowest average P99.
- Static routing showed particularly high P99 latency.
- ML routing selected the primary for most report queries under the tested contention conditions.

The ML router's preference for the primary was consistent with its live latency predictions: it estimated the primary to be faster for most report queries in these runs.

## 6. Interpretation

The results demonstrate that routing strategy matters under contention, but no single strategy won every metric.

### What worked

- PgPilot successfully routed eligible reads across the database cluster.
- The proxy completed the recorded benchmark runs without reported workload errors.
- Latency-aware routing achieved read throughput close to direct-primary access.
- ML routing achieved the highest average report throughput and best average report P95.
- ML routing achieved the lowest average read P99.

### What remains unresolved

- Direct primary access remained strongest for read P50 and throughput.
- Latency routing performed better than ML on report P99.
- Static routing showed considerable tail-latency instability.
- ML routing favored the primary heavily for the report workload.
- Two repetitions are insufficient to establish statistical significance or generalize to production workloads.

The ML results are promising, but they do not prove that the current model is optimal.

## 7. ML model evaluation

The ML routing configuration used a trained latency model to predict backend response times.

The model was active during the measured benchmark windows, and telemetry confirmed that live model predictions were used for routing decisions.

For the report workload, selected-primary prediction results were:

| Run | Actual median | Predicted median | Median absolute error |
|---|---:|---:|---:|
| ML report R1 | 111.27 ms | 113.87 ms | 12.11 ms |
| ML report R2 | 121.58 ms | 124.77 ms | 12.50 ms |

The model's primary predictions were reasonably close to observed selected-primary latency in these runs.

However, actual latency is observed only for the backend that was selected. Predictions for unselected backends cannot be treated as verified actual outcomes without additional measurements.

This is an important limitation for future model evaluation.

## 8. Testing and validation

Previously recorded project test results:

- Full test suite: **505 passed**.
- ML and configuration tests: 19 passed.
- Telemetry integration tests: 10 passed.
- Router, ML, and telemetry focused tests: 47 passed.

The Gate 2 benchmark additionally completed 14 recorded runs with passing validation gates and zero reported workload, background, probe, or worker errors.

## 9. Limitations

The current benchmark has several limitations:

1. Only two repetitions were collected for each configuration and workload.
2. Report workload P99 values showed considerable run-to-run variation.
3. The benchmark used a specific synthetic workload and contention setup.
4. Results may differ with other database sizes, query distributions, replica capacities, and application traffic.
5. Predictions for unselected backends require additional validation before their accuracy can be established.
6. The current ML model has not yet demonstrated consistent superiority across every metric.

These limitations should be considered when interpreting the results.

## 10. Future work

The next development phase will focus on improving the ML routing system.

Planned investigations include:

- Improving training-data quality and coverage.
- Evaluating feature importance and feature engineering.
- Improving P50 and P95 latency prediction.
- Investigating tail-latency prediction and calibration.
- Reducing unnecessary primary routing.
- Evaluating replica-specific prediction accuracy.
- Improving exploration and online adaptation.
- Comparing model predictions with measured backend outcomes.
- Running repeated benchmarks against the preserved baseline.

Any proposed improvement must be validated against the same workload and contention conditions.

## 11. Conclusion

PgPilot demonstrates a PostgreSQL proxy architecture that combines correctness-oriented routing rules with static, latency-aware, and machine-learning-based backend selection.

The Gate 2 benchmark shows that ML routing is promising: it achieved the highest average report throughput, the lowest average report P95, and the lowest average read P99 in the recorded experiments.

However, direct primary access and latency-aware routing remained stronger on certain metrics.

The next phase will focus on improving the ML model and evaluating whether it can deliver more consistent performance across workloads, rather than optimizing for a single benchmark metric.

**The goal is not simply to make the model predict latency. The goal is to make its routing decisions measurably better.**