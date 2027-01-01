# PgPilot

**Correctness by rules, adaptive performance by observed latency, with experimental ML.**

PgPilot is a PostgreSQL routing proxy that classifies queries, applies conservative correctness rules, and selects eligible database backends using static, observed-latency, or experimental ML scoring.

## Project objectives

PgPilot aims to:

- Route eligible read queries across PostgreSQL replicas.
- Keep writes and correctness-sensitive operations on the primary.
- Monitor replica health and replication lag.
- Maintain connection pools for database backends.
- Measure query latency, routing decisions, and proxy overhead.
- Evaluate observed-latency and experimental ML scoring against static routing.

## Architecture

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
- **Latency model:** Estimates backend latency for experimental ML-based routing.


## Routing modes

| Mode | Behavior |
|---|---|
| `static` | Static/load-aware backend selection. |
| `latency` | Uses observed backend latency. |
| `ml` | Uses model-predicted latency; experimental. |
| `collect` | Collection-oriented scoring. |
| `auto` | ML when `MODEL_PATH` is set; otherwise static. |

Default: `ROUTING_MODE=auto`. An empty `MODEL_PATH` resolves to static routing. Correctness rules determine replica eligibility; scorers do not override them.

## Measured findings

| Experiment | Result | Interpretation |
|---|---|---|
| Latency vs static, 8 users | Total-event P95 was 15.1% lower for point reads and 17.1% lower for reports. | Three repetitions per cell. |
| Proxy overhead, 8 users | Point-read overhead share: static 45.36%, latency 47.71%, ML 50.01%. Report: 3.57%, 3.69%, 6.06%. | Proxy overhead matters proportionally more for point reads. |
| Independent ML holdout H | ML MAE 9.482 ms vs EWMA 9.188 ms, n=124. | No demonstrated ML improvement; ML not promoted. |
| Sticky routing | Point-read overhead 31.39% lower across 10 paired runs. | Remains disabled because report P95 acceptance is inconclusive. |

See [benchmark evidence](docs/benchmarks.md) for conditions, sample counts, caveats, and raw artifacts.

## Optional features

Disabled by default:

- `STICKY_ROUTING_ENABLED=off`
- `PGPILOT_PROFILING=off`
- `CACHE_ENABLED=off`

## Testing

Full test suite: **620 passed in 78.66s**.

## Limitations

- Results depend on workload, concurrency, database state, and replica capacity.
- Run-level percentile averages are not pooled event percentiles.
- Telemetry overhead excludes work after backend relay completion.
- Predictions for unselected backends are not verified actual outcomes.
- Independent holdout results did not establish ML superiority over EWMA.
- Sticky-routing report P95 acceptance remains inconclusive.

## Further reading

- [Benchmark evidence](docs/benchmarks.md)
- [36-run profiling report](bench/results/profiling_overhead_20261231.md)
- [Independent holdout findings](ml/artifacts/independent_holdout_findings_20261231.md)
- [Independent holdout reassessment](ml/artifacts/independent_holdout_reassessment_20261231.md)
- [Earlier comparison — superseded/exploratory](bench/results/benchmark_comparison_20261229.md)
