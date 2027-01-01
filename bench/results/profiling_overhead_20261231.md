# PgPilot Routing Overhead Profiling — 2026-12-31

## Experiment status

- **Completed:** 36/36 accepted runs.
- **Design:** 3 routing modes × 2 workloads × 2 user levels × 3 repetitions.
- **Modes:** static, latency, ML.
- **Workloads:** point-read and report.
- **Concurrency:** 1 and 8 users.
- **Duration:** 45 seconds per run.
- **Warm-up exclusion:** first 10 seconds of each run.
- **Profiling:** disabled.
- **Telemetry:** enabled, with a distinct Redis stream and collection run ID per run.
- **Proxy lifecycle:** fresh proxy process per run; graceful shutdown confirmed.
- **Validation:** exact collection run ID and policy version, no error-marked events, non-empty post-warm-up analysis window.
- **Streams:** all 36 expected telemetry streams were present.

## Methodology

For each telemetry event:

- `latency_us` is the recorded latency component.
- `overhead_us` is the recorded proxy overhead component.
- `total_us = latency_us + overhead_us`.
- `overhead_share_pct = sum(overhead_us) / sum(total_us) * 100`.

The reported cell event count is the sum of accepted post-warm-up analysis events across its three repetitions.

For each cell, mean, P50 and P95 are arithmetic averages of the corresponding run-level statistics across the three repetitions. These are **averaged run-level statistics, not pooled-event percentiles**. The overhead share is recomputed from the summed run-level latency and overhead totals, weighted by each run's analysis-event count.

The event-level overhead measure does not include work performed after backend relay completion.

## Results

All latency values below are in microseconds (µs).

### Latency component

| Mode | Workload | Users | Events | Mean µs | P50 µs | P95 µs |
|---|---|---:|---:|---:|---:|---:|
| Static | Point-read | 1 | 1,602 | 3,013.34 | 3,099.17 | 4,423.23 |
| Static | Report | 1 | 1,193 | 25,348.71 | 23,747.33 | 35,556.13 |
| Static | Point-read | 8 | 13,196 | 2,469.28 | 2,076.17 | 4,913.75 |
| Static | Report | 8 | 3,947 | 150,445.14 | 136,684.33 | 256,480.87 |
| Latency | Point-read | 1 | 1,568 | 2,463.96 | 2,415.50 | 4,002.38 |
| Latency | Report | 1 | 1,219 | 24,322.27 | 23,201.33 | 34,328.77 |
| Latency | Point-read | 8 | 13,296 | 2,160.53 | 1,819.00 | 4,276.82 |
| Latency | Report | 8 | 4,137 | 139,869.31 | 130,915.33 | 212,470.12 |
| ML | Point-read | 1 | 1,582 | 2,806.67 | 2,792.17 | 4,108.60 |
| ML | Report | 1 | 1,270 | 23,836.50 | 23,009.00 | 32,442.18 |
| ML | Point-read | 8 | 13,206 | 2,315.23 | 1,891.00 | 4,977.12 |
| ML | Report | 8 | 4,445 | 122,511.97 | 116,825.17 | 175,006.37 |

### Proxy overhead component

| Mode | Workload | Users | Mean µs | P50 µs | P95 µs | Overhead share |
|---|---|---:|---:|---:|---:|---:|
| Static | Point-read | 1 | 647.05 | 616.67 | 1,250.58 | 17.68% |
| Static | Report | 1 | 593.34 | 535.00 | 1,126.52 | 2.29% |
| Static | Point-read | 8 | 2,050.13 | 926.00 | 6,407.17 | 45.36% |
| Static | Report | 8 | 5,530.07 | 5,601.00 | 14,317.73 | 3.57% |
| Latency | Point-read | 1 | 2,278.85 | 2,260.17 | 4,086.33 | 48.04% |
| Latency | Report | 1 | 1,182.67 | 1,002.00 | 2,563.97 | 4.61% |
| Latency | Point-read | 8 | 1,971.09 | 1,414.17 | 5,539.73 | 47.71% |
| Latency | Report | 8 | 5,354.41 | 5,808.33 | 12,508.90 | 3.69% |
| ML | Point-read | 1 | 1,261.46 | 1,158.67 | 2,466.88 | 31.01% |
| ML | Report | 1 | 1,201.65 | 1,052.50 | 2,438.63 | 4.81% |
| ML | Point-read | 8 | 2,315.15 | 1,459.00 | 6,574.43 | 50.01% |
| ML | Report | 8 | 7,913.09 | 7,788.00 | 14,511.67 | 6.06% |

### Total recorded event time (`latency_us + overhead_us`)

| Mode | Workload | Users | Mean µs | P50 µs | P95 µs |
|---|---|---:|---:|---:|---:|
| Static | Point-read | 1 | 3,660.39 | 3,779.50 | 5,436.02 |
| Static | Report | 1 | 25,942.05 | 24,455.33 | 36,094.43 |
| Static | Point-read | 8 | 4,519.42 | 3,765.67 | 9,809.35 |
| Static | Report | 8 | 155,975.20 | 142,265.00 | 265,696.40 |
| Latency | Point-read | 1 | 4,742.81 | 4,680.33 | 7,483.80 |
| Latency | Report | 1 | 25,504.94 | 24,556.00 | 35,328.97 |
| Latency | Point-read | 8 | 4,131.62 | 3,608.83 | 8,325.63 |
| Latency | Report | 8 | 145,223.72 | 135,742.00 | 220,245.98 |
| ML | Point-read | 1 | 4,068.14 | 4,092.83 | 6,120.27 |
| ML | Report | 1 | 25,038.15 | 24,297.83 | 33,448.87 |
| ML | Point-read | 8 | 4,630.37 | 3,897.67 | 9,924.07 |
| ML | Report | 8 | 130,425.06 | 124,772.83 | 184,605.42 |

## Repetition order

- Repetition 1: Static → Latency → ML.
- Repetition 2: Latency → ML → Static.
- Repetition 3: ML → Static → Latency.

## ML model provenance

- Model: `ml\models\shadow_report_heavy_20261218.json`
- SHA256: `36AF5226FAA187177060F7B50F8F015A1047AC43D78690EF00AEB2DC4A0CF2FA`
- Size: 164,592 bytes.
- ML preflight verified model enabled, ready, and loaded from the expected source with 6,367 rows.

## Interpretation

- Point-read overhead share is materially higher than report-workload overhead share at 8 users across all three modes.
- At 1 user, latency-mode point-read overhead share is higher than static and ML in this experiment.
- At 8 users, ML point-read has the highest measured overhead share of the three modes.
- Report workload overhead shares remain comparatively small, between 2.29% and 6.06%.
- These measurements describe this workload, host, database configuration, and run window. They do not establish a universal ranking of routing modes.

## Scope and limitations

- The experiment measures the recorded event fields, not all possible CPU or wall-clock costs inside the proxy.
- Work performed after backend relay completion is excluded from the event-level overhead measure.
- Cell P50/P95 values are averages of the three run-level percentiles, not percentiles recalculated from concatenated raw events.
- The experiment did not train a model, change routing logic, or tune the system.

## Completion

All 36 planned runs were completed and accepted. No application or routing behavior was changed as part of this profiling experiment.
