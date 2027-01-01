# Independent holdout H reassessment ? 2026-12-31

## Scope and method

- Holdout: `ml\artifacts\collection_h_measurement_20261229.jsonl`; model: `ml\artifacts\independent_holdout_model_provenancefix_20261231.json`.
- Exploration rows: **124**, all executed, successful, and paired on the same selected-target observation.
- Model training rows: **549**; training runs: collect_20261228_a, collect_20261228_b, collect_20261228_d, collect_20261228_e, collect_20261228_f, collect_20261228_g.
- Prediction: serving `LatencyModel.predict_with_source(..., quantile='p50')`; all predictions reported source `model`.
- Feature construction: training/serving SHA-1 buckets modulo artifact hash buckets; hour from `time.localtime(ts)`; event-level inflight and lag; selected-target candidate snapshot EWMA fields.
- No missing feature values were imputed. All selected-target EWMA estimates were known.
- Bootstrap: 10,000 resamples, fixed seed `20261231`; percentile 95% intervals.
- Block bootstrap: circular moving blocks of 5 consecutive chronological exploration events; 0 replicates lacked at least one backend and were excluded from backend interval summaries.

## ML versus EWMA absolute error

| Estimator | Mean absolute error | Median absolute error |
|---|---:|---:|
| ML P50 | 9.482 ms | 6.595 ms |
| EWMA | 9.188 ms | 6.866 ms |

Paired difference is **ML absolute error minus EWMA absolute error**; negative favors ML.

| Paired difference | Estimate | IID 95% CI | Block-bootstrap 95% CI |
|---|---:|---:|---:|
| Mean paired difference | 0.293 ms | [-0.595 ms, 1.281 ms] | [-0.697 ms, 1.635 ms] |
| Median paired difference | -0.148 ms | [-0.654 ms, 0.297 ms] | [-0.588 ms, 0.313 ms] |

## Backend actual latency medians

| Backend | n | Actual median | IID 95% CI | Block-bootstrap 95% CI |
|---|---:|---:|---:|---:|
| primary | 56 | 39.917 ms | [35.289 ms, 42.413 ms] | [34.816 ms, 43.054 ms] |
| replica1 | 41 | 42.180 ms | [40.946 ms, 49.335 ms] | [40.690 ms, 50.120 ms] |
| replica2 | 27 | 40.332 ms | [37.398 ms, 43.490 ms] | [36.833 ms, 44.633 ms] |

## Pairwise backend median differences

Difference sign is first backend minus second backend; negative means the first backend's median is lower.

| Difference | Estimate | IID 95% CI | Block-bootstrap 95% CI |
|---|---:|---:|---:|
| replica1-primary | 2.263 ms | [-0.653 ms, 9.632 ms] | [-0.300 ms, 9.285 ms] |
| replica2-primary | 0.415 ms | [-3.691 ms, 5.659 ms] | [-4.135 ms, 5.354 ms] |
| replica1-replica2 | 1.848 ms | [-1.720 ms, 9.366 ms] | [-1.754 ms, 9.847 ms] |

## Counts and time coverage

| Backend | Exploration observations |
|---|---:|
| primary | 56 |
| replica1 | 41 |
| replica2 | 27 |

- First exploration timestamp: 2026-12-29 09:19:39
- Last exploration timestamp: 2026-12-29 09:20:06
- Block-bootstrap usable replicates: 10,000 / 10,000.

## Interpretation notes

- The estimator comparison is paired: both predictions are compared against the same observed latency and selected backend on each of the 124 exploration rows.
- Backend comparisons are observational medians from randomized exploration assignments, not per-query counterfactual outcomes.
- IID intervals assume independent rows. Moving-block intervals preserve short-range chronological dependence over blocks of five consecutive exploration observations.
- A pairwise interval containing zero does not establish a backend median difference at the 95% interval level.
