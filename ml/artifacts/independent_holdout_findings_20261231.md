# PgPilot — Independent ML Holdout Evaluation

**Date:** 31 December 2026  
**Status:** Offline evaluation complete; ML routing not approved.

## 1. Evaluation setup

- Training collections: A, B, D, E, F, G (28 December 2026)
- Independent holdout: H (29 December 2026)
- Training events: 549
- Holdout events: 124
- Query type: read
- Evaluation used a training-only model.

## 2. Predictive accuracy

| Metric | p50 | p95 |
|---|---:|---:|
| Samples | 124 | 124 |
| Median absolute error | 6.59 ms | 19.08 ms |
| Mean absolute error | 9.48 ms | 22.70 ms |

The model's predicted fastest target was replica1, while the actual fastest target was primary.

Actual median latency:
- Primary: 39.917 ms
- Replica1: 42.180 ms
- Replica2: 40.332 ms

Predicted median latency:
- Primary: 40.258 ms
- Replica1: 36.708 ms
- Replica2: 39.591 ms

The predicted ranking was incorrect. The ranking comparison has a methodological limitation: actual medians aggregate executions selected for each target, while predicted medians aggregate candidate appearances. It is therefore not a fully matched counterfactual comparison.

## 3. Replica1 underprediction investigation

Replica1's candidate estimate was materially below its observed median latency.

Evidence:
- All 124 holdout exploration events had valid, fresh candidate estimates.
- Replica1's selected-event estimates showed underprediction in the early and middle portions of the holdout.
- In the late portion, estimates increased and tracked the higher observed latency more closely.
- The observed EWMA updates closely followed the expected alpha=0.2 update equation. No tracker implementation defect was established.

This suggests changing latency conditions and estimator adaptation are relevant factors. It does not establish a single root cause.

## 4. Pre-execution overhead

| Target | Events | Median overhead |
|---|---:|---:|
| Primary | 56 | 0.516 ms |
| Replica1 | 41 | 1.784 ms |
| Replica2 | 27 | 0.670 ms |

All 124 exploration events had:
- Zero primary LSN fetches.
- Zero replica LSN refreshes.

Therefore, LSN refresh activity does not explain the observed overhead difference in this holdout.

The overhead measurement includes pre-execution work such as routing, telemetry preparation, and backend pool acquisition. The available historical events do not isolate these components per query. Pool contention or connection creation remains unverified.

## 5. Data provenance and validation

The evaluation pipeline was corrected to distinguish collection run IDs from policy versions.

The model artifact now records:
- Collection IDs in `run_ids`.
- Policy versions separately in `policy_versions`.

The corrected independent holdout artifacts are:

- `independent_holdout_report_provenancefix_20261231.json`
- `independent_holdout_model_provenancefix_20261231.json`

Validation:
- Focused ML tests: 43 passed.
- Full test suite: 585 passed.
- `git diff --check`: no whitespace errors.

## 6. Conclusion and recommendation

The independent holdout demonstrates that the current model does not reliably identify the fastest target. Replica1 underprediction and the incorrect fastest-target ranking are material limitations.

**Recommendation:**
1. Keep the model in offline/shadow evaluation.
2. Do not approve it for production routing.
3. Preserve existing routing correctness, session pinning, and LSN safeguards.
4. In the next controlled experiment, measure per-target pool acquisition time, connection reuse/creation, and routing computation separately.

The root cause of the additional replica1 pre-execution overhead remains unresolved. No claim of pool contention or connection churn is made.

---
**Overall decision: Further evaluation required; no ML routing promotion.**
