# PgPilot

A learned, consistency-safe PostgreSQL proxy, built in Python. It sits between a Django app and Postgres, routes reads across replicas and a result cache using learned latency predictions, and never returns stale or wrong data.

**Zero application code changes:** point your app's DB host/port at the proxy and you're done.

> **Status:** All eight phases of the original design are built and tested (483 tests). See [WRITEUP.md](WRITEUP.md) for the full build retrospective, benchmark methodology, and known limitations.

---

## What It Does

- **Consistency-safe routing:** Routes reads across a primary and any number of streaming replicas using a learned latency model while guaranteeing **read-your-writes** and **monotonic reads** per session.
- **AST-level query classification:** Classifies every query with `pglast` (`libpg_query`) to decide, before anything else, whether it is safe to consider for a replica or the cache.
- **CDC-invalidated caching:** Caches read results in Redis, invalidated by a logical-replication (CDC) consumer that tracks the last commit LSN of every table.
- **Observability out of the box:** Exposes Prometheus metrics, a JSON `/stats` endpoint, and optional Grafana dashboards.
- **Control plane & safe rollouts:** Ships a Django control plane for routing policy, per-query overrides, and a model rollout pipeline (`shadow` → `canary` → `full`) with a one-click kill switch.
- **Correctness by rules, speed by ML:** The learned model only ever chooses among targets a rules engine has already proven safe—a bad model cannot return stale data, it can only route sub-optimally.

---

## Quick Start

### 1. Set up the environment and stack

```bash
# Windows
python -m venv .venv && .venv\Scripts\activate
copy .env.example .env

# macOS / Linux
# python -m venv .venv && source .venv/bin/activate
# cp .env.example .env

pip install -r requirements.txt
docker compose -f deploy/docker-compose.yml --env-file .env up -d
python scripts/check_stack.py
pytest -q
```

Expected output: **~483 passed** (a handful skip automatically if Docker, the replicas, or Redis aren't reachable at test time—see `pytest.mark.skipif` in the integration test files).

### 2. Run the proxy

```bash
python -m proxy
```

It listens on `PROXY_PORT` (default `6432`) and forwards to the primary on `PRIMARY_PORT` (default `5433`). Point any Postgres client at it exactly as you would the real database.

---

## Architecture

```text
Django app ──psycopg──▶ PROXY (asyncio) ──classify──▶ ROUTER ◀── learned latency model
                              │                         │
                         result cache              LSN tracker
                    (Redis, CDC-invalidated)   (primary + replicas)
                              │                         │
                              └────────────┬────────────┘
                                           │
                         Primary ──── Replica 1 ──── Replica 2
                            │
                  logical slot (test_decoding) ──▶ CDC consumer ──▶ Redis (table_lsn)

Telemetry (Redis Streams) ──▶ ml.train.train (LightGBM) ──▶ model.json ──▶ ml.serve (shadow/canary)
Django control plane (routing policy, rollout stage, kill switch) ◀──▶ proxy (polls every 5s)
```

*(Full detail in the original architecture notes in this repository's history; the summary above reflects what is built and tested.)*

---

## Repository Layout

```text
pgpilot/
├── proxy/          # protocol/, pool/, classify/, lag/, router/, cache/, telemetry/, session/
├── cdc/            # logical-slot consumer + table-LSN publisher
├── ml/             # features/, train/, serve/
├── control_plane/  # Django project: registry app (policy, rollout, kill switch), REST API
├── bench/          # Locust load + consistency harness
├── scripts/        # setup, diagnostics, training, benchmarking, dashboard generation
├── deploy/         # docker-compose.yml, Prometheus, Grafana provisioning
└── tests/          # unit/ (no infra needed) and integration/ (needs Docker + Redis)
```

---

## Configuration

Every setting has a sensible, safe-by-default value (`proxy/config.py`); the proxy runs as a plain pass-through with nothing configured beyond `PRIMARY_PORT`. Opt-in layers are each independently toggleable via `.env`:

| Feature | Turn on with | Off by default because |
| :--- | :--- | :--- |
| **Replica routing** | `REPLICAS=name=host:port,...` | Nothing to route to otherwise |
| **Telemetry events** | `REDIS_URL` *(auto-derived from `REDIS_PORT` if unset)* | Adds Redis writes to the hot path |
| **Result cache + CDC** | `CACHE_ENABLED=on` | Needs `wal_level=logical` and a replication slot |
| **Shadow/canary model** | `MODEL_PATH=model.json` | Needs a trained model first |
| **Control plane** | `CONTROL_PLANE_URL=http://...` | The proxy works standalone without it |

---

## Testing

```bash
pytest tests/unit -q   # pure logic, no infra, runs in seconds
pytest -q              # everything, needs Docker + Redis for ~110 integration tests
```

The test suite includes Hypothesis property tests and a model-based state-machine proof (`tests/unit/test_consistency_model.py`) that simulates stale polls, replica crashes, and arbitrary (even adversarial) scorer behavior, asserting that **read-your-writes** and **monotonic reads** hold in every generated history—plus a companion test proving the proof itself catches an earlier, flawed design.

---

## License

TBD