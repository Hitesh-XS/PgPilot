@'
# PgPilot

PgPilot is a consistency-safe PostgreSQL proxy written in Python. It sits between an application and PostgreSQL, classifies queries, routes eligible reads across streaming replicas, and uses latency predictions to optimize target selection.

Its central design principle is:

**Correctness by rules, performance optimization by machine learning.**

Routing rules determine which database targets are safe. The ML model only chooses among eligible targets; it cannot override consistency protections.

## Key Features

- **Consistency-safe routing:** Supports primary and replica routing while preserving read-your-writes and monotonic reads within a session.
- **SQL classification:** Uses `pglast` to classify SQL queries before routing decisions.
- **Replica health and lag tracking:** Monitors replica replay positions and avoids unhealthy or insufficiently caught-up replicas.
- **Connection pooling:** Maintains backend connection pools and records pool-wait metrics.
- **Result caching:** Supports Redis-backed caching with CDC-based table invalidation and LSN-based validity checks. Disabled by default.
- **ML-based latency scoring:** Predicts query latency and selects among safe routing candidates.
- **Telemetry and monitoring:** Exposes Prometheus metrics and JSON statistics, with optional Grafana dashboards.
- **Control plane:** Includes a Django-based control plane for routing policy and model rollout management.

## Architecture

```text
                         Application
                              |
                         PostgreSQL
                           client
                              |
                              v
                    +-------------------+
                    |    PgPilot Proxy  |
                    |                   |
                    | Protocol Handler  |
                    | SQL Classification|
                    | Session Manager   |
                    +-------------------+
                              |
                              v
                    +-------------------+
                    |   Routing Engine  |
                    |                   |
                    | Safety Rules      |
                    | ML Latency Scorer |
                    +-------------------+
                         /          \
                        /            \
                       v              v
                 PostgreSQL       Redis Cache
                   Primary             ^
                  /       \            |
                 v         v           |
             Replica 1  Replica 2      |
                 |         |           |
                 +---- LSN Tracking ---+
                              |
                       CDC Consumer
                              |
                       Table LSN Updates

       Telemetry ---> ML Training ---> Model Serving
            |
            +------> Prometheus ---> Grafana

       Django Control Plane ---> Proxy Policy Updates
## Configuration Reference

PgPilot reads configuration from environment variables and the `.env` file.

| Variable | Default | Description |
|---|---|---|
| `PROXY_HOST` | `127.0.0.1` | Proxy listening address |
| `PROXY_PORT` | `6432` | Proxy client port |
| `PROXY_PASSWORD` | Value of `PG_PASSWORD` | Client password |
| `PRIMARY_HOST` | `127.0.0.1` | PostgreSQL primary host |
| `PRIMARY_PORT` | `5433` | PostgreSQL primary port |
| `PG_PASSWORD` | `postgres` | Default database password |
| `BACKEND_USER` | `postgres` | Backend PostgreSQL username |
| `BACKEND_PASSWORD` | Value of `PG_PASSWORD` | Backend password |
| `REPLICAS` | Empty | Comma-separated replica definitions |
| `MAX_LAG_MS` | `500` | Maximum acceptable replica lag |
| `POOL_MAX_SIZE` | `20` | Maximum connections per backend pool |
| `MAX_CLIENT_CONNECTIONS` | `200` | Maximum client connections |
| `ADMIN_HOST` | `127.0.0.1` | Admin endpoint address |
| `ADMIN_PORT` | `9187` | Admin endpoint port; `off` disables it |
| `TELEMETRY` | `on` | Set to `off` to disable Redis event telemetry |
| `REDIS_URL` | Derived from `REDIS_PORT` | Redis connection URL |
| `CACHE_ENABLED` | `off` | Set to `on` to enable result caching |
| `CACHE_TTL_SECONDS` | `300` | Result-cache time-to-live |
| `MODEL_PATH` | Empty | Optional trained model path |
| `MODEL_RELOAD_INTERVAL` | `30` | Model reload interval in seconds |
| `MODEL_QUANTILE` | `p50` | Latency quantile used for scoring |
| `CONTROL_PLANE_URL` | Empty | Optional control-plane URL |

Configure replicas using this format:

```dotenv
REPLICAS=replica1=127.0.0.1:5434,replica2=127.0.0.1:5435
```

An empty `REPLICAS` value means no read replicas are configured.

Telemetry events use Redis by default. Prometheus metrics remain enabled when Redis event telemetry is disabled. Result caching and control-plane integration are optional.

## Testing

Run the complete test suite:

```powershell
pytest -q
```

Run only the unit tests:

```powershell
pytest tests/unit -q
```

Run the integration tests:

```powershell
pytest tests/integration -q
```

The test suite covers SQL classification, routing safety, session consistency, connection pooling, caching, telemetry and integration with PostgreSQL.

## Monitoring and Operations

PgPilot exposes an HTTP admin endpoint on `127.0.0.1:9187` by default.

| Endpoint | Purpose |
|---|---|
| `/healthz` | Health check |
| `/stats` | JSON runtime statistics |
| `/metrics` | Prometheus metrics |

Example PowerShell checks:

```powershell
Invoke-RestMethod http://127.0.0.1:9187/healthz
Invoke-RestMethod http://127.0.0.1:9187/stats
Invoke-WebRequest http://127.0.0.1:9187/metrics
```

### Optional Prometheus and Grafana

Start the monitoring services using the Compose profile:

```powershell
docker compose -f deploy/docker-compose.yml --env-file .env --profile monitoring up -d
```

Prometheus is exposed on port `9090` and Grafana on port `3000` by default. The included Grafana configuration enables anonymous administrator access for local development only. Do not expose this configuration publicly.

## Benchmarking

PgPilot includes Locust workloads in `bench/locustfile.py`.

Run a baseline workload through the proxy:

```powershell
$env:TARGET_PORT="6432"
$env:WORKLOAD_PROFILE="baseline"
locust -f bench/locustfile.py --headless -u 20 -r 5 -t 30s
```

Available workload profiles include read, write, mixed, bursty and baseline.

Always verify `TARGET_PORT` before benchmarking. Port `6432` targets PgPilot; port `5433` targets PostgreSQL directly and bypasses the proxy.

Record throughput, average latency, p50, p95, p99 and failure count. Repeat runs under comparable conditions before drawing performance conclusions.

PgPilot adds proxy, classification, routing and consistency-management overhead. It should not be assumed to outperform direct PostgreSQL for every workload.

See `WRITEUP.md` for engineering decisions, benchmark results and experimental limitations.

## Known Limitations

- PgPilot is an experimental project, not a production-certified PostgreSQL replacement.
- Routing decisions depend on replica health, replay lag and session consistency requirements.
- ML scoring optimizes only among candidates permitted by routing safety rules.
- Redis-backed result caching requires explicit enablement and correct CDC configuration.
- Control-plane integration is optional and requires separate configuration.
- Benchmark results depend on hardware, database state, workload distribution and concurrency.
- Monitoring credentials and network exposure must be secured before deployment outside local development.

## Current Validation

Latest development validation:

- Full automated test suite: **512 passed**.
- Five repeated report-workload benchmark runs completed for direct PostgreSQL, static PgPilot and ML PgPilot.
- Zero Locust failures across all 15 recorded benchmark runs.
- Benchmark results and experimental limitations are documented in `WRITEUP.md`.

These results describe the tested development environment and are not a guarantee of production reliability or performance.

## Benchmark Results

Latest comparison: 2026-12-25, Locust 2.48.0, 8 users, 45-second report workload, five repetitions per mode. Values below are medians of the five per-run summaries, not pooled request-level percentiles.

| Routing | Median Req/s | Median Avg (ms) | Median P50 (ms) | Median P95 (ms) | Median P99 (ms) | Failures |
|---|---:|---:|---:|---:|---:|---:|
| Direct PostgreSQL | 39.61 | 115.5 | 110 | 220 | 420 | 0 |
| Static PgPilot | 34.22 | 144.2 | 130 | 280 | 460 | 0 |
| ML PgPilot | 31.60 | 161.1 | 140 | 340 | 530 | 0 |

**Result:** Direct PostgreSQL led on median throughput and all reported latency percentiles. Static PgPilot outperformed ML PgPilot on these median measurements. Neither routing strategy demonstrated a performance advantage over direct PostgreSQL in this workload. Resource sampling was incomplete for three runs, so no reliable CPU or memory comparison is claimed.

See `WRITEUP.md` for raw results, methodology, earlier benchmark snapshots and limitations.

## License

No license has been specified in this repository yet.
