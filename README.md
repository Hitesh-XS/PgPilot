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