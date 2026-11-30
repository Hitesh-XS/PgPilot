"""Writes the Grafana dashboard JSON: deploy/grafana/dashboards/pgpilot.json

    python scripts/make_dashboard.py

Every query below was checked against a real Prometheus scraping a running proxy.
"""
import json
from pathlib import Path

DS = {"type": "prometheus", "uid": "prometheus"}
OUT = Path(__file__).resolve().parents[1] / "deploy" / "grafana" / "dashboards" / "pgpilot.json"


def target(expr, legend="", ref="A"):
    return {"datasource": DS, "expr": expr, "legendFormat": legend, "refId": ref}


def stat(pid, title, expr, x, y, unit="short", w=4):
    return {"id": pid, "type": "stat", "title": title, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": 4},
            "targets": [target(expr)],
            "fieldConfig": {"defaults": {"unit": unit, "decimals": 1 if unit == "ops" else 0}, "overrides": []},
            "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                        "colorMode": "value", "graphMode": "area"}}


def ts(pid, title, targets, x, y, unit="short", w=12, h=8, stack=False):
    ts_targets = [target(e, l, chr(65 + i)) for i, (e, l) in enumerate(targets)]
    custom = {"lineWidth": 1, "fillOpacity": 10, "showPoints": "never"}
    if stack:
        custom["stacking"] = {"mode": "normal", "group": "A"}
    return {"id": pid, "type": "timeseries", "title": title, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": ts_targets,
            "fieldConfig": {"defaults": {"unit": unit, "custom": custom}, "overrides": []},
            "options": {"legend": {"displayMode": "list", "placement": "bottom"},
                        "tooltip": {"mode": "multi"}}}


def q(p, metric, by="le"):
    return f"histogram_quantile({p}, sum by ({by}) (rate({metric}_bucket[1m])))"


QD, OV = "pgpilot_query_duration_seconds", "pgpilot_proxy_overhead_seconds"
panels = [
    stat(1, "Clients connected", "pgpilot_client_connections_active", 0, 0),
    stat(2, "Cycles / s", "sum(rate(pgpilot_queries_total[1m]))", 4, 0, "ops"),
    stat(3, "Errors / s", 'sum(rate(pgpilot_queries_total{outcome="error"}[1m])) or vector(0)', 8, 0, "ops"),
    stat(4, "Replicas healthy", "sum(pgpilot_replica_healthy) or vector(0)", 12, 0),
    stat(5, "Telemetry sink healthy", "min(pgpilot_telemetry_sink_healthy) or vector(0)", 16, 0),
    stat(6, "Uptime", "pgpilot_uptime_seconds", 20, 0, "s"),
    ts(7, "Cycles per second, by target", [("sum by (target) (rate(pgpilot_queries_total[1m]))", "{{target}}")], 0, 4, "ops", stack=True),
    ts(8, "Backend latency p50 / p95 / p99", [(q(0.5, QD), "p50"), (q(0.95, QD), "p95"), (q(0.99, QD), "p99")], 12, 4, "s"),
    ts(9, "p99 latency, by target", [(q(0.99, QD, "le, target"), "{{target}}")], 0, 12, "s"),
    ts(10, "Proxy overhead p50 / p99 (classify + route + lease)", [(q(0.5, OV), "p50"), (q(0.99, OV), "p99")], 12, 12, "s"),
    ts(11, "Routing decisions per second, by reason", [("sum by (reason) (rate(pgpilot_routing_decisions_total[1m]))", "{{reason}}")], 0, 20, "ops", stack=True),
    ts(12, "Replica lag", [("pgpilot_replica_lag_seconds", "{{replica}}")], 12, 20, "s"),
    ts(13, "Replica healthy (1 = receiving traffic)", [("pgpilot_replica_healthy", "{{replica}}")], 0, 28),
    ts(14, "Pool connections", [('sum by (target, state) (pgpilot_pool_connections{state=~"idle|leased"})', "{{target}} {{state}}")], 12, 28),
    ts(15, "LSN fetches per second", [("sum by (type, outcome) (rate(pgpilot_lsn_fetches_total[1m]))", "{{type}} {{outcome}}")], 0, 36, "ops"),
    ts(16, "Retries, relay-mode switches and session pins per second", [
        ("sum(rate(pgpilot_retries_total[1m])) or vector(0)", "retries on another target"),
        ("sum(rate(pgpilot_relay_mode_switches_total[1m])) or vector(0)", "relay-mode switches"),
        ("sum by (reason) (rate(pgpilot_session_pins_total[1m]))", "pinned: {{reason}}")], 12, 36, "ops"),
    ts(17, "Telemetry events per second, by fate", [("sum by (result) (rate(pgpilot_telemetry_events_total[1m]))", "{{result}}")], 0, 44, "ops"),
    ts(18, "Rows and bytes returned per second", [
        ("sum(rate(pgpilot_rows_returned_total[1m]))", "rows/s"),
        ("sum(rate(pgpilot_bytes_returned_total[1m]))", "bytes/s")], 12, 44),
]
dash = {"uid": "pgpilot-overview", "title": "PgPilot overview", "tags": ["pgpilot"], "timezone": "browser",
        "schemaVersion": 39, "version": 1, "refresh": "5s", "time": {"from": "now-15m", "to": "now"},
        "panels": panels, "templating": {"list": []}, "annotations": {"list": []}}

if __name__ == "__main__":
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(dash, indent=2))
    print(f"wrote {OUT}  ({len(panels)} panels)")