"""Proxy settings, loaded from environment variables (and a .env file if present)."""
from __future__ import annotations

import math
import os
from dataclasses import dataclass

from dotenv import load_dotenv


@dataclass(frozen=True)
class ReplicaConfig:
    name: str
    host: str
    port: int


def parse_replicas(text: str) -> tuple[ReplicaConfig, ...]:
    """"replica1=127.0.0.1:5434,replica2=127.0.0.1:5435" -> configs. Empty -> no replicas."""
    out = []
    for part in filter(None, (p.strip() for p in text.split(","))):
        try:
            name, addr = part.split("=", 1)
            host, port = addr.rsplit(":", 1)
            out.append(ReplicaConfig(name.strip(), host.strip(), int(port)))
        except ValueError:
            raise ValueError(f"bad REPLICAS entry {part!r}; expected name=host:port") from None
    names = [r.name for r in out]
    if len(set(names)) != len(names) or "primary" in names:
        raise ValueError("replica names must be unique and must not be 'primary'")
    return tuple(out)


@dataclass(frozen=True)
class Settings:
    listen_host: str = "127.0.0.1"
    listen_port: int = 6432
    client_password: str = "postgres"   # password clients must give the proxy
    primary_host: str = "127.0.0.1"
    primary_port: int = 5433
    backend_user: str = "postgres"      # service credentials toward Postgres
    backend_password: str = "postgres"
    pool_max_size: int = 20
    pool_acquire_timeout: float = 5.0
    max_client_connections: int = 200
    # --- routing (leave replicas empty for plain pass-through to the primary)
    replicas: tuple[ReplicaConfig, ...] = ()
    max_lag_ms: float = 500.0
    poll_interval: float = 0.1
    probe_timeout: float = 1.0
    tracker_database: str = "postgres"
    tracker_pool_max_size: int = 4
    # --- observability
    admin_host: str = "127.0.0.1"
    admin_port: int | None = None        # None = no admin endpoint; 0 = pick a free port
    redis_url: str = ""                  # "" = do not write telemetry events (metrics stay on)
    telemetry_stream: str = "pgp:telemetry"
    telemetry_maxlen: int = 200_000      # approximate Redis Stream length cap
    telemetry_batch: int = 500
    telemetry_flush_interval: float = 0.25
    telemetry_ring: int = 20_000
    policy_version: str = "static-1"
    collection_run_id: str = ""
    profiling_enabled: bool = False
    # --- result cache + CDC (needs REDIS_URL from Phase 5; off by default until explicitly on)
    cache_enabled: bool = False
    cache_ttl_seconds: int = 300
    cache_l1_size: int = 2000
    cdc_slot_name: str = "pgpilot"
    cdc_poll_interval: float = 0.05
    cdc_database: str = "app"
    routing_mode: str = "auto"
    model_path: str = ""
    model_reload_interval: float = 30.0
    model_quantile: str = "p50"
    model_live_quantile: str | None = None
    model_shadow_quantile: str | None = None
    sticky_routing_enabled: bool = False
    sticky_max_inflight_delta: int = 1
    sticky_latency_tolerance_pct: float = 5.0
    # --- control plane (Phase 8). "" = no control plane; proxy uses its own built-in defaults.
    control_plane_url: str = ""
    control_plane_poll_interval: float = 5.0
    control_plane_local_file: str = ""   # "" = use ControlPlaneClient's own default (~/.pgpilot/config.json)

    @classmethod
    def from_env(cls) -> "Settings":
        load_dotenv()
        env = os.getenv
        pg_password = env("PG_PASSWORD", "postgres")
        admin_raw = env("ADMIN_PORT", "9187").strip().lower()
        if env("TELEMETRY", "on").strip().lower() == "off":
            redis_url = ""
        else:
            redis_url = env("REDIS_URL", f"redis://127.0.0.1:{env('REDIS_PORT', '6379')}/0")
        routing_mode = env("ROUTING_MODE", "auto").strip().lower()
        if routing_mode not in {"auto", "static", "latency", "ml", "collect"}:
            raise ValueError("ROUTING_MODE must be auto, static, latency, ml, or collect")
        if routing_mode == "ml" and not env("MODEL_PATH", "").strip():
            raise ValueError("ROUTING_MODE=ml requires MODEL_PATH")

        sticky_enabled = env("STICKY_ROUTING_ENABLED", "off").strip().lower()
        if sticky_enabled not in {"on", "off"}:
            raise ValueError("STICKY_ROUTING_ENABLED must be on or off")

        try:
            sticky_max_inflight_delta = int(
                env("STICKY_MAX_INFLIGHT_DELTA", "1")
            )
        except ValueError:
            raise ValueError(
                "STICKY_MAX_INFLIGHT_DELTA must be an integer"
            ) from None

        try:
            sticky_latency_tolerance_pct = float(
                env("STICKY_LATENCY_TOLERANCE_PCT", "5.0")
            )
        except ValueError:
            raise ValueError(
                "STICKY_LATENCY_TOLERANCE_PCT must be a number"
            ) from None

        if sticky_max_inflight_delta < 0:
            raise ValueError("STICKY_MAX_INFLIGHT_DELTA must be non-negative")
        if (
            not math.isfinite(sticky_latency_tolerance_pct)
            or sticky_latency_tolerance_pct < 0
        ):
            raise ValueError(
                "STICKY_LATENCY_TOLERANCE_PCT must be finite and non-negative"
            )

        return cls(
            routing_mode=routing_mode,
            listen_host=env("PROXY_HOST", "127.0.0.1"),
            listen_port=int(env("PROXY_PORT", "6432")),
            client_password=env("PROXY_PASSWORD", pg_password),
            primary_host=env("PRIMARY_HOST", "127.0.0.1"),
            primary_port=int(env("PRIMARY_PORT", "5433")),
            backend_user=env("BACKEND_USER", "postgres"),
            backend_password=env("BACKEND_PASSWORD", pg_password),
            pool_max_size=int(env("POOL_MAX_SIZE", "20")),
            pool_acquire_timeout=float(env("POOL_ACQUIRE_TIMEOUT", "5")),
            max_client_connections=int(env("MAX_CLIENT_CONNECTIONS", "200")),
            replicas=parse_replicas(env("REPLICAS", "")),
            max_lag_ms=float(env("MAX_LAG_MS", "500")),
            poll_interval=float(env("POLL_INTERVAL", "0.1")),
            probe_timeout=float(env("PROBE_TIMEOUT", "1.0")),
            tracker_database=env("TRACKER_DATABASE", "postgres"),
            tracker_pool_max_size=int(env("TRACKER_POOL_MAX_SIZE", "4")),
            admin_host=env("ADMIN_HOST", "127.0.0.1"),
            admin_port=None if admin_raw in ("", "off", "none", "-1") else int(admin_raw),
            redis_url=redis_url,
            telemetry_stream=env("TELEMETRY_STREAM", "pgp:telemetry"),
            telemetry_maxlen=int(env("TELEMETRY_MAXLEN", "200000")),
            telemetry_batch=int(env("TELEMETRY_BATCH", "500")),
            telemetry_flush_interval=float(env("TELEMETRY_FLUSH_INTERVAL", "0.25")),
            telemetry_ring=int(env("TELEMETRY_RING", "20000")),
            policy_version=env("POLICY_VERSION", "static-1"),
            collection_run_id=env("COLLECTION_RUN_ID", ""),
            profiling_enabled=env("PGPILOT_PROFILING", "off").strip().lower() == "on",
            cache_enabled=env("CACHE_ENABLED", "off").strip().lower() == "on",
            cache_ttl_seconds=int(env("CACHE_TTL_SECONDS", "300")),
            cache_l1_size=int(env("CACHE_L1_SIZE", "2000")),
            cdc_slot_name=env("CDC_SLOT_NAME", "pgpilot"),
            cdc_poll_interval=float(env("CDC_POLL_INTERVAL", "0.05")),
            cdc_database=env("CDC_DATABASE", "app"),
            model_path=env("MODEL_PATH", ""),
            model_reload_interval=float(env("MODEL_RELOAD_INTERVAL", "30")),
            model_quantile=env("MODEL_QUANTILE", "p50"),
            model_live_quantile=env("MODEL_LIVE_QUANTILE", "").strip().lower() or None,
            model_shadow_quantile=env("MODEL_SHADOW_QUANTILE", "").strip().lower() or None,
            sticky_routing_enabled=sticky_enabled == "on",
            sticky_max_inflight_delta=sticky_max_inflight_delta,
            sticky_latency_tolerance_pct=sticky_latency_tolerance_pct,
            control_plane_url=env("CONTROL_PLANE_URL", ""),
            control_plane_poll_interval=float(env("CONTROL_PLANE_POLL_INTERVAL", "5")),
            control_plane_local_file=env("CONTROL_PLANE_LOCAL_FILE", ""),


        )