"""Polls the Django control plane's /api/v1/config, with a local-file fallback.

README: "proxy runs without it" -- so every failure mode here degrades to "keep using
whatever config was last known good" rather than raising. On a cold start with no config
file either, the DEFAULT LiveConfig below is used, which matches the proxy's own built-in
defaults (session consistency, no model, no canary), so a control plane that is simply absent
is indistinguishable from one that has never been configured.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from dataclasses import dataclass, field
from pathlib import Path

import requests

log = logging.getLogger("pgpilot.control")

DEFAULT_CONFIG_FILE = str(Path.home() / ".pgpilot" / "config.json")


@dataclass(frozen=True)
class FingerprintOverride:
    level: str | None = None
    cache_denied: bool = False


@dataclass(frozen=True)
class LiveConfig:
    version: float = 0.0
    default_level: str = "session"
    max_lag_ms: float = 500.0
    epsilon: float = 0.0
    fingerprint_overrides: dict[str, FingerprintOverride] = field(default_factory=dict)
    rollout_stage: str = "shadow"
    canary_percent: float = 0.0
    kill_switch: bool = False
    model_path: str | None = None
    model_quantile: str = "p50"

    def to_json(self) -> dict:
        return {
            "version": self.version, "default_level": self.default_level,
            "max_lag_ms": self.max_lag_ms, "epsilon": self.epsilon,
            "fingerprint_overrides": {k: {"level": v.level, "cache_denied": v.cache_denied}
                                     for k, v in self.fingerprint_overrides.items()},
            "rollout_stage": self.rollout_stage, "canary_percent": self.canary_percent,
            "kill_switch": self.kill_switch, "model_path": self.model_path,
            "model_quantile": self.model_quantile,
        }

    @classmethod
    def from_json(cls, d: dict) -> "LiveConfig":
        overrides = {k: FingerprintOverride(v.get("level"), bool(v.get("cache_denied", False)))
                    for k, v in d.get("fingerprint_overrides", {}).items()}
        return cls(
            version=float(d.get("version", 0.0)), default_level=d.get("default_level", "session"),
            max_lag_ms=float(d.get("max_lag_ms", 500.0)), epsilon=float(d.get("epsilon", 0.0)),
            fingerprint_overrides=overrides, rollout_stage=d.get("rollout_stage", "shadow"),
            canary_percent=float(d.get("canary_percent", 0.0)),
            kill_switch=bool(d.get("kill_switch", False)), model_path=d.get("model_path"),
            model_quantile=d.get("model_quantile", "p50"),
        )

    @classmethod
    def from_api_response(cls, body: dict) -> "LiveConfig":
        """Shape returned by registry.views.ConfigView."""
        policy, rollout = body.get("policy", {}), body.get("rollout", {})
        overrides = {
            r["fingerprint"]: FingerprintOverride(r.get("level_override"),
                                                  bool(r.get("cache_denied", False)))
            for r in body.get("fingerprint_rules", [])
        }
        return cls(
            version=float(body.get("version", 0.0)),
            default_level=policy.get("default_level", "session"),
            max_lag_ms=float(policy.get("max_lag_ms", 500.0)),
            epsilon=float(policy.get("epsilon", 0.0)),
            fingerprint_overrides=overrides,
            rollout_stage=rollout.get("stage", "shadow"),
            canary_percent=float(rollout.get("canary_percent", 0.0)),
            kill_switch=bool(rollout.get("kill_switch", False)),
            model_path=rollout.get("model_path"),
            model_quantile=rollout.get("model_quantile", "p50"),
        )


def fetch_once(base_url: str, timeout: float = 3.0) -> LiveConfig | None:
    """One HTTP round trip. Returns None on ANY failure (network, bad status, bad body)."""
    try:
        resp = requests.get(f"{base_url.rstrip('/')}/api/v1/config", timeout=timeout)
        resp.raise_for_status()
        return LiveConfig.from_api_response(resp.json())
    except Exception as e:
        log.warning("control plane fetch failed (%r)", e)
        return None


def load_local_file(path: str) -> LiveConfig | None:
    try:
        with open(path) as f:
            return LiveConfig.from_json(json.load(f))
    except Exception:
        return None


def save_local_file(path: str, config: LiveConfig) -> None:
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(config.to_json(), f)
        os.replace(tmp, path)   # atomic on POSIX and Windows alike
    except Exception as e:
        log.warning("could not save local config cache to %s (%r)", path, e)


class ControlPlaneClient:
    def __init__(self, base_url: str | None, local_file: str = DEFAULT_CONFIG_FILE,
                 poll_interval: float = 5.0):
        self.base_url = base_url
        self.local_file = local_file
        self.poll_interval = poll_interval
        self.config: LiveConfig = load_local_file(local_file) or LiveConfig()
        self.connected = base_url is None   # "connected" is meaningless with no control plane
        self.last_success_at: float | None = None
        self._task = None
        self._stopping = False

    async def start(self) -> None:
        if self.base_url is None:
            log.info("no control plane configured; using local/default config")
            return
        await self._poll_once()
        self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        self._stopping = True
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)

    async def _loop(self) -> None:
        while not self._stopping:
            await asyncio.sleep(self.poll_interval)
            await self._poll_once()

    async def _poll_once(self) -> None:
        new = await asyncio.to_thread(fetch_once, self.base_url)
        if new is None:
            self.connected = False
            return
        self.connected = True
        self.last_success_at = time.time()
        if new.version > self.config.version:
            self.config = new
            save_local_file(self.local_file, new)
            log.info("control plane config updated (version=%.3f)", new.version)