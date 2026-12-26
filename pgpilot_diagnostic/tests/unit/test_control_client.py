import asyncio
import os
from unittest.mock import patch

import pytest

from proxy.control_client import (
    ControlPlaneClient, FingerprintOverride, LiveConfig, fetch_once,
    load_local_file, save_local_file,
)


def test_local_file_roundtrip(tmp_path):
    cfg = LiveConfig(version=1.5, default_level="eventual", max_lag_ms=750, epsilon=0.01,
                     fingerprint_overrides={"fp1": FingerprintOverride("strong", True)},
                     rollout_stage="canary", canary_percent=10, model_path="m.json")
    path = str(tmp_path / "config.json")
    save_local_file(path, cfg)
    assert load_local_file(path) == cfg


def test_missing_local_file_returns_none():
    assert load_local_file("/no/such/file.json") is None


def test_corrupt_local_file_returns_none(tmp_path):
    path = tmp_path / "bad.json"
    path.write_text("not json {{{")
    assert load_local_file(str(path)) is None


def test_save_creates_parent_directories(tmp_path):
    path = str(tmp_path / "nested" / "dir" / "config.json")
    save_local_file(path, LiveConfig())
    assert load_local_file(path) is not None


def test_from_api_response_matches_the_registry_view_shape():
    body = {
        "version": 42.0,
        "policy": {"default_level": "strong", "max_lag_ms": 100.0, "epsilon": 0.0},
        "rollout": {"stage": "full", "canary_percent": 100.0, "kill_switch": True,
                   "model_path": "/m.json", "model_quantile": "p95"},
        "fingerprint_rules": [{"fingerprint": "abc", "level_override": "eventual",
                              "cache_denied": True}],
    }
    cfg = LiveConfig.from_api_response(body)
    assert cfg.version == 42.0 and cfg.default_level == "strong" and cfg.rollout_stage == "full"
    assert cfg.kill_switch is True and cfg.model_path == "/m.json"
    assert cfg.fingerprint_overrides["abc"] == FingerprintOverride("eventual", True)


def test_from_api_response_tolerates_a_missing_rollout_or_model():
    cfg = LiveConfig.from_api_response({"version": 1.0, "policy": {}, "rollout": {},
                                        "fingerprint_rules": []})
    assert cfg.model_path is None and cfg.rollout_stage == "shadow"


def test_fetch_once_returns_none_on_network_failure():
    with patch("requests.get", side_effect=OSError("no route to host")):
        assert fetch_once("http://nope") is None


def test_fetch_once_returns_none_on_bad_status():
    class FakeResp:
        status_code = 500
        def raise_for_status(self):
            raise RuntimeError("500")
    with patch("requests.get", return_value=FakeResp()):
        assert fetch_once("http://x") is None


def test_fetch_once_returns_none_on_malformed_body():
    class FakeResp:
        def raise_for_status(self):
            pass
        def json(self):
            raise ValueError("not json")
    with patch("requests.get", return_value=FakeResp()):
        assert fetch_once("http://x") is None


async def test_no_base_url_means_no_polling_and_default_config(tmp_path):
    c = ControlPlaneClient(None, local_file=str(tmp_path / "nope.json"))
    await c.start()
    assert c.config == LiveConfig()
    assert c.connected is True   # absence of a control plane is not a failure state
    await c.stop()


async def test_only_adopts_a_strictly_newer_version(tmp_path):
    c = ControlPlaneClient("http://fake", local_file=str(tmp_path / "c.json"),
                          poll_interval=1000)
    c.config = LiveConfig(version=5.0, default_level="strong")
    with patch("proxy.control_client.fetch_once", return_value=LiveConfig(version=3.0)):
        await c._poll_once()
    assert c.config.version == 5.0

    with patch("proxy.control_client.fetch_once", return_value=LiveConfig(version=9.0)):
        await c._poll_once()
    assert c.config.version == 9.0


async def test_an_outage_keeps_the_last_known_good_config(tmp_path):
    c = ControlPlaneClient("http://fake", local_file=str(tmp_path / "c.json"),
                          poll_interval=1000)
    c.config = LiveConfig(version=1.0, default_level="strong")
    with patch("proxy.control_client.fetch_once", return_value=None):
        await c._poll_once()
    assert c.connected is False
    assert c.config.version == 1.0


async def test_a_newer_config_is_persisted_to_the_local_file(tmp_path):
    path = str(tmp_path / "c.json")
    c = ControlPlaneClient("http://fake", local_file=path, poll_interval=1000)
    with patch("proxy.control_client.fetch_once", return_value=LiveConfig(version=7.0,
                                                                          default_level="eventual")):
        await c._poll_once()
    assert load_local_file(path).version == 7.0