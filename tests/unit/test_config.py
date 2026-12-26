from proxy.config import Settings


def test_quantile_settings_default_to_none(monkeypatch):
    monkeypatch.delenv("MODEL_QUANTILE", raising=False)
    monkeypatch.delenv("MODEL_LIVE_QUANTILE", raising=False)
    monkeypatch.delenv("MODEL_SHADOW_QUANTILE", raising=False)

    settings = Settings.from_env()

    assert settings.model_quantile == "p50"
    assert settings.model_live_quantile is None
    assert settings.model_shadow_quantile is None


def test_live_and_shadow_quantiles_can_override_independently(monkeypatch):
    monkeypatch.setenv("MODEL_QUANTILE", "p50")
    monkeypatch.setenv("MODEL_LIVE_QUANTILE", "p50")
    monkeypatch.setenv("MODEL_SHADOW_QUANTILE", "p95")

    settings = Settings.from_env()

    assert settings.model_live_quantile == "p50"
    assert settings.model_shadow_quantile == "p95"


def test_empty_quantile_overrides_fall_back_to_legacy_setting(monkeypatch):
    monkeypatch.setenv("MODEL_QUANTILE", "p95")
    monkeypatch.setenv("MODEL_LIVE_QUANTILE", "")
    monkeypatch.setenv("MODEL_SHADOW_QUANTILE", "")

    settings = Settings.from_env()

    assert settings.model_quantile == "p95"
    assert settings.model_live_quantile is None
    assert settings.model_shadow_quantile is None



def test_routing_mode_defaults_to_auto(monkeypatch):
    monkeypatch.delenv("ROUTING_MODE", raising=False)
    monkeypatch.delenv("MODEL_PATH", raising=False)

    assert Settings.from_env().routing_mode == "auto"


def test_routing_mode_accepts_static_and_latency(monkeypatch):
    for mode in ("static", "latency"):
        monkeypatch.setenv("ROUTING_MODE", mode)
        assert Settings.from_env().routing_mode == mode


def test_ml_routing_mode_requires_model_path(monkeypatch):
    monkeypatch.setenv("ROUTING_MODE", "ml")
    monkeypatch.delenv("MODEL_PATH", raising=False)

    import pytest
    with pytest.raises(ValueError, match="requires MODEL_PATH"):
        Settings.from_env()


def test_routing_mode_rejects_unknown_value(monkeypatch):
    monkeypatch.setenv("ROUTING_MODE", "unknown")

    import pytest
    with pytest.raises(ValueError, match="ROUTING_MODE"):
        Settings.from_env()



def test_routing_mode_accepts_collection(monkeypatch):
    monkeypatch.setenv("ROUTING_MODE", "collect")
    monkeypatch.delenv("MODEL_PATH", raising=False)

    assert Settings.from_env().routing_mode == "collect"
