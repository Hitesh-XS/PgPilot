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
