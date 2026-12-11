from rest_framework import serializers

from registry.models import FingerprintRule, ModelVersion, Rollout, RoutingPolicy


class RoutingPolicySerializer(serializers.ModelSerializer):
    class Meta:
        model = RoutingPolicy
        fields = ["default_level", "max_lag_ms", "epsilon"]


class FingerprintRuleSerializer(serializers.ModelSerializer):
    class Meta:
        model = FingerprintRule
        fields = ["fingerprint", "level_override", "cache_denied"]


class RolloutSerializer(serializers.ModelSerializer):
    model_path = serializers.CharField(source="model_version.path", default=None, allow_null=True)
    model_quantile = serializers.CharField(source="model_version.quantile", default="p50")

    class Meta:
        model = Rollout
        fields = ["stage", "canary_percent", "kill_switch", "model_path", "model_quantile"]