from rest_framework import serializers
from rest_framework.decorators import api_view
from rest_framework.response import Response

from registry.models import FingerprintRule, Rollout, RoutingPolicy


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


@api_view(["GET"])
def config(request):
    policy = RoutingPolicy.objects.order_by("-updated_at", "-id").first()
    policy_data = (
        RoutingPolicySerializer(policy).data
        if policy
        else {"default_level": "session", "max_lag_ms": 0, "epsilon": 0.0}
    )

    rules = list(FingerprintRule.objects.all().order_by("fingerprint"))
    rules_data = FingerprintRuleSerializer(rules, many=True).data

    rollout = Rollout.objects.select_related("model_version").order_by("-updated_at", "-id").first()
    rollout_data = (
        RolloutSerializer(rollout).data
        if rollout
        else {
            "stage": "shadow",
            "canary_percent": 0,
            "kill_switch": False,
            "model_path": None,
            "model_quantile": "p50",
        }
    )

    timestamps = [0.0]
    for obj in [policy, rollout, *rules]:
        if obj is not None:
            dt = getattr(obj, "updated_at", None) or getattr(obj, "created_at", None)
            if dt is not None:
                timestamps.append(dt.timestamp())

    return Response(
        {
            "version": max(timestamps),
            "policy": policy_data,
            "fingerprint_rules": rules_data,
            "rollout": rollout_data,
        }
    )
