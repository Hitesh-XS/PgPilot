from django.contrib import admin, messages

from registry.models import FingerprintRule, ModelVersion, Rollout, RoutingPolicy


@admin.register(RoutingPolicy)
class RoutingPolicyAdmin(admin.ModelAdmin):
    list_display = ["default_level", "max_lag_ms", "epsilon", "updated_at"]


@admin.register(FingerprintRule)
class FingerprintRuleAdmin(admin.ModelAdmin):
    list_display = ["label", "fingerprint", "level_override", "cache_denied", "updated_at"]
    search_fields = ["fingerprint", "label"]


@admin.register(ModelVersion)
class ModelVersionAdmin(admin.ModelAdmin):
    list_display = ["path", "status", "quantile", "n_rows", "trained_at", "created_at"]
    list_filter = ["status"]


def kill_the_model(modeladmin, request, queryset):
    """Admin action: every selected Rollout row is immediately set to shadow + kill_switch.

    This is the rollback button: one click, no deploy, takes effect on the proxy's next poll
    (a handful of seconds, per CONFIG_POLL_INTERVAL on the proxy side).
    """
    updated = queryset.update(kill_switch=True, stage="shadow")
    messages.warning(request, f"Kill switch engaged on {updated} rollout row(s): "
                              f"model traffic will stop on the next proxy config poll.")


kill_the_model.short_description = "Kill switch: force shadow mode on selected rollouts"


@admin.register(Rollout)
class RolloutAdmin(admin.ModelAdmin):
    list_display = ["stage", "model_version", "canary_percent", "kill_switch", "updated_at"]
    actions = [kill_the_model]