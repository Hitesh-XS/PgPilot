from django.core.exceptions import ValidationError
from django.db import models


class ConsistencyLevel(models.TextChoices):
    STRONG = "strong", "Strong (primary only)"
    SESSION = "session", "Session (read-your-writes + monotonic)"
    EVENTUAL = "eventual", "Eventual (any healthy replica)"


class RolloutStage(models.TextChoices):
    SHADOW = "shadow", "Shadow (observe only)"
    CANARY = "canary", "Canary (partial traffic)"
    FULL = "full", "Full"


class RoutingPolicy(models.Model):
    """Cluster-wide defaults. Exactly one row is used (the most recently updated); the admin
    is expected to edit the single existing row rather than create many."""
    default_level = models.CharField(max_length=16, choices=ConsistencyLevel.choices,
                                     default=ConsistencyLevel.SESSION)
    max_lag_ms = models.FloatField(default=500.0)
    epsilon = models.FloatField(default=0.0, help_text="Exploration budget, 0 to 0.02 (2%).")
    updated_at = models.DateTimeField(auto_now=True)

    def clean(self):
        if not 0.0 <= self.epsilon <= 0.02:
            raise ValidationError({"epsilon": "must be between 0 and 0.02 (the README's 2% cap)"})
        if self.max_lag_ms < 0:
            raise ValidationError({"max_lag_ms": "must not be negative"})

    def __str__(self):
        return f"RoutingPolicy(level={self.default_level}, max_lag_ms={self.max_lag_ms})"


class FingerprintRule(models.Model):
    """Per-query-shape override: a stricter/looser consistency level, and/or a cache veto.

    fingerprint is the classifier's pglast fingerprint (see proxy/classify/classifier.py);
    operators normally copy it from /stats or the tail_events.py script's output.
    """
    fingerprint = models.CharField(max_length=64, unique=True, db_index=True)
    label = models.CharField(max_length=200, blank=True, help_text="A note to remind yourself "
                             "which query this is (fingerprints aren't human-readable).")
    level_override = models.CharField(max_length=16, choices=ConsistencyLevel.choices,
                                      blank=True, null=True)
    cache_denied = models.BooleanField(default=False, help_text="Never cache this query shape, "
                                       "even if the classifier marks it cache-safe.")
    updated_at = models.DateTimeField(auto_now=True)

    def __str__(self):
        return self.label or self.fingerprint


class ModelVersion(models.Model):
    """One trained model artifact (ml.train.train's output file)."""
    class Status(models.TextChoices):
        PENDING = "pending", "Pending"
        ACTIVE = "active", "Active"
        RETIRED = "retired", "Retired"

    path = models.CharField(max_length=500, help_text="Path to the model file, as seen by the "
                            "proxy process(es) -- a shared/mounted path, not this server's own.")
    quantile = models.CharField(max_length=8, default="p50")
    status = models.CharField(max_length=10, choices=Status.choices, default=Status.PENDING)
    n_rows = models.PositiveIntegerField(default=0)
    trained_at = models.DateTimeField(null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    notes = models.TextField(blank=True)

    def __str__(self):
        return f"{self.path} ({self.status}, {self.n_rows} rows)"


class Rollout(models.Model):
    """The live rollout state for the latency model: shadow -> canary -> full, with a kill switch.

    Exactly one row is used (the most recently updated), same convention as RoutingPolicy.
    """
    stage = models.CharField(max_length=10, choices=RolloutStage.choices,
                             default=RolloutStage.SHADOW)
    model_version = models.ForeignKey(ModelVersion, null=True, blank=True,
                                      on_delete=models.SET_NULL, related_name="rollouts")
    canary_percent = models.FloatField(default=5.0, help_text="Percent of eligible cycles "
                                       "routed by the model when stage=canary.")
    kill_switch = models.BooleanField(default=False, help_text="If set, the proxy ignores the "
                                      "model entirely regardless of stage (falls back to the "
                                      "static scorer for everything).")
    updated_at = models.DateTimeField(auto_now=True)

    def clean(self):
        if not 0.0 <= self.canary_percent <= 100.0:
            raise ValidationError({"canary_percent": "must be between 0 and 100"})
        if self.stage in (RolloutStage.CANARY, RolloutStage.FULL) and self.model_version is None:
            raise ValidationError("a model_version is required for canary or full stage")

    def __str__(self):
        return f"Rollout(stage={self.stage}, canary={self.canary_percent}%, kill={self.kill_switch})"