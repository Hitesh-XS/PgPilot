from django.core.exceptions import ValidationError
from django.test import TestCase
from django.urls import reverse
from rest_framework.test import APIClient

from registry.models import FingerprintRule, ModelVersion, Rollout, RoutingPolicy


class RoutingPolicyModelTests(TestCase):
    def test_epsilon_cap_enforced(self):
        p = RoutingPolicy(epsilon=0.05)
        with self.assertRaises(ValidationError):
            p.full_clean()

    def test_epsilon_at_cap_is_valid(self):
        RoutingPolicy(epsilon=0.02).full_clean()

    def test_negative_lag_rejected(self):
        with self.assertRaises(ValidationError):
            RoutingPolicy(max_lag_ms=-1).full_clean()


class RolloutModelTests(TestCase):
    def test_canary_requires_a_model_version(self):
        r = Rollout(stage="canary", model_version=None)
        with self.assertRaises(ValidationError):
            r.full_clean()

    def test_full_requires_a_model_version(self):
        r = Rollout(stage="full", model_version=None)
        with self.assertRaises(ValidationError):
            r.full_clean()

    def test_shadow_does_not_require_a_model_version(self):
        Rollout(stage="shadow", model_version=None).full_clean()

    def test_canary_percent_bounds(self):
        mv = ModelVersion.objects.create(path="m.json")
        with self.assertRaises(ValidationError):
            Rollout(stage="canary", model_version=mv, canary_percent=150).full_clean()
        with self.assertRaises(ValidationError):
            Rollout(stage="canary", model_version=mv, canary_percent=-1).full_clean()


class ConfigEndpointTests(TestCase):
    def setUp(self):
        self.client = APIClient()

    def test_defaults_when_nothing_configured(self):
        resp = self.client.get(reverse("config"))
        self.assertEqual(resp.status_code, 200)
        body = resp.json()
        self.assertEqual(body["policy"]["default_level"], "session")
        self.assertEqual(body["rollout"]["stage"], "shadow")
        self.assertEqual(body["fingerprint_rules"], [])
        self.assertEqual(body["version"], 0.0)

    def test_reflects_a_saved_policy(self):
        RoutingPolicy.objects.create(default_level="eventual", max_lag_ms=750, epsilon=0.01)
        body = self.client.get(reverse("config")).json()
        self.assertEqual(body["policy"]["default_level"], "eventual")
        self.assertEqual(body["policy"]["max_lag_ms"], 750.0)
        self.assertGreater(body["version"], 0.0)

    def test_uses_the_most_recently_updated_policy_row(self):
        RoutingPolicy.objects.create(default_level="strong")
        RoutingPolicy.objects.create(default_level="eventual")
        body = self.client.get(reverse("config")).json()
        self.assertEqual(body["policy"]["default_level"], "eventual")

    def test_fingerprint_rules_are_listed(self):
        FingerprintRule.objects.create(fingerprint="abc123", level_override="strong")
        FingerprintRule.objects.create(fingerprint="def456", cache_denied=True)
        body = self.client.get(reverse("config")).json()
        by_fp = {r["fingerprint"]: r for r in body["fingerprint_rules"]}
        self.assertEqual(by_fp["abc123"]["level_override"], "strong")
        self.assertTrue(by_fp["def456"]["cache_denied"])

    def test_rollout_carries_the_active_model_path(self):
        mv = ModelVersion.objects.create(path="/models/m1.json", quantile="p95", status="active")
        Rollout.objects.create(stage="canary", model_version=mv, canary_percent=10)
        body = self.client.get(reverse("config")).json()
        self.assertEqual(body["rollout"]["stage"], "canary")
        self.assertEqual(body["rollout"]["canary_percent"], 10.0)
        self.assertEqual(body["rollout"]["model_path"], "/models/m1.json")
        self.assertEqual(body["rollout"]["model_quantile"], "p95")

    def test_kill_switch_is_exposed(self):
        Rollout.objects.create(stage="shadow", kill_switch=True)
        body = self.client.get(reverse("config")).json()
        self.assertTrue(body["rollout"]["kill_switch"])

    def test_version_increases_after_a_later_edit(self):
        policy = RoutingPolicy.objects.create()
        v1 = self.client.get(reverse("config")).json()["version"]
        import time
        time.sleep(0.01)
        policy.max_lag_ms = 999
        policy.save()
        v2 = self.client.get(reverse("config")).json()["version"]
        self.assertGreater(v2, v1)


class AdminKillSwitchActionTests(TestCase):
    def test_action_sets_kill_switch_and_shadow_stage(self):
        from django.contrib.admin.sites import AdminSite
        from django.contrib.messages.storage.fallback import FallbackStorage
        from django.test import RequestFactory
        from registry.admin import RolloutAdmin, kill_the_model

        mv = ModelVersion.objects.create(path="m.json")
        r = Rollout.objects.create(stage="full", model_version=mv, kill_switch=False)

        request = RequestFactory().get("/admin/")
        request.session = {}
        request._messages = FallbackStorage(request)

        kill_the_model(RolloutAdmin(Rollout, AdminSite()), request,
                       Rollout.objects.filter(pk=r.pk))
        r.refresh_from_db()
        self.assertTrue(r.kill_switch)
        self.assertEqual(r.stage, "shadow")