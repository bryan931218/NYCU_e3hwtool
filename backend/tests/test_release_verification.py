"""Deployment checks do not require Docker, GitHub, or a production connection."""
import io
import json
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from ops import gcp_autodeploy as deploy, verify_release as verify


REV = "a" * 40
OLD = "b" * 40


class ReleaseVerificationTests(unittest.TestCase):
    def setUp(self):
        self.main = self.enterContext(patch.object(verify, "main_revision", return_value=REV))
        self.checks = self.enterContext(patch.object(verify, "validation_results", return_value={
            "Backend validation": "success", "Security validation": "success",
        }))
        self.live = self.enterContext(patch.object(verify, "live_release"))
        self.enterContext(patch.object(verify.time, "sleep"))

    def test_verifier_does_not_block_itself_or_accept_obsolete_checks(self):
        runs = []
        for workflow in [*deploy.CHECKS, 999]:
            runs.append(dict(workflow_id=workflow, head_sha=REV, event="push", head_branch="main",
                             head_repository={"full_name": deploy.REPO}, id=2,
                             conclusion=None if workflow == 999 else "success"))
        runs.extend([dict(runs[0], id=1, conclusion="failure"),
                     dict(runs[0], id=3, head_sha=OLD, conclusion="failure")])
        with patch.object(deploy, "urlopen", return_value=io.BytesIO(json.dumps({"workflow_runs": runs}).encode())):
            self.assertEqual(deploy.validation_results(REV), self.checks.return_value)

    def test_wait_for_both_checks_then_two_consecutive_matching_versions(self):
        self.checks.side_effect = [{"Backend validation": "waiting"}, self.checks.return_value]
        self.live.side_effect = [OLD[:12], REV[:12], TimeoutError(), REV[:12], REV[:12]]
        ok, message = verify.verify(REV)
        self.assertTrue(ok)
        self.assertIn(REV[:12], message)
        self.assertEqual(self.checks.call_count, 2)
        self.assertEqual(self.live.call_count, 5)

    def test_failed_checks_are_not_reported_as_a_host_failure(self):
        self.checks.return_value["Backend validation"] = "failure"
        ok, message = verify.verify(REV)
        self.assertFalse(ok)
        self.assertIn("Backend validation", message)
        self.live.assert_not_called()

    def test_old_release_is_not_a_success_after_validation(self):
        self.live.return_value = OLD[:12]
        with patch.object(verify.time, "monotonic", side_effect=[0, 0, 30, 1020]):
            ok, message = verify.verify(REV)
        self.assertFalse(ok)
        self.assertIn(OLD[:12], message)

    def test_superseded_push_does_not_wait_for_an_obsolete_version(self):
        self.main.return_value = OLD
        self.assertTrue(verify.verify(REV)[0])
        self.live.assert_not_called()

    def test_disk_pressure_preserves_healthy_active_release_before_build(self):
        with patch.object(deploy.shutil, "disk_usage", side_effect=[
            SimpleNamespace(free=100), SimpleNamespace(free=deploy.MIN_BUILD_BYTES),
        ]), patch.object(deploy, "wait_for_health") as health, \
                patch.object(deploy, "retain_release_images") as retain, patch.object(deploy, "run") as run:
            deploy.reserve_build_space(OLD)
        health.assert_called_once_with(deploy.WEB, OLD)
        retain.assert_called_once_with(OLD, OLD)
        run.assert_not_called()

    def test_unhealthy_active_revision_does_not_trigger_cleanup(self):
        with patch.object(deploy.shutil, "disk_usage", return_value=SimpleNamespace(free=0)), \
                patch.object(deploy, "wait_for_health", side_effect=RuntimeError()), \
                patch.object(deploy, "retain_release_images") as retain:
            with self.assertRaises(RuntimeError):
                deploy.reserve_build_space(OLD)
        retain.assert_not_called()
