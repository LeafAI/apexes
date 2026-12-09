"""Tests for the canary reconciliation, crash recovery, rollback, and audit drill."""
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import qualify_canary_recovery_drill as drill


class CanaryRecoveryDrillTests(unittest.TestCase):
    def test_recovery_reconciliation_and_audit_drill_succeeds(self):
        result = drill.qualify()
        self.assertEqual(result["schema_version"], 1)
        self.assertEqual(result["kind"], "canary_recovery_reconciliation_audit_drill")
        self.assertTrue(result["reconciliation_refusal_verified"])
        self.assertTrue(result["reconciled_promotion_verified"])
        self.assertEqual(result["crash_recovery_fence"], 1)
        self.assertEqual(result["restarted_fence"], 2)
        self.assertEqual(result["rollback_switch_fence"], 3)
        self.assertEqual(result["final_generation"], 3)
        self.assertEqual(result["audit_event_count"], 3)
        self.assertEqual(len(result["audit_chain_head_sha256"]), 64)
        self.assertEqual(len(result["s3_archive_sha256"]), 64)
        self.assertEqual(result["s3_archive_version_id"], "v0001")
        self.assertTrue(result["external_durability_verified"])
        self.assertTrue(result["shadow_only"])
        self.assertFalse(result["deployment_authorized"])
        self.assertFalse(result["execution_authorized"])

    def test_cli_emits_canonical_json_without_resource_warnings(self):
        script = Path(__file__).resolve().with_name("qualify_canary_recovery_drill.py")
        completed = subprocess.run(
            [sys.executable, "-B", "-W", "error::ResourceWarning", str(script)],
            check=True,
            capture_output=True,
            text=True,
        )
        self.assertEqual(completed.stderr, "")
        payload = json.loads(completed.stdout)
        self.assertEqual(payload["final_generation"], 3)
        self.assertTrue(payload["external_durability_verified"])

    def test_tampered_health_fixture_refuses_before_audit(self):
        with tempfile.TemporaryDirectory(prefix="apexes-drill-refuse-") as temp:
            instance = drill.Drill(Path(temp))
            with self.assertRaises(ValueError):
                drill.require(False, "forced refusal")
            self.assertEqual(instance.current()["generation"], 0)


if __name__ == "__main__":
    unittest.main()
