"""Keep the manual production-display qualification contract explicit."""
import json
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]


class DisplayQualificationChecklistTests(unittest.TestCase):
    def test_template_is_explicitly_unqualified_and_covers_all_three_screens(self):
        template = json.loads(
            (ROOT / "docs/monitoring-wall-display-qualification.template.json").read_text()
        )
        self.assertEqual(template["schema_version"], 1)
        self.assertEqual(template["status"], "not-run")
        self.assertIs(template["production_qualified"], False)
        self.assertEqual(
            [screen["dashboard_uid"] for screen in template["displays"]],
            ["apexes-wall-execution", "apexes-wall-gateway", "apexes-wall-risk"],
        )
        self.assertTrue(all(screen["review_status"] == "not-run" for screen in template["displays"]))

    def test_receipt_requires_hashes_real_feed_measurements_and_operator_signoff(self):
        template = json.loads(
            (ROOT / "docs/monitoring-wall-display-qualification.template.json").read_text()
        )
        self.assertEqual(set(template["source"]["dashboard_sha256"]), {
            "execution", "gateway", "risk", "snapshot_work"
        })
        self.assertIn("order_submit_p99_ms", template["real_feed_observation"]["measurements"])
        self.assertIn("technical_error_percent", template["real_feed_observation"]["measurements"])
        self.assertIn("unauthorized_engine_scrape", template["degraded_and_recovery"])
        self.assertIn("process_restart_and_recovery", template["degraded_and_recovery"])
        self.assertIn("page_route", template["alert_routing"])
        self.assertIn("operations_owner", template["review"])

    def test_retained_runtime_receipt_is_synthetic_and_never_claims_production(self):
        receipt = json.loads(
            (ROOT / "docs/evidence/monitoring-wall-synthetic-load-2026-12-07.json").read_text()
        )
        self.assertEqual(receipt["schema_version"], 1)
        self.assertIs(receipt["synthetic_only"], True)
        self.assertIs(receipt["production_qualified"], False)
        self.assertEqual(receipt["dashboard_targets_checked"], 32)
        self.assertEqual(receipt["concurrent_exporter_scrape_load"]["requests"], 128)
        self.assertEqual(receipt["concurrent_query_load"]["query_errors"], 0)
        self.assertTrue(all(value == 5 for value in receipt["concurrent_query_load"]["synthetic_feed_scrapes_during_load"].values()))

    def test_runbook_refuses_synthetic_or_partial_evidence_as_production_signoff(self):
        runbook = (ROOT / "docs/monitoring-wall-display-qualification.md").read_text()
        for required in (
            "Physical display review", "Real-feed and multi-process observation",
            "Degraded-state and recovery review", "Alert routing and remote access",
            "Missing evidence", "production_qualified=false",
        ):
            with self.subTest(required=required):
                self.assertIn(required, runbook)


if __name__ == "__main__":
    unittest.main()
