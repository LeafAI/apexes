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
        self.assertEqual(template["schema_version"], 2)
        self.assertEqual(template["status"], "not-run")
        self.assertIs(template["production_qualified"], False)
        self.assertEqual(
            [screen["dashboard_uid"] for screen in template["displays"]],
            ["apexes-wall-execution", "apexes-wall-gateway", "apexes-wall-risk"],
        )
        self.assertTrue(all(
            {capture["role"] for capture in screen["captures"]}
            == {"reference_1920x1080", "deployment_native"}
            for screen in template["displays"]
        ))
        self.assertTrue(all(
            all(capture["review_status"] == "not-run" for capture in screen["captures"])
            for screen in template["displays"]
        ))

    def test_receipt_requires_hashes_real_feed_measurements_and_operator_signoff(self):
        template = json.loads(
            (ROOT / "docs/monitoring-wall-display-qualification.template.json").read_text()
        )
        self.assertEqual(set(template["source"]["dashboard_sha256"]), {
            "execution", "gateway", "risk", "snapshot_work"
        })
        self.assertTrue(template["approved_thresholds_sha256"] == "")
        self.assertIn("captures", template["displays"][0])
        self.assertIn("order_submit_p99_ms", template["real_feed_observation"]["measurements"])
        self.assertIn("technical_error_percent", template["real_feed_observation"]["measurements"])
        self.assertIn("unauthorized_engine_scrape", template["degraded_and_recovery"])
        self.assertIn("process_restart_and_recovery", template["degraded_and_recovery"])
        self.assertIn("page_route", template["alert_routing"])
        self.assertIn("operations_owner", template["review"])

    def test_threshold_template_requires_approval_and_complete_limits_without_defaulting_thresholds(self):
        template = json.loads(
            (ROOT / "docs/monitoring-wall-display-thresholds.template.json").read_text()
        )
        self.assertEqual(template["schema_version"], 1)
        self.assertEqual(template["reference"], "")
        self.assertEqual(template["approved_by"], "")
        self.assertEqual(template["approval_record"], "")
        self.assertTrue(all(value is None for value in template["limits"].values()))
        self.assertIn("maximum_order_submit_p99_ms", template["limits"])
        self.assertIn("minimum_observation_seconds", template["limits"])

    def test_ci_runs_the_adversarial_evidence_verifier_tests(self):
        script = (ROOT / "scripts/check_monitoring.sh").read_text()
        self.assertIn("test_verify_monitoring_wall_display_qualification.py", script)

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

    def test_live_grafana_api_receipt_is_exactly_bound_and_not_production_signoff(self):
        receipt = json.loads(
            (ROOT / "docs/evidence/monitoring-wall-grafana-api-2026-12-07.json").read_text()
        )
        self.assertEqual(receipt["schema_version"], 1)
        self.assertEqual(receipt["grafana_version"], "13.3.2")
        self.assertEqual(receipt["dashboard_count"], 5)
        self.assertEqual(receipt["panel_count"], 40)
        self.assertEqual(receipt["query_target_count"], 52)
        self.assertIs(receipt["authentication_required"], True)
        self.assertIs(receipt["datasource_read_only"], True)
        self.assertIs(receipt["wall_dashboards_read_only"], True)
        self.assertIs(receipt["synthetic_only"], True)
        self.assertIs(receipt["production_qualified"], False)
        dashboard_ids = {item["uid"] for item in receipt["dashboards"]}
        self.assertEqual(dashboard_ids, {
            "apexes-engine", "apexes-wall-execution", "apexes-wall-gateway",
            "apexes-wall-risk", "apexes-gateway-snapshot-work",
        })
        wall = [item for item in receipt["dashboards"] if item["uid"] != "apexes-engine"]
        self.assertTrue(all(item["editable"] is False for item in wall))
        engine = next(item for item in receipt["dashboards"] if item["uid"] == "apexes-engine")
        self.assertIs(engine["editable"], True)
        self.assertNotIn("ci-only-admin-password", json.dumps(receipt))
        self.assertNotIn("grafana-api-check-password", json.dumps(receipt))

    def test_ci_starts_only_monitoring_services_for_grafana_api_check_and_cleans_them(self):
        script = (ROOT / "scripts/check_monitoring.sh").read_text()
        self.assertIn("--profile monitoring", script)
        self.assertIn("up -d prometheus grafana", script)
        self.assertIn("down -v --remove-orphans", script)
        self.assertIn("logs --tail=80 prometheus grafana", script)
        self.assertIn('return "$status"', script)
        self.assertIn("scripts/qualify_monitoring_grafana.py", script)
        self.assertIn("test_qualify_monitoring_grafana.py", script)
        self.assertIn("apexes-monitoring-ci.XXXXXX", script)

    def test_runbook_refuses_synthetic_or_partial_evidence_as_production_signoff(self):
        runbook = (ROOT / "docs/monitoring-wall-display-qualification.md").read_text()
        for required in (
            "Physical display review", "Real-feed and multi-process observation",
            "Degraded-state and recovery review", "Alert routing and remote access",
            "Offline evidence verifier (schema v2)", "production_qualified=false",
        ):
            with self.subTest(required=required):
                self.assertIn(required, runbook)


if __name__ == "__main__":
    unittest.main()
