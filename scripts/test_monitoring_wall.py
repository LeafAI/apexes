#!/usr/bin/env python3
"""Offline dashboard structure and provisioning contract regression checks."""
import json
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
WALL = ROOT / "deploy/monitoring/wall"


class MonitoringWallTests(unittest.TestCase):
    def test_dashboard_layout_and_signal_contract(self):
        expected = {
            "execution": {
                "apexes_wall:engine_feed_state",
                "apexes_wall:order_attempts_per_second",
                "apexes_wall:order_nonaccepted_percent",
                "apexes_wall:order_submit_p99_seconds",
            },
            "gateway": {
                "apexes_wall:gateway_feed_state",
                "apexes_wall:gateway_received_per_second",
                "apexes_wall:gateway_depth_rejected_per_second",
                "apexes_wall:gateway_cache_book_percent",
                "apexes_wall:gateway_cache_level_percent",
                "apexes_wall:gateway_cache_invalidations_per_second",
                "apexes_wall:gateway_lagged_clients_per_second",
                "apexes_wall:gateway_write_timeouts_per_second",
            },
        }
        for screen, signals in expected.items():
            with self.subTest(screen=screen):
                model = json.loads((WALL / f"{screen}.json").read_text())
                self.assertEqual(model["uid"], f"apexes-wall-{screen}")
                self.assertFalse(model["editable"])
                self.assertEqual(model["refresh"], "15s")
                self.assertEqual(len(model["panels"]), 7)
                occupied, ids, expressions = set(), set(), set()
                for panel in model["panels"]:
                    self.assertNotIn(panel["id"], ids)
                    ids.add(panel["id"])
                    self.assertEqual(panel["datasource"]["uid"], "apexes-prometheus")
                    self.assertTrue(panel["description"])
                    pos = panel["gridPos"]
                    self.assertGreater(pos["w"], 0)
                    self.assertGreater(pos["h"], 0)
                    self.assertGreaterEqual(pos["x"], 0)
                    self.assertGreaterEqual(pos["y"], 0)
                    self.assertLessEqual(pos["x"] + pos["w"], 24)
                    cells = {
                        (x, y)
                        for x in range(pos["x"], pos["x"] + pos["w"])
                        for y in range(pos["y"], pos["y"] + pos["h"])
                    }
                    self.assertFalse(occupied & cells)
                    occupied |= cells
                    defaults = panel["fieldConfig"]["defaults"]
                    self.assertEqual(defaults["noValue"], "UNKNOWN")
                    for target in panel["targets"]:
                        self.assertEqual(target["datasource"]["uid"], "apexes-prometheus")
                        expressions.add(target["expr"])
                        self.assertNotIn("vector(0)", target["expr"])
                        self.assertIn("instance", target["legendFormat"])
                    if panel["type"] == "stat":
                        self.assertTrue(panel["targets"][0]["instant"])
                        self.assertFalse(panel["targets"][0]["range"])
                        mappings = defaults["mappings"][0]["options"]
                        self.assertIn("UNKNOWN", mappings["0"]["text"])
                        self.assertEqual(mappings["1"]["text"], "DEGRADED")
                        self.assertEqual(mappings["2"]["text"], "WITHIN FEED THRESHOLD")
                    else:
                        self.assertFalse(defaults["custom"]["spanNulls"])
                self.assertTrue(signals <= expressions)
                self.assertLessEqual(max(y for _, y in occupied), 27)

    def test_gateway_pressure_panels_keep_independent_units_and_unknowns(self):
        model = json.loads((WALL / "gateway.json").read_text())
        panels = {panel["id"]: panel for panel in model["panels"]}
        expected = {
            3: ("ops", ["gateway_depth_rejected_per_second", "gateway_cache_invalidations_per_second"]),
            6: ("percent", ["gateway_cache_book_percent", "gateway_cache_level_percent"]),
            7: ("ops", ["gateway_lagged_clients_per_second", "gateway_write_timeouts_per_second"]),
        }
        for panel_id, (unit, signals) in expected.items():
            panel = panels[panel_id]
            defaults = panel["fieldConfig"]["defaults"]
            self.assertEqual(defaults["unit"], unit)
            self.assertEqual(defaults["noValue"], "UNKNOWN")
            self.assertFalse(defaults["custom"]["spanNulls"])
            self.assertEqual([target["expr"] for target in panel["targets"]],
                             ["apexes_wall:" + signal for signal in signals])
            self.assertEqual([target["refId"] for target in panel["targets"]], ["A", "B"])
            self.assertEqual(len({target["legendFormat"] for target in panel["targets"]}), 2)
        self.assertEqual(panels[6]["fieldConfig"]["defaults"]["min"], 0)
        self.assertEqual(panels[6]["fieldConfig"]["defaults"]["max"], 100)
        self.assertIn("Not additive", panels[7]["description"])

    def test_risk_screen_preserves_unknown_and_native_metric_scope(self):
        model = json.loads((WALL / "risk.json").read_text())
        self.assertEqual(model["uid"], "apexes-wall-risk")
        self.assertFalse(model["editable"])
        self.assertEqual(model["refresh"], "15s")
        expected = ["apexes_kill_switch_engaged", "apexes_stream_connected",
                    "apexes_unflattened_positions", "apexes_reconcile_runs_total",
                    "apexes_reconcile_changes_total", "apexes_stream_reconnects_total",
                    "apexes_rest_rate_limited_total"]
        self.assertEqual(len(model["panels"]), len(expected))
        cells = set()
        rule_tests = (WALL / "rules.test.yml").read_text()
        for i, (panel, metric) in enumerate(zip(model["panels"], expected)):
            self.assertEqual(panel["id"], i + 1)
            target = panel["targets"][0]
            self.assertIn(metric + '{job="apexes-engine"}', target["expr"])
            checked_expr = target["expr"] if i < 3 else f'({target["expr"]}) > bool 0'
            self.assertEqual(rule_tests.count("expr: " + json.dumps(checked_expr) + "\n"), 4)
            self.assertIn("timestamp(" + metric, target["expr"])
            self.assertIn("<= 45", target["expr"])
            self.assertIn("and on(job,instance) apexes_wall:scrape_fresh", target["expr"])
            self.assertNotIn("vector(0)", target["expr"])
            self.assertNotIn("sum(", target["expr"])
            self.assertIn("instance", target["legendFormat"])
            self.assertEqual(target["datasource"]["uid"], "apexes-prometheus")
            defaults = panel["fieldConfig"]["defaults"]
            self.assertEqual(defaults["noValue"], "UNKNOWN")
            pos = panel["gridPos"]
            self.assertGreater(pos["w"], 0)
            self.assertGreater(pos["h"], 0)
            self.assertGreaterEqual(pos["x"], 0)
            self.assertGreaterEqual(pos["y"], 0)
            self.assertLessEqual(pos["x"] + pos["w"], 24)
            current = {(x, y) for x in range(pos["x"], pos["x"] + pos["w"]) for y in range(pos["y"], pos["y"] + pos["h"])}
            self.assertFalse(cells & current)
            cells |= current
            if i < 3:
                self.assertTrue(target["instant"])
                self.assertFalse(target["range"])
            else:
                self.assertIn("[5m]", target["expr"])
                self.assertFalse(defaults["custom"]["spanNulls"])
        self.assertLessEqual(max(y for _, y in cells), 27)

    def test_snapshot_work_diagnostics_preserve_units_and_independent_series(self):
        model = json.loads((WALL / "snapshot-work.json").read_text())
        self.assertEqual(model["uid"], "apexes-gateway-snapshot-work")
        self.assertFalse(model["editable"])
        self.assertEqual(model["refresh"], "15s")
        self.assertEqual(len(model["panels"]), 4)
        expected = [
            ("ops", ["logical_books_per_second", "built_books_per_second", "reused_books_per_second"]),
            ("ops", ["logical_levels_per_second", "built_levels_per_second"]),
            ("percent", ["book_reuse_percent", "level_materialization_percent"]),
            ("ops", ["subscriptions_per_second"]),
        ]
        rules = (WALL / "rules.yml").read_text()
        occupied = set()
        for index, (panel, (unit, signals)) in enumerate(zip(model["panels"], expected, strict=True), 1):
            self.assertEqual(panel["id"], index)
            self.assertEqual(panel["type"], "timeseries")
            self.assertEqual(panel["datasource"]["uid"], "apexes-prometheus")
            defaults = panel["fieldConfig"]["defaults"]
            self.assertEqual(defaults["unit"], unit)
            self.assertEqual(defaults["noValue"], "UNKNOWN")
            self.assertFalse(defaults["custom"]["spanNulls"])
            self.assertEqual(defaults["min"], 0)
            if unit == "percent":
                self.assertEqual(defaults["max"], 100)
            else:
                self.assertNotIn("max", defaults)
            self.assertEqual([t["expr"] for t in panel["targets"]],
                             ["apexes_wall:gateway_snapshot_" + s for s in signals])
            self.assertEqual(len({t["legendFormat"] for t in panel["targets"]}), len(signals))
            for target in panel["targets"]:
                self.assertIn("{{instance}}", target["legendFormat"])
                self.assertIn("record: " + target["expr"] + "\n", rules)
                self.assertEqual(target["datasource"]["uid"], "apexes-prometheus")
            pos = panel["gridPos"]
            self.assertGreater(pos["w"], 0)
            self.assertGreater(pos["h"], 0)
            self.assertGreaterEqual(pos["x"], 0)
            self.assertGreaterEqual(pos["y"], 0)
            self.assertLessEqual(pos["x"] + pos["w"], 24)
            cells = {(x, y) for x in range(pos["x"], pos["x"] + pos["w"])
                     for y in range(pos["y"], pos["y"] + pos["h"])}
            self.assertFalse(occupied & cells)
            occupied |= cells
        self.assertLessEqual(max(y for _, y in occupied), 27)

    def test_provisioning_does_not_change_security_boundary(self):
        compose = (ROOT / "docker-compose.monitoring.yml").read_text()
        for screen in ("execution", "gateway", "risk"):
            self.assertIn(f"./deploy/monitoring/wall/{screen}.json:/var/lib/apexes/dashboards/wall-{screen}.json:ro", compose)
        self.assertIn("./deploy/monitoring/wall/snapshot-work.json:/var/lib/apexes/dashboards/snapshot-work.json:ro", compose)
        self.assertIn("127.0.0.1:3000:3000", compose)
        self.assertIn("127.0.0.1:9090:9090", compose)
        self.assertIn('GF_AUTH_ANONYMOUS_ENABLED: "false"', compose)
        self.assertIn("engine_metrics_token", compose)
        self.assertNotIn("depends_on:", compose)


if __name__ == "__main__":
    unittest.main()
