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

    def test_provisioning_does_not_change_security_boundary(self):
        compose = (ROOT / "docker-compose.monitoring.yml").read_text()
        for screen in ("execution", "gateway"):
            self.assertIn(f"./deploy/monitoring/wall/{screen}.json:/var/lib/apexes/dashboards/wall-{screen}.json:ro", compose)
        self.assertIn("127.0.0.1:3000:3000", compose)
        self.assertIn("127.0.0.1:9090:9090", compose)
        self.assertIn('GF_AUTH_ANONYMOUS_ENABLED: "false"', compose)
        self.assertIn("engine_metrics_token", compose)
        self.assertNotIn("depends_on:", compose)


if __name__ == "__main__":
    unittest.main()
