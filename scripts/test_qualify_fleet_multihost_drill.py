"""Tests for end-to-end mTLS multi-process operator monitoring qualification drill."""
import json
from pathlib import Path
import tempfile
import unittest

import qualify_fleet_multihost_drill as drill


class FleetMultihostDrillTests(unittest.TestCase):
    def test_end_to_end_mtls_drill_passes_with_currency_isolation_checkpoint_and_ack(self):
        report = drill.run_drill()
        self.assertEqual(report["kind"], "fleet_multihost_operator_monitoring_drill")
        self.assertEqual(report["currencies"], ["USDC", "USDT"])
        self.assertEqual(report["observation_subtotals_count"], 2)
        self.assertEqual(report["mtls_delivery_accepted"], 1)
        self.assertEqual(report["receiver_http_calls"], 2)
        self.assertEqual(report["receiver_disagreements"], 0)
        self.assertEqual(report["checkpoint_disagreements"], 0)
        self.assertEqual(report["acknowledged_count"], 1)
        self.assertFalse(report["continuous_coverage"])
        self.assertFalse(report["trading_authorization"])

    def test_cli_writes_canonical_receipt(self):
        with tempfile.TemporaryDirectory() as d:
            out = Path(d) / "drill.json"
            proc = drill.subprocess.run(
                [drill.sys.executable, "-B", str(drill.ROOT / "qualify_fleet_multihost_drill.py"),
                 "--output", str(out)],
                check=True,
                capture_output=True,
                timeout=45,
            )
            self.assertEqual(out.read_bytes(), proc.stdout)
            parsed = json.loads(proc.stdout)
            self.assertEqual(parsed["acknowledged_count"], 1)


if __name__ == "__main__":
    unittest.main()
