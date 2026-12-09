"""Tests for deterministic JSON and CSV compliance report formatting."""
import csv
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import attest_execution_export as attest
import canary_audit as audit
import format_compliance_report as fmt
from test_attest_execution_export import report, selection, encode


class FormatComplianceTests(unittest.TestCase):
    def test_formats_json_and_csv_with_provenance_pins(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            root.chmod(0o700)
            sel_bytes = encode(selection())
            rep_bytes = encode(report(reconciled=True))
            sel_path = root / "selection.json"
            rep_path = root / "report.json"
            sel_path.write_bytes(sel_bytes)
            rep_path.write_bytes(rep_bytes)
            out_json = root / "bundle.json"
            out_csv = root / "bundle.csv"
            res = subprocess.run(
                [sys.executable, "-B", str(Path(fmt.__file__).resolve()),
                 "--selection", str(sel_path), "--selection-sha256", attest.sha(sel_bytes),
                 "--report", str(rep_path), "--report-sha256", attest.sha(rep_bytes),
                 "--output-json", str(out_json),
                 "--output-csv", str(out_csv)],
                capture_output=True, text=True, timeout=10,
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            bundle = json.loads(out_json.read_bytes())
            self.assertEqual(bundle["kind"], fmt.KIND)
            self.assertIs(bundle["regulatory_certification"], False)
            self.assertIs(bundle["submission_authorized"], False)
            self.assertEqual(bundle["input_sha256s"]["selection_sha256"], attest.sha(sel_bytes))
            self.assertEqual(bundle["input_sha256s"]["report_sha256"], attest.sha(rep_bytes))
            rows = list(csv.reader(io.StringIO(out_csv.read_text(encoding="utf-8"))))
            self.assertEqual(rows[0], ["section", "key", "value", "detail"])
            self.assertTrue(any(r[1] == "journal_sha256" for r in rows[1:]))

    def test_csv_injection_is_neutralized(self):
        self.assertEqual(fmt.csv_safe("=cmd()"), "'=cmd()")
        self.assertEqual(fmt.csv_safe("+1+1"), "'+1+1")
        self.assertEqual(fmt.csv_safe("-1"), "'-1")
        self.assertEqual(fmt.csv_safe("@SUM(A1)"), "'@SUM(A1)")


if __name__ == "__main__":
    unittest.main()
