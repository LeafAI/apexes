"""Deterministic calibration evidence wrapper tests (no market or order access)."""
import copy
from decimal import Decimal
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import qualify_queue_calibration as calibration

FIXTURE = Path(__file__).resolve().parents[1] / "crates/apexes-backtest/tests/fixtures/queue-calibration-synthetic.json"


def encode(value):
    return (json.dumps(value, sort_keys=True) + "\n").encode()


def score(predictions, observations, quantities):
    p = [Decimal(v) / Decimal(q) for v, q in zip(predictions, quantities)]
    a = [Decimal(v) / Decimal(q) for v, q in zip(observations, quantities)]
    n = len(p)
    return {
        "samples": n,
        "mean_absolute_fill_fraction_error": str(sum(abs(x-y) for x, y in zip(p, a)) / n),
        "mean_predicted_fill_fraction": str(sum(p) / n),
        "mean_observed_fill_fraction": str(sum(a) / n),
        "predicted_full_fills": p.count(Decimal(1)),
        "observed_full_fills": a.count(Decimal(1)),
        "full_fill_mismatches": sum((x == 1) != (y == 1) for x, y in zip(p, a)),
    }


def fixture_report(value):
    # Known synthetic fixture only. This is a subprocess stand-in, not an
    # independent numerical implementation or proof of the Rust model.
    result = {key: value[key] for key in calibration.METADATA}
    result.update(model=calibration.MODEL, holdout_start=value["holdout_start"],
                  selected_factor="0.5", tied_training_candidates=1,
                  training_identifiable=True)
    result["training_candidates"] = [
        {"factor": factor, "training": score(predicted, ["2", "1"], ["4", "4"])}
        for factor, predicted in (("0", ["4", "4"]), ("0.25", ["4", "3"]),
                                  ("0.5", ["2", "1"]), ("0.75", ["0", "0"]),
                                  ("1", ["0", "0"]))
    ]
    result["holdout"] = score(["3", "0"], ["3", "0"], ["4", "4"])
    result["holdout_predictions"] = [
        {key: item[key] for key in ("order_id", "accepted_at", "observed_until",
                                   "quantity", "observed_filled")}
        | {"visible_ahead": "8", "eligible_volume": volume,
           "predicted_filled": item["observed_filled"]}
        for item, volume in zip(value["observations"][2:], ("7", "3"))
    ]
    return result


class ShapeTests(unittest.TestCase):
    def setUp(self):
        self.value = json.loads(FIXTURE.read_bytes())
        self.report = fixture_report(self.value)

    def test_fixture_report_and_equivalent_offsets(self):
        self.report["holdout_start"] = "2026-01-01T09:00:25+09:00"
        result = calibration.report_shape(self.value, self.report)
        self.assertEqual(result, {"evidence": "synthetic", "observation_count": 4,
                                  "factor_count": 5, "selected_factor": "0.5"})

    def test_nanosecond_boundaries_and_bad_clock_fields(self):
        a = calibration.timestamp("2026-01-01T00:00:00.000000001Z")
        b = calibration.timestamp("2026-01-01T09:00:00.000000002+09:00")
        self.assertLess(a, b)
        for invalid in ("2026-01-01T24:00:00Z", "2026-02-30T01:00:00Z",
                        "2026-01-01T01:00:00+00:60", "2026-01-01T01:00:00",
                        "2026-01-01T01:00:00.1234567890Z", None):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                calibration.timestamp(invalid)

    def test_wrong_grid_or_evidence(self):
        for field, value in (("factors", ["0", "0.0"]), ("factors", ["0", "1.1"]),
                             ("factors", ["0", True]), ("evidence", "verified"),
                             ("max_snapshot_age_ms", True), ("symbol", "")):
            with self.subTest(field=field), self.assertRaises(ValueError):
                calibration.input_shape(dict(self.value, **{field: value}))

    def test_empty_or_straddling_partition_and_overlaps(self):
        for boundary in ("2026-01-01T00:00:00Z", "2026-01-01T00:00:11Z",
                         "2026-01-01T00:00:50Z"):
            with self.subTest(boundary=boundary), self.assertRaises(ValueError):
                calibration.input_shape(dict(self.value, holdout_start=boundary))
        value = copy.deepcopy(self.value)
        value["observations"][1]["snapshot"]["timestamp"] = "2026-01-01T00:00:13Z"
        with self.assertRaises(ValueError):
            calibration.input_shape(value)

    def test_report_metadata_and_boundary_mismatch(self):
        for field, value in (("evidence", "recorded"), ("symbol", "ETHUSDT"),
                             ("holdout_start", "2026-01-01T00:00:24Z"),
                             ("model", "other"), ("extra", 1)):
            with self.subTest(field=field), self.assertRaises(ValueError):
                calibration.report_shape(self.value, dict(self.report, **{field: value}))

    def test_selected_factor_ties_and_flags(self):
        for field, value in (("selected_factor", "0.75"), ("tied_training_candidates", True),
                             ("training_identifiable", 1)):
            with self.subTest(field=field), self.assertRaises(ValueError):
                calibration.report_shape(self.value, dict(self.report, **{field: value}))
        tied = copy.deepcopy(self.report)
        tied["training_candidates"][3]["training"] = tied["training_candidates"][2]["training"]
        tied.update(selected_factor="0.75", tied_training_candidates=2, training_identifiable=False)
        self.assertEqual(calibration.report_shape(self.value, tied)["selected_factor"], "0.75")

    def test_holdout_order_time_and_quantity_binding(self):
        for key, value in (("order_id", "order-1"), ("quantity", "5"),
                           ("observed_filled", "4"), ("predicted_filled", "8"),
                           ("accepted_at", "2026-01-01T00:00:31Z"),
                           ("visible_ahead", "-1"), ("eligible_volume", "2")):
            changed = copy.deepcopy(self.report)
            changed["holdout_predictions"][0][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                calibration.report_shape(self.value, changed)
        changed = copy.deepcopy(self.report)
        changed["holdout_predictions"].reverse()
        with self.assertRaises(ValueError):
            calibration.report_shape(self.value, changed)

    def test_score_consistency_and_bounds(self):
        for key, value in (("samples", 3), ("mean_observed_fill_fraction", "1.1"),
                           ("full_fill_mismatches", True), ("observed_full_fills", 1)):
            changed = copy.deepcopy(self.report)
            changed["holdout"][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                calibration.report_shape(self.value, changed)

    def test_recorded_is_a_label_not_qualification(self):
        value = dict(self.value, evidence="recorded")
        report = dict(self.report, evidence="recorded")
        result = calibration.selection_for(encode(value), encode(report), "a"*64)
        self.assertEqual(result["evidence"], "recorded")
        self.assertIs(result["independent_provenance_verified"], False)
        self.assertIs(result["deployment_authorized"], False)


class BundleTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.raw = FIXTURE.read_bytes()
        self.report = encode(fixture_report(json.loads(self.raw)))
        self.source = self.root / "input.json"
        self.source.write_bytes(self.raw)
        self.binary = self.root / "queue-calibrate"
        self.binary.write_text("#!" + sys.executable + "\nimport sys\n"
                               "assert len(sys.argv) == 2\n"
                               "assert open(sys.argv[1], 'rb').read() == " + repr(self.raw) + "\n"
                               "sys.stdout.buffer.write(" + repr(self.report) + ")\n")
        self.binary.chmod(0o700)
        self.binary_sha = calibration.digest(self.binary.read_bytes())
        self.input_sha = calibration.digest(self.raw)
        self.output = self.root / "selection"

    def qualify(self):
        return calibration.qualify(self.binary, self.binary_sha, self.source,
                                   self.input_sha, self.output)

    def marker(self):
        return calibration.digest((self.output / "selection.json").read_bytes())

    def test_qualification_and_offline_no_execution(self):
        result = self.qualify()
        self.assertIs(result["calibration_reexecuted"], True)
        self.assertEqual(result["input_sha256"], self.input_sha)
        self.assertEqual(result["report_sha256"], calibration.digest(self.report))
        self.assertEqual(result["binary_sha256"], self.binary_sha)
        self.assertEqual(result["selected_factor"], "0.5")
        for key in ("empirical_calibration_qualified", "deployment_authorized",
                    "independent_provenance_verified"):
            self.assertIs(result[key], False)
        with patch.object(calibration, "execute") as execute:
            offline = calibration.verify(self.output, self.marker())
            execute.assert_not_called()
        self.assertEqual(dict(result, calibration_reexecuted=False), offline)
        self.assertEqual(calibration.verify(self.output, self.marker(), binary=self.binary), result)

    def test_wrong_input_or_binary_digest_refuses(self):
        with self.assertRaisesRegex(ValueError, "input digest mismatch"):
            calibration.qualify(self.binary, self.binary_sha, self.source, "0"*64, self.output)
        self.assertFalse(self.output.exists())
        with self.assertRaisesRegex(ValueError, "binary digest mismatch"):
            calibration.qualify(self.binary, "0"*64, self.source, self.input_sha, self.output)
        self.assertFalse((self.output / "selection.json").exists())

    def test_existing_output_not_reused(self):
        self.qualify()
        selected = self.marker()
        with self.assertRaises(FileExistsError):
            self.qualify()
        self.assertEqual(self.marker(), selected)

    def test_replay_difference_and_binary_change(self):
        result = self.qualify()
        with patch.object(calibration, "execute", return_value=self.report+b" "):
            with self.assertRaisesRegex(ValueError, "reproduction differs"):
                calibration.verify(self.output, result["selection_sha256"], binary=self.binary)
        self.binary.write_bytes(self.binary.read_bytes()+b"\n")
        with self.assertRaisesRegex(ValueError, "binary digest mismatch"):
            calibration.verify(self.output, result["selection_sha256"], binary=self.binary)

    def test_reproduction_failure_does_not_publish(self):
        with patch.object(calibration, "execute", side_effect=[self.report, self.report+b" "]):
            with self.assertRaisesRegex(ValueError, "not reproducible"):
                self.qualify()
        self.assertFalse((self.output / "selection.json").exists())

    def test_selected_report_and_input_byte_changes(self):
        result = self.qualify()
        for name in ("input.json", "report.json"):
            path = self.output / name
            original = path.read_bytes()
            path.write_bytes(original+b" ")
            with self.assertRaises(ValueError):
                calibration.verify(self.output, result["selection_sha256"])
            path.write_bytes(original)

    def test_reselected_marker_cannot_inflate_claims(self):
        self.qualify()
        path = self.output / "selection.json"
        original = json.loads(path.read_bytes())
        for field, value in (("deployment_authorized", True),
                             ("independent_provenance_verified", True),
                             ("schema_version", True), ("selected_factor", "1"),
                             ("observation_count", 5), ("extra", 1)):
            raw = calibration.selection_bytes(dict(original, **{field: value}))
            path.write_bytes(raw)
            with self.subTest(field=field), self.assertRaises(ValueError):
                calibration.verify(self.output, calibration.digest(raw))

    def test_nonregular_selected_files_refused(self):
        self.qualify()
        selected = self.marker()
        report = self.output / "report.json"
        report.unlink()
        external = self.root / "external.json"
        external.write_bytes(self.report)
        report.symlink_to(external)
        with self.assertRaises(OSError):
            calibration.verify(self.output, selected)

    def test_bounded_input_and_failed_executable(self):
        with patch.object(calibration, "MAX_INPUT", 1), self.assertRaises(ValueError):
            self.qualify()
        self.binary.write_text("#!" + sys.executable + "\nraise SystemExit(1)\n")
        self.binary_sha = calibration.digest(self.binary.read_bytes())
        with self.assertRaisesRegex(ValueError, "CLI refused"):
            self.qualify()
        self.assertFalse((self.output / "selection.json").exists())

    def test_cli_offline_and_wrong_digest(self):
        result = self.qualify()
        for digest, status in ((result["selection_sha256"], 0), ("0"*64, 1)):
            response = subprocess.run([sys.executable, calibration.__file__, "verify",
                                       str(self.output), "--sha256", digest],
                                      capture_output=True, text=True, timeout=10)
            self.assertEqual(response.returncode, status, response.stderr)
            if status:
                self.assertEqual(response.stdout, "")
                self.assertIn("refused", response.stderr)
            else:
                self.assertEqual(json.loads(response.stdout), dict(result, calibration_reexecuted=False))


if __name__ == "__main__":
    unittest.main()
