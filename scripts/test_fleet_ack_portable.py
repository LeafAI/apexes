"""Portable acknowledgement transfer, independent receiver and refusal tests."""
import argparse
import copy
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import canary_audit as audit
import fleet_incident_ack as ack
import fleet_ack_portable as portable
import record_fleet_incidents as history
import test_fleet_incident_ack as fixture


class PortableAckTests(unittest.TestCase):
    def setUp(self):
        self.f = fixture.SharedAckTests()
        self.addCleanup(self.f.doCleanups)
        self.f.setUp()
        self.f.submit(self.f.prepare())
        self.f.submit(self.f.prepare("bob", "snapshot"), "bob")
        self.args = self.f.args
        self.raw = portable.export(self.args)
        self.bundle = self.f.root / "portable.json"
        self.bundle.write_bytes(self.raw)
        self.args.bundle = self.bundle
        self.args.bundle_sha256 = history.sha(self.raw)

    def write_bundle(self, value):
        raw = audit.canonical(value)
        self.bundle.write_bytes(raw)
        self.args.bundle_sha256 = history.sha(raw)

    def value(self):
        return audit.parse(self.raw, portable.MAX_BUNDLE)

    def test_offline_receiver_has_no_journals_or_private_keys(self):
        with tempfile.TemporaryDirectory() as destination:
            root = Path(destination)
            for file in (self.args.config, self.args.registry, self.bundle):
                shutil.copyfile(file, root / file.name)
            remote = argparse.Namespace(
                config=root / self.args.config.name, registry=root / self.args.registry.name,
                bundle=root / self.bundle.name,
                config_sha256=self.args.config_sha256, registry_sha256=self.args.registry_sha256,
                bundle_sha256=self.args.bundle_sha256, head_sha256=self.args.head_sha256,
                ack_head_sha256=self.args.ack_head_sha256,
            )
            before = {p.name: p.read_bytes() for p in root.iterdir()}
            with patch.object(history, "database", side_effect=AssertionError("no database")):
                result = portable.verify(remote)
            self.assertEqual(result["acknowledgement_count"], 2)
            self.assertEqual(result["sweep_count"], 2)
            self.assertEqual({r["axis"]: r["acknowledged_by"] for r in result["active"]},
                             {"health": "alice", "snapshot": "bob"})
            for name in ("latest_observation_attested", "continuous_coverage", "recovery_attested",
                         "external_custody_attested", "trading_authorized", "delivery_suppressed",
                         "acknowledgement_authorized"):
                self.assertIs(result[name], False)
            self.assertTrue(result["all_acknowledgement_signatures_verified"])
            self.assertEqual(before, {p.name: p.read_bytes() for p in root.iterdir()})
            self.assertNotIn(b"PRIVATE KEY", self.raw)
            self.assertNotIn(b"public_key_pem", self.raw)
            self.assertNotIn(b"token_env", self.raw)

    def test_export_and_verify_preserve_original_journal_bytes(self):
        before = [p.read_bytes() for p in (self.args.history, self.args.ack_db)]
        self.assertEqual(portable.export(self.args), self.raw)
        portable.verify(self.args)
        self.assertEqual(before, [p.read_bytes() for p in (self.args.history, self.args.ack_db)])

    def test_each_independent_pin_is_mandatory(self):
        for field in ("config_sha256", "registry_sha256", "head_sha256",
                      "ack_head_sha256", "bundle_sha256"):
            original = getattr(self.args, field)
            setattr(self.args, field, "f" * 64)
            with self.subTest(field=field), self.assertRaises(ValueError):
                portable.verify(self.args)
            setattr(self.args, field, original)

    def test_history_reordering_truncation_and_row_mutation_refuse(self):
        for change in ("reverse", "truncate", "state", "sequence", "bool"):
            value = self.value()
            rows = value["sweeps"]
            if change == "reverse":
                rows.reverse()
            elif change == "truncate":
                rows.pop()
            elif change == "state":
                rows[-1]["body"]["states"][0]["health"] = "running"
            elif change == "sequence":
                rows[-1]["sequence"] = 7
            else:
                rows[0]["sequence"] = True
            self.write_bundle(value)
            with self.subTest(change=change), self.assertRaises(ValueError):
                portable.verify(self.args)

    def test_acknowledgement_tamper_refuses_even_with_rehashed_chain(self):
        value = self.value()
        previous = ack.GENESIS
        for row in value["acknowledgements"]:
            body = row["body"]
            body["previous_sha256"] = previous
            body["statement"]["actor"] = "bob"
            row["sha256"] = previous = ack.digest(ack.ROW_DOMAIN, body)
        value["ack_head_sha256"] = self.args.ack_head_sha256 = previous
        self.write_bundle(value)
        with self.assertRaises(ValueError):
            portable.verify(self.args)

    def test_ack_truncation_and_duplicate_refuse(self):
        for change in ("remove", "duplicate", "reorder", "signature", "occurrence"):
            value = self.value()
            rows = value["acknowledgements"]
            if change == "remove":
                rows.pop()
            elif change == "duplicate":
                rows.append(copy.deepcopy(rows[0]))
            elif change == "reorder":
                rows.reverse()
            elif change == "signature":
                rows[0]["body"]["signature_hex"] = "00" * 64
            else:
                rows[0]["occurrence_id"] = "f" * 64
            self.write_bundle(value)
            with self.subTest(change=change), self.assertRaises(ValueError):
                portable.verify(self.args)

    def test_changed_state_and_gap_do_not_inherit_acknowledgements(self):
        old = portable.verify(self.args)
        self.f.add("halted", "not_fresh", gap=True)
        raw = portable.export(self.args)
        self.bundle.write_bytes(raw)
        self.args.bundle_sha256 = history.sha(raw)
        result = portable.verify(self.args)
        self.assertEqual(result["acknowledgement_count"], 2)
        self.assertTrue(all(not r["acknowledged"] for r in result["active"]))
        self.assertNotEqual([r["occurrence_id"] for r in old["active"]],
                            [r["occurrence_id"] for r in result["active"]])
        self.assertEqual(result["selected_observation_completed_ns"], self.f.now - 1)

    def test_source_heads_must_match_current_selected_journals(self):
        previous = self.args.head_sha256
        self.f.add("running", "fresh_priced")
        self.args.head_sha256 = previous
        with self.assertRaises(ValueError):
            portable.export(self.args)
        self.args.head_sha256 = self.f.head
        self.args.ack_head_sha256 = ack.GENESIS
        with self.assertRaises(ValueError):
            portable.export(self.args)

    def test_extra_fields_noncanonical_duplicate_and_float_refuse(self):
        for raw in (self.raw + b" ", b'{"schema_version":1,"schema_version":1}',
                    b'{"schema_version":1.0}', audit.canonical(self.value() | {"extra": True})):
            self.bundle.write_bytes(raw)
            self.args.bundle_sha256 = history.sha(raw)
            with self.assertRaises(ValueError):
                portable.verify(self.args)

    def test_capacity_refusal_never_emits_truncated_export(self):
        with patch.object(portable, "MAX_BUNDLE", len(self.raw) - 1):
            with self.assertRaises(ValueError):
                portable.export(self.args)
            with self.assertRaises(ValueError):
                portable.verify(self.args)
        with patch.object(history, "MAX_SWEEPS", 1):
            with self.assertRaises(ValueError):
                portable.export(self.args)
            with self.assertRaises(ValueError):
                portable.verify(self.args)
        with patch.object(ack, "MAX_ACKS", 1):
            with self.assertRaises(ValueError):
                portable.export(self.args)
            with self.assertRaises(ValueError):
                portable.verify(self.args)

    def test_symlink_bundle_and_distinct_journals_required(self):
        moved = self.bundle.with_suffix(".original")
        self.bundle.rename(moved)
        self.bundle.symlink_to(moved)
        with self.assertRaises((ValueError, OSError)):
            portable.verify(self.args)
        self.args.ack_db = self.args.history
        with self.assertRaises(ValueError):
            portable.export(self.args)

    def test_cli_transfer_and_exclusive_private_output(self):
        common = [sys.executable, "-B", str(Path(portable.__file__).resolve())]
        for field in ("config", "registry", "config_sha256", "registry_sha256",
                      "head_sha256", "ack_head_sha256"):
            common.extend(("--" + field.replace("_", "-"), str(getattr(self.args, field))))
        out = self.f.root / "transfer"
        export_cmd = common + ["export", "--history", str(self.args.history),
            "--ack-db", str(self.args.ack_db), "--output", str(out)]
        result = json.loads(subprocess.check_output(export_cmd, timeout=20))
        self.assertEqual(result["bundle_sha256"], history.sha(self.raw))
        self.assertEqual(out.read_bytes(), self.raw)
        self.assertEqual(out.stat().st_mode & 0o777, 0o600)
        self.assertEqual(subprocess.run(export_cmd, capture_output=True, timeout=20).returncode, 1)
        report = self.f.root / "report.json"
        verify_cmd = common + ["verify", "--bundle", str(out), "--bundle-sha256",
            result["bundle_sha256"], "--output", str(report)]
        subprocess.run(verify_cmd, check=True, capture_output=True, timeout=20)
        before = report.read_bytes()
        self.assertEqual(json.loads(before)["acknowledgement_count"], 2)
        self.assertEqual(report.stat().st_mode & 0o777, 0o600)
        self.assertEqual(subprocess.run(verify_cmd, capture_output=True, timeout=20).returncode, 1)
        self.assertEqual(report.read_bytes(), before)

    def test_verify_cli_refusal_creates_no_report(self):
        common = [sys.executable, "-B", str(Path(portable.__file__).resolve())]
        for field in ("config", "registry", "config_sha256", "registry_sha256",
                      "head_sha256", "ack_head_sha256"):
            common.extend(("--" + field.replace("_", "-"), str(getattr(self.args, field))))
        report = self.f.root / "not-created.json"
        result = subprocess.run(common + ["verify", "--bundle", str(self.bundle),
            "--bundle-sha256", "f" * 64, "--output", str(report)],
            capture_output=True, timeout=20)
        self.assertEqual(result.returncode, 1)
        self.assertFalse(report.exists())


if __name__ == "__main__":
    unittest.main()
