"""Signed partition campaign: all-or-nothing replay, bounded local fixtures."""
import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

import attest_execution_export as attest
import canary_audit as audit
import replay_execution_export as replay
import replay_execution_partition as campaign
import review_execution_windows as review
import test_review_execution_windows as fixtures


@unittest.skipUnless(sys.platform == "linux" and hasattr(os, "memfd_create"),
                     "sealed descriptor replay requires Linux")
class PartitionReplayTests(unittest.TestCase):
    # Reuse the actual Ed25519 fixture helpers without inheriting unrelated
    # tests from the offline partition reviewer.
    setUp = fixtures.SignedInventoryTests.setUp
    openssl = fixtures.SignedInventoryTests.openssl
    pin = fixtures.SignedInventoryTests.pin
    signed = fixtures.SignedInventoryTests.signed
    inventory = fixtures.SignedInventoryTests.inventory
    args = fixtures.SignedInventoryTests.args

    def prepare(self, chosen=None, *, code=0, reformat=False, fail_index=None,
                wrong_exit=None):
        if chosen is None:
            chosen = self.inventory()
        args = self.args(chosen)
        args.signer_key_sha256 = self.fingerprint
        args.database_identity_sha256 = fixtures.IDENTITY
        args.journal_sha256 = fixtures.JOURNAL
        args.exporter = self.root / "exporter"
        entries = [chosen["complete"], *chosen["windows"]]
        reports = {}
        for index, entry in enumerate(entries):
            sel = (self.root / entry["selection"]["name"]).read_text()
            raw = (self.root / entry["report"]["name"]).read_text()
            if reformat:
                raw = json.dumps(json.loads(raw), indent=2)
            if index == fail_index:
                # Same envelope and counts, different native typed value.
                altered = json.loads(raw)
                value = altered["report"]["value"]
                if index:
                    value["fill_ids"][0] = fixtures.identifier(99)
                else:
                    value["fees_by_asset"]["USDT"] = "0.30"
                raw = json.dumps(altered)
            reports[sel] = (raw, wrong_exit if index == 1 and wrong_exit is not None else code)
        script = (
            "#!/usr/bin/python3\n"
            "import os, sys\n"
            "from pathlib import Path\n"
            "assert os.environ['APEXES_EXECUTION_REPORT_POSTGRES_URL'] == 'fixture://restricted'\n"
            "assert 'TRADING_SECRET' not in os.environ\n"
            "assert 'PGOPTIONS' not in os.environ\n"
            f"reports = {reports!r}\n"
            "raw, code = reports[Path(sys.argv[1]).read_text()]\n"
            "sys.stdout.write(raw)\n"
            "sys.exit(code)\n"
        )
        # Repeated fixture setup must work for an ordinary user as well as
        # root: the preceding test executable was deliberately read-only.
        args.exporter.unlink(missing_ok=True)
        args.exporter.write_text(script)
        args.exporter.chmod(0o500)
        args.exporter_sha256 = self.pin(args.exporter)["sha256"]
        return args

    def environment(self):
        return {replay.URL_ENV: "fixture://restricted",
                "TRADING_SECRET": "must-not-inherit", "PGOPTIONS": "must-not-inherit"}

    def invoke(self, args):
        return campaign.replay_partition(args, self.environment())

    def assert_refused_before_execution(self, args):
        with patch.object(replay, "pinned_exporter") as sealed, \
                patch.object(replay, "bounded_export") as execute:
            with self.assertRaises((ValueError, OSError)):
                self.invoke(args)
            sealed.assert_not_called()
            execute.assert_not_called()
        self.assertFalse(args.output.exists())

    def test_replays_every_member_once_and_binds_order_and_hashes(self):
        args = self.prepare()
        with patch.object(replay, "pinned_exporter", wraps=replay.pinned_exporter) as seal, \
                patch.object(replay, "bounded_export", wraps=replay.bounded_export) as execute:
            result = self.invoke(args)
        self.assertEqual(seal.call_count, 1)
        self.assertEqual(execute.call_count, 3)
        self.assertEqual(len({call.args[0] for call in execute.call_args_list}), 1)
        self.assertEqual(result["replayed_export_count"], 3)
        self.assertEqual(result["manifest_sha256"], args.manifest_sha256)
        self.assertEqual(result["exporter_sha256"], args.exporter_sha256)
        self.assertEqual(result["journal_sha256"], args.journal_sha256)
        self.assertEqual(result["database_identity_sha256"], args.database_identity_sha256)
        self.assertEqual(result["signer_key_sha256"], args.signer_key_sha256)
        self.assertEqual([item["index"] for item in result["exports"]], [0, 1, 2])
        self.assertEqual([item["report_kind"] for item in result["exports"]],
                         ["complete", "window", "window"])
        self.assertEqual([item["window"] for item in result["exports"]],
                         [None, *fixtures.WINDOWS])
        self.assertEqual(result["total_replayed_report_bytes"],
                         sum(item["replayed_report_bytes"] for item in result["exports"]))
        self.assertTrue(result["all_exact_report_bytes_matched"])
        self.assertTrue(result["database_replayed"])
        self.assertTrue(result["signatures_verified"])
        self.assertTrue(result["native_amount_totals_matched"])
        for item in result["exports"]:
            self.assertEqual(item["report_sha256"], item["replayed_report_sha256"])
            self.assertTrue(item["typed_report_matched"])
        for key in ("single_shared_database_transaction", "external_custody_verified",
                    "exporter_build_provenance_verified", "exchange_reconciliation_verified",
                    "regulatory_certification"):
            self.assertFalse(result[key])
        self.assertEqual(args.output.read_bytes(), audit.canonical(result))
        self.assertEqual(args.output.stat().st_mode & 0o777, 0o600)

    def test_typed_equal_noncanonical_output_reports_byte_difference(self):
        args = self.prepare(reformat=True)
        result = self.invoke(args)
        self.assertFalse(result["all_exact_report_bytes_matched"])
        self.assertTrue(all(item["typed_report_matched"] for item in result["exports"]))
        self.assertTrue(all(item["report_sha256"] != item["replayed_report_sha256"]
                            for item in result["exports"]))

    def test_every_independent_pin_mismatch_refuses_before_exporter(self):
        args = self.prepare()
        for field in ("manifest_sha256", "signer_key_sha256",
                      "database_identity_sha256", "journal_sha256"):
            with self.subTest(field=field):
                bad = copy.copy(args)
                setattr(bad, field, "0"*64)
                self.assert_refused_before_execution(bad)

    def test_invalid_last_signature_refuses_before_any_database_access(self):
        chosen = self.inventory()
        signature = self.root / chosen["windows"][-1]["signature"]["name"]
        signature.write_bytes(b"\0"*64)
        chosen["windows"][-1]["signature"] = self.pin(signature)
        self.assert_refused_before_execution(self.prepare(chosen))

    def test_signed_but_inconsistent_partition_refuses_before_any_replay(self):
        self.windows[-1]["amounts"]["fees_by_asset"]["USDT"] = "0.20"
        self.assert_refused_before_execution(self.prepare())

    def test_missing_journal_pin_and_alias_refuse_before_replay(self):
        chosen = self.inventory()
        chosen["windows"][-1] = self.signed("unbound", self.windows[-1],
                                            fixtures.WINDOWS[-1], journal=None)
        self.assert_refused_before_execution(self.prepare(chosen))
        chosen = self.inventory()
        chosen["windows"][1] = chosen["windows"][0]
        self.assert_refused_before_execution(self.prepare(chosen))

    def test_validly_signed_but_altered_final_replay_never_publishes_partial_receipt(self):
        args = self.prepare(fail_index=2)
        with patch.object(replay, "bounded_export", wraps=replay.bounded_export) as execute:
            with self.assertRaisesRegex(ValueError, "differs from signed report"):
                self.invoke(args)
            self.assertEqual(execute.call_count, 3)
        self.assertFalse(args.output.exists())
        self.assertFalse(list(self.root.glob("*receipt*")))

    def test_wrong_exit_status_never_publishes(self):
        args = self.prepare(wrong_exit=2)
        with self.assertRaisesRegex(ValueError, "reconciliation status"):
            self.invoke(args)
        self.assertFalse(args.output.exists())

    def test_warned_partition_replays_all_and_returns_exit_two(self):
        self.full["reconciled"] = False
        self.full["exceptions"] = [{"code": "submission_outcome_unresolved"}]
        for window in self.windows:
            window["snapshot_reconciled"] = False
            window["snapshot_exceptions"] = copy.deepcopy(self.full["exceptions"])
        args = self.prepare(code=2)
        env = dict(os.environ, **self.environment())
        command = [sys.executable, "-B", str(Path(campaign.__file__))]
        for name in ("manifest", "manifest_sha256", "exporter", "exporter_sha256",
                     "signer_key_sha256", "database_identity_sha256", "journal_sha256", "output"):
            command += ["--" + name.replace("_", "-"), str(getattr(args, name))]
        process = subprocess.run(command, env=env, capture_output=True, timeout=30)
        self.assertEqual(process.returncode, 2, process.stderr)
        result = json.loads(process.stdout)
        self.assertFalse(result["snapshot_reconciled"])
        self.assertTrue(result["native_amount_totals_matched"])
        self.assertTrue(all(row["reported_exit_code"] == 2 for row in result["exports"]))
        self.assertEqual(args.output.read_bytes(), audit.canonical(result))

    def test_structural_exception_preserves_suppressed_amounts(self):
        self.full["reconciled"] = False
        self.full["exceptions"] = [{"code": "orphan_fill"}]
        self.full["fees_by_asset"] = {}
        self.full["filled_quantity_by_symbol_side"] = []
        for window in self.windows:
            window["snapshot_reconciled"] = False
            window["snapshot_exceptions"] = copy.deepcopy(self.full["exceptions"])
            window["amounts"] = None
        args = self.prepare(code=2)
        result = self.invoke(args)
        self.assertFalse(result["native_amount_totals_matched"])
        self.assertFalse(result["snapshot_reconciled"])
        self.assertTrue(result["database_replayed"])

    def test_exporter_pin_refusal_and_existing_receipt(self):
        args = self.prepare()
        bad = copy.copy(args)
        bad.exporter_sha256 = "f"*64
        with patch.object(replay, "bounded_export") as execute:
            with self.assertRaisesRegex(ValueError, "exporter digest mismatch"):
                self.invoke(bad)
            execute.assert_not_called()
        self.assertFalse(args.output.exists())
        args.output.write_bytes(b"previous")
        with patch.object(replay, "bounded_export") as execute:
            with self.assertRaisesRegex(ValueError, "destination already exists"):
                self.invoke(args)
            execute.assert_not_called()
        self.assertEqual(args.output.read_bytes(), b"previous")

    def test_cumulative_output_limit_and_per_call_timeout(self):
        args = self.prepare()
        chosen = review.manifest(args.manifest.read_bytes())
        first = (self.root / chosen["complete"]["report"]["name"]).read_bytes()
        with patch.object(campaign, "MAX_TOTAL_REPLAY_BYTES", len(first)), \
                patch.object(replay, "bounded_export", wraps=replay.bounded_export) as execute:
            with self.assertRaisesRegex(ValueError, "output exceeds capacity"):
                self.invoke(args)
            self.assertEqual(execute.call_count, 1)
            self.assertLessEqual(execute.call_args.kwargs["timeout"], replay.MAX_REPLAY_SECONDS)
        self.assertFalse(args.output.exists())

    def test_total_deadline_refuses_even_when_each_export_succeeds(self):
        args = self.prepare()
        times = iter([0, 0, 1, 1, 2, 2, campaign.MAX_CAMPAIGN_SECONDS])
        with self.assertRaisesRegex(ValueError, "deadline exceeded"):
            campaign.replay_partition(args, self.environment(), clock=lambda: next(times))
        self.assertFalse(args.output.exists())

    def test_late_evidence_mutation_refuses_after_successful_replay(self):
        args = self.prepare()
        chosen = review.manifest(args.manifest.read_bytes())
        path = self.root / chosen["windows"][-1]["report"]["name"]
        real = replay.bounded_export
        calls = 0
        def mutate(*pos, **kw):
            nonlocal calls
            result = real(*pos, **kw)
            calls += 1
            if calls == 3:
                path.write_bytes(path.read_bytes() + b" ")
            return result
        with patch.object(replay, "bounded_export", side_effect=mutate):
            with self.assertRaises(ValueError):
                self.invoke(args)
        self.assertEqual(calls, 3)
        self.assertFalse(args.output.exists())

    def test_exporter_mutation_between_members_uses_sealed_bytes_but_refuses_receipt(self):
        args = self.prepare()
        real = replay.bounded_export
        calls = 0
        def mutate(*pos, **kw):
            nonlocal calls
            result = real(*pos, **kw)
            calls += 1
            if calls == 1:
                args.exporter.chmod(0o700)
                args.exporter.write_text("#!/bin/sh\nexit 99\n")
            return result
        with patch.object(replay, "bounded_export", side_effect=mutate):
            with self.assertRaisesRegex(ValueError, "selected exporter changed"):
                self.invoke(args)
        self.assertEqual(calls, 3)
        self.assertFalse(args.output.exists())

    def test_missing_authorized_connection_refuses_before_admission(self):
        args = self.prepare()
        with patch.object(campaign.windows, "admitted_partition") as admission:
            with self.assertRaisesRegex(ValueError, "URL missing"):
                campaign.replay_partition(args, {})
            admission.assert_not_called()
        self.assertFalse(args.output.exists())


if __name__ == "__main__":
    unittest.main()
