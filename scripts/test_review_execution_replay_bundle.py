"""Portable partition replay evidence: real signatures, exact preimages, offline review."""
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
import review_execution_replay_bundle as bundle
import review_execution_windows as windows
import test_replay_execution_partition as producer
import test_review_execution_windows as fixtures

ROOT = Path(__file__).resolve().parent


class FramingTests(unittest.TestCase):
    def test_exact_binary_roundtrip_and_no_concatenation(self):
        receipt = {"sample": 1}
        reports = [b"\x00\n", b"abc\xff"]
        raw = bundle.encode(receipt, reports)
        self.assertEqual(bundle.decode(raw), (receipt, reports))
        self.assertEqual(bundle.encode(*bundle.decode(raw)), raw)
        for bad in (b"", raw[:len(bundle.MAGIC)-1], raw[:-1], raw+b"\x00", raw+raw):
            with self.subTest(size=len(bad)):
                with self.assertRaises(ValueError):
                    bundle.decode(bad)

    def test_bounds_checked_before_payload_allocation(self):
        prefix = bundle.MAGIC
        length = bundle.LENGTH.pack
        for count in (0, 1, bundle.MAX_MEMBERS+1, 2**64-1):
            with self.assertRaises(ValueError):
                bundle.decode(prefix + length(count))
        for size in (0, bundle.MAX_RECEIPT+1, 2**64-1):
            with self.assertRaises(ValueError):
                bundle.decode(prefix + length(2) + length(size))
        with patch.object(windows, "MAX_TOTAL_REPORT_BYTES", 3):
            with self.assertRaises(ValueError):
                bundle.encode({}, [b"ab", b"cd"])
            data = prefix + length(2) + length(3) + b"{}\n" + length(2) + b"ab" + length(2) + b"cd"
            with self.assertRaises(ValueError):
                bundle.decode(data)
        with patch.object(attest, "MAX_REPORT", 1):
            with self.assertRaises(ValueError):
                bundle.encode({}, [b"aa", b"b"])

    def test_metadata_must_be_canonical_object(self):
        for metadata in (b'{"a":1,"a":1}\n', b'{"a":1.0}\n', b'{ }\n', b'[]\n'):
            raw = (bundle.MAGIC + bundle.LENGTH.pack(2) + bundle.LENGTH.pack(len(metadata))
                   + metadata + bundle.LENGTH.pack(1) + b"x" + bundle.LENGTH.pack(1) + b"y")
            with self.subTest(metadata=metadata):
                with self.assertRaises(ValueError):
                    bundle.decode(raw)


@unittest.skipUnless(sys.platform == "linux" and hasattr(os, "memfd_create"),
                     "sealed producer requires Linux")
class BundleTests(unittest.TestCase):
    setUp = fixtures.SignedInventoryTests.setUp
    openssl = fixtures.SignedInventoryTests.openssl
    pin = fixtures.SignedInventoryTests.pin
    signed = fixtures.SignedInventoryTests.signed
    inventory = fixtures.SignedInventoryTests.inventory
    args = fixtures.SignedInventoryTests.args
    prepare = producer.PartitionReplayTests.prepare
    environment = producer.PartitionReplayTests.environment

    def produce(self, **options):
        args = self.prepare(**options)
        args.bundle_output = self.root / "bundle.bin"
        args.output = None
        claimed = campaign.replay_partition(args, self.environment())
        verify = copy.copy(args)
        verify.bundle = args.bundle_output
        verify.bundle_sha256 = attest.sha(verify.bundle.read_bytes())
        verify.output = self.root / "offline-review.json"
        return verify, claimed

    def retain(self, args, receipt, reports):
        raw = bundle.encode(receipt, reports)
        args.bundle.write_bytes(raw)
        args.bundle_sha256 = attest.sha(raw)

    def refused(self, args, pattern=None):
        with patch.object(replay, "bounded_export") as execute, patch.object(replay, "pinned_exporter") as seal:
            if pattern:
                with self.assertRaisesRegex(ValueError, pattern):
                    bundle.verify(args)
            else:
                with self.assertRaises((ValueError, OSError, TypeError)):
                    bundle.verify(args)
            execute.assert_not_called()
            seal.assert_not_called()
        self.assertFalse(args.output.exists())

    def test_portable_exact_bytes_revalidated_without_exporter_or_environment(self):
        args, claimed = self.produce()
        self.assertEqual(args.bundle.stat().st_mode & 0o777, 0o600)
        self.assertEqual(bundle.decode(args.bundle.read_bytes())[0], claimed)
        args.exporter.unlink()
        self.private.unlink()
        with patch.dict(os.environ, {}, clear=True), patch.object(replay, "bounded_export") as execute, patch.object(replay, "pinned_exporter") as seal:
            result = bundle.verify(args)
            execute.assert_not_called()
            seal.assert_not_called()
        self.assertEqual(result["kind"], "offline_execution_partition_replay_bundle_review")
        self.assertEqual(result["exports"], claimed["exports"])
        self.assertEqual(result["bundle_sha256"], args.bundle_sha256)
        self.assertEqual(result["retained_replay_receipt_sha256"], attest.sha(audit.canonical(claimed)))
        self.assertTrue(result["retained_replay_report_preimages_verified"])
        self.assertTrue(result["producer_receipt_reconstructed"])
        self.assertTrue(result["producer_reported_database_replayed"])
        self.assertTrue(result["all_exact_report_bytes_matched"])
        self.assertEqual(args.output.read_bytes(), audit.canonical(result))
        self.assertEqual(args.output.stat().st_mode & 0o777, 0o600)
        for key in ("database_replayed", "selected_exporter_replay_matched",
                    "exporter_execution_independently_verified", "bundle_producer_identity_verified",
                    "single_shared_database_transaction", "exporter_build_provenance_verified",
                    "external_custody_verified", "exchange_reconciliation_verified",
                    "regulatory_certification"):
            self.assertIs(result[key], False, key)

    def test_typed_equal_reformatted_preimages_do_not_become_exact_byte_matches(self):
        args, claimed = self.produce(reformat=True)
        result = bundle.verify(args)
        self.assertFalse(result["all_exact_report_bytes_matched"])
        self.assertTrue(all(row["typed_report_matched"] for row in result["exports"]))
        self.assertEqual(result["exports"], claimed["exports"])

    def test_warned_and_structural_partitions_preserve_native_amount_distinction(self):
        for structural in (False, True):
            with self.subTest(structural=structural):
                if structural:
                    self.full, self.windows = fixtures.fixture()
                    self.windows[1]["filled_order_ids"] = [fixtures.identifier(99)]
                    fixtures.mark_exception(self.full, self.windows, "orphan_fill_without_order", order=99, fill=4)
                else:
                    fixtures.mark_exception(self.full, self.windows, "submission_outcome_unresolved")
                args, claimed = self.produce(code=2)
                result = bundle.verify(args)
                self.assertFalse(result["snapshot_reconciled"])
                self.assertEqual(result["native_amount_totals_matched"], not structural)
                self.assertTrue(all(row["reported_exit_code"] == 2 for row in result["exports"]))
                self.assertEqual(result["exports"], claimed["exports"])
                args.bundle.unlink()
                args.output.unlink()

    def test_every_independently_selected_pin_required(self):
        args, _ = self.produce()
        for field in ("manifest_sha256", "bundle_sha256", "exporter_sha256", "signer_key_sha256",
                      "database_identity_sha256", "journal_sha256"):
            with self.subTest(field=field):
                bad = copy.copy(args)
                setattr(bad, field, "f"*64)
                self.refused(bad)

    def test_changed_or_invalid_last_original_signature_refuses_review(self):
        args, _ = self.produce()
        manifest = json.loads(args.manifest.read_bytes())
        signature = self.root / manifest["windows"][-1]["signature"]["name"]
        signature.write_bytes(b"\x00"*64)
        manifest["windows"][-1]["signature"] = self.pin(signature)
        args.manifest.write_bytes(audit.canonical(manifest))
        args.manifest_sha256 = attest.sha(args.manifest.read_bytes())
        self.refused(args)

    def test_receipt_cannot_forge_status_hashes_count_amount_or_authority(self):
        args, _ = self.produce()
        claimed, reports = bundle.decode(args.bundle.read_bytes())
        for key, value in (("schema_version", True), ("native_amount_totals_matched", False),
                           ("all_exact_report_bytes_matched", False), ("snapshot_reconciled", False),
                           ("total_replayed_report_bytes", 1), ("replayed_export_count", 99),
                           ("regulatory_certification", True), ("database_replayed", False),
                           ("exporter_sha256", "a"*64), ("extra", True)):
            with self.subTest(key=key):
                self.retain(args, claimed | {key: value}, reports)
                self.refused(args, "receipt differs")
        for key, value in (("index", True), ("reported_exit_code", 2), ("replayed_report_bytes", 1),
                           ("replayed_report_sha256", "b"*64), ("typed_report_matched", False),
                           ("window", None), ("report_kind", "complete")):
            with self.subTest(key=key):
                changed = copy.deepcopy(claimed)
                changed["exports"][1][key] = value
                self.retain(args, changed, reports)
                self.refused(args, "receipt differs")

    def test_changed_replayed_bytes_refuse_even_if_replay_digest_recomputed(self):
        args, _ = self.produce()
        claimed, reports = bundle.decode(args.bundle.read_bytes())
        changed = json.loads(reports[-1])
        changed["report"]["value"]["fill_ids"][0] = fixtures.identifier(99)
        reports[-1] = audit.canonical(changed)
        claimed["exports"][-1]["replayed_report_sha256"] = attest.sha(reports[-1])
        claimed["exports"][-1]["replayed_report_bytes"] = len(reports[-1])
        claimed["exports"][-1]["exact_report_bytes_matched"] = False
        claimed["all_exact_report_bytes_matched"] = False
        claimed["total_replayed_report_bytes"] = sum(map(len, reports))
        self.retain(args, claimed, reports)
        self.refused(args)

    def test_omitted_duplicated_or_reordered_report_preimages_refuse(self):
        args, _ = self.produce()
        claimed, reports = bundle.decode(args.bundle.read_bytes())
        for changed in (reports[:-1], reports + reports[-1:], [reports[0], reports[2], reports[1]],
                        [reports[0], reports[1], reports[1]]):
            self.retain(args, claimed, changed)
            self.refused(args)

    def test_aliases_mutation_and_existing_output_refuse(self):
        args, _ = self.produce()
        for hard in (False, True):
            alias = self.root / "alias"
            if hard:
                os.link(args.bundle, alias)
            else:
                alias.symlink_to(args.bundle)
            bad = copy.copy(args)
            bad.bundle = alias
            self.refused(bad)
            alias.unlink()
        original = bundle.member
        def mutate(*a):
            result = original(*a)
            args.bundle.write_bytes(b"modified")
            return result
        with patch.object(bundle, "member", side_effect=mutate):
            self.refused(args, "identity changed")

    def test_existing_output_preserved(self):
        args, _ = self.produce()
        args.output.write_bytes(b"prior review")
        with self.assertRaises(FileExistsError):
            bundle.verify(args)
        self.assertEqual(args.output.read_bytes(), b"prior review")

    def test_failed_producer_never_publishes_bundle(self):
        args = self.prepare(fail_index=2)
        args.bundle_output = self.root / "failed.bundle"
        args.output = None
        with self.assertRaises(ValueError):
            campaign.replay_partition(args, self.environment())
        self.assertFalse(args.bundle_output.exists())
        args = self.prepare()
        args.bundle_output = self.root / "failed.bundle"
        with patch.object(replay, "bounded_export") as execute:
            with self.assertRaisesRegex(ValueError, "exactly one output"):
                campaign.replay_partition(args, self.environment())
            execute.assert_not_called()

    def test_cli_produces_and_reviews_warned_bundle_with_exit_two(self):
        fixtures.mark_exception(self.full, self.windows, "submission_outcome_unresolved")
        args = self.prepare(code=2)
        args.bundle_output = self.root / "cli.bundle"
        command = [sys.executable, "-B", str(ROOT / "replay_execution_partition.py")]
        fields = ("manifest", "manifest_sha256", "exporter", "exporter_sha256",
                  "signer_key_sha256", "database_identity_sha256", "journal_sha256", "bundle_output")
        for name in fields:
            command += ["--" + name.replace("_", "-"), str(getattr(args, name))]
        p = subprocess.run(command, env=dict(os.environ, **self.environment()), capture_output=True, timeout=20)
        self.assertEqual(p.returncode, 2, p.stderr)
        self.assertEqual(json.loads(p.stdout), bundle.decode(args.bundle_output.read_bytes())[0])
        args.bundle = args.bundle_output
        args.bundle_sha256 = attest.sha(args.bundle.read_bytes())
        command = [sys.executable, "-B", str(ROOT / "review_execution_replay_bundle.py")]
        for name in ("manifest", "manifest_sha256", "bundle", "bundle_sha256", "exporter_sha256",
                     "signer_key_sha256", "database_identity_sha256", "journal_sha256", "output"):
            command += ["--" + name.replace("_", "-"), str(getattr(args, name))]
        p = subprocess.run(command, capture_output=True, timeout=20)
        self.assertEqual(p.returncode, 2, p.stderr)
        self.assertEqual(p.stdout, args.output.read_bytes())
        args.output.unlink()
        args.bundle.write_bytes(b"tampered")
        p = subprocess.run(command, capture_output=True, timeout=20)
        self.assertEqual(p.returncode, 1)
        self.assertEqual(p.stdout, b"")
        self.assertFalse(args.output.exists())
        self.assertNotIn(str(self.root).encode(), p.stderr)


if __name__ == "__main__":
    unittest.main()
