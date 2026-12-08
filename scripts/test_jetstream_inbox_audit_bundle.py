"""Private evidence bundle publication, offline re-review and fault regressions."""
import copy
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import jetstream_inbox_audit_bundle as bundle
import review_jetstream_inbox_audit as audit
from test_review_jetstream_inbox_audit import IDENTITY, POLICY, STATUSES, encode, fixture, sha


class BundleTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.source = self.root / "source"
        self.source.mkdir(mode=0o700)
        self.destination = self.root / "published"
        values, self.prior = fixture()
        self.raw = encode(values)
        self.selections = {}
        for role, raw in self.raw.items():
            path = self.source / (role + ".json")
            path.write_bytes(raw)
            self.selections[role] = (path, sha(raw))

    def publish(self, **kwargs):
        return bundle.publish_bundle(
            kwargs.get("destination", self.destination),
            kwargs.get("selections", self.selections),
            kwargs.get("statuses", STATUSES),
            kwargs.get("selected", IDENTITY),
            kwargs.get("policy", POLICY),
            kwargs.get("prior", self.prior),
        )

    def review(self, pin, **kwargs):
        return bundle.review_bundle(
            kwargs.get("directory", self.destination), pin,
            kwargs.get("selected", IDENTITY),
            kwargs.get("policy", POLICY), kwargs.get("prior", self.prior),
        )

    def repin_manifest(self, mutate):
        path = self.destination / bundle.MANIFEST
        value = json.loads(path.read_bytes())
        mutate(value)
        raw = bundle.canonical(value)
        path.write_bytes(raw)
        return sha(raw)

    def assert_no_staging(self):
        self.assertFalse(list(self.root.glob(".jetstream-outage-staging-*")))

    def test_round_trip_exact_bytes_private_modes_and_independent_review(self):
        receipt = self.publish()
        self.assertEqual(receipt, self.review(receipt["manifest_sha256"]))
        self.assertEqual(set(os.listdir(self.destination)), bundle.INVENTORY)
        self.assertEqual(stat.S_IMODE(self.destination.stat().st_mode), 0o700)
        for role, original in self.raw.items():
            with self.subTest(role=role):
                self.assertEqual((self.destination / bundle.NAMES[role]).read_bytes(), original)
                self.assertEqual(self.selections[role][0].read_bytes(), original)
        for path in self.destination.iterdir():
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
            self.assertEqual(path.stat().st_nlink, 1)
        self.assertEqual(receipt["review"]["selected_sha256"],
                         {role: sha(raw) for role, raw in self.raw.items()})
        self.assertTrue(receipt["recorded_review_recomputed"])
        for flag in ("physical_multi_host_qualified", "deployment_authorized",
                     "resume_authorized", "cleanup_authorized",
                     "transfer_provenance_verified", "power_loss_durability_verified",
                     "source_custody_independently_verified"):
            self.assertIs(receipt[flag], False)
        self.assert_no_staging()

    def test_existing_destination_not_replaced_even_if_valid(self):
        first = self.publish()
        with self.assertRaises(FileExistsError):
            self.publish()
        self.assertEqual(self.review(first["manifest_sha256"]), first)
        self.assert_no_staging()

    def test_refuses_wrong_source_pin_status_and_original_checkpoint(self):
        bad = {**self.selections, "ack": (self.selections["ack"][0], "f" * 64)}
        for change in ({"selections": bad}, {"statuses": {**STATUSES, "local": False}},
                       {"prior": {**self.prior, "sha256": "f" * 64}},
                       {"policy": "f" * 64}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.publish(**change)
            self.assertFalse(self.destination.exists())
            self.assert_no_staging()

    def test_reject_source_same_parent_duplicate_symlink_and_hardlink(self):
        with self.assertRaises(ValueError):
            self.publish(destination=self.source / "new")
        original, pin = self.selections["ack"]
        alias = self.source / "alias"
        alias.symlink_to(original)
        with self.assertRaises(OSError):
            self.publish(selections={**self.selections, "ack": (alias, pin)})
        alias.unlink()
        os.link(original, alias)
        with self.assertRaises(ValueError):
            self.publish()
        alias.unlink()
        with self.assertRaises(ValueError):
            self.publish(selections={**self.selections, "retained": self.selections["ack"]})
        self.assertFalse(self.destination.exists())
        self.assert_no_staging()

    def test_directory_symlink_destination_and_parent_are_not_followed(self):
        other = self.root / "other"
        other.mkdir()
        self.destination.symlink_to(other, target_is_directory=True)
        with self.assertRaises(FileExistsError):
            self.publish()
        self.assertEqual(list(other.iterdir()), [])
        alias = self.root / "alias"
        alias.symlink_to(other, target_is_directory=True)
        with self.assertRaises(OSError):
            self.publish(destination=alias / "new")
        self.assertEqual(list(other.iterdir()), [])

    def test_reviewer_needs_independent_manifest_pin_and_selection(self):
        receipt = self.publish()
        pin = receipt["manifest_sha256"]
        for bad in ("f" * 64, "", True):
            with self.subTest(pin=bad), self.assertRaises(ValueError):
                self.review(bad)
        for change in ({"selected": {**IDENTITY, "symbol": "ETHUSDT"}},
                       {"policy": "f" * 64}, {"prior": {**self.prior, "count": 1}}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.review(pin, **change)

    def test_reject_tampered_input_even_when_manifest_reselected(self):
        pin = self.publish()["manifest_sha256"]
        path = self.destination / "ack.json"
        value = json.loads(path.read_bytes())
        value["observation"]["retained_payload_sha256"] = "f" * 64
        raw = audit.compact(value) + b"\n"
        path.write_bytes(raw)
        with self.assertRaises(ValueError):
            self.review(pin)
        changed = self.repin_manifest(lambda v: v["inputs"].update(ack=bundle.record(raw)))
        with self.assertRaisesRegex(ValueError, "floor payload"):
            self.review(changed)

    def test_reject_fabricated_report_even_when_manifest_reselected(self):
        self.publish()
        path = self.destination / bundle.REPORT
        value = json.loads(path.read_bytes())
        value["resume_authorized"] = True
        raw = bundle.canonical(value)
        path.write_bytes(raw)
        pin = self.repin_manifest(lambda v: v.update(report=bundle.record(raw)))
        with self.assertRaisesRegex(ValueError, "recomputation"):
            self.review(pin)

    def test_manifest_rejects_extra_fields_duplicate_keys_and_noncanonical_bytes(self):
        self.publish()
        path = self.destination / bundle.MANIFEST
        original = path.read_bytes()
        for raw in (original + b"\n",
                    b'{"version":1,' + original[1:],
                    bundle.canonical({**json.loads(original), "authorization": True})):
            path.write_bytes(raw)
            with self.subTest(raw=raw[:30]), self.assertRaises(ValueError):
                self.review(sha(raw))

    def test_manifest_rejects_bad_metadata_status_and_schema(self):
        self.publish()
        path = self.destination / bundle.MANIFEST
        original = json.loads(path.read_bytes())
        mutations = (
            lambda v: v.update(version="other"),
            lambda v: v["inputs"]["snapshot"].update(bytes=True),
            lambda v: v["inputs"]["snapshot"].update(bytes=audit.MAX_SNAPSHOT + 1),
            lambda v: v["inputs"]["snapshot"].update(bytes=1),
            lambda v: v["inputs"]["ack"].update(sha256="BAD"),
            lambda v: v["inputs"].pop("ack"),
            lambda v: v["report"].update(bytes=0),
            lambda v: v["report"].update(bytes=1),
            lambda v: v["process_exit_status"].update(local=False),
            lambda v: v["process_exit_status"].update(extra=0),
        )
        for mutate in mutations:
            value = copy.deepcopy(original)
            mutate(value)
            raw = bundle.canonical(value)
            path.write_bytes(raw)
            with self.subTest(mutation=mutate), self.assertRaises(ValueError):
                self.review(sha(raw))

    def test_inventory_missing_extra_nested_entries_and_unexpected_modes(self):
        pin = self.publish()["manifest_sha256"]
        extra = self.destination / "extra"
        extra.mkdir()
        with self.assertRaises(ValueError):
            self.review(pin)
        extra.rmdir()
        path = self.destination / "local.json"
        raw = path.read_bytes()
        path.unlink()
        with self.assertRaises(ValueError):
            self.review(pin)
        path.write_bytes(raw)
        path.chmod(0o644)
        with self.assertRaises(ValueError):
            self.review(pin)
        path.chmod(0o600)
        self.destination.chmod(0o755)
        with self.assertRaises(ValueError):
            self.review(pin)
        self.destination.chmod(0o700)
        self.review(pin)

    def test_bundle_member_symlink_hardlink_and_fifo_refused(self):
        pin = self.publish()["manifest_sha256"]
        path = self.destination / "local.json"
        original = self.selections["local"][0]
        path.unlink()
        path.symlink_to(original)
        with self.assertRaises(OSError):
            self.review(pin)
        path.unlink()
        os.link(original, path)
        with self.assertRaises(ValueError):
            self.review(pin)
        path.unlink()
        os.mkfifo(path, 0o600)
        with self.assertRaises(ValueError):
            self.review(pin)
        path.unlink()
        path.write_bytes(original.read_bytes())
        path.chmod(0o600)
        alias = self.root / "bundle-alias"
        alias.symlink_to(self.destination, target_is_directory=True)
        with self.assertRaises(OSError):
            self.review(pin, directory=alias)

    def test_source_replacement_during_staged_review_refuses_and_cleans(self):
        actual = bundle.review_bundle

        def change_source(*args):
            result = actual(*args)
            path = self.selections["ack"][0]
            replacement = self.source / "replacement"
            replacement.write_bytes(path.read_bytes())
            replacement.replace(path)
            return result

        with patch.object(bundle, "review_bundle", side_effect=change_source):
            with self.assertRaises(ValueError):
                self.publish()
        self.assertFalse(self.destination.exists())
        self.assert_no_staging()

    def test_bundle_replacement_during_review_refuses_even_identical_bytes(self):
        pin = self.publish()["manifest_sha256"]
        actual = audit.review_bytes

        def change_member(*args):
            result = actual(*args)
            path = self.destination / "ack.json"
            replacement = self.destination / "replacement"
            replacement.write_bytes(path.read_bytes())
            replacement.chmod(0o600)
            replacement.replace(path)
            return result

        with patch.object(audit, "review_bytes", side_effect=change_member):
            with self.assertRaises(ValueError):
                self.review(pin)

    def test_post_publication_verification_failure_never_removes_evidence(self):
        actual = bundle.review_bundle

        def fail_final(directory, *args):
            if Path(directory) == self.destination:
                raise OSError("injected final verification failure")
            return actual(directory, *args)

        with patch.object(bundle, "review_bundle", side_effect=fail_final):
            with self.assertRaises(OSError):
                self.publish()
        self.assertTrue(self.destination.is_dir())
        self.assert_no_staging()
        pin = sha((self.destination / bundle.MANIFEST).read_bytes())
        self.review(pin)

    def test_cli_success_and_failure_do_not_emit_paths_or_raw_payloads(self):
        script = Path(bundle.__file__)
        common = ["--policy-sha256", POLICY, "--checkpoint-count", str(self.prior["count"]),
                  "--checkpoint-sha256", self.prior["sha256"]]
        for key, value in IDENTITY.items():
            common.extend(("--" + key, value))
        command = ["publish", "--destination", str(self.destination)]
        for role, (path, pin) in self.selections.items():
            command.extend(("--" + role, str(path), pin))
        for role in STATUSES:
            command.extend(("--" + role + "-exit", "0"))
        first = subprocess.run([sys.executable, "-B", str(script), *command, *common],
                               capture_output=True, timeout=10)
        self.assertEqual(first.returncode, 0, first.stderr)
        result = json.loads(first.stdout)
        self.assertNotIn(str(self.root).encode(), first.stdout)
        self.assertNotIn(b"event-1", first.stdout)
        command = ["review", "--bundle", str(self.destination), "--manifest-sha256"]
        second = subprocess.run([sys.executable, "-B", str(script), *command,
                                 result["manifest_sha256"], *common], capture_output=True, timeout=10)
        self.assertEqual(second.returncode, 0, second.stderr)
        self.assertEqual(second.stdout, first.stdout)
        refused = subprocess.run([sys.executable, "-B", str(script), *command,
                                  "f" * 64, *common], capture_output=True, timeout=10)
        self.assertEqual(refused.returncode, 1)
        self.assertEqual(refused.stdout, b"")
        self.assertEqual(refused.stderr, b"inbox audit bundle refused\n")


if __name__ == "__main__":
    unittest.main()
