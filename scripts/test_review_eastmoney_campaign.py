"""Offline selected-window campaign tests using synthetic source responses."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import eastmoney_observation_receipt as evidence
import probe_eastmoney_quotes as probe
import qualify_eastmoney_sustained as sustained
import review_eastmoney_campaign as campaign
from test_qualify_eastmoney_sustained import BASE, scenario, http

SCRIPT = Path(__file__).with_name("review_eastmoney_campaign.py")


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def serialize(value):
    return json.dumps(value, sort_keys=True).encode()


def shifted_window(offset=0, *, sequence=None, edge=None):
    value = json.loads(scenario(sequence))
    for row in value["records"]:
        scope = row["scope"]
        received = row["received_unix_seconds"]
        if row["outcome"] == "success":
            data = probe.parse(evidence.decode_body(row), scope, received, candidate_fields=False)
            data["f86"] += offset
            if edge is not None and row["sample"] == 0:
                # The previous healthy window ends at source offsets 31/67.
                data["f86"] = BASE + (31 if scope == probe.SCOPES[0] else 67)
                if edge == "regressed":
                    data["f86"] -= 1
                elif edge == "conflicting":
                    data["f43"] += 1
            raw = serialize({"rc": 0, "data": data})
            row.update(evidence.record(scope, row["sample"], raw, received + offset,
                                        row["started_monotonic_seconds"],
                                        row["ended_monotonic_seconds"]))
        else:
            row["received_unix_seconds"] += offset
    sustained.validate(value)
    return sustained.canonical(value)


class ManifestTests(unittest.TestCase):
    def setUp(self):
        self.entries = [{"file": "first.json", "sha256": "1"*64},
                        {"file": "second.json", "sha256": "2"*64}]

    def parse(self, value):
        raw = serialize(value)
        return campaign.parse_manifest(raw, sha(raw))

    def test_exact_versioned_selection(self):
        self.assertEqual(self.parse({"schema_version": 1, "windows": self.entries}), self.entries)
        for value in ({}, [], {"schema_version": True, "windows": self.entries},
                      {"schema_version": 2, "windows": self.entries},
                      {"schema_version": 1, "windows": self.entries, "claim": True},
                      {"schema_version": 1, "windows": {}},
                      {"schema_version": 1, "windows": self.entries[:1]},
                      {"schema_version": 1, "windows": self.entries+[self.entries[0]]}):
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.parse(value)

    def test_names_are_bounded_direct_leaves(self):
        for invalid in ("../first.json", "/first.json", "dir/first.json", ".hidden.json",
                        "first.json\x00", "a"*121+".json", "a.txt", "a\\b.json",
                        " first.json", "", None, 1):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                self.parse({"schema_version": 1, "windows": [
                    self.entries[0], {"file": invalid, "sha256": "2"*64}]})

    def test_duplicate_names_or_digests_and_noncanonical_digests(self):
        for entry in ({"file": "first.json", "sha256": "2"*64},
                      {"file": "other.json", "sha256": "1"*64},
                      {"file": "other.json", "sha256": "A"*64},
                      {"file": "other.json", "sha256": "2"*63},
                      {"file": "other.json", "sha256": "2"*64, "url": "private"},
                      {"file": "other.json"}, None):
            with self.subTest(entry=entry), self.assertRaises(ValueError):
                self.parse({"schema_version": 1, "windows": [self.entries[0], entry]})

    def test_strict_json_and_bounds(self):
        raw = serialize({"schema_version": 1, "windows": self.entries})
        for invalid in (b"", b"\xff", raw+b"{}", raw.replace(b'"schema_version": 1',
                        b'"schema_version": 1, "schema_version": 1'),
                        raw.replace(b'"schema_version": 1', b'"schema_version": NaN'),
                        raw + b" " * campaign.MAX_MANIFEST):
            with self.subTest(raw=invalid[:100]), self.assertRaises(ValueError):
                campaign.parse_manifest(invalid, sha(invalid))
        with self.assertRaises(ValueError):
            campaign.parse_manifest(raw, "0"*64)
        entries = [{"file": f"w{i}.json", "sha256": f"{i:064x}"}
                   for i in range(campaign.MAX_WINDOWS+1)]
        self.assertEqual(len(self.parse({"schema_version": 1, "windows": entries[:-1]})),
                         campaign.MAX_WINDOWS)
        with self.assertRaises(ValueError):
            self.parse({"schema_version": 1, "windows": entries})


class CampaignTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.manifest = self.root / "campaign.json"

    def select(self, *raws):
        entries = []
        for i, raw in enumerate(raws):
            name = f"selected-{i}.json"
            (self.root / name).write_bytes(raw)
            entries.append({"file": name, "sha256": sha(raw)})
        self.manifest.write_bytes(serialize({"schema_version": 1, "windows": entries}))
        return self.review()

    def review(self, path=None, digest=None):
        path = self.manifest if path is None else path
        return campaign.review(path, sha(path.read_bytes()) if digest is None else digest)

    def test_healthy_independent_windows_with_reset_monotonic_clock(self):
        result = self.select(shifted_window(), shifted_window(3600), shifted_window(7200))
        self.assertEqual(result["window_count"], 3)
        self.assertEqual(result["manifest_sha256"], sha(self.manifest.read_bytes()))
        for scope in probe.SCOPES:
            counts = result["scopes"][scope]
            self.assertEqual(counts["within_window_totals"], {
                "attempts": 18, "successful_responses": 18, "advancing_observations": 15,
                "duplicates": 0, "transient_failures": 0, "recovered_failure_sequences": 0,
                "advances_after_failure": 0})
            self.assertEqual(counts["between_window_boundary_counts"], {
                "advanced": 2, "duplicate": 0, "conflicting": 0, "regressed": 0})
            self.assertIsNone(result["windows"][0]["scopes"][scope]["boundary_from_previous_window"])
            self.assertEqual(result["windows"][1]["scopes"][scope]["boundary_from_previous_window"],
                             {"kind": "advanced", "recorded_success_receipt_gap_seconds": 3570,
                              "source_timestamp_delta_seconds": 3570})
        self.assertEqual(result["windows"][1]["recorded_gap_from_previous_window_seconds"], 3534)
        for key in ("selected_bytes_verified", "recorded_window_contracts_verified",
                    "recorded_window_order_verified"):
            self.assertIs(result[key], True)
        for key in ("continuous_coverage_verified", "live_source_authenticated", "market_event_qualified",
                    "reconnect_qualified", "deployment_authorized"):
            self.assertIs(result[key], False)
        self.assertNotIn("selected-0.json", json.dumps(result))

    def test_cross_window_anomalies_are_separate_from_within_window_counts(self):
        for edge in ("duplicate", "conflicting", "regressed"):
            with self.subTest(edge=edge):
                result = self.select(shifted_window(), shifted_window(67, edge=edge))
                for scope in probe.SCOPES:
                    section = result["scopes"][scope]
                    self.assertEqual(section["between_window_boundary_counts"][edge], 1)
                    self.assertEqual(section["within_window_totals"]["advancing_observations"], 10)
                    self.assertEqual(section["within_window_totals"]["duplicates"], 0)
                    change = result["windows"][1]["scopes"][scope]["boundary_from_previous_window"]
                    self.assertEqual(change["kind"], edge)
                    self.assertEqual(change["source_timestamp_delta_seconds"], -1 if edge=="regressed" else 0)
                self.assertFalse(result["continuous_coverage_verified"])

    def test_failure_recoveries_and_duplicates_sum_only_within_windows(self):
        raw = shifted_window(sequence=[1, http(502), 13, 13, TimeoutError("private"), 31])
        result = self.select(raw, shifted_window(3600))
        for scope in probe.SCOPES:
            counts = result["scopes"][scope]["within_window_totals"]
            self.assertEqual(counts["attempts"], 12)
            self.assertEqual(counts["successful_responses"], 10)
            self.assertEqual(counts["transient_failures"], 2)
            self.assertEqual(counts["recovered_failure_sequences"], 2)
            self.assertEqual(counts["advances_after_failure"], 2)
            self.assertEqual(counts["duplicates"], 1)
            self.assertEqual(counts["advancing_observations"], 7)
        self.assertFalse(result["reconnect_qualified"])

    def test_initial_failure_does_not_create_fake_recovery_across_windows(self):
        result = self.select(shifted_window(),
                             shifted_window(100, sequence=[http(503), 7, 13, 19, 25, 31]))
        for scope in probe.SCOPES:
            counts = result["scopes"][scope]["within_window_totals"]
            self.assertEqual(counts["recovered_failure_sequences"], 1)
            self.assertEqual(counts["advances_after_failure"], 0)
            change = result["windows"][1]["scopes"][scope]["boundary_from_previous_window"]
            self.assertEqual(change["recorded_success_receipt_gap_seconds"], 76)

    def test_reversed_overlapping_or_touching_windows_refused(self):
        for offset in (-3600, 10, 66):
            with self.subTest(offset=offset), self.assertRaises(ValueError):
                self.select(shifted_window(), shifted_window(offset))

    def test_receipt_contract_cannot_be_weakened(self):
        good = shifted_window(100)
        for mutate in (
            lambda v: v.update(reconnect_qualified=True),
            lambda v: v.update(schema_version=True),
            lambda v: v["records"].pop(),
            lambda v: v["records"][0].update(body_sha256="0"*64),
            lambda v: v["records"][0].update(scope="unknown"),
            lambda v: v["records"][1].update(started_monotonic_seconds=0),
        ):
            value = json.loads(good)
            mutate(value)
            with self.subTest(mutate=mutate), self.assertRaises(ValueError):
                self.select(shifted_window(), sustained.canonical(value))
        with self.assertRaises(ValueError):
            self.select(shifted_window(), serialize(json.loads(good)))

    def test_exact_digest_selection_and_determinism(self):
        report = self.select(shifted_window(), shifted_window(100))
        self.assertEqual(report, self.review())
        with self.assertRaises(ValueError):
            self.review(digest="0"*64)
        self.manifest.write_bytes(self.manifest.read_bytes()+b" ")
        with self.assertRaises(ValueError):
            self.review(digest=report["manifest_sha256"])
        self.assertNotEqual(self.review()["manifest_sha256"], report["manifest_sha256"])
        path = self.root / "selected-1.json"
        path.write_bytes(shifted_window(200))
        with self.assertRaises(ValueError):
            self.review()

    def test_duplicate_window_bytes_and_manifest_self_reference_refused(self):
        first = shifted_window()
        with self.assertRaises(ValueError):
            self.select(first, first)
        self.select(first, shifted_window(100))
        value = json.loads(self.manifest.read_bytes())
        value["windows"][0]["file"] = self.manifest.name
        self.manifest.write_bytes(serialize(value))
        with self.assertRaises(ValueError):
            self.review()

    def test_portable_bundle_without_network_or_raw_source_output(self):
        result = self.select(shifted_window(), shifted_window(100))
        other = self.root / "copy"
        other.mkdir()
        for path in [self.manifest, self.root/"selected-0.json", self.root/"selected-1.json"]:
            (other/path.name).write_bytes(path.read_bytes())
        with patch.object(probe, "fetch", side_effect=AssertionError("no network")), \
                patch.object(sustained, "collect", side_effect=AssertionError("no collection")):
            self.assertEqual(result, self.review(path=other/self.manifest.name))
        output = json.dumps(result)
        for marker in ("body_base64", "body_sha256", '"f43"', "selected-0.json"):
            self.assertNotIn(marker, output)

    def test_all_selected_descriptors_pinned_before_receipt_parsing(self):
        self.select(shifted_window(), shifted_window(100), shifted_window(200))
        descriptors = []
        original_pin, original_parse = campaign.pin, campaign.parse_window
        def track(*args):
            leaf = original_pin(*args)
            descriptors.append(leaf.fd)
            return leaf
        def inspect(raw):
            self.assertEqual(len(set(descriptors)), 4)
            for fd in descriptors:
                os.fstat(fd)
            return original_parse(raw)
        with patch.object(campaign, "pin", track), patch.object(campaign, "parse_window", inspect):
            self.review()
        for fd in descriptors:
            with self.assertRaises(OSError):
                os.fstat(fd)

    def test_descriptors_closed_on_late_semantic_failure(self):
        with self.assertRaises(ValueError):
            self.select(shifted_window(), shifted_window(10))
        descriptors = []
        original_pin = campaign.pin
        def track(*args):
            leaf = original_pin(*args)
            descriptors.append(leaf.fd)
            return leaf
        with patch.object(campaign, "pin", track), self.assertRaises(ValueError):
            self.review()
        self.assertEqual(len(descriptors), 3)
        for fd in descriptors:
            with self.assertRaises(OSError):
                os.fstat(fd)

    def test_late_same_byte_replacement_of_any_leaf_refused(self):
        original = campaign.Campaign.report
        for name in ("campaign.json", "selected-0.json", "selected-1.json"):
            with self.subTest(name=name):
                self.select(shifted_window(), shifted_window(100))
                target = self.root / name
                def replace(instance, selected):
                    result = original(instance, selected)
                    swap = self.root / "swap"
                    swap.write_bytes(target.read_bytes())
                    os.replace(swap, target)
                    return result
                with patch.object(campaign.Campaign, "report", replace), self.assertRaises(ValueError):
                    self.review()

    def test_final_rehash_detects_changes_even_if_stat_coalesces(self):
        original = campaign.Campaign.report
        actual_identity = campaign.identity
        for name in ("campaign.json", "selected-0.json", "selected-1.json"):
            with self.subTest(name=name):
                self.select(shifted_window(), shifted_window(100))
                target = self.root / name
                def mutate(instance, selected):
                    result = original(instance, selected)
                    raw = target.read_bytes()
                    target.write_bytes(bytes([raw[0]^1])+raw[1:])
                    return result
                with patch.object(campaign, "identity", side_effect=lambda info: actual_identity(info)[:5]), \
                        patch.object(campaign.Campaign, "report", mutate), self.assertRaises(ValueError):
                    self.review()

    def test_unsafe_leaves_and_directory_symlink_refused(self):
        self.select(shifted_window(), shifted_window(100))
        target = self.root/"selected-1.json"
        saved = target.read_bytes()
        other = self.root/"other.json"
        other.write_bytes(saved)
        for make, error in ((lambda: target.symlink_to(other), OSError),
                            (lambda: target.hardlink_to(other), ValueError),
                            (lambda: os.mkfifo(target), ValueError),
                            (lambda: target.mkdir(), ValueError)):
            with self.subTest(error=error):
                target.unlink()
                make()
                with self.assertRaises(error):
                    self.review()
                if target.is_dir():
                    target.rmdir()
                else:
                    target.unlink()
                target.write_bytes(saved)
        alias = self.root / "dir-link"
        alias.symlink_to(self.root, target_is_directory=True)
        with self.assertRaises(OSError):
            self.review(path=alias/self.manifest.name)

    def test_manifest_and_receipt_file_size_limits(self):
        self.select(shifted_window(), shifted_window(100))
        with patch.object(campaign, "MAX_MANIFEST", 1), self.assertRaises(ValueError):
            self.review()
        with patch.object(evidence, "MAX_RECEIPT", 1), self.assertRaises(ValueError):
            self.review()

    def test_late_directory_replacement_refused(self):
        self.select(shifted_window(), shifted_window(100))
        bundle = self.root/"bundle"
        bundle.mkdir()
        for path in (self.manifest, self.root/"selected-0.json", self.root/"selected-1.json"):
            (bundle/path.name).write_bytes(path.read_bytes())
        original = campaign.Campaign.report
        def replace(instance, selected):
            result = original(instance, selected)
            bundle.rename(self.root/"old-bundle")
            bundle.mkdir()
            for path in (self.root/"old-bundle").iterdir():
                (bundle/path.name).write_bytes(path.read_bytes())
            return result
        with patch.object(campaign.Campaign, "report", replace), self.assertRaises(ValueError):
            self.review(path=bundle/self.manifest.name)

    def test_cli_success_and_redacted_refusal(self):
        expected = self.select(shifted_window(), shifted_window(100))
        command = [sys.executable, "-B", str(SCRIPT), str(self.manifest),
                   "--sha256", sha(self.manifest.read_bytes())]
        result = subprocess.run(command, capture_output=True, text=True, timeout=5)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), expected)
        marker = "private-input-filename"
        value = json.loads(self.manifest.read_bytes())
        value["windows"][0]["file"] = marker+".json"
        self.manifest.write_bytes(serialize(value))
        command[-1] = sha(self.manifest.read_bytes())
        result = subprocess.run(command, capture_output=True, text=True, timeout=5)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, "")
        self.assertNotIn(marker, result.stderr)
        self.assertNotIn(str(self.root), result.stderr)
        self.assertIn("refused", result.stderr)


if __name__ == "__main__":
    unittest.main()
