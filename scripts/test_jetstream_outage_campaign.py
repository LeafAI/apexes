"""Contract and failure-boundary tests for selected outage campaigns."""
import asyncio
import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

import qualify_jetstream_outage_campaign as collect
import review_jetstream_outage_campaign as review
from test_jetstream_cluster_outage import receipt


def distinct_receipt(index):
    value = copy.deepcopy(receipt())
    value["quiescent_ns"] += index
    return value


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def fixture(root, count=2):
    rows = []
    for index in range(1, count + 1):
        raw = collect.encode(distinct_receipt(index))
        (root / f"run-{index}.json").write_bytes(raw)
        rows.append({"run": index, "sha256": sha(raw)})
    manifest = {"schema_version": 1, "kind": "selected_jetstream_outage_campaign",
                "receipts": rows}
    return replace_manifest(root, manifest)


def replace_manifest(root, value):
    raw = collect.encode(value)
    (root / review.MANIFEST).write_bytes(raw)
    return sha(raw)


class ReviewTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.expected = fixture(self.root)

    def manifest(self):
        return json.loads((self.root / review.MANIFEST).read_bytes())

    def test_valid_selection(self):
        result = review.selected(self.root, self.expected)
        self.assertEqual(result["selected_run_count"], 2)
        self.assertTrue(result["all_selected_bytes_verified"])
        self.assertEqual(sum(result["before_stream_leaders"].values()), 2)
        for claim in review.CLAIMS:
            self.assertIs(result[claim], False)

    def test_four_runs(self):
        self.assertEqual(review.selected(self.root, fixture(self.root, 4))["selected_run_count"], 4)

    def test_manifest_digest_mismatch(self):
        with self.assertRaises(ValueError):
            review.selected(self.root, "0" * 64)

    def test_receipt_tampering(self):
        with (self.root / "run-1.json").open("ab") as stream:
            stream.write(b" ")
        with self.assertRaises(ValueError):
            review.selected(self.root, self.expected)

    def test_missing_receipt(self):
        (self.root / "run-2.json").unlink()
        with self.assertRaises(OSError):
            review.selected(self.root, self.expected)

    def test_symlink_receipt(self):
        target = self.root / "run-2.json"
        target.rename(self.root / "other.json")
        target.symlink_to("other.json")
        with self.assertRaises((OSError, ValueError)):
            review.selected(self.root, self.expected)

    def test_hardlink_receipt(self):
        import os
        os.link(self.root / "run-1.json", self.root / "other.json")
        with self.assertRaises((OSError, ValueError)):
            review.selected(self.root, self.expected)

    def test_duplicate_digest(self):
        value = self.manifest()
        value["receipts"][1]["sha256"] = value["receipts"][0]["sha256"]
        with self.assertRaises(ValueError):
            review.selected(self.root, replace_manifest(self.root, value))

    def test_invalid_run_numbers(self):
        for number in (0, 1, 3, True, "2"):
            value = self.manifest()
            value["receipts"][1]["run"] = number
            with self.subTest(number=number), self.assertRaises(ValueError):
                review.parse_manifest(collect.encode(value))

    def test_invalid_counts(self):
        for count in (0, 1, 5):
            value = self.manifest()
            value["receipts"] = [{"run": n + 1, "sha256": f"{n:064x}"}
                                 for n in range(count)]
            with self.subTest(count=count), self.assertRaises(ValueError):
                review.parse_manifest(collect.encode(value))

    def test_duplicate_keys(self):
        with self.assertRaises(ValueError):
            review.parse_manifest(b'{"schema_version":1,"schema_version":1}')

    def test_unknown_manifest_field(self):
        value = self.manifest()
        value["production_qualified"] = True
        with self.assertRaises(ValueError):
            review.parse_manifest(collect.encode(value))

    def test_digest_valid_but_invalid_contract(self):
        value = distinct_receipt(1)
        value["production_qualified"] = True
        raw = collect.encode(value)
        (self.root / "run-1.json").write_bytes(raw)
        manifest = self.manifest()
        manifest["receipts"][0]["sha256"] = sha(raw)
        with self.assertRaises(ValueError):
            review.selected(self.root, replace_manifest(self.root, manifest))

    def test_selected_counts_not_execution_attestation(self):
        value = review.selected(self.root, self.expected)
        self.assertIs(value["selection_is_execution_order"], False)
        self.assertIs(value["independent_execution_verified"], False)
        self.assertIs(value["failure_frequency_estimated"], False)


class CollectTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name) / "campaign"

    async def test_collect_and_review(self):
        with patch.object(collect.drill, "run", AsyncMock(
                side_effect=[distinct_receipt(1), distinct_receipt(2)])) as run:
            result = await collect.collect("binary", 2, self.root)
        self.assertEqual(run.await_count, 2)
        self.assertEqual(result, review.selected(self.root, result["manifest_sha256"]))

    async def test_partial_failure_removed(self):
        with patch.object(collect.drill, "run", AsyncMock(
                side_effect=[distinct_receipt(1), RuntimeError("failed")])):
            with self.assertRaises(RuntimeError):
                await collect.collect("binary", 2, self.root)
        self.assertFalse(self.root.exists())

    async def test_duplicate_run_removed(self):
        with patch.object(collect.drill, "run", AsyncMock(return_value=distinct_receipt(1))):
            with self.assertRaises(ValueError):
                await collect.collect("binary", 2, self.root)
        self.assertFalse(self.root.exists())

    async def test_existing_directory_preserved(self):
        self.root.mkdir()
        marker = self.root / "keep"
        marker.write_text("keep")
        with patch.object(collect.drill, "run", AsyncMock()) as run:
            with self.assertRaises(FileExistsError):
                await collect.collect("binary", 2, self.root)
            run.assert_not_awaited()
        self.assertEqual(marker.read_text(), "keep")

    async def test_invalid_count_before_creation(self):
        with patch.object(collect.drill, "run", AsyncMock()) as run:
            for count in (1, 5, True):
                with self.assertRaises(ValueError):
                    await collect.collect("binary", count, self.root)
            run.assert_not_awaited()
        self.assertFalse(self.root.exists())

    async def test_cancelled_campaign_removed(self):
        with patch.object(collect.drill, "run", AsyncMock(
                side_effect=[distinct_receipt(1), asyncio.CancelledError()])):
            with self.assertRaises(asyncio.CancelledError):
                await collect.collect("binary", 2, self.root)
        self.assertFalse(self.root.exists())


if __name__ == "__main__":
    unittest.main()
