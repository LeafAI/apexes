"""Qualification of growing capture-directory identity and publication boundaries."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import tempfile
import unittest
from unittest.mock import patch

import acquire_depth_evidence as acquisition
import depth_acquisition_retention as retention

RUN = "ba82015c-1a34-4ea7-a193-0eccbd29fa62"
RECEIPT = f"receipts/{RUN}.jsonl"
FILES = ("instrument.json", "completion.json", RECEIPT,
         "qualified.json", "replay.json")


def replace_same_bytes(path):
    raw = path.read_bytes()
    path.rename(path.with_name(path.name + ".old"))
    path.write_bytes(raw)


class Fixture(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.base = Path(temporary.name)
        self.root = self.base / "capture"
        self.root.mkdir(mode=0o700)
        (self.root / "receipts").mkdir(mode=0o700)

    def write(self, name, raw=None):
        path = self.root / name
        path.write_bytes(name.encode() if raw is None else raw)
        return path

    def fill(self, selected):
        for name in FILES:
            path = self.write(name)
            self.assertEqual(selected.read(name, 1024), path.read_bytes())
        return selected.inventory()

    def expect_closed(self, selected):
        for fd in [selected.root.fd, selected.receipts.fd] + [
                leaf.fd for leaf in selected.leaves.values()]:
            with self.assertRaises(OSError):
                os.fstat(fd)


class RetentionTests(Fixture):
    def test_growing_directory_and_fixed_inventory(self):
        with retention.Retention(self.root) as selected:
            digests = self.fill(selected)
            self.assertEqual(set(digests), set(FILES))
            self.assertEqual(digests, {
                name: hashlib.sha256(name.encode()).hexdigest() for name in FILES})
            self.write("unselected.stderr")
            selected.verify(digests)
            selected.receipts.sync()
            selected.root.sync()
        self.expect_closed(selected)

    def test_descriptor_retained_until_success(self):
        with retention.Retention(self.root) as selected:
            path = self.write("instrument.json")
            selected.read("instrument.json", 1024)
            self.assertEqual(os.fstat(selected.leaves["instrument.json"].fd).st_ino,
                             path.stat().st_ino)
            path.unlink()
            self.assertEqual(os.fstat(selected.leaves["instrument.json"].fd).st_nlink, 0)
            with self.assertRaises((OSError, ValueError)):
                selected.check()
        self.expect_closed(selected)

    def test_partial_inventory_is_never_publishable(self):
        with retention.Retention(self.root) as selected:
            for name in FILES[:-1]:
                self.write(name)
                selected.read(name, 1024)
            with self.assertRaisesRegex(ValueError, "incomplete"):
                selected.inventory()
            with self.assertRaisesRegex(ValueError, "incomplete"):
                selected.verify({})

    def test_duplicate_read_and_second_receipt_refused(self):
        with retention.Retention(self.root) as selected:
            self.write(RECEIPT)
            selected.read(RECEIPT, 1024)
            with self.assertRaisesRegex(ValueError, "duplicate"):
                selected.read(RECEIPT, 1024)
            other = "receipts/aa82015c-1a34-4ea7-a193-0eccbd29fa62.jsonl"
            self.write(other)
            with self.assertRaisesRegex(ValueError, "multiple"):
                selected.read(other, 1024)

    def test_inventory_does_not_accept_arbitrary_names(self):
        with retention.Retention(self.root) as selected:
            for name in ("", "selection.json", "other.json", "../other",
                         "/instrument.json", "receipts/../instrument.json",
                         "receipts/not-a-uuid.jsonl", "receipts/" + RUN.upper() + ".jsonl",
                         "receipts/" + RUN + ".jsonl/extra"):
                with self.subTest(name=name), self.assertRaises(ValueError):
                    selected.read(name, 1024)

    def test_invalid_limits_and_empty_oversized_leaves(self):
        with retention.Retention(self.root) as selected:
            for limit in (True, 0, -1, 1.5):
                with self.subTest(limit=limit), self.assertRaises(ValueError):
                    selected.read("instrument.json", limit)
            self.write("instrument.json", b"")
            with self.assertRaisesRegex(ValueError, "size"):
                selected.read("instrument.json", 1)
            self.write("instrument.json", b"ab")
            with self.assertRaisesRegex(ValueError, "size"):
                selected.read("instrument.json", 1)

    def test_invalid_directory_permissions(self):
        for path in (self.root, self.root / "receipts"):
            with self.subTest(path=path):
                path.chmod(0o755)
                with self.assertRaisesRegex(ValueError, "unsafe"):
                    with retention.Retention(self.root):
                        pass
                path.chmod(0o700)

    def test_directory_replacement_even_before_first_leaf(self):
        for name in ("root", "receipts"):
            with self.subTest(name=name):
                path = self.root if name == "root" else self.root / "receipts"
                old = path.with_name(path.name + "-old")
                with retention.Retention(self.root) as selected:
                    path.rename(old)
                    shutil.copytree(old, path)
                    with self.assertRaisesRegex(ValueError, "directory replaced"):
                        selected.check()
                self.expect_closed(selected)
                shutil.rmtree(path)
                old.rename(path)

    def test_symlink_directory_is_refused(self):
        receipts = self.root / "receipts"
        receipts.rename(self.base / "real")
        receipts.symlink_to(self.base / "real", target_is_directory=True)
        with self.assertRaises(OSError):
            with retention.Retention(self.root):
                pass

    def test_unsafe_file_types_refused_without_blocking(self):
        with retention.Retention(self.root) as selected:
            path = self.root / "instrument.json"
            other = self.base / "target"
            other.write_bytes(b"x")
            path.symlink_to(other)
            with self.assertRaises(OSError):
                selected.read("instrument.json", 10)
            path.unlink()
            os.mkfifo(path)
            with self.assertRaisesRegex(ValueError, "unsafe"):
                selected.read("instrument.json", 10)
            path.unlink()
            os.link(other, path)
            with self.assertRaisesRegex(ValueError, "unsafe"):
                selected.read("instrument.json", 10)

    def test_prior_leaf_changes_refused_at_next_stage(self):
        with retention.Retention(self.root) as selected:
            path = self.write("instrument.json")
            selected.read("instrument.json", 1024)
            replace_same_bytes(path)
            self.write("completion.json")
            with self.assertRaisesRegex(ValueError, "artifact changed"):
                selected.read("completion.json", 1024)

    def test_all_five_leaves_rechecked_after_last_hash(self):
        for name in FILES:
            with self.subTest(name=name):
                with retention.Retention(self.root) as selected:
                    digests = self.fill(selected)
                    path = self.root / name
                    replace_same_bytes(path)
                    with self.assertRaisesRegex(ValueError, "artifact changed"):
                        selected.verify(digests)
                    path.with_name(path.name + ".old").unlink()

    def test_final_identity_check_after_last_digest(self):
        with retention.Retention(self.root) as selected:
            digests = self.fill(selected)
            leaf = selected.leaves["replay.json"]
            original = leaf.verify_bytes
            def mutate():
                original()
                replace_same_bytes(self.root / "instrument.json")
            with patch.object(leaf, "verify_bytes", side_effect=mutate):
                with self.assertRaisesRegex(ValueError, "artifact changed"):
                    selected.verify(digests)

    def test_content_verification_not_just_metadata(self):
        with retention.Retention(self.root) as selected:
            digests = self.fill(selected)
            leaf = selected.leaves["instrument.json"]
            path = self.root / "instrument.json"
            path.write_bytes(b"x" * path.stat().st_size)
            # Simulate metadata with insufficient resolution. The independent
            # selected-byte hash still refuses a same-length mutation.
            with patch.object(leaf, "check"):
                with self.assertRaisesRegex(ValueError, "bytes changed"):
                    selected.verify(digests)

    def test_digest_contract_cannot_be_changed(self):
        with retention.Retention(self.root) as selected:
            digests = self.fill(selected)
            for wrong in ({}, dict(digests, extra="0"*64),
                          dict(digests, **{"instrument.json": "0"*64})):
                with self.assertRaisesRegex(ValueError, "digest mismatch"):
                    selected.verify(wrong)

    def test_streaming_verification_respects_original_limit(self):
        with retention.Retention(self.root) as selected:
            self.fill(selected)
            leaf = selected.leaves["instrument.json"]
            path = self.root / "instrument.json"
            path.write_bytes(b"x"*1025)
            with patch.object(leaf, "check"):
                with self.assertRaises(ValueError):
                    leaf.verify_bytes()


class PublicationBoundaryTests(Fixture):
    def publish(self, selected, digests):
        return acquisition.publish_selection(
            self.root, {"sha256": digests}, retained=selected)

    def test_exact_publication_is_readable_and_private(self):
        with retention.Retention(self.root) as selected:
            digests = self.fill(selected)
            path = self.publish(selected, digests)
            self.assertEqual(path, self.root / "selection.json")
            self.assertEqual(json.loads(path.read_bytes()), {"sha256": digests})
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
            self.assertFalse((self.root / ".selection.tmp").exists())
            selected.verify(digests)
        self.expect_closed(selected)

    def test_wrong_publisher_root_refused_even_with_identical_bytes(self):
        with retention.Retention(self.root) as selected:
            digests = self.fill(selected)
            other = self.base / "other"
            shutil.copytree(self.root, other)
            with self.assertRaisesRegex(ValueError, "publisher root"):
                acquisition.publish_selection(other, {"sha256": digests}, retained=selected)
            self.assertFalse((other / "selection.json").exists())
            self.assertFalse((other / ".selection.tmp").exists())

    def test_preexisting_marker_preserved(self):
        with retention.Retention(self.root) as selected:
            digests = self.fill(selected)
            marker = self.write("selection.json", b"old")
            with self.assertRaises(FileExistsError):
                self.publish(selected, digests)
            self.assertEqual(marker.read_bytes(), b"old")
            self.assertTrue((self.root / ".selection.tmp").is_file())

    def test_mismatch_before_staging_leaves_no_marker(self):
        with retention.Retention(self.root) as selected:
            digests = self.fill(selected)
            replace_same_bytes(self.root / RECEIPT)
            with self.assertRaisesRegex(ValueError, "artifact changed"):
                self.publish(selected, digests)
            self.assertFalse((self.root / ".selection.tmp").exists())
            self.assertFalse((self.root / "selection.json").exists())

    def test_change_during_staging_sync_refuses_before_marker_link(self):
        with retention.Retention(self.root) as selected:
            digests = self.fill(selected)
            sync = os.fsync
            def mutate(fd):
                sync(fd)
                if stat.S_ISREG(os.fstat(fd).st_mode):
                    replace_same_bytes(self.root / "qualified.json")
            with patch.object(acquisition.os, "fsync", side_effect=mutate):
                with self.assertRaisesRegex(ValueError, "artifact changed"):
                    self.publish(selected, digests)
            self.assertFalse((self.root / "selection.json").exists())
            self.assertTrue((self.root / ".selection.tmp").is_file())

    def test_change_during_marker_link_is_ambiguous_not_success(self):
        with retention.Retention(self.root) as selected:
            digests = self.fill(selected)
            link = os.link
            def mutate(*args, **kwargs):
                link(*args, **kwargs)
                replace_same_bytes(self.root / "replay.json")
            with patch.object(acquisition.os, "link", side_effect=mutate):
                with self.assertRaisesRegex(ValueError, "artifact changed"):
                    self.publish(selected, digests)
            self.assertTrue((self.root / "selection.json").is_file())

    def test_change_during_final_directory_sync_is_not_success(self):
        with retention.Retention(self.root) as selected:
            digests = self.fill(selected)
            sync = os.fsync
            def mutate(fd):
                sync(fd)
                if stat.S_ISDIR(os.fstat(fd).st_mode):
                    replace_same_bytes(self.root / "completion.json")
            with patch.object(acquisition.os, "fsync", side_effect=mutate):
                with self.assertRaisesRegex(ValueError, "artifact changed"):
                    self.publish(selected, digests)
            self.assertTrue((self.root / "selection.json").is_file())

    def test_post_link_same_byte_root_replacement_refused(self):
        with retention.Retention(self.root) as selected:
            digests = self.fill(selected)
            link = os.link
            def mutate(*args, **kwargs):
                link(*args, **kwargs)
                old = self.root.with_name("old")
                self.root.rename(old)
                shutil.copytree(old, self.root)
            with patch.object(acquisition.os, "link", side_effect=mutate):
                with self.assertRaises(ValueError):
                    self.publish(selected, digests)
            self.assertTrue((self.base / "old" / "selection.json").is_file())

    def test_failure_closes_all_descriptors(self):
        with self.assertRaisesRegex(ValueError, "artifact changed"):
            with retention.Retention(self.root) as selected:
                digests = self.fill(selected)
                replace_same_bytes(self.root / "instrument.json")
                self.publish(selected, digests)
        self.expect_closed(selected)


if __name__ == "__main__":
    unittest.main()
