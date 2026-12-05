"""Descriptor lifetime, bounded reads, and exact observed identity tests."""
import hashlib
import os
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch

import depth_evidence_pinning as pinning


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


class PinnedDirectoryTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name) / "capture"
        self.root.mkdir()
        self.child = self.root / "market"
        self.child.mkdir()
        self.receipts = self.child / "receipts"
        self.receipts.mkdir()
        self.marker = self.root / "pair.json"
        self.marker.write_bytes(b"pair")
        self.artifact = self.child / "artifact.json"
        self.artifact.write_bytes(b"artifact")
        self.journal = self.receipts / "journal.jsonl"
        self.journal.write_bytes(b"journal")

    def tree(self, root):
        child = root.child("market")
        receipts = child.child("receipts")
        leaves = (root.pin("pair.json"), child.pin("artifact.json"), receipts.pin("journal.jsonl"))
        return child, receipts, leaves

    def assert_closed(self, descriptors):
        for fd in descriptors:
            with self.subTest(fd=fd), self.assertRaises(OSError):
                os.fstat(fd)

    def test_all_pins_live_until_complete_tree_recheck_then_close(self):
        with pinning.pinned_directory(self.root) as root:
            child, receipts, leaves = self.tree(root)
            self.assertEqual(root.read("pair.json", 4, digest(b"pair")), b"pair")
            self.assertEqual(child.read("artifact.json", 8, digest(b"artifact")), b"artifact")
            self.assertEqual(receipts.read("journal.jsonl", 7, digest(b"journal")), b"journal")
            descriptors = [root.fd, child.fd, receipts.fd, *(leaf.fd for leaf in leaves)]
            self.assertEqual(len(set(descriptors)), 6)
            for fd in descriptors:
                os.fstat(fd)
            root.recheck()
        self.assert_closed(descriptors)

    def test_repeat_read_reuses_descriptor_and_original_identity(self):
        with pinning.pinned_directory(self.root) as root:
            first = root.pin("pair.json")
            self.assertEqual(first.read(100, digest(b"pair")), b"pair")
            self.assertIs(root.pin("pair.json"), first)
            self.assertEqual(root.read("pair.json", 100, digest(b"pair")), b"pair")
            self.assertEqual(len(root.leaves), 1)
            self.assertIs(root.child("market"), root.child("market"))

    def test_same_byte_replacement_cannot_be_reselected_within_tree(self):
        with self.assertRaises(ValueError), pinning.pinned_directory(self.root) as root:
            leaf = root.pin("pair.json")
            original = leaf.before
            self.marker.rename(self.root / "old-pair")
            self.marker.write_bytes(b"pair")
            # Original inode remains open; exact bytes are not a new identity.
            self.assertEqual(os.fstat(leaf.fd).st_ino, original[1])
            root.read("pair.json", 4, digest(b"pair"))

    def test_same_byte_in_place_rewrite_of_unread_leaf_refused(self):
        with self.assertRaises(ValueError), pinning.pinned_directory(self.root) as root:
            child, _, _ = self.tree(root)
            self.artifact.write_bytes(b"artifact")
            # The filesystem may coalesce timestamps within one clock tick.
            # Explicitly change mtime to exercise an observable metadata change.
            info = self.artifact.stat()
            os.utime(self.artifact, ns=(info.st_atime_ns, info.st_mtime_ns + 1_000_000_000))
            child.read("artifact.json", 8, digest(b"artifact"))

    def test_late_in_place_rewrite_detected_at_context_exit(self):
        descriptors = []
        with self.assertRaises(ValueError), pinning.pinned_directory(self.root) as root:
            child, receipts, leaves = self.tree(root)
            descriptors = [root.fd, child.fd, receipts.fd, *(leaf.fd for leaf in leaves)]
            self.assertEqual(child.read("artifact.json", 8, digest(b"artifact")), b"artifact")
            self.artifact.write_bytes(b"changed!")
        self.assert_closed(descriptors)

    def test_nested_directory_replacement_cannot_redirect_pinned_lookup(self):
        with self.assertRaises(ValueError), pinning.pinned_directory(self.root) as root:
            child, receipts, _ = self.tree(root)
            self.receipts.rename(self.child / "old-receipts")
            shutil.copytree(self.child / "old-receipts", self.receipts)
            self.assertEqual(receipts.read("journal.jsonl", 7, digest(b"journal")), b"journal")
            child.recheck()

    def test_root_relocation_during_review_refused_even_with_identical_bytes(self):
        with self.assertRaises(ValueError), pinning.pinned_directory(self.root) as root:
            self.tree(root)
            old = self.root.with_name("old-capture")
            self.root.rename(old)
            shutil.copytree(old, self.root)

    def test_hard_link_added_after_pinning_refused(self):
        with self.assertRaises(ValueError), pinning.pinned_directory(self.root) as root:
            self.tree(root)
            os.link(self.artifact, self.root.parent / "alias")

    def test_final_digest_detects_content_change_even_with_unchanged_stat_identity(self):
        original = pinning.identity
        # Simulate a filesystem whose change timestamps cannot distinguish
        # two writes. Equal size and inode must not substitute for a digest.
        def coarse_identity(info):
            return original(info)[:5]
        with patch.object(pinning, "identity", side_effect=coarse_identity), \
                self.assertRaisesRegex(ValueError, "bytes changed"), pinning.pinned_directory(self.root) as root:
            child, _, _ = self.tree(root)
            child.read("artifact.json", 8, digest(b"artifact"))
            self.artifact.write_bytes(b"changed!")

    def test_repeat_read_cannot_replace_selected_contract(self):
        with pinning.pinned_directory(self.root) as root:
            root.read("pair.json", 4, digest(b"pair"))
            with self.assertRaisesRegex(ValueError, "contract changed"):
                root.read("pair.json", 5, digest(b"pair"))
            with self.assertRaisesRegex(ValueError, "contract changed"):
                root.read("pair.json", 4, digest(b"else"))

    def test_unsafe_leaf_types_refused_before_read(self):
        self.artifact.unlink()
        cases = [
            (lambda: os.mkfifo(self.artifact), ValueError),
            (lambda: self.artifact.symlink_to(self.marker), OSError),
            (lambda: os.link(self.marker, self.artifact), ValueError),
        ]
        for make, error in cases:
            with self.subTest(error=error):
                make()
                with self.assertRaises(error), pinning.pinned_directory(self.root) as root:
                    root.child("market").pin("artifact.json")
                self.artifact.unlink()
        self.artifact.mkdir()
        with self.assertRaises(ValueError), pinning.pinned_directory(self.root) as root:
            root.child("market").pin("artifact.json")

    def test_missing_file_and_symlinked_directory_refused(self):
        with self.assertRaises(FileNotFoundError), pinning.pinned_directory(self.root) as root:
            root.pin("missing")
        self.receipts.rename(self.child / "old-receipts")
        self.receipts.symlink_to(self.child / "old-receipts", target_is_directory=True)
        with self.assertRaises(OSError), pinning.pinned_directory(self.root) as root:
            root.child("market").child("receipts")

    def test_invalid_components_cannot_traverse_or_open_absolute_paths(self):
        with pinning.pinned_directory(self.root) as root:
            for name in ("", ".", "..", "market/receipts", "/etc/passwd", "a\x00b", "a"*129, None):
                with self.subTest(name=name), self.assertRaises(ValueError):
                    root.pin(name)
                with self.subTest(name=name), self.assertRaises(ValueError):
                    root.child(name)
            self.assertEqual(root.leaves, {})
            self.assertEqual(root.children, {})

    def test_limits_preserve_existing_pins_without_opening_extra_entries(self):
        (self.root / "other").mkdir()
        (self.root / "other.json").write_bytes(b"other")
        with patch.object(pinning, "MAX_CHILDREN", 1), patch.object(pinning, "MAX_LEAVES", 1), \
                pinning.pinned_directory(self.root) as root:
            root.child("market")
            root.pin("pair.json")
            with self.assertRaises(ValueError):
                root.child("other")
            with self.assertRaises(ValueError):
                root.pin("other.json")
            self.assertEqual(set(root.children), {"market"})
            self.assertEqual(set(root.leaves), {"pair.json"})
            self.assertEqual(root.read("pair.json", 4, digest(b"pair")), b"pair")

    def test_directory_depth_limit(self):
        (self.receipts / "too-deep").mkdir()
        with pinning.pinned_directory(self.root) as root:
            nested = root.child("market").child("receipts")
            with self.assertRaises(ValueError):
                nested.child("too-deep")
            self.assertEqual(nested.children, {})

    def test_zero_oversized_and_wrong_digest_refused(self):
        (self.root / "empty").write_bytes(b"")
        with pinning.pinned_directory(self.root) as root:
            for name, limit, expected in (("empty", 1, digest(b"")),
                                           ("pair.json", 3, digest(b"pair")),
                                           ("pair.json", 4, digest(b"else"))):
                with self.subTest(name=name, limit=limit), self.assertRaises(ValueError):
                    root.read(name, limit, expected)

    def test_failed_leaf_constructor_closes_descriptor_even_if_caught(self):
        path = self.root / "fifo"
        os.mkfifo(path)
        descriptors = []
        original = os.open
        def tracked(*args, **kwargs):
            fd = original(*args, **kwargs)
            descriptors.append(fd)
            return fd
        with pinning.pinned_directory(self.root) as root, patch.object(pinning.os, "open", side_effect=tracked):
            for _ in range(8):
                with self.assertRaises(ValueError):
                    root.pin("fifo")
                self.assert_closed(descriptors[-1:])
            self.assertEqual(root.leaves, {})

    def test_failed_child_open_and_final_validation_close_every_descriptor(self):
        descriptors = []
        original = os.open
        def tracked(*args, **kwargs):
            fd = original(*args, **kwargs)
            descriptors.append(fd)
            return fd
        with patch.object(pinning.os, "open", side_effect=tracked), self.assertRaises(FileNotFoundError), \
                pinning.pinned_directory(self.root) as root:
            self.tree(root)
            root.child("missing")
        self.assertEqual(len(descriptors), 6)
        self.assert_closed(descriptors)

    def test_original_validation_exception_not_masked_by_final_recheck(self):
        with self.assertRaisesRegex(RuntimeError, "semantic refusal"), pinning.pinned_directory(self.root) as root:
            self.tree(root)
            self.artifact.unlink()
            raise RuntimeError("semantic refusal")


if __name__ == "__main__":
    unittest.main()
