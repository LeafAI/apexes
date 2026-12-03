"""Pure input and evidence-inventory tests for the PostgreSQL PITR drill."""
import hashlib
import os
import tempfile
import unittest
from unittest import mock
from unittest.mock import patch
from pathlib import Path

import pitr_evidence_tree as tree

from qualify_postgres_pitr import (
    pg_literal,
    recovery_matches_target,
    tree_digest,
    wait_for_promotion,
)


class PostgresPitrTests(unittest.TestCase):
    def test_directory_digest_is_deterministic_and_content_sensitive(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "b").write_bytes(b"second")
            (root / "a").write_bytes(b"first")
            first, files = tree_digest(root)
            self.assertEqual(files, ["a", "b"])
            self.assertEqual(first, tree_digest(root)[0])
            (root / "empty-directory").mkdir()
            self.assertNotEqual(first, tree_digest(root)[0])
            first, _ = tree_digest(root)
            (root / "a").write_bytes(b"changed")
            self.assertNotEqual(first, tree_digest(root)[0])

    def test_directory_digest_refuses_symlinks_and_hardlinks(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "source"
            source.mkdir()
            file = source / "evidence"
            file.write_bytes(b"exact")
            alias = source / "alias"
            alias.symlink_to(file)
            with self.assertRaises(ValueError):
                tree_digest(source)
            alias.unlink()
            alias.hardlink_to(file)
            with self.assertRaises(ValueError):
                tree_digest(source)

    def test_directory_digest_enforces_the_total_byte_limit(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "evidence").write_bytes(b"12345")
            with patch("qualify_postgres_pitr.MAX_TREE_BYTES", 4):
                with self.assertRaises(ValueError):
                    tree_digest(root)

    def test_tree_digest_compatible_with_original_sorted_path_encoding(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "a").mkdir()
            (root / "a" / "z").write_bytes(b"nested")
            (root / "a-x").write_bytes(b"")
            (root / "empty").mkdir()
            expected = hashlib.sha256()
            for path in sorted(root.rglob("*")):
                name = path.relative_to(root).as_posix().encode()
                expected.update((b"D" if path.is_dir() else b"F") + len(name).to_bytes(8, "big") + name)
                if path.is_file():
                    data = path.read_bytes()
                    expected.update(len(data).to_bytes(8, "big") + hashlib.sha256(data).digest())
            self.assertEqual(tree_digest(root), (expected.hexdigest(), ["a/z", "a-x"]))

    def test_tree_limits_entries_depth_path_and_empty_inventory(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with self.assertRaises(ValueError):
                tree_digest(root)
            (root / "nested").mkdir()
            (root / "nested" / "file").write_bytes(b"x")
            for setting, limit in (("MAX_ENTRIES", 1), ("MAX_DEPTH", 1), ("MAX_PATH_BYTES", 5)):
                with self.subTest(setting=setting), patch.object(tree, setting, limit), self.assertRaises(ValueError):
                    tree_digest(root)
            with patch.object(tree, "MAX_ENTRIES", 2), patch.object(tree, "MAX_DEPTH", 2):
                self.assertEqual(tree_digest(root)[1], ["nested/file"])

    def test_tree_refuses_special_leaf_and_root_symlink(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            store = root / "store"
            store.mkdir()
            alias = root / "alias"
            alias.symlink_to(store, target_is_directory=True)
            with self.assertRaises(OSError):
                tree_digest(alias)
            os.mkfifo(store / "fifo")
            with self.assertRaises(ValueError):
                tree_digest(store)

    def test_late_evidence_change_is_refused(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "a").write_bytes(b"first")
            (root / "b").write_bytes(b"second")
            read = tree.read_leaf
            def changed(parent, name, before, budget):
                result = read(parent, name, before, budget)
                if name == "b":
                    (root / "a").write_bytes(b"altered")
                return result
            with patch.object(tree, "read_leaf", side_effect=changed), self.assertRaises(ValueError):
                tree_digest(root)

    def test_root_replacement_during_finish_is_refused(self):
        with tempfile.TemporaryDirectory() as temporary:
            parent = Path(temporary)
            root = parent / "tree"
            root.mkdir()
            (root / "a").write_bytes(b"first")
            finish = tree.Inventory.finish
            def replaced(inventory, fd):
                result = finish(inventory, fd)
                root.rename(parent / "old")
                root.mkdir()
                (root / "a").write_bytes(b"first")
                return result
            with patch.object(tree.Inventory, "finish", replaced), self.assertRaises(ValueError):
                tree_digest(root)

    @mock.patch("qualify_postgres_pitr.time.sleep")
    @mock.patch("qualify_postgres_pitr.run", side_effect=["t\n", "f\n"])
    def test_waits_until_postgres_has_completed_promotion(self, run, sleep):
        wait_for_promotion(Path("/postgres/bin"), Path("/postgres/socket"), timeout=1)
        self.assertEqual(run.call_count, 2)
        sleep.assert_called_once_with(0.1)

    def test_named_target_verification_does_not_depend_on_post_promotion_replay_lsn(self):
        expected = [[1, "base-backup"], [2, "before-target"]]
        self.assertTrue(recovery_matches_target(expected, "f"))
        self.assertFalse(recovery_matches_target(expected + [[3, "after-target"]], "f"))
        self.assertFalse(recovery_matches_target(expected, "t"))

    def test_postgres_configuration_literal_quotes_and_rejects_nul(self):
        self.assertEqual(pg_literal("/private/a'b"), "'/private/a''b'")
        with self.assertRaises(ValueError):
            pg_literal("invalid\x00path")


if __name__ == "__main__":
    unittest.main()
