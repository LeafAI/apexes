"""Pure input and evidence-inventory tests for the PostgreSQL PITR drill."""
import tempfile
import unittest
from unittest import mock
from unittest.mock import patch
from pathlib import Path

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
