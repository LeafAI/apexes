"""Publication boundary tests: never replace or expose an incomplete selection."""
import asyncio
import errno
import hashlib
import os
from pathlib import Path
import stat
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

import jetstream_campaign_publication as pub
import qualify_jetstream_outage_campaign as collect
import review_jetstream_outage_campaign as review
from test_jetstream_outage_campaign import distinct_receipt


class PublicationTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.parent = Path(tmp.name)
        self.target = self.parent / "campaign"

    def staging(self):
        return list(self.parent.glob(pub.STAGING_PREFIX + "*"))

    def test_final_name_not_visible_until_publish(self):
        with pub.publication(self.target) as p:
            self.assertFalse(self.target.exists())
            p.write("run-1.json", b"one")
            p.write("campaign.json", b"manifest")
            self.assertFalse(self.target.exists())
            self.assertEqual(set(p.path.iterdir()), {
                p.path / "run-1.json", p.path / "campaign.json"})
            p.publish()
            self.assertTrue(self.target.is_dir())
            self.assertFalse(p.path.exists())
            self.assertEqual((self.target / "run-1.json").read_bytes(), b"one")
        self.assertEqual(self.staging(), [])

    def test_private_modes(self):
        with pub.publication(self.target) as p:
            p.write("run-1.json", b"x")
            self.assertEqual(stat.S_IMODE(p.path.stat().st_mode), 0o700)
            self.assertEqual(stat.S_IMODE((p.path / "run-1.json").stat().st_mode), 0o600)
            p.publish()

    def test_existing_target_types_preserved(self):
        for kind in ("file", "directory", "dangling_symlink", "fifo"):
            with self.subTest(kind=kind):
                if kind == "file":
                    self.target.write_bytes(b"original")
                elif kind == "directory":
                    self.target.mkdir()
                elif kind == "dangling_symlink":
                    self.target.symlink_to("does-not-exist")
                else:
                    os.mkfifo(self.target)
                before = self.target.lstat()
                with self.assertRaises(FileExistsError):
                    with pub.publication(self.target):
                        self.fail("existing target admitted")
                after = self.target.lstat()
                self.assertEqual((before.st_ino, before.st_mode),
                                 (after.st_ino, after.st_mode))
                self.assertEqual(self.staging(), [])
                if kind == "directory":
                    self.target.rmdir()
                else:
                    self.target.unlink()

    def test_competing_empty_directory_not_replaced(self):
        with self.assertRaises(FileExistsError):
            with pub.publication(self.target) as p:
                p.write("run-1.json", b"x")
                self.target.mkdir()
                original = self.target.stat().st_ino
                p.publish()
        self.assertEqual(self.target.stat().st_ino, original)
        self.assertEqual(list(self.target.iterdir()), [])
        self.assertEqual(self.staging(), [])

    def test_collision_at_rename_boundary_not_replaced(self):
        real = pub.rename_noreplace
        def race(fd, source, target):
            self.target.mkdir()
            real(fd, source, target)
        with self.assertRaises(FileExistsError):
            with pub.publication(self.target) as p:
                p.write("run-1.json", b"x")
                with patch.object(pub, "rename_noreplace", side_effect=race):
                    p.publish()
        self.assertTrue(self.target.is_dir())
        self.assertEqual(list(self.target.iterdir()), [])
        self.assertEqual(self.staging(), [])

    def test_no_fallback_when_exclusive_rename_unsupported(self):
        with self.assertRaises(OSError) as error:
            with pub.publication(self.target) as p:
                p.write("run-1.json", b"x")
                with patch.object(pub.sys, "platform", "unsupported"):
                    p.publish()
        self.assertEqual(error.exception.errno, errno.ENOTSUP)
        self.assertFalse(self.target.exists())
        self.assertEqual(self.staging(), [])

    def test_failure_before_publish_removes_owned_files(self):
        with self.assertRaisesRegex(RuntimeError, "drill failed"):
            with pub.publication(self.target) as p:
                p.write("run-1.json", b"x")
                raise RuntimeError("drill failed")
        self.assertFalse(self.target.exists())
        self.assertEqual(self.staging(), [])

    def test_failure_after_publish_preserves_complete_destination(self):
        real = os.fsync
        with self.assertRaises(OSError):
            with pub.publication(self.target) as p:
                p.write("campaign.json", b"x")
                def fail_parent(fd):
                    if fd == p.parent_fd:
                        raise OSError(errno.EIO, "injected parent flush failure")
                    real(fd)
                with patch.object(pub.os, "fsync", side_effect=fail_parent):
                    p.publish()
        self.assertEqual((self.target / "campaign.json").read_bytes(), b"x")
        self.assertEqual(self.staging(), [])

    def test_file_sync_failure_cleans_partial_staging(self):
        with self.assertRaises(OSError):
            with pub.publication(self.target) as p:
                with patch.object(pub.os, "fsync", side_effect=OSError(errno.EIO, "sync")):
                    p.write("run-1.json", b"x")
        self.assertFalse(self.target.exists())
        self.assertEqual(self.staging(), [])

    def test_directory_sync_failure_refuses_publication(self):
        with self.assertRaises(OSError):
            with pub.publication(self.target) as p:
                p.write("run-1.json", b"x")
                with patch.object(pub.os, "fsync", side_effect=OSError(errno.EIO, "sync")):
                    p.publish()
        self.assertFalse(self.target.exists())
        self.assertEqual(self.staging(), [])

    def test_unknown_staging_file_preserved(self):
        with self.assertRaisesRegex(ValueError, "inventory"):
            with pub.publication(self.target) as p:
                p.write("run-1.json", b"x")
                marker = p.path / "foreign"
                marker.write_bytes(b"preserve")
                p.publish()
        self.assertEqual(marker.read_bytes(), b"preserve")
        self.assertFalse((marker.parent / "run-1.json").exists())
        self.assertFalse(self.target.exists())

    def test_substituted_file_not_deleted(self):
        with self.assertRaisesRegex(ValueError, "inventory|file changed"):
            with pub.publication(self.target) as p:
                p.write("run-1.json", b"x")
                original = p.path / "run-1.json"
                original.rename(p.path / "moved")
                original.write_bytes(b"foreign")
                p.publish()
        self.assertEqual(original.read_bytes(), b"foreign")
        self.assertEqual((original.parent / "moved").read_bytes(), b"x")
        self.assertFalse(self.target.exists())

    def test_staging_directory_substitution_preserves_foreign_inode(self):
        with self.assertRaisesRegex(ValueError, "staging directory changed"):
            with pub.publication(self.target) as p:
                p.write("run-1.json", b"x")
                moved = self.parent / "moved"
                p.path.rename(moved)
                p.path.mkdir()
                foreign = p.path / "foreign"
                foreign.write_bytes(b"preserve")
                p.publish()
        self.assertEqual(foreign.read_bytes(), b"preserve")
        self.assertEqual((moved / "run-1.json").read_bytes(), b"x")
        self.assertFalse(self.target.exists())

    def test_parent_path_replacement_does_not_redirect_cleanup(self):
        outer = self.parent
        parent = outer / "original"
        parent.mkdir()
        target = parent / "campaign"
        with self.assertRaisesRegex(ValueError, "parent changed"):
            with pub.publication(target) as p:
                p.write("run-1.json", b"x")
                moved = outer / "moved"
                parent.rename(moved)
                parent.mkdir()
                foreign = parent / p.staging
                foreign.mkdir()
                (foreign / "run-1.json").write_bytes(b"preserve")
                p.publish()
        self.assertEqual((foreign / "run-1.json").read_bytes(), b"preserve")
        self.assertEqual(list(moved.iterdir()), [])
        self.assertFalse(target.exists())

    def test_reject_symlink_parent(self):
        original = self.parent / "original"
        original.mkdir()
        alias = self.parent / "alias"
        alias.symlink_to(original, target_is_directory=True)
        with self.assertRaises(OSError):
            with pub.publication(alias / "campaign"):
                self.fail("symlink parent admitted")
        self.assertEqual(list(original.iterdir()), [])

    def test_reserved_destination_rejected(self):
        with self.assertRaises(ValueError):
            with pub.publication(self.parent / (pub.STAGING_PREFIX + "reserved")):
                self.fail("reserved target admitted")

    def test_write_rejects_duplicate_and_invalid_names(self):
        with pub.publication(self.target) as p:
            p.write("one", b"original")
            for name in ("one", "../escape", "", ".", "..", "/absolute"):
                with self.subTest(name=name), self.assertRaises(ValueError):
                    p.write(name, b"new")
            self.assertEqual((p.path / "one").read_bytes(), b"original")
            self.assertFalse((self.parent / "escape").exists())
        self.assertEqual(self.staging(), [])

    def test_staging_collision_never_reuses_foreign_directory(self):
        token = "a" * 32
        foreign = self.parent / (pub.STAGING_PREFIX + token)
        foreign.mkdir()
        marker = foreign / "marker"
        marker.write_bytes(b"keep")
        with patch.object(pub.secrets, "token_hex", side_effect=[token, "b" * 32]):
            with pub.publication(self.target) as p:
                self.assertNotEqual(p.path, foreign)
                p.write("one", b"x")
                p.publish()
        self.assertEqual(marker.read_bytes(), b"keep")
        self.assertEqual(self.staging(), [foreign])

    def test_bounded_staging_collision_attempts(self):
        token = "a" * 32
        foreign = self.parent / (pub.STAGING_PREFIX + token)
        foreign.mkdir()
        with patch.object(pub.secrets, "token_hex", return_value=token) as token_hex:
            with self.assertRaises(FileExistsError):
                with pub.publication(self.target):
                    self.fail("collision admitted")
        self.assertEqual(token_hex.call_count, pub.MAX_ATTEMPTS)
        self.assertTrue(foreign.is_dir())

    def test_concurrent_transactions_only_first_can_publish(self):
        with pub.publication(self.target) as first:
            first.write("one", b"first")
            with self.assertRaises(FileExistsError):
                with pub.publication(self.target) as second:
                    second.write("one", b"second")
                    first.publish()
                    second.publish()
        self.assertEqual((self.target / "one").read_bytes(), b"first")
        self.assertEqual(self.staging(), [])


class CollectorTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.parent = Path(tmp.name)
        self.target = self.parent / "campaign"

    def assert_clean(self):
        self.assertEqual(list(self.parent.glob(pub.STAGING_PREFIX + "*")), [])

    async def test_hidden_until_every_receipt_and_review_complete(self):
        count = 0
        async def run(binary):
            nonlocal count
            count += 1
            self.assertFalse(self.target.exists())
            return distinct_receipt(count)
        original = review.selected
        def selected(root, expected):
            self.assertFalse(self.target.exists())
            self.assertTrue(Path(root).name.startswith(pub.STAGING_PREFIX))
            result = original(root, expected)
            self.assertFalse(self.target.exists())
            return result
        with patch.object(collect.drill, "run", side_effect=run), \
                patch.object(review, "selected", side_effect=selected):
            result = await collect.collect("binary", 4, self.target)
        self.assertEqual(count, 4)
        self.assertEqual(result, original(self.target, result["manifest_sha256"]))
        self.assert_clean()

    async def test_review_failure_refuses_even_complete_manifest(self):
        with patch.object(collect.drill, "run", AsyncMock(
                side_effect=[distinct_receipt(1), distinct_receipt(2)])), \
                patch.object(review, "selected", side_effect=ValueError("review refused")):
            with self.assertRaisesRegex(ValueError, "review refused"):
                await collect.collect("binary", 2, self.target)
        self.assertFalse(self.target.exists())
        self.assert_clean()

    async def test_late_destination_conflict_preserves_other_owner(self):
        count = 0
        async def run(binary):
            nonlocal count
            count += 1
            if count == 2:
                self.target.mkdir()
                (self.target / "keep").write_bytes(b"other")
            return distinct_receipt(count)
        with patch.object(collect.drill, "run", side_effect=run):
            with self.assertRaises(FileExistsError):
                await collect.collect("binary", 2, self.target)
        self.assertEqual(list(self.target.iterdir()), [self.target / "keep"])
        self.assertEqual((self.target / "keep").read_bytes(), b"other")
        self.assert_clean()

    async def test_cancelled_collection_never_publishes(self):
        entered = asyncio.Event()
        async def run(binary):
            entered.set()
            await asyncio.Future()
        with patch.object(collect.drill, "run", side_effect=run):
            task = asyncio.create_task(collect.collect("binary", 2, self.target))
            await entered.wait()
            self.assertFalse(self.target.exists())
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertFalse(self.target.exists())
        self.assert_clean()

    async def test_manifest_digest_and_leaf_digests_unchanged_by_rename(self):
        with patch.object(collect.drill, "run", AsyncMock(
                side_effect=[distinct_receipt(1), distinct_receipt(2)])):
            result = await collect.collect("binary", 2, self.target)
        manifest = (self.target / review.MANIFEST).read_bytes()
        self.assertEqual(hashlib.sha256(manifest).hexdigest(), result["manifest_sha256"])
        for entry in result["selected_receipts"]:
            raw = (self.target / f'run-{entry["run"]}.json').read_bytes()
            self.assertEqual(hashlib.sha256(raw).hexdigest(), entry["sha256"])
        self.assert_clean()


if __name__ == "__main__":
    unittest.main()
