"""Atomic selected collection publication, using only synthetic collectors."""
import errno
import os
from pathlib import Path
import stat
import subprocess
import sys
import unittest
from unittest.mock import patch

import qualify_alpaca_collection as collect
import jetstream_campaign_publication as pub
import test_qualify_alpaca_collection as fixtures
import test_review_alpaca_observation as reports
import test_review_alpaca_reconnect as reconnect


class PublicationTests(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.CollectionTests()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.root = self.fixture.root
        self.base = self.fixture.base

    def staging(self):
        return list(self.base.glob(pub.ALPACA_STAGING_PREFIX+"*"))

    def absent(self):
        self.assertFalse(self.root.exists())
        self.assertFalse(self.root.is_symlink())
        self.assertEqual(self.staging(), [])

    def verify(self, result, names):
        self.assertEqual({p.name for p in self.root.iterdir()}, set(names))
        self.assertEqual(stat.S_IMODE(self.root.stat().st_mode), 0o700)
        for p in self.root.iterdir():
            self.assertEqual(stat.S_IMODE(p.stat().st_mode), 0o600)
            self.assertEqual(p.stat().st_nlink, 1)
            for secret in fixtures.KEYS.values():
                self.assertNotIn(secret.encode(), p.read_bytes())
        self.assertEqual(collect.selected(self.root,result["selection_sha256"]), result)
        self.assertEqual(self.staging(), [])

    def test_child_runs_in_private_staging_not_selected_root(self):
        self.fixture.single(extra=(
            "from pathlib import Path\n"
            f"assert not Path({str(self.root)!r}).exists()\n"
            f"assert Path.cwd().name.startswith({pub.ALPACA_STAGING_PREFIX!r})\n"
            "assert os.stat('.').st_mode & 0o777 == 0o700\n"
        ))
        result=self.fixture.collect()
        self.verify(result, ("selection.json","observation.json","startup.json"))

    def test_reconnect_is_also_atomically_published(self):
        self.fixture.program(collect.encode(reconnect.recovered()), mode="reconnect",
                             extra=f"assert not os.path.exists({str(self.root)!r})")
        result=self.fixture.collect("reconnect",3)
        self.assertTrue(result["recorded_positive_collection"])
        self.verify(result, ("selection.json","reconnect.json"))

    def test_valid_negative_single_has_complete_selection(self):
        self.fixture.single(reports.empty_report("admission_failure"),
                            reconnect.trace("entitlement"),status=1)
        result=self.fixture.collect()
        self.assertFalse(result["recorded_positive_collection"])
        self.assertEqual(result["selection"]["exit_status"],1)
        self.verify(result, ("selection.json","observation.json","startup.json"))

    def test_valid_negative_reconnect_has_complete_selection(self):
        value=reconnect.campaign([reconnect.epoch(reports.fixture())],"window_ended")
        self.fixture.program(collect.encode(value),mode="reconnect",status=1)
        result=self.fixture.collect("reconnect",3)
        self.assertFalse(result["recorded_positive_collection"])
        self.verify(result, ("selection.json","reconnect.json"))

    def test_destination_absent_at_every_write_and_selected_review(self):
        self.fixture.single()
        original_write=pub.Publication.write
        original_review=collect.selected
        writes=[]
        reviews=[]
        def write(p,name,raw):
            self.assertFalse(self.root.exists())
            writes.append(name)
            original_write(p,name,raw)
            self.assertFalse(self.root.exists())
        def review(path,digest):
            self.assertFalse(self.root.exists())
            self.assertEqual(Path(path).parent,self.base)
            self.assertTrue(Path(path).name.startswith(pub.ALPACA_STAGING_PREFIX))
            reviews.append(digest)
            return original_review(path,digest)
        with patch.object(pub.Publication,"write",write),patch.object(collect,"selected",review):
            result=self.fixture.collect()
        self.assertEqual(writes,["observation.json","startup.json","selection.json"])
        self.assertEqual(reviews,[result["selection_sha256"]])
        self.verify(result, writes)

    def test_invalid_child_output_and_invalid_status_leave_no_root(self):
        for raw,trace,status in (
            (b"private output",b"private trace",1),
            (b"",b"",0),
            (b"{}\n",b"{}\n",2),
            (collect.encode(reports.fixture()),b"not a trace",0),
        ):
            self.fixture.program(raw,trace,status)
            with self.subTest(status=status,raw=raw[:16]),self.assertRaises((ValueError,KeyError)):
                self.fixture.collect()
            self.absent()

    def test_unexpected_reconnect_stderr_does_not_publish(self):
        self.fixture.program(collect.encode(reconnect.recovered()),b"private",mode="reconnect")
        with self.assertRaisesRegex(ValueError,"diagnostics"):
            self.fixture.collect("reconnect",3)
        self.absent()

    def test_receipt_contract_refusal_precedes_any_write(self):
        self.fixture.single()
        with patch.object(collect,"check_report",side_effect=ValueError("invalid receipt")), \
             patch.object(pub.Publication,"write") as write:
            with self.assertRaisesRegex(ValueError,"invalid receipt"):
                self.fixture.collect()
        write.assert_not_called()
        self.absent()

    def test_selected_review_refusal_removes_owned_files(self):
        self.fixture.single()
        with patch.object(collect,"selected",side_effect=ValueError("selected review refusal")):
            with self.assertRaisesRegex(ValueError,"selected review refusal"):
                self.fixture.collect()
        self.absent()

    def test_each_write_failure_never_leaves_partial_selected_root(self):
        self.fixture.single()
        original=pub.Publication.write
        for leaf in ("observation.json","startup.json","selection.json"):
            def fail(p,name,raw):
                original(p,name,raw)
                if name==leaf:
                    raise OSError(errno.EIO,"injected write failure")
            with self.subTest(leaf=leaf),patch.object(pub.Publication,"write",fail):
                with self.assertRaises(OSError):
                    self.fixture.collect()
            self.absent()

    def test_file_fsync_failure_cleans_owned_file(self):
        self.fixture.single()
        with patch.object(pub.os,"fsync",side_effect=OSError(errno.EIO,"file flush")):
            with self.assertRaises(OSError):
                self.fixture.collect()
        self.absent()

    def test_directory_fsync_failure_prevents_rename(self):
        self.fixture.single()
        real=os.fsync
        def fail(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError(errno.EIO,"directory flush")
            real(fd)
        with patch.object(pub.os,"fsync",fail):
            with self.assertRaises(OSError):
                self.fixture.collect()
        self.absent()

    def test_post_rename_parent_flush_failure_preserves_complete_receipt(self):
        self.fixture.single()
        real=os.fsync
        parent=self.base.stat()
        def fail(fd):
            info=os.fstat(fd)
            if (info.st_dev,info.st_ino)==(parent.st_dev,parent.st_ino):
                raise OSError(errno.EIO,"parent flush")
            real(fd)
        with patch.object(pub.os,"fsync",fail):
            with self.assertRaises(OSError):
                self.fixture.collect()
        marker=(self.root/"selection.json").read_bytes()
        result=collect.selected(self.root,collect.digest(marker))
        self.verify(result, ("selection.json","observation.json","startup.json"))

    def test_existing_destination_types_refused_without_child_execution(self):
        self.fixture.single()
        for kind in ("regular","directory","symlink","fifo"):
            if kind=="regular":
                self.root.write_bytes(b"existing")
            elif kind=="directory":
                self.root.mkdir()
            elif kind=="symlink":
                self.root.symlink_to("missing")
            else:
                os.mkfifo(self.root)
            before=self.root.lstat()
            with self.subTest(kind=kind),patch.object(collect.subprocess,"run") as run:
                with self.assertRaises(FileExistsError):
                    self.fixture.collect()
                run.assert_not_called()
            after=self.root.lstat()
            self.assertEqual((before.st_dev,before.st_ino,before.st_mode),
                             (after.st_dev,after.st_ino,after.st_mode))
            self.assertEqual(self.staging(),[])
            if kind=="directory":
                self.root.rmdir()
            else:
                self.root.unlink()

    def test_competing_destination_during_child_is_preserved(self):
        self.fixture.single(extra=f"os.mkdir({str(self.root)!r})")
        with self.assertRaises(FileExistsError):
            self.fixture.collect()
        self.assertEqual(list(self.root.iterdir()),[])
        self.assertEqual(self.staging(),[])

    def test_competing_destination_at_rename_boundary_is_preserved(self):
        self.fixture.single()
        real=pub.rename_noreplace
        identity=[]
        def collide(fd,source,target):
            self.root.mkdir()
            (self.root/"foreign").write_bytes(b"keep")
            identity.append(self.root.stat().st_ino)
            real(fd,source,target)
        with patch.object(pub,"rename_noreplace",collide):
            with self.assertRaises(FileExistsError):
                self.fixture.collect()
        self.assertEqual(self.root.stat().st_ino,identity[0])
        self.assertEqual((self.root/"foreign").read_bytes(),b"keep")
        self.assertEqual(self.staging(),[])

    def test_unsupported_exclusive_rename_never_falls_back(self):
        self.fixture.single()
        with patch.object(pub.sys,"platform","unsupported"):
            with self.assertRaises(OSError) as error:
                self.fixture.collect()
        self.assertEqual(error.exception.errno,errno.ENOTSUP)
        self.absent()

    def test_unsafe_parent_refused_before_child(self):
        self.fixture.single()
        directory=self.base/"actual"
        directory.mkdir()
        alias=self.base/"alias"
        alias.symlink_to(directory,target_is_directory=True)
        with patch.object(collect.subprocess,"run") as run:
            with self.assertRaises(OSError):
                collect.collect(alias/"selected",self.fixture.binary,"single",2,4,None)
        run.assert_not_called()
        self.assertEqual(list(directory.iterdir()),[])

    def test_both_reserved_staging_prefixes_refused(self):
        self.fixture.single()
        for prefix in (pub.STAGING_PREFIX,pub.ALPACA_STAGING_PREFIX):
            with patch.object(collect.subprocess,"run") as run:
                with self.assertRaisesRegex(ValueError,"reserved"):
                    collect.collect(self.base/(prefix+"reserved"),self.fixture.binary,
                                    "single",2,4,None)
                run.assert_not_called()
        self.absent()

    def test_child_named_file_never_selected_or_recursively_deleted(self):
        self.fixture.single(extra="open('unowned','wb').write(b'keep')")
        with self.assertRaisesRegex(ValueError,"inventory"):
            self.fixture.collect()
        self.assertFalse(self.root.exists())
        self.assertEqual(len(self.staging()),1)
        self.assertEqual([p.name for p in self.staging()[0].iterdir()],["unowned"])
        self.assertEqual((self.staging()[0]/"unowned").read_bytes(),b"keep")

    def test_binary_mutation_after_child_refused_before_publication(self):
        self.fixture.single(extra="open(sys.argv[0],'ab').write(b'# changed')")
        with self.assertRaisesRegex(ValueError,"collector changed"):
            self.fixture.collect()
        self.absent()

    def test_timeout_does_not_publish_or_retain_anonymous_output(self):
        self.fixture.single(extra="import time; sys.stdout.write('private'); sys.stdout.flush(); time.sleep(2)")
        actual=subprocess.run
        def short(*args,**kwargs):
            kwargs["timeout"]=0.1
            return actual(*args,**kwargs)
        with patch.object(collect.subprocess,"run",short):
            with self.assertRaises(subprocess.TimeoutExpired):
                self.fixture.collect()
        self.absent()

    def test_same_inode_mutation_after_selected_review_refused(self):
        self.fixture.single()
        original=collect.selected
        for leaf in ("observation.json","startup.json","selection.json"):
            def tamper(path,digest):
                result=original(path,digest)
                target=Path(path)/leaf
                before=target.stat().st_ino
                target.write_bytes(target.read_bytes()+b" ")
                self.assertEqual(target.stat().st_ino,before)
                return result
            with self.subTest(leaf=leaf),patch.object(collect,"selected",tamper):
                with self.assertRaisesRegex(ValueError,"file changed"):
                    self.fixture.collect()
            self.absent()

    def test_file_mode_change_after_review_refused(self):
        self.fixture.single()
        original=collect.selected
        def tamper(path,digest):
            result=original(path,digest)
            (Path(path)/"selection.json").chmod(0o644)
            return result
        with patch.object(collect,"selected",tamper):
            with self.assertRaisesRegex(ValueError,"file changed"):
                self.fixture.collect()
        self.absent()

    def test_hardlink_after_review_refused(self):
        self.fixture.single()
        original=collect.selected
        link=self.base/"outside"
        def tamper(path,digest):
            result=original(path,digest)
            os.link(Path(path)/"selection.json",link)
            return result
        with patch.object(collect,"selected",tamper):
            with self.assertRaisesRegex(ValueError,"file changed"):
                self.fixture.collect()
        self.assertTrue(link.is_file())
        self.absent()

    def test_replaced_staging_leaf_not_deleted(self):
        self.fixture.single()
        original=collect.selected
        def tamper(path,digest):
            result=original(path,digest)
            path=Path(path)
            (path/"selection.json").rename(path/"moved")
            (path/"selection.json").write_bytes(b"foreign")
            return result
        with patch.object(collect,"selected",tamper):
            with self.assertRaisesRegex(ValueError,"inventory|file changed"):
                self.fixture.collect()
        self.assertFalse(self.root.exists())
        staged=self.staging()[0]
        self.assertEqual((staged/"selection.json").read_bytes(),b"foreign")
        self.assertTrue((staged/"moved").exists())
        self.assertFalse((staged/"observation.json").exists())

    def test_mutation_during_staging_directory_flush_is_refused(self):
        self.fixture.single()
        real=os.fsync
        def tamper(fd):
            real(fd)
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                stage=self.staging()[0]
                (stage/"selection.json").write_bytes(b"changed")
        with patch.object(pub.os,"fsync",tamper):
            with self.assertRaisesRegex(ValueError,"file changed"):
                self.fixture.collect()
        self.absent()

    def test_selected_root_can_be_reviewed_without_credentials(self):
        self.fixture.single()
        result=self.fixture.collect()
        with patch.dict(os.environ,{},clear=True):
            self.assertEqual(collect.selected(self.root,result["selection_sha256"]),result)
        self.verify(result, ("selection.json","observation.json","startup.json"))

    def test_cli_refusal_still_redacts_child_output_and_paths(self):
        self.fixture.program(b"fixture-secret",b"fixture-key",1)
        result=subprocess.run([sys.executable,"-B",str(fixtures.SCRIPT),"collect",
            "--root",str(self.root),"--binary",str(self.fixture.binary),
            "--mode","single","--seconds","2","--max-trades","4"],capture_output=True)
        self.assertEqual((result.returncode,result.stdout,result.stderr),
                         (2,b"",b"Alpaca selected collection refused\n"))
        self.absent()


if __name__=="__main__":
    unittest.main()
