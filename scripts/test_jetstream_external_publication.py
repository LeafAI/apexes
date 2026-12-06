"""Exclusive publication and failure-boundary regressions for private bundles."""
import errno
import os
from pathlib import Path
import stat
import tempfile
import unittest
from unittest.mock import patch

import jetstream_external_bundle as bundle
import jetstream_external_publication as pub
import jetstream_external_node as node

MANIFEST={"version":1,"run":"b"*32,
          "nodes":dict(zip(bundle.NODES,("10.3.0.1","10.3.0.2","10.3.0.3")))}


def fixture(root):
    root.mkdir(mode=0o700)
    for child,names in pub.INVENTORY.items():
        d=root/child
        d.mkdir(mode=0o700)
        for name in names:
            bundle.private_write(d/name,child+"/"+name)
    return root


class PublicationTests(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.parent=Path(tmp.name)
        self.target=self.parent/"external"
        self.source=fixture(self.parent/"source")

    def staging(self):
        return list(self.parent.glob(pub.PREFIX+"*"))

    def test_complete_tree_atomic_and_exact_private_modes(self):
        with pub.publication(self.target) as tx:
            self.assertFalse(self.target.exists())
            tx.copy(self.source)
            self.assertFalse(self.target.exists())
            self.assertEqual(len(self.staging()),1)
            tx.publish()
            self.assertTrue(self.target.is_dir())
        self.assertEqual(self.staging(),[])
        self.assertEqual(stat.S_IMODE(self.target.stat().st_mode),0o700)
        self.assertEqual(set(p.name for p in self.target.iterdir()),set(pub.INVENTORY))
        for child,names in pub.INVENTORY.items():
            path=self.target/child
            self.assertEqual(stat.S_IMODE(path.stat().st_mode),0o700)
            self.assertEqual(set(p.name for p in path.iterdir()),set(names))
            for name in names:
                self.assertEqual((path/name).read_bytes(),(self.source/child/name).read_bytes())
                self.assertEqual(stat.S_IMODE((path/name).stat().st_mode),0o600)

    def test_existing_destination_types_never_replaced(self):
        for kind in ("file","directory","dangling","fifo"):
            with self.subTest(kind=kind):
                if kind=="file":self.target.write_bytes(b"original")
                elif kind=="directory":self.target.mkdir()
                elif kind=="dangling":self.target.symlink_to("nonexistent")
                else:os.mkfifo(self.target)
                before=self.target.lstat()
                with self.assertRaises(FileExistsError):
                    with pub.publication(self.target):
                        self.fail("existing target admitted")
                after=self.target.lstat()
                self.assertEqual((before.st_ino,before.st_mode),(after.st_ino,after.st_mode))
                self.assertEqual(self.staging(),[])
                if kind=="directory":self.target.rmdir()
                else:self.target.unlink()

    def test_collision_at_exclusive_rename_boundary(self):
        real=pub.rename_noreplace
        def race(fd,source,target):
            self.target.mkdir()
            real(fd,source,target)
        with self.assertRaises(FileExistsError):
            with pub.publication(self.target) as tx:
                tx.copy(self.source)
                with patch.object(pub,"rename_noreplace",side_effect=race):
                    tx.publish()
        self.assertEqual(list(self.target.iterdir()),[])
        self.assertEqual(self.staging(),[])

    def test_unsupported_exclusive_rename_fails_closed(self):
        with self.assertRaises(OSError) as caught:
            with pub.publication(self.target) as tx:
                tx.copy(self.source)
                with patch.object(pub,"rename_noreplace",side_effect=OSError(errno.ENOTSUP,"unsupported")):
                    tx.publish()
        self.assertEqual(caught.exception.errno,errno.ENOTSUP)
        self.assertFalse(self.target.exists())
        self.assertEqual(self.staging(),[])

    def test_incomplete_tree_cannot_publish(self):
        with self.assertRaisesRegex(ValueError,"incomplete"):
            with pub.publication(self.target) as tx:
                tx.child("node-0")
                tx.write("node-0","manifest.json",b"partial")
                tx.publish()
        self.assertFalse(self.target.exists())
        self.assertEqual(self.staging(),[])

    def test_source_inventory_extra_or_missing_rejected(self):
        p=self.source/"node-0"/"node.key"
        for mode in ("extra","missing"):
            with self.subTest(mode=mode):
                if mode=="extra":bundle.private_write(p.with_name("ca.key"),"private signing key")
                else:p.unlink()
                with self.assertRaisesRegex(ValueError,"source file inventory"):
                    with pub.publication(self.target) as tx:tx.copy(self.source)
                self.assertFalse(self.target.exists())
                self.assertEqual(self.staging(),[])
                if mode=="extra":p.with_name("ca.key").unlink()
                else:bundle.private_write(p,"restored")

    def test_source_leaf_modes_hardlinks_and_symlink_refused(self):
        p=self.source/"node-0"/"node.key"
        for mode in ("public","hardlink","symlink","empty","oversized","fifo"):
            with self.subTest(mode=mode):
                raw=p.read_bytes()
                if mode=="public":p.chmod(0o644)
                elif mode=="hardlink":os.link(p,self.parent/"alias")
                else:
                    p.unlink()
                    if mode=="symlink":p.symlink_to(self.source/"node-1"/"node.key")
                    elif mode=="fifo":os.mkfifo(p,0o600)
                    else:
                        p.write_bytes(b"" if mode=="empty" else b"x"*(pub.MAX_FILE+1))
                        p.chmod(0o600)
                with self.assertRaises((ValueError,OSError)):
                    with pub.publication(self.target) as tx:tx.copy(self.source)
                self.assertFalse(self.target.exists())
                self.assertEqual(self.staging(),[])
                if mode=="hardlink":(self.parent/"alias").unlink()
                p.unlink()
                bundle.private_write(p,raw.decode())

    def test_source_directory_symlink_and_public_mode_refused(self):
        path=self.source/"node-1"
        path.chmod(0o755)
        with self.assertRaises(ValueError):
            with pub.publication(self.target) as tx:tx.copy(self.source)
        path.chmod(0o700)
        moved=self.parent/"moved"
        path.rename(moved)
        path.symlink_to(moved,target_is_directory=True)
        with self.assertRaises(OSError):
            with pub.publication(self.target) as tx:tx.copy(self.source)
        self.assertFalse(self.target.exists())
        self.assertEqual(self.staging(),[])

    def test_source_same_bytes_replacement_detected_after_copy(self):
        p=self.source/"node-0"/"accounts.conf"
        real=pub.Publication.write
        def changed(tx,child,name,raw):
            real(tx,child,name,raw)
            if child=="node-0" and name=="node.key":
                replacement=p.with_name("new")
                bundle.private_write(replacement,p.read_text())
                os.replace(replacement,p)
        with self.assertRaisesRegex(ValueError,"source file changed"):
            with pub.publication(self.target) as tx:
                with patch.object(pub.Publication,"write",changed):
                    tx.copy(self.source)
        self.assertEqual(self.staging(),[])
        self.assertFalse(self.target.exists())

    def test_staged_same_bytes_replacement_not_deleted(self):
        with self.assertRaisesRegex(ValueError,"staged file changed"):
            with pub.publication(self.target) as tx:
                tx.copy(self.source)
                p=self.staging()[0]/"node-0"/"node.key"
                replacement=p.with_name("replacement")
                bundle.private_write(replacement,p.read_text())
                os.replace(replacement,p)
                inode=p.stat().st_ino
                tx.publish()
        self.assertFalse(self.target.exists())
        self.assertEqual(p.stat().st_ino,inode)
        self.assertEqual(len(self.staging()),1)

    def test_unexpected_staged_file_preserved_not_published(self):
        with self.assertRaisesRegex(ValueError,"child inventory"):
            with pub.publication(self.target) as tx:
                tx.copy(self.source)
                p=self.staging()[0]/"node-0"/"unrelated"
                p.write_bytes(b"keep")
                tx.publish()
        self.assertEqual(p.read_bytes(),b"keep")
        self.assertFalse(self.target.exists())

    def test_replaced_child_never_removed(self):
        with self.assertRaisesRegex(ValueError,"directory inventory|child replaced"):
            with pub.publication(self.target) as tx:
                tx.copy(self.source)
                path=self.staging()[0]/"node-0"
                path.rename(self.staging()[0]/"moved")
                path.mkdir(mode=0o700)
                (path/"unrelated").write_bytes(b"keep")
                tx.publish()
        self.assertEqual((path/"unrelated").read_bytes(),b"keep")
        self.assertFalse(self.target.exists())

    def test_parent_rename_does_not_redirect_writes_or_cleanup(self):
        original=self.parent/"parent"
        original.mkdir()
        destination=original/"bundle"
        moved=self.parent/"moved"
        with self.assertRaisesRegex(ValueError,"parent changed"):
            with pub.publication(destination) as tx:
                tx.copy(self.source)
                original.rename(moved)
                original.mkdir()
                (original/"unrelated").write_bytes(b"keep")
                tx.publish()
        self.assertEqual(list(moved.iterdir()),[])
        self.assertEqual((original/"unrelated").read_bytes(),b"keep")

    def test_staging_replacement_not_removed(self):
        with self.assertRaisesRegex(ValueError,"staging changed"):
            with pub.publication(self.target) as tx:
                tx.copy(self.source)
                staging=self.staging()[0]
                staging.rename(self.parent/"moved")
                staging.mkdir(mode=0o700)
                (staging/"unrelated").write_bytes(b"keep")
                tx.publish()
        self.assertEqual((staging/"unrelated").read_bytes(),b"keep")
        self.assertFalse(self.target.exists())

    def test_file_sync_failure_cleans_only_owned_staging(self):
        with self.assertRaises(OSError):
            with pub.publication(self.target) as tx:
                with patch.object(pub.os,"fsync",side_effect=OSError(errno.EIO,"sync failure")):
                    tx.copy(self.source)
        self.assertEqual(self.staging(),[])
        self.assertFalse(self.target.exists())

    def test_parent_sync_failure_preserves_published_tree(self):
        real=os.fsync
        with self.assertRaises(OSError):
            with pub.publication(self.target) as tx:
                tx.copy(self.source)
                def fail(fd):
                    if fd==tx.parent_fd:raise OSError(errno.EIO,"parent sync failure")
                    real(fd)
                with patch.object(pub.os,"fsync",side_effect=fail):
                    tx.publish()
        self.assertEqual(set(x.name for x in self.target.iterdir()),set(pub.INVENTORY))
        self.assertEqual(self.staging(),[])

    def test_invalid_write_name_or_oversize_refused(self):
        with pub.publication(self.target) as tx:
            tx.child("node-0")
            for child,name,raw in (("other","node.key",b"x"),("node-0","ca.key",b"x"),
                                   ("node-0","../key",b"x"),("node-0","node.key",b""),
                                   ("node-0","node.key",b"x"*(pub.MAX_FILE+1))):
                with self.assertRaises(ValueError):tx.write(child,name,raw)
            self.assertEqual(tx.files,{})
        self.assertEqual(self.staging(),[])

    def test_reserved_staging_name_and_parent_symlink_refused(self):
        with self.assertRaises(ValueError):
            with pub.publication(self.parent/(pub.PREFIX+"reserved")):pass
        p=self.parent/"link"
        p.symlink_to(self.source,target_is_directory=True)
        with self.assertRaises(OSError):
            with pub.publication(p/"bundle"):pass
        self.assertFalse((self.source/"bundle").exists())


class GenerationTests(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name)
        self.dest=self.root/"bundle"

    def test_real_generation_validates_each_node_before_publication(self):
        original=bundle.generate_private
        def generate(source,manifest):
            self.assertFalse(self.dest.exists())
            original(source,manifest)
            self.assertFalse(self.dest.exists())
        with patch.object(bundle,"generate_private",side_effect=generate):
            self.assertEqual(bundle.generate(self.dest,MANIFEST),MANIFEST)
        verifier,credentials=node.load_bundle(self.dest/"verifier")
        self.assertEqual(verifier,MANIFEST)
        self.assertEqual(len(set(credentials.values())),len(bundle.ROLES))
        for name in bundle.NODES:
            self.assertEqual(node.validate_node(self.dest/name,name),(MANIFEST,credentials))
            self.assertFalse((self.dest/name/"ca.key").exists())
        self.assertEqual(list(self.root.glob(pub.PREFIX+"*")),[])

    def test_openssl_failure_leaves_no_destination_or_staging(self):
        with patch.object(bundle,"openssl",side_effect=RuntimeError("injected")):
            with self.assertRaisesRegex(RuntimeError,"injected"):
                bundle.generate(self.dest,MANIFEST)
        self.assertEqual(list(self.root.iterdir()),[])

    def test_failed_pki_validation_leaves_no_destination(self):
        with patch.object(node,"validate_node",side_effect=ValueError("bad certificate")):
            with self.assertRaisesRegex(ValueError,"bad certificate"):
                bundle.generate(self.dest,MANIFEST)
        self.assertEqual(list(self.root.iterdir()),[])

    def test_cross_node_credentials_mismatch_refused(self):
        original=bundle.generate_private
        def altered(source,manifest):
            original(source,manifest)
            p=source/"node-1"/"credentials.json"
            import json
            value=json.loads(p.read_text())
            value[bundle.ROLES[0]]="f"*64
            p.write_text(json.dumps(value))
        with patch.object(bundle,"generate_private",side_effect=altered):
            with self.assertRaisesRegex(ValueError,"bundle mismatch"):
                bundle.generate(self.dest,MANIFEST)
        self.assertEqual(list(self.root.iterdir()),[])

    def test_existing_target_refused_before_key_generation(self):
        self.dest.symlink_to(self.root/"absent")
        with patch.object(bundle,"generate_private") as generate:
            with self.assertRaises(FileExistsError):bundle.generate(self.dest,MANIFEST)
            generate.assert_not_called()
        self.assertTrue(self.dest.is_symlink())
        self.assertFalse((self.root/"absent").exists())


if __name__=="__main__":
    unittest.main()
