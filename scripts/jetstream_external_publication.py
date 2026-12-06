"""Atomic, private publication of a complete synthetic external bundle.

The destination parent is operator-controlled. Anchor all destination
writes and cleanup to directory descriptors; never replace a destination.
This is not a same-UID adversarial sandbox or power-loss qualification.
"""
from contextlib import contextmanager
import os
from pathlib import Path
import secrets
import stat

from depth_evidence_pinning import component, require
from production_release_gate import open_directory, read_regular
from jetstream_campaign_publication import (
    absent, fingerprint, inode, rename_noreplace, stat_at,
)
from jetstream_external_manifest import NODES

PREFIX = ".jetstream-external-staging-"
NODE_FILES = ("accounts.conf", "ca.pem", "credentials.json", "manifest.json",
              "nats.conf", "node.key", "node.pem")
VERIFIER_FILES = ("ca.pem", "credentials.json", "manifest.json")
INVENTORY = {**{node: NODE_FILES for node in NODES}, "verifier": VERIFIER_FILES}
MAX_FILE = 65536


def private_dir(info):
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid()
            and stat.S_IMODE(info.st_mode) == 0o700,
            "invalid external bundle directory")


def private_regular(info):
    require(stat.S_ISREG(info.st_mode) and info.st_uid == os.getuid()
            and stat.S_IMODE(info.st_mode) == 0o600 and info.st_nlink == 1
            and 0 < info.st_size <= MAX_FILE, "invalid external bundle file")


def read_source(fd, name):
    leaf = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
    try:
        before = os.fstat(leaf)
        private_regular(before)
        blocks = []
        read_regular(leaf, MAX_FILE, blocks.append)
        require(fingerprint(stat_at(fd, name)) == fingerprint(before),
                "external source file replaced")
        return b"".join(blocks), fingerprint(before)
    finally:
        os.close(leaf)


class Publication:
    def __init__(self, parent, parent_fd, target, staging, fd):
        self.parent = parent
        self.parent_fd = parent_fd
        self.target = target
        self.staging = staging
        self.fd = fd
        self.parent_id = inode(os.fstat(parent_fd))
        self.staging_id = inode(os.fstat(fd))
        self.children = {}
        self.files = {}
        self.sealed = {}
        self.published = False

    def check_parent(self):
        require(inode(os.stat(self.parent, follow_symlinks=False)) == self.parent_id,
                "external bundle parent changed")

    def check_staging(self):
        self.check_parent()
        info = stat_at(self.parent_fd, self.staging)
        private_dir(info)
        require(inode(info) == self.staging_id, "external bundle staging changed")

    def check_child(self, name):
        self.check_staging()
        fd, expected = self.children[name]
        info = stat_at(self.fd, name)
        private_dir(info)
        require(inode(info) == inode(os.fstat(fd)) == expected,
                "external bundle child replaced")
        return fd

    def child(self, name):
        self.check_staging()
        require(name in INVENTORY and name not in self.children,
                "invalid external bundle child")
        os.mkdir(name, mode=0o700, dir_fd=self.fd)
        fd = open_directory(name, dir_fd=self.fd)
        self.children[name] = fd, inode(os.fstat(fd))
        os.fchmod(fd, 0o700)
        self.check_child(name)

    def write(self, child, name, raw):
        require(child in INVENTORY and name in INVENTORY[child],
                "unexpected external bundle file")
        key = child, name
        require(key not in self.files and type(raw) is bytes and 0 < len(raw) <= MAX_FILE,
                "invalid external bundle write")
        fd = self.check_child(child)
        leaf = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                       0o600, dir_fd=fd)
        try:
            self.files[key] = inode(os.fstat(leaf))
            os.fchmod(leaf, 0o600)
            with os.fdopen(leaf, "wb", closefd=False) as stream:
                stream.write(raw)
                stream.flush()
                os.fsync(leaf)
            info = os.fstat(leaf)
            private_regular(info)
            self.sealed[key] = fingerprint(info)
        finally:
            os.close(leaf)

    def copy(self, source):
        """Copy the exact fixed tree; reject unexpected or replaced leaves."""
        root = open_directory(source)
        try:
            private_dir(os.fstat(root))
            root_id = inode(os.fstat(root))
            require(set(os.listdir(root)) == set(INVENTORY),
                    "unexpected external source directory inventory")
            # Retain the source descriptors and fingerprints until the whole
            # bounded tree has been copied. A same-byte replacement is refused.
            sources = {}
            seen = set()
            try:
                for child, names in INVENTORY.items():
                    fd = open_directory(child, dir_fd=root)
                    sources[child] = (fd, {})
                    private_dir(os.fstat(fd))
                    require(set(os.listdir(fd)) == set(names),
                            "unexpected external source file inventory")
                    self.child(child)
                    for name in names:
                        raw, before = read_source(fd, name)
                        require(before[:2] not in seen, "reused external source file")
                        seen.add(before[:2])
                        sources[child][1][name] = before
                        self.write(child, name, raw)
                require(inode(os.stat(source, follow_symlinks=False)) == root_id
                        and set(os.listdir(root)) == set(INVENTORY),
                        "external source root replaced")
                for child, (fd, leaves) in sources.items():
                    info = stat_at(root, child)
                    private_dir(info)
                    require(inode(info) == inode(os.fstat(fd))
                            and set(os.listdir(fd)) == set(leaves),
                            "external source child replaced")
                    for name, expected in leaves.items():
                        require(fingerprint(stat_at(fd, name)) == expected,
                                "external source file changed")
            finally:
                for fd, _ in sources.values():
                    os.close(fd)
        finally:
            os.close(root)

    def check_inventory(self):
        self.check_staging()
        require(set(self.children) == set(os.listdir(self.fd)) == set(INVENTORY),
                "incomplete external bundle directory inventory")
        expected = {(child, name) for child, names in INVENTORY.items() for name in names}
        require(set(self.files) == set(self.sealed) == expected,
                "incomplete external bundle file inventory")
        for child, names in INVENTORY.items():
            fd = self.check_child(child)
            require(set(os.listdir(fd)) == set(names), "unexpected external bundle child inventory")
            for name in names:
                info = stat_at(fd, name)
                private_regular(info)
                require(inode(info) == self.files[child, name]
                        and fingerprint(info) == self.sealed[child, name],
                        "external bundle staged file changed")

    def publish(self):
        self.check_inventory()
        absent(self.parent_fd, self.target)
        for child in INVENTORY:
            os.fsync(self.check_child(child))
        os.fsync(self.fd)
        self.check_inventory()
        rename_noreplace(self.parent_fd, self.staging, self.target)
        self.published = True
        # A failure after rename never removes the complete published tree.
        os.fsync(self.parent_fd)
        self.check_parent()
        require(inode(stat_at(self.parent_fd, self.target)) == self.staging_id,
                "published external bundle replaced")

    def cleanup(self):
        if self.published:
            return
        try:
            if inode(stat_at(self.parent_fd, self.staging)) != self.staging_id:
                return
        except FileNotFoundError:
            return
        # Never recursively remove unrecognized entries or replaced inodes.
        for child, (fd, expected) in self.children.items():
            try:
                if inode(stat_at(self.fd, child)) != expected:
                    continue
            except FileNotFoundError:
                continue
            for (owner, name), original in self.files.items():
                if owner != child:
                    continue
                try:
                    info = stat_at(fd, name)
                except FileNotFoundError:
                    continue
                if stat.S_ISREG(info.st_mode) and inode(info) == original:
                    os.unlink(name, dir_fd=fd)
            if not os.listdir(fd) and inode(stat_at(self.fd, child)) == expected:
                os.rmdir(child, dir_fd=self.fd)
        if not os.listdir(self.fd) and inode(stat_at(self.parent_fd, self.staging)) == self.staging_id:
            os.rmdir(self.staging, dir_fd=self.parent_fd)

    def close(self):
        for fd, _ in self.children.values():
            os.close(fd)


@contextmanager
def publication(destination):
    path = Path(destination).absolute()
    target = component(path.name)
    require(not target.startswith(PREFIX), "reserved external bundle destination")
    parent = path.parent
    parent_fd = open_directory(parent)
    try:
        absent(parent_fd, target)
        for _ in range(16):
            staging = PREFIX + secrets.token_hex(16)
            try:
                os.mkdir(staging, mode=0o700, dir_fd=parent_fd)
                break
            except FileExistsError:
                continue
        else:
            raise FileExistsError("cannot allocate private external staging")
        fd = open_directory(staging, dir_fd=parent_fd)
        try:
            os.fchmod(fd, 0o700)
            tx = Publication(parent, parent_fd, target, staging, fd)
            try:
                tx.check_staging()
                yield tx
            finally:
                try:
                    tx.cleanup()
                finally:
                    tx.close()
        finally:
            os.close(fd)
    finally:
        os.close(parent_fd)
