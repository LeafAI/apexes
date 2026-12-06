"""Retain selected acquisition artifacts across producer and publication stages.

Unlike an offline review, an acquisition directory grows during execution.
Pin directory identity without requiring unchanged directory timestamps, and
pin each selected file as soon as its producer stage has returned. This is
an observed local byte commitment, not an atomic filesystem snapshot or
proof that a subprocess produced the bytes.
"""
from contextlib import ExitStack
import hashlib
import os
from pathlib import Path
import stat
import uuid

from production_release_gate import identity, open_directory, read_regular

MAX_LEAVES = 5


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def directory_identity(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_uid, info.st_gid)


class Directory:
    def __init__(self, stack, locator, parent=None):
        self.locator = locator
        self.parent = parent
        self.fd = open_directory(locator, dir_fd=None if parent is None else parent.fd)
        stack.callback(os.close, self.fd)
        info = os.fstat(self.fd)
        require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid()
                and stat.S_IMODE(info.st_mode) == 0o700, "unsafe acquisition directory")
        self.before = directory_identity(info)
        self.check()

    def check(self):
        if self.parent is not None:
            self.parent.check()
        current = os.stat(self.locator, dir_fd=None if self.parent is None else self.parent.fd,
                          follow_symlinks=False)
        require(self.before == directory_identity(os.fstat(self.fd))
                == directory_identity(current), "acquisition directory replaced")
        if self.parent is not None:
            self.parent.check()

    def sync(self):
        self.check()
        os.fsync(self.fd)
        self.check()


class Leaf:
    def __init__(self, stack, parent, name, limit):
        self.parent = parent
        self.name = name
        self.limit = limit
        parent.check()
        self.fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                          dir_fd=parent.fd)
        stack.callback(os.close, self.fd)
        info = os.fstat(self.fd)
        require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1,
                "unsafe acquisition artifact")
        require(0 < info.st_size <= limit, "acquisition artifact size outside bounds")
        self.before = identity(info)
        self.digest = None
        self.check()

    def check(self):
        self.parent.check()
        require(self.before == identity(os.fstat(self.fd)) == identity(os.stat(
            self.name, dir_fd=self.parent.fd, follow_symlinks=False)),
            "acquisition artifact changed")
        self.parent.check()

    def read(self):
        require(self.digest is None, "artifact already selected")
        self.check()
        os.lseek(self.fd, 0, os.SEEK_SET)
        raw = bytearray()
        read_regular(self.fd, self.limit, raw.extend)
        self.check()
        self.digest = hashlib.sha256(raw).hexdigest()
        return bytes(raw)

    def verify_bytes(self):
        require(self.digest is not None, "artifact not read")
        self.check()
        os.lseek(self.fd, 0, os.SEEK_SET)
        digest = hashlib.sha256()
        read_regular(self.fd, self.limit, digest.update)
        require(digest.hexdigest() == self.digest, "selected acquisition bytes changed")
        self.check()


class Retention:
    """Fixed five-file inventory with separately pinned root and receipt dir."""
    ROOT_FILES = frozenset(("instrument.json", "completion.json",
                            "qualified.json", "replay.json"))

    def __init__(self, root):
        self.path = Path(root).absolute()
        self.stack = ExitStack()
        self.leaves = {}
        self.root = None
        self.receipts = None

    def __enter__(self):
        try:
            self.root = Directory(self.stack, self.path)
            self.receipts = Directory(self.stack, "receipts", self.root)
            return self
        except BaseException:
            self.stack.close()
            raise

    def __exit__(self, *exc):
        self.stack.close()

    def locate(self, relative):
        require(type(relative) is str, "invalid acquisition artifact name")
        if relative in self.ROOT_FILES:
            return self.root, relative
        parts = relative.split("/")
        require(len(parts) == 2 and parts[0] == "receipts"
                and len(parts[1]) == 42 and parts[1].endswith(".jsonl"),
                "invalid acquisition receipt name")
        run = parts[1][:-6]
        require(str(uuid.UUID(run)) == run, "noncanonical acquisition receipt name")
        return self.receipts, parts[1]

    def read(self, relative, limit):
        require(type(limit) is int and limit > 0, "invalid acquisition artifact limit")
        require(relative not in self.leaves and len(self.leaves) < MAX_LEAVES,
                "duplicate or excessive acquisition artifact")
        parent, name = self.locate(relative)
        if parent is self.receipts:
            require(not any(key.startswith("receipts/") for key in self.leaves),
                    "multiple acquisition receipts")
        leaf = Leaf(self.stack, parent, name, limit)
        raw = leaf.read()
        self.leaves[relative] = leaf
        self.check()
        return raw

    def check(self):
        self.root.check()
        self.receipts.check()
        for leaf in self.leaves.values():
            leaf.check()
        self.root.check()
        self.receipts.check()

    def inventory(self):
        require(set(self.leaves).issuperset(self.ROOT_FILES)
                and len(self.leaves) == MAX_LEAVES,
                "incomplete acquisition inventory")
        require(len({leaf.before[:2] for leaf in self.leaves.values()}) == MAX_LEAVES,
                "reused acquisition artifact identity")
        return {name: leaf.digest for name, leaf in self.leaves.items()}

    def verify(self, expected):
        require(self.inventory() == expected, "acquisition selection digest mismatch")
        self.check()
        for leaf in self.leaves.values():
            leaf.verify_bytes()
        # Check every previously examined leaf after the last digest read.
        self.check()

    def publication_check(self, parent_fd, expected, *, content):
        """Bind the publisher to this exact root and selected inventory."""
        self.root.check()
        require(directory_identity(os.fstat(parent_fd)) == self.root.before,
                "selection publisher root differs from acquisition")
        if content:
            self.verify(expected)
        else:
            require(self.inventory() == expected, "acquisition selection digest mismatch")
            self.check()
