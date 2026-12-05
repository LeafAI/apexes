"""Bounded descriptor-pinned reads for selected historical depth evidence.

Only callers' fixed directory and file names are opened; this is not a
recursive scanner or an atomic filesystem snapshot. Hold descriptors until
all selected evidence has been checked, including across market reviews.
"""
from contextlib import ExitStack, contextmanager
import hashlib
import os
from pathlib import Path
import stat

from production_release_gate import identity, open_directory, read_regular

MAX_CHILDREN = 4
MAX_LEAVES = 6
MAX_DEPTH = 2  # Pair root -> market -> receipts.


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def component(name):
    require(type(name) is str and 0 < len(name) <= 128 and name not in (".", "..")
            and "/" not in name and "\x00" not in name, "invalid evidence component")
    return name


class Leaf:
    def __init__(self, stack, parent, name):
        self.parent = parent
        self.name = component(name)
        self.fd = os.open(self.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                          dir_fd=parent.fd)
        try:
            info = os.fstat(self.fd)
            require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1,
                    "expected singly linked regular evidence")
            self.before = identity(info)
            self.selected = None
            self.recheck()
        except BaseException:
            os.close(self.fd)
            raise
        stack.callback(os.close, self.fd)

    def recheck(self):
        require(self.before == identity(os.fstat(self.fd)) == identity(os.stat(
            self.name, dir_fd=self.parent.fd, follow_symlinks=False)),
            "selected evidence leaf changed")

    def read(self, limit, expected):
        self.recheck()
        require(self.selected is None or self.selected == (limit, expected),
                "selected evidence contract changed")
        os.lseek(self.fd, 0, os.SEEK_SET)
        raw = bytearray()
        read_regular(self.fd, limit, raw.extend)
        require(hashlib.sha256(raw).hexdigest() == expected, "selected digest mismatch")
        self.recheck()
        self.selected = limit, expected
        return bytes(raw)

    def recheck_content(self):
        self.recheck()
        if self.selected is not None:
            # Stat timestamps may have coarse resolution. Rehash the exact
            # selected bytes without retaining a second large artifact.
            limit, expected = self.selected
            digest = hashlib.sha256()
            os.lseek(self.fd, 0, os.SEEK_SET)
            read_regular(self.fd, limit, digest.update)
            require(digest.hexdigest() == expected, "selected evidence bytes changed")
        self.recheck()


class Directory:
    """One descriptor and bounded explicitly selected descendants."""

    def __init__(self, stack, locator, *, parent=None):
        self.stack = stack
        self.parent = parent
        self.depth = 0 if parent is None else parent.depth + 1
        require(self.depth <= MAX_DEPTH, "evidence directory depth exceeded")
        self.locator = Path(locator).absolute() if parent is None else component(locator)
        self.fd = open_directory(self.locator, dir_fd=None if parent is None else parent.fd)
        try:
            self.before = identity(os.fstat(self.fd))
            self.children = {}
            self.leaves = {}
            self.check_identity()
        except BaseException:
            os.close(self.fd)
            raise
        stack.callback(os.close, self.fd)

    def check_identity(self):
        current = os.stat(self.locator, dir_fd=None if self.parent is None else self.parent.fd,
                          follow_symlinks=False)
        require(self.before == identity(os.fstat(self.fd)) == identity(current),
                "selected evidence directory changed")

    def child(self, name):
        component(name)
        self.check_identity()
        if name not in self.children:
            require(len(self.children) < MAX_CHILDREN, "evidence directory capacity exceeded")
            self.children[name] = Directory(self.stack, name, parent=self)
        result = self.children[name]
        result.check_identity()
        self.check_identity()
        return result

    def pin(self, name):
        component(name)
        self.check_identity()
        if name not in self.leaves:
            require(len(self.leaves) < MAX_LEAVES, "evidence leaf capacity exceeded")
            self.leaves[name] = Leaf(self.stack, self, name)
        result = self.leaves[name]
        result.recheck()
        self.check_identity()
        return result

    def read(self, name, limit, expected):
        return self.pin(name).read(limit, expected)

    def recheck(self):
        self.check_identity()
        for child in self.children.values():
            child.recheck()
        for leaf in self.leaves.values():
            leaf.recheck_content()
        self.check_identity()


@contextmanager
def pinned_directory(root):
    """Keep the root, selected child directories and selected leaves alive.

    Recheck only on success, so a later identity error cannot mask the
    original validation failure. ExitStack closes every registered descriptor
    even if an open, read, validation or final recheck fails.
    """
    with ExitStack() as stack:
        directory = Directory(stack, root)
        yield directory
        directory.recheck()
