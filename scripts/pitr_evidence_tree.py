"""Bounded descriptor-relative inventory of a trusted frozen recovery tree."""
import hashlib
import os
from pathlib import Path
import stat

from production_release_gate import identity

MAX_ENTRIES = 20000
MAX_DEPTH = 32
MAX_PATH_BYTES = 1024
CHUNK = 1024 * 1024


def require(condition, message):
    if not condition:
        raise ValueError(message)


def open_directory(name, parent=None):
    return os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)


def named(parent, name):
    return identity(os.stat(name, dir_fd=parent, follow_symlinks=False))


def names(fd, remaining):
    # scandir yields one entry at a time; do not materialize unbounded names.
    result = []
    with os.scandir(fd) as entries:
        for entry in entries:
            require(len(result) < remaining, "recovery evidence exceeds entry limit")
            name = entry.name
            require(name not in ("", ".", "..") and "/" not in name,
                    "invalid recovery evidence name")
            result.append(name)
    return sorted(result)


def read_leaf(parent, name, before, budget):
    fd = os.open(name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=parent)
    try:
        metadata = os.fstat(fd)
        require(stat.S_ISREG(metadata.st_mode) and metadata.st_nlink == 1,
                "unexpected recovery evidence file identity")
        require(identity(metadata) == before, "recovery evidence changed before read")
        require(0 <= metadata.st_size <= budget, "recovery evidence tree exceeds byte limit")
        digest = hashlib.sha256()
        remaining = metadata.st_size
        while remaining:
            block = os.read(fd, min(CHUNK, remaining))
            require(bool(block), "short recovery evidence read")
            digest.update(block)
            remaining -= len(block)
        require(not os.read(fd, 1), "recovery evidence grew during read")
        require(before == identity(os.fstat(fd)) == named(parent, name),
                "recovery evidence changed during read")
        return metadata.st_size, digest.digest()
    finally:
        os.close(fd)


class Inventory:
    def __init__(self, byte_limit):
        self.byte_limit = byte_limit
        self.total = 0
        self.records = {}

    def walk(self, fd, prefix=()):
        for name in names(fd, MAX_ENTRIES - len(self.records)):
            parts = prefix + (name,)
            relative = "/".join(parts)
            # Strict UTF-8 and bounded path depth/length; no surrogate aliases.
            raw = relative.encode("utf-8")
            require(len(parts) <= MAX_DEPTH and len(raw) <= MAX_PATH_BYTES,
                    "recovery evidence path exceeds limit")
            require(len(self.records) < MAX_ENTRIES, "recovery evidence exceeds entry limit")
            info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            before = identity(info)
            if stat.S_ISDIR(info.st_mode):
                child = open_directory(name, fd)
                try:
                    require(identity(os.fstat(child)) == before, "recovery directory changed")
                    self.records[parts] = (before, None)
                    self.walk(child, parts)
                    require(before == identity(os.fstat(child)) == named(fd, name),
                            "recovery directory changed")
                finally:
                    os.close(child)
            else:
                require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1,
                        "unexpected recovery evidence file identity")
                size, digest = read_leaf(fd, name, before, self.byte_limit - self.total)
                self.total += size
                self.records[parts] = (before, (size, digest))

    def recheck(self, fd, prefix=()):
        # Rewalk without rereading content, checking the exact inventory.
        expected = self.children.get(prefix, {})
        actual = names(fd, len(expected) + 1)
        require(set(actual) == set(expected), "recovery tree inventory changed")
        for name in actual:
            parts = prefix + (name,)
            before, content = expected[name]
            require(named(fd, name) == before, "previously inventoried evidence changed")
            if content is None:
                child = open_directory(name, fd)
                try:
                    require(identity(os.fstat(child)) == before, "recovery directory changed")
                    self.recheck(child, parts)
                    require(before == identity(os.fstat(child)) == named(fd, name),
                            "recovery directory changed")
                finally:
                    os.close(child)

    def finish(self, fd):
        self.children = {}
        for parts, record in self.records.items():
            self.children.setdefault(parts[:-1], {})[parts[-1]] = record
        self.recheck(fd)
        digest = hashlib.sha256()
        files = []
        # Preserve original sorted Path ordering, including empty directories.
        for parts, (_, content) in sorted(self.records.items()):
            relative = "/".join(parts)
            raw = relative.encode("utf-8")
            digest.update((b"D" if content is None else b"F") + len(raw).to_bytes(8, "big") + raw)
            if content is not None:
                size, leaf_digest = content
                digest.update(size.to_bytes(8, "big") + leaf_digest)
                files.append(relative)
        require(bool(files), "empty recovery evidence tree")
        return digest.hexdigest(), files


def inventory_digest(root, byte_limit):
    root = Path(root).absolute()
    fd = open_directory(root)
    try:
        before = identity(os.fstat(fd))
        inventory = Inventory(byte_limit)
        inventory.walk(fd)
        result = inventory.finish(fd)
        require(before == identity(os.fstat(fd)) == identity(root.lstat()),
                "recovery evidence root changed")
        return result
    finally:
        os.close(fd)
