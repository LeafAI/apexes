"""Pinned native archive hashing and exclusive synthetic evidence retention."""
from contextlib import contextmanager
import hashlib
import os
from pathlib import Path
import stat

from production_release_gate import identity, open_directory, read_regular

MAX_ARCHIVE = 64 * 1024 * 1024


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


class Archive:
    def __init__(self, path, parent, fd):
        self.path = path
        self.parent = parent
        self.fd = fd
        self.before = identity(os.fstat(fd))
        self.parent_before = identity(os.fstat(parent))

    def check(self):
        require(self.before == identity(os.fstat(self.fd)) ==
                identity(os.stat(self.path.name, dir_fd=self.parent, follow_symlinks=False)),
                'native archive identity changed')
        require(self.parent_before == identity(os.fstat(self.parent)) == identity(self.path.parent.lstat()),
                'native archive parent changed')

    def read(self, consume, limit=MAX_ARCHIVE):
        self.check()
        require(stat.S_ISREG(self.before[2]) and self.before[3] == 1
                and 0 < self.before[4] <= limit, "invalid archive file identity or size")
        os.lseek(self.fd, 0, os.SEEK_SET)
        read_regular(self.fd, limit, consume)
        self.check()

    def digest(self, limit=MAX_ARCHIVE):
        h = hashlib.sha256()
        self.read(h.update, limit)
        return self.before[4], h.hexdigest()


@contextmanager
def pinned_archive(path):
    path = Path(path).absolute()
    parent = open_directory(path.parent)
    try:
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        try:
            archive = Archive(path, parent, fd)
            archive.check()
            yield archive
            archive.check()
        finally:
            os.close(fd)
    finally:
        os.close(parent)


def retain_archive(archive, destination, expected):
    """Copy only the pinned synthetic archive; never replace a destination."""
    destination = Path(destination).absolute()
    parent = open_directory(destination.parent)
    try:
        # A different directory keeps the source parent's observed identity
        # stable throughout exclusive publication and final source checks.
        require(identity(os.fstat(parent))[:2] != archive.parent_before[:2],
                'archive retention needs a separate output directory')
        fd = os.open(destination.name, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                     0o600, dir_fd=parent)
        try:
            with os.fdopen(fd, 'wb', closefd=False) as output:
                archive.read(output.write)
                output.flush()
            os.fsync(fd)
            meta = os.fstat(fd)
            require(meta.st_uid == os.geteuid() and stat.S_IMODE(meta.st_mode) == 0o600,
                    'retained archive must be private')
            before = identity(meta)
            parent_before = identity(os.fstat(parent))
            os.lseek(fd, 0, os.SEEK_SET)
            digest = hashlib.sha256()
            read_regular(fd, MAX_ARCHIVE, digest.update)
            require((meta.st_size, digest.hexdigest()) == expected, 'retained archive differs from source')
            os.fsync(parent)
            require(before == identity(os.fstat(fd)) ==
                    identity(os.stat(destination.name, dir_fd=parent, follow_symlinks=False)),
                    'retained archive identity changed')
            require(parent_before == identity(os.fstat(parent)) == identity(destination.parent.lstat()),
                    'retained archive parent changed')
            archive.check()
        finally:
            os.close(fd)
    finally:
        os.close(parent)
