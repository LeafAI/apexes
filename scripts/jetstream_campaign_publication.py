"""Publish a verified, bounded evidence directory without replacing a destination.

The parent directory is operator-controlled. Descriptor-relative operations
prevent accidental redirection of writes/cleanup after a parent path changes.
This is not an adversarial same-UID sandbox, or a power-loss durability claim.
"""
from contextlib import contextmanager
import ctypes
import errno
import os
from pathlib import Path
import secrets
import stat
import sys

from depth_evidence_pinning import component, require
from production_release_gate import open_directory

STAGING_PREFIX = ".jetstream-outage-staging-"
ALPACA_STAGING_PREFIX = ".alpaca-collection-staging-"
MAX_ATTEMPTS = 16


def inode(info):
    return info.st_dev, info.st_ino


def fingerprint(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_nlink,
            info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def stat_at(fd, name):
    return os.stat(name, dir_fd=fd, follow_symlinks=False)


def absent(fd, name):
    try:
        stat_at(fd, name)
    except FileNotFoundError:
        return
    raise FileExistsError(errno.EEXIST, "campaign destination exists")


def rename_noreplace(parent_fd, source, target):
    """Never fall back to a replacing rename or a check-then-rename."""
    libc = ctypes.CDLL(None, use_errno=True)
    args = (parent_fd, os.fsencode(source), parent_fd, os.fsencode(target))
    if sys.platform.startswith("linux"):
        name, flag = "renameat2", 1  # RENAME_NOREPLACE
    elif sys.platform == "darwin":
        name, flag = "renameatx_np", 4  # RENAME_EXCL
    else:
        raise OSError(errno.ENOTSUP, "exclusive directory rename unavailable")
    function = getattr(libc, name, None)
    if function is None:
        raise OSError(errno.ENOTSUP, "exclusive directory rename unavailable")
    function.argtypes = (ctypes.c_int, ctypes.c_char_p, ctypes.c_int,
                         ctypes.c_char_p, ctypes.c_uint)
    function.restype = ctypes.c_int
    if function(*args, flag) != 0:
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code))


class Publication:
    def __init__(self, parent, parent_fd, target, staging, staging_fd):
        self.parent = parent
        self.parent_fd = parent_fd
        self.target = target
        self.staging = staging
        self.fd = staging_fd
        self.parent_id = inode(os.fstat(parent_fd))
        self.staging_id = inode(os.fstat(staging_fd))
        self.files = {}
        self.sealed = {}
        self.published = False

    @property
    def path(self):
        return self.parent / self.staging

    def check_parent(self):
        require(inode(os.stat(self.parent, follow_symlinks=False)) == self.parent_id,
                "campaign parent changed")

    def check_staging(self):
        self.check_parent()
        require(inode(stat_at(self.parent_fd, self.staging)) == self.staging_id,
                "campaign staging directory changed")

    def check_inventory(self):
        self.check_staging()
        require(set(os.listdir(self.fd)) == set(self.files),
                "unexpected campaign staging inventory")
        require(set(self.sealed) == set(self.files), "unsealed staging file")
        for name, expected in self.files.items():
            info = stat_at(self.fd, name)
            require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1
                    and inode(info) == expected
                    and fingerprint(info) == self.sealed[name],
                    "campaign staging file changed")

    def write(self, name, raw):
        component(name)
        self.check_staging()
        require(type(raw) is bytes and raw, "empty campaign evidence")
        require(name not in self.files, "repeated campaign evidence name")
        fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                     0o600, dir_fd=self.fd)
        try:
            self.files[name] = inode(os.fstat(fd))
            with os.fdopen(fd, "wb", closefd=False) as stream:
                stream.write(raw)
                stream.flush()
                os.fsync(fd)
                self.sealed[name] = fingerprint(os.fstat(fd))
        finally:
            os.close(fd)
        self.check_inventory()

    def publish(self):
        self.check_inventory()
        absent(self.parent_fd, self.target)
        os.fsync(self.fd)
        self.check_inventory()
        # The final syscall itself excludes collisions, even after the check.
        rename_noreplace(self.parent_fd, self.staging, self.target)
        self.published = True
        # A failure after rename is reported, but never deletes published
        # evidence: callers can independently review it by its expected digest.
        os.fsync(self.parent_fd)
        self.check_parent()
        require(inode(stat_at(self.parent_fd, self.target)) == self.staging_id,
                "published campaign directory changed")

    def cleanup(self):
        if self.published:
            return
        # Never recursively remove a path that may have been replaced. Remove
        # only files created by this instance and only the owned staging inode.
        try:
            current = stat_at(self.parent_fd, self.staging)
        except FileNotFoundError:
            return
        if inode(current) != self.staging_id:
            return
        for name, expected in self.files.items():
            try:
                info = stat_at(self.fd, name)
            except FileNotFoundError:
                continue
            if stat.S_ISREG(info.st_mode) and inode(info) == expected:
                os.unlink(name, dir_fd=self.fd)
        # Unknown files are not ours. Leave the directory rather than delete
        # unrelated data or hide the original failure.
        if not os.listdir(self.fd):
            if inode(stat_at(self.parent_fd, self.staging)) == self.staging_id:
                os.rmdir(self.staging, dir_fd=self.parent_fd)


@contextmanager
def publication(destination, *, staging_prefix=STAGING_PREFIX):
    path = Path(destination).absolute()
    target = component(path.name)
    require(staging_prefix in (STAGING_PREFIX, ALPACA_STAGING_PREFIX), "invalid staging prefix")
    require(not target.startswith((STAGING_PREFIX, ALPACA_STAGING_PREFIX)),
            "reserved campaign destination")
    parent = path.parent
    parent_fd = open_directory(parent)
    try:
        absent(parent_fd, target)
        for _ in range(MAX_ATTEMPTS):
            staging = staging_prefix + secrets.token_hex(16)
            try:
                os.mkdir(staging, mode=0o700, dir_fd=parent_fd)
                break
            except FileExistsError:
                continue
        else:
            raise FileExistsError("cannot allocate campaign staging directory")
        try:
            staging_fd = open_directory(staging, dir_fd=parent_fd)
        except BaseException:
            # Do not remove an unverified inode after a failed open.
            raise
        try:
            transaction = Publication(parent, parent_fd, target, staging, staging_fd)
            try:
                transaction.check_staging()
                yield transaction
            finally:
                transaction.cleanup()
        finally:
            os.close(staging_fd)
    finally:
        os.close(parent_fd)
