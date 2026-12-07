"""Private bounded retention of the exact selected fleet receipt.

An archive is explicitly opted into: it contains sensitive monetary values,
unlike the incident journal. The caller owns and controls its ancestors.
No keys, endpoint credentials or certificate files are written.
"""
from contextlib import contextmanager
import hashlib
import os
from pathlib import Path
import re
import stat

import canary_audit as audit
import collect_fleet_observations as fleet

MAX_RECEIPT = 256 * 1024
MAX_FILES = 4096
MAX_ARCHIVE_BYTES = 512 * 1024 * 1024
NAME = re.compile(r"[0-9a-f]{64}\.json")
require = audit.require


def digest(data):
    return hashlib.sha256(data).hexdigest()


def validate(raw, selected, pin, completed_ns):
    """Reproduce the complete rollup, including totals and selected transport.

    The existing collector suppresses stale/unpriced money before emitting a
    receipt. Thus this is a check of that emitted projection, not a claim
    about the original wire response or about any omitted observation.
    """
    value = audit.parse(raw, MAX_RECEIPT)
    require(type(value) is dict and value.get("config_sha256") == audit.sha(pin),
            "receipt selection differs")
    require(type(completed_ns) is int and 0 < completed_ns < 2**63,
            "invalid receipt observation boundary")
    sessions = value["sessions"]
    require(type(sessions) is list and len(sessions) == len(selected),
            "receipt scope differs")
    observations = []
    for item, expected in zip(sessions, selected, strict=True):
        require(type(item) is dict and all(item.get(k) == expected[k]
                for k in ("session_id", "mode", "network")), "receipt identity differs")
        row = item["observation"]
        if row is not None:
            fleet.validate_observation(row, expected, completed_ns)
        observations.append(row)
    regenerated = fleet.build_receipt(selected, observations, completed_ns, pin)
    require(raw == audit.canonical(regenerated), "receipt rollup differs")
    return regenerated


def private_file(info):
    require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid()
            and info.st_nlink == 1 and stat.S_IMODE(info.st_mode) == 0o600
            and 0 < info.st_size <= MAX_RECEIPT, "unsafe archived receipt")


class Archive:
    def __init__(self, directory, fd):
        self.directory = directory
        self.fd = fd
        self.identity = audit.directory_identity(os.fstat(fd))

    def check_directory(self):
        require(self.identity == audit.directory_identity(os.fstat(self.fd))
                == audit.directory_identity(self.directory.lstat()),
                "receipt archive directory changed")

    def capacity(self, *, additional=0):
        self.check_directory()
        count, size = 0, 0
        with os.scandir(self.fd) as entries:
            for entry in entries:
                count += 1
                require(count <= MAX_FILES and NAME.fullmatch(entry.name) is not None,
                        "invalid archive entry or file capacity")
                info = entry.stat(follow_symlinks=False)
                private_file(info)
                size += info.st_size
                require(size <= MAX_ARCHIVE_BYTES, "receipt archive capacity exceeded")
        if additional:
            require(count < MAX_FILES and size + additional <= MAX_ARCHIVE_BYTES,
                    "receipt archive full")
        self.check_directory()
        return count

    def read(self, pin, *, sync=False):
        name = audit.sha(pin) + ".json"
        self.check_directory()
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=self.fd)
        try:
            before = os.fstat(fd)
            private_file(before)
            with os.fdopen(fd, "rb", closefd=False) as stream:
                data = stream.read(MAX_RECEIPT + 1)
            require(len(data) == before.st_size and digest(data) == pin,
                    "archived receipt digest differs")
            require(audit.file_identity(before) == audit.file_identity(os.fstat(fd))
                    == audit.file_identity(os.stat(name, dir_fd=self.fd, follow_symlinks=False)),
                    "archived receipt changed")
            if sync:
                os.fsync(fd)
                os.fsync(self.fd)
            self.check_directory()
            return data
        finally:
            os.close(fd)

    def retain(self, data):
        require(type(data) is bytes and 0 < len(data) <= MAX_RECEIPT,
                "receipt archive payload outside bounds")
        pin = digest(data)
        name = pin + ".json"
        # An already retained identical receipt is idempotent. It may
        # belong to an earlier sweep or be an orphan after a failed commit.
        # A damaged destination is never overwritten.
        try:
            existing = self.read(pin, sync=True)
        except FileNotFoundError:
            existing = None
        if existing is not None:
            require(existing == data, "existing receipt differs")
            return pin
        self.capacity(additional=len(data))
        fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                     0o600, dir_fd=self.fd)
        try:
            with os.fdopen(fd, "wb", closefd=False) as stream:
                stream.write(data)
                stream.flush()
                os.fsync(fd)
            private_file(os.fstat(fd))
            require(os.fstat(fd).st_size == len(data), "short archived receipt")
        finally:
            os.close(fd)
        os.fsync(self.fd)
        require(self.read(pin) == data, "archived receipt changed after publication")
        return pin


@contextmanager
def open_archive(path):
    directory = Path(path).absolute()
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid()
                and not info.st_mode & 0o077, "private receipt archive required")
        archive = Archive(directory, fd)
        archive.check_directory()
        yield archive
        archive.check_directory()
    finally:
        os.close(fd)
