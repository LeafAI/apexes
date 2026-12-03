#!/usr/bin/env python3
"""Disposable PostgreSQL base-backup and named point-in-time recovery drill."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
import time



def pg_literal(value):
    if "\x00" in value:
        raise ValueError("invalid PostgreSQL configuration value")
    return "'" + value.replace("'", "''") + "'"


MAX_TREE_BYTES = 512 * 1024 * 1024


def run(*args, input_text=None, timeout=60):
    result = subprocess.run(
        args, input=input_text, text=True, capture_output=True, timeout=timeout,
        env={"PATH": os.defpath, "LC_ALL": "C", "TZ": "UTC"}, check=False,
    )
    if result.returncode:
        detail = (result.stderr or result.stdout).strip().splitlines()[-8:]
        safe_detail = " | ".join(detail)[:2048]
        raise RuntimeError(f"{Path(args[0]).name} unexpected exit {result.returncode}: {safe_detail}")
    return result.stdout


def tree_digest(root):
    root = Path(root)
    if root.is_symlink() or not root.is_dir():
        raise ValueError("expected a private directory tree")
    digest = hashlib.sha256()
    files = []
    total_bytes = 0
    for path in sorted(root.rglob("*")):
        metadata = path.lstat()
        if stat.S_ISLNK(metadata.st_mode):
            raise ValueError("symbolic links are not accepted in recovery evidence")
        if stat.S_ISDIR(metadata.st_mode):
            relative = path.relative_to(root).as_posix().encode()
            digest.update(b"D" + len(relative).to_bytes(8, "big") + relative)
            continue
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_nlink != 1:
            raise ValueError("unexpected recovery evidence file identity")
        total_bytes += metadata.st_size
        if total_bytes > MAX_TREE_BYTES:
            raise ValueError("recovery evidence tree exceeds the byte limit")
        relative = path.relative_to(root).as_posix().encode()
        content_hash = hashlib.sha256()
        size = 0
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
        fd = os.open(path, flags)
        with os.fdopen(fd, "rb") as source:
            before = os.fstat(source.fileno())
            identity = (metadata.st_dev, metadata.st_ino, metadata.st_size, metadata.st_mtime_ns)
            if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1 or (
                before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns
            ) != identity:
                raise ValueError("recovery evidence file changed before read")
            while block := source.read(1024 * 1024):
                size += len(block)
                content_hash.update(block)
            after = os.fstat(source.fileno())
        if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (
            after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns
        ) or size != metadata.st_size:
            raise ValueError("recovery evidence changed during inventory")
        digest.update(b"F" + len(relative).to_bytes(8, "big"))
        digest.update(relative)
        digest.update(size.to_bytes(8, "big"))
        digest.update(content_hash.digest())
        files.append(relative.decode())
    if not files:
        raise ValueError("empty recovery evidence tree")
    return digest.hexdigest(), files


class PitrCluster:
    def __init__(self, root, binaries, name, archive):
        self.root = Path(root)
        self.binaries = Path(binaries)
        self.name = name
        self.data = self.root / name
        self.socket = self.root / (name + "-sock")
        self.archive = Path(archive)
        self.log = self.root / (name + ".log")

    def tool(self, name):
        return str(self.binaries / name)

    def __enter__(self):
        self.socket.mkdir(mode=0o700)
        run(self.tool("initdb"), "-D", str(self.data), "--auth=trust",
            "--no-locale", "--encoding=UTF8", "--username=qualification")
        command = (
            f"test ! -f {shlex.quote(str(self.archive / '%f'))} && "
            f"cp %p {shlex.quote(str(self.archive / '%f'))}"
        )
        with (self.data / "postgresql.conf").open("a") as config:
            config.write("\nlisten_addresses = ''\n")
            config.write(f"unix_socket_directories = {pg_literal(str(self.socket))}\n")
            config.write("unix_socket_permissions = 0700\n")
            config.write("wal_level = replica\nmax_wal_senders = 4\n")
            config.write("archive_mode = on\narchive_timeout = 1s\n")
            config.write(f"archive_command = {pg_literal(command)}\n")
        try:
            self.start()
        except BaseException:
            self.stop()
            raise
        return self

    def start(self):
        run(self.tool("pg_ctl"), "-D", str(self.data), "-l", str(self.log),
            "-w", "-t", "30", "start")

    def stop(self):
        if (self.data / "postmaster.pid").exists():
            run(self.tool("pg_ctl"), "-D", str(self.data), "-w", "-t", "30",
                "-m", "fast", "stop")

    def __exit__(self, *_):
        self.stop()

    def sql(self, statement):
        return run(self.tool("psql"), "-X", "-qAt", "-v", "ON_ERROR_STOP=1",
                   "-h", str(self.socket), "-U", "qualification", "-d", "postgres",
                   input_text=statement).strip()


def wait_for(path, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.is_file() and path.stat().st_size > 0:
            return
        time.sleep(0.1)
    raise RuntimeError("target WAL segment was not archived before deadline")


def wait_for_promotion(binaries, socket, timeout=30):
    """Wait for recovery_target_action=promote to finish before reading data."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            state = run(
                str(binaries / "psql"), "-X", "-qAt", "-h", str(socket),
                "-U", "qualification", "-d", "postgres",
                input_text="SELECT pg_is_in_recovery();",
            ).strip()
            if state == "f":
                return
        except RuntimeError:
            # The postmaster may be accepting/restarting connections while
            # it finishes recovery; retry until the bounded deadline.
            pass
        time.sleep(0.1)
    raise RuntimeError("PostgreSQL did not finish promotion before the deadline")


def recovery_matches_target(rows, in_recovery):
    """Check the promoted database contents and state at the named target.

    pg_last_wal_replay_lsn() is NULL after promotion on PostgreSQL versions
    that clear recovery state, so the named restore-point log is the LSN
    boundary evidence and the exact restored rows prove the cutoff.
    """
    expected = [[1, "base-backup"], [2, "before-target"]]
    return rows == expected and in_recovery == "f"


def qualify(binaries):
    if os.geteuid() == 0:
        raise RuntimeError("run as an unprivileged user, never root")
    binaries = Path(binaries).resolve(strict=True)
    for name in ("initdb", "pg_ctl", "pg_basebackup", "pg_verifybackup", "psql", "postgres"):
        if not (binaries / name).is_file():
            raise RuntimeError("required PostgreSQL binary missing")
    with tempfile.TemporaryDirectory(prefix="apexes-pitr-") as directory:
        root = Path(directory)
        archive = root / "wal-archive"
        archive.mkdir(mode=0o700)
        base = root / "base-backup"
        restore_data = root / "restored-data"
        restore_socket = root / "restore-sock"
        source = PitrCluster(root, binaries, "source", archive)
        with source:
            source.sql("CREATE TABLE pitr_probe(sequence bigint PRIMARY KEY, payload text NOT NULL);")
            source.sql("INSERT INTO pitr_probe VALUES (1,'base-backup');")
            run(source.tool("pg_basebackup"), "-D", str(base), "-F", "plain",
                "-X", "stream", "-c", "fast", "-d",
                f"host={source.socket} user=qualification dbname=postgres")
            run(source.tool("pg_verifybackup"), "--exit-on-error", str(base))
            source.sql("INSERT INTO pitr_probe VALUES (2,'before-target');")
            target_lsn = source.sql("SELECT pg_create_restore_point('apexes_pitr_target');")
            target_segment = source.sql(f"SELECT pg_walfile_name('{target_lsn}'::pg_lsn);")
            source.sql("INSERT INTO pitr_probe VALUES (3,'after-target'); SELECT pg_switch_wal();")
            wait_for(archive / target_segment)
            archived_count = int(source.sql("SELECT archived_count FROM pg_stat_archiver;"))
            wal_settings = source.sql("SELECT current_setting('wal_level') || ',' || current_setting('archive_mode') || ',' || current_setting('full_page_writes');")
            if archived_count < 1 or wal_settings != "replica,on,on":
                raise RuntimeError("PostgreSQL WAL archive settings or archiver evidence are invalid")
        base_digest, base_files = tree_digest(base)
        wal_digest, wal_files = tree_digest(archive)
        if target_segment not in wal_files:
            raise RuntimeError("named recovery point WAL segment is absent from archive")
        shutil.copytree(base, restore_data)
        restore_socket.mkdir(mode=0o700)
        restore_command = f"cp {shlex.quote(str(archive / '%f'))} %p"
        with (restore_data / "postgresql.auto.conf").open("a") as config:
            config.write("\nlisten_addresses = ''\n")
            config.write(f"unix_socket_directories = {pg_literal(str(restore_socket))}\n")
            config.write("unix_socket_permissions = 0700\narchive_mode = off\n")
            config.write(f"restore_command = {pg_literal(restore_command)}\n")
            config.write("recovery_target_name = 'apexes_pitr_target'\n")
            config.write("recovery_target_action = 'promote'\n")
            config.write("recovery_target_inclusive = on\n")
        (restore_data / "recovery.signal").write_bytes(b"")
        restore_log = root / "restore.log"
        started = time.monotonic()
        try:
            run(str(binaries / "pg_ctl"), "-D", str(restore_data), "-l", str(restore_log),
                "-w", "-t", "30", "start")
            recovery_startup_ms = round((time.monotonic() - started) * 1000, 3)
            wait_for_promotion(binaries, restore_socket)
            rows = json.loads(run(str(binaries / "psql"), "-X", "-qAt", "-v",
                "ON_ERROR_STOP=1", "-h", str(restore_socket), "-U", "qualification",
                "-d", "postgres", input_text=(
                    "SELECT coalesce(json_agg(json_build_array(sequence,payload) "
                    "ORDER BY sequence),'[]')::text FROM pitr_probe;")))
            in_recovery = run(str(binaries / "psql"), "-X", "-qAt", "-h",
                str(restore_socket), "-U", "qualification", "-d", "postgres",
                input_text="SELECT pg_is_in_recovery();").strip()
            replay_lsn = run(str(binaries / "psql"), "-X", "-qAt", "-h",
                str(restore_socket), "-U", "qualification", "-d", "postgres",
                input_text="SELECT coalesce(pg_last_wal_replay_lsn()::text,'');").strip()
            log = restore_log.read_text(errors="replace")
            if not recovery_matches_target(rows, in_recovery):
                raise RuntimeError(
                    "PITR result does not match the exact named recovery point: "
                    f"rows={rows!r}, in_recovery={in_recovery!r}, "
                    f"replay_lsn={replay_lsn!r}, target_lsn={target_lsn!r}"
                )
            if 'recovery stopping at restore point "apexes_pitr_target"' not in log:
                raise RuntimeError("PostgreSQL did not report reaching the requested restore point")
            return {
                "kind": "synthetic_postgres_named_pitr",
                "postgres": run(str(binaries / "postgres"), "--version").strip(),
                "base_backup_sha256": base_digest,
                "base_backup_file_count": len(base_files),
                "wal_archive_sha256": wal_digest,
                "wal_archive_file_count": len(wal_files),
                "archived_wal_segment_count": archived_count,
                "base_backup_manifest_verified": True,
                "wal_level": "replica",
                "archive_mode": "on",
                "target_wal_segment": target_segment,
                "target_lsn": target_lsn,
                "recovery_target_name": "apexes_pitr_target",
                "recovery_target_reached": True,
                "restored_rows": len(rows),
                "post_target_commit_excluded": True,
                "replay_lsn_after_promotion": replay_lsn or None,
                "synthetic_restore_startup_ms": recovery_startup_ms,
                "deployment_rpo_qualified": False,
                "deployment_rto_qualified": False,
            }
        finally:
            if (restore_data / "postmaster.pid").exists():
                run(str(binaries / "pg_ctl"), "-D", str(restore_data), "-w", "-t", "30",
                    "-m", "fast", "stop")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bindir", type=Path, required=True)
    args = parser.parse_args()
    try:
        print(json.dumps(qualify(args.pg_bindir), indent=2, sort_keys=True))
    except (RuntimeError, OSError, subprocess.TimeoutExpired, ValueError) as error:
        print(f"Isolated PostgreSQL PITR drill failed: {type(error).__name__}: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
