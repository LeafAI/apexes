#!/usr/bin/env python3
"""Replay an independently selected signed OMS export with a pinned exporter.

Linux-only execution of a trusted, independently selected native exporter.
No trading credentials, database writes, exchange reconciliation or approval.
"""
import argparse
from contextlib import ExitStack, contextmanager
import hashlib
import fcntl
import os
from pathlib import Path
import selectors
import signal
import stat
import subprocess
import sys
import tempfile
import time

import attest_execution_export as attest
import canary_audit as audit

URL_ENV = "APEXES_EXECUTION_REPORT_POSTGRES_URL"
MAX_EXECUTABLE = 256 * 1024 * 1024
MAX_REPLAY_SECONDS = 120
CHUNK = 64 * 1024
require = audit.require


def executable_identity(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_uid,
            info.st_nlink, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


@contextmanager
def pinned_exporter(path, expected):
    """Execute a sealed copy of the selected bytes, not a re-resolved path."""
    require(sys.platform == "linux" and Path("/proc/self/fd").is_dir(),
            "descriptor execution requires Linux procfs")
    expected = audit.sha(expected)
    path = path.absolute()
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parent_before = audit.directory_identity(os.fstat(parent))
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                     dir_fd=parent)
        try:
            info = os.fstat(fd)
            require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1
                    and 0 < info.st_size <= MAX_EXECUTABLE
                    and info.st_uid in (0, os.geteuid())
                    and bool(info.st_mode & stat.S_IXUSR)
                    and not info.st_mode & (stat.S_IWGRP | stat.S_IWOTH | stat.S_ISUID | stat.S_ISGID),
                    "exporter must be a singly linked non-setid executable")
            before = executable_identity(info)

            def unchanged():
                require(before == executable_identity(os.fstat(fd)) ==
                        executable_identity(os.stat(path.name, dir_fd=parent, follow_symlinks=False)),
                        "selected exporter changed")
                require(parent_before == audit.directory_identity(os.fstat(parent)) ==
                        audit.directory_identity(os.stat(path.parent, follow_symlinks=False)),
                        "selected exporter directory changed")

            # A read-only descriptor pins the inode but does not prevent
            # in-place writes between digest verification and exec. Seal a
            # private bounded copy before the child receives any credentials.
            executable = os.memfd_create("apexes-report-exporter",
                                        os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING)
            try:
                os.fchmod(executable, 0o500)
                digest = hashlib.sha256()
                remaining = info.st_size
                while remaining:
                    data = os.read(fd, min(CHUNK, remaining))
                    require(bool(data), "short exporter read")
                    remaining -= len(data)
                    digest.update(data)
                    view = memoryview(data)
                    while view:
                        written = os.write(executable, view)
                        require(written > 0, "short exporter copy")
                        view = view[written:]
                require(not os.read(fd, 1) and digest.hexdigest() == expected,
                        "exporter digest mismatch")
                unchanged()
                seals = (fcntl.F_SEAL_WRITE | fcntl.F_SEAL_GROW |
                         fcntl.F_SEAL_SHRINK | fcntl.F_SEAL_SEAL)
                fcntl.fcntl(executable, fcntl.F_ADD_SEALS, seals)
                require(fcntl.fcntl(executable, fcntl.F_GET_SEALS) & seals == seals,
                        "exporter copy could not be sealed")
                os.lseek(executable, 0, os.SEEK_SET)
                try:
                    yield executable
                finally:
                    unchanged()
            finally:
                os.close(executable)
        finally:
            os.close(fd)
    finally:
        os.close(parent)


def child_environment(environment):
    url = environment.get(URL_ENV)
    require(type(url) is str and 0 < len(url) <= 8192 and "\x00" not in url,
            "restricted database URL missing or invalid")
    # Do not forward unrelated trading credentials, loader settings,
    # PostgreSQL defaults, proxies, or arbitrary runtime configuration.
    return {URL_ENV: url, "PATH": os.defpath, "LC_ALL": "C"}


def stop_group(process):
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    process.wait(timeout=5)


def bounded_export(fd, selection, environment, *, timeout=MAX_REPLAY_SECONDS,
                   maximum=attest.MAX_REPORT, mode=None):
    """Capture bounded stdout without buffering untrusted stderr or leaking URL."""
    require(0 < timeout <= MAX_REPLAY_SECONDS and 0 < maximum <= attest.MAX_REPORT,
            "invalid replay resource bound")
    require(mode in (None, "--trade-evidence"), "unsupported exporter mode")
    with tempfile.TemporaryDirectory(prefix="apexes-execution-replay-") as temporary:
        root = Path(temporary)
        selected = root / "selection.json"
        audit.write_exclusive(selected, selection)
        executable = f"/proc/self/fd/{fd}"
        deadline = time.monotonic() + timeout
        with subprocess.Popen(
                [executable, *([mode] if mode else []), str(selected)],
                executable=executable, pass_fds=(fd,),
                cwd=root, env=child_environment(environment), stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, start_new_session=True,
                close_fds=True) as process:
            result = bytearray()
            try:
                with selectors.DefaultSelector() as selector:
                    selector.register(process.stdout, selectors.EVENT_READ)
                    while True:
                        remaining = deadline - time.monotonic()
                        require(remaining > 0 and bool(selector.select(remaining)),
                                "restricted exporter timed out")
                        chunk = os.read(process.stdout.fileno(), min(CHUNK, maximum + 1 - len(result)))
                        if not chunk:
                            break
                        result.extend(chunk)
                        require(len(result) <= maximum, "restricted exporter output exceeds capacity")
                remaining = deadline - time.monotonic()
                require(remaining > 0, "restricted exporter timed out")
                code = process.wait(timeout=remaining)
            except BaseException:
                stop_group(process)
                raise
            require(code in (0, 2) and bool(result), "restricted exporter refused")
            return code, bytes(result)


def verify_replay(selection, retained, replayed, code):
    """Require exact typed values, including decimal strings and array order."""
    retained_statement = attest.validate_export(selection, retained)
    replay_statement = attest.validate_export(selection, replayed)
    require(code == retained_statement["reported_exit_code"] ==
            replay_statement["reported_exit_code"], "replay reconciliation status differs")
    require(audit.canonical(audit.parse(retained, attest.MAX_REPORT)) ==
            audit.canonical(audit.parse(replayed, attest.MAX_REPORT)),
            "replayed report differs from signed report")
    return {
        "replayed_report_sha256": attest.sha(replayed),
        "replayed_report_bytes": len(replayed),
        "exact_report_bytes_matched": retained == replayed,
        "typed_report_matched": True,
    }


def review(args, environment=None):
    environment = os.environ if environment is None else environment
    # Validate authorization and independently selected pins before invoking
    # any database-connected executable. Never use a report-provided URL.
    child_environment(environment)
    with ExitStack() as stack:
        def load(key, maximum, pin=None):
            raw, _ = stack.enter_context(audit.pinned_regular(getattr(args, key), maximum, pin))
            return raw

        selection = load("selection", attest.MAX_SELECTION, args.selection_sha256)
        retained = load("report", attest.MAX_REPORT, args.report_sha256)
        public = load("public_key", audit.MAX_PUBLIC_KEY)
        signature = load("signature", audit.SIGNATURE_BYTES)
        chosen = attest.selected(selection)
        require(chosen.get("expected_journal_sha256") is not None,
                "database replay requires independently selected journal digest")
        statement = attest.validate_export(selection, retained)
        verified = audit.verify_signature(attest.message(statement), public, signature,
                                          args.signer_key_sha256)
        fd = stack.enter_context(pinned_exporter(args.exporter, args.exporter_sha256))
        code, replayed = bounded_export(fd, selection, environment)
        replay = verify_replay(selection, retained, replayed, code)
        receipt = {
            "schema_version": 1,
            "kind": "selected_signed_execution_export_replay",
            "statement": statement,
            "signer_key_sha256": verified["reviewer_key_sha256"],
            "signature_sha256": verified["reviewer_signature_sha256"],
            "exporter_sha256": args.exporter_sha256,
            "signature_verified": True,
            "selected_exporter_replay_matched": True,
            **replay,
            "exporter_build_provenance_verified": False,
            "exchange_reconciliation_verified": False,
            "regulatory_certification": False,
        }
    # All descriptors have been rechecked before a receipt is published.
    audit.write_exclusive(args.output, audit.canonical(receipt))
    return receipt


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("selection", "report", "exporter"):
        parser.add_argument("--" + key, type=Path, required=True)
        parser.add_argument("--" + key + "-sha256", required=True)
    parser.add_argument("--public-key", type=Path, required=True)
    parser.add_argument("--signature", type=Path, required=True)
    parser.add_argument("--signer-key-sha256", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        receipt = review(args)
    except (ValueError, TypeError, KeyError, OSError, OverflowError, RecursionError,
            subprocess.SubprocessError):
        print("signed execution export replay refused", file=sys.stderr)
        return 1
    print(audit.canonical(receipt).decode("ascii"), end="")
    return receipt["statement"]["reported_exit_code"]


if __name__ == "__main__":
    sys.exit(main())
