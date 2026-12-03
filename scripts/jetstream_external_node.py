#!/usr/bin/env python3
"""Start a generated qualification broker in its private, dedicated directory."""
import argparse
import fcntl
import json
import os
import pathlib
import re
import stat
import signal
import subprocess
import tempfile

from jetstream_external_bundle import NODES, ROLES, node_config, private_write, validate_manifest
from jetstream_tls_cluster import ACCOUNTS


def private_directory(path):
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError("qualification directory must be owner-only and not a symlink")


def read_file(path, limit=65536, *, private=True):
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError as error:
        raise ValueError("cannot open qualification file") from error
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                or (private and info.st_mode & 0o077) or info.st_nlink != 1
                or not 0 < info.st_size <= limit):
            raise ValueError("invalid qualification file")
        with os.fdopen(fd, "rb", closefd=False) as stream:
            data = stream.read(limit + 1)
        after = os.fstat(fd)
        if (len(data) != info.st_size or after.st_size != info.st_size
                or after.st_mtime_ns != info.st_mtime_ns
                or after.st_ctime_ns != info.st_ctime_ns):
            raise ValueError("qualification file changed during read")
        return data.decode("utf-8")
    finally:
        os.close(fd)


def private_file(path, limit=65536):
    return read_file(path, limit)


def unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate qualification JSON field")
        result[key] = value
    return result


def load_bundle(root):
    private_directory(root)
    manifest = validate_manifest(json.loads(private_file(root / "manifest.json"), object_pairs_hook=unique_pairs))
    credentials = json.loads(private_file(root / "credentials.json"), object_pairs_hook=unique_pairs)
    if (not isinstance(credentials, dict) or set(credentials) != set(ROLES)
            or any(not isinstance(value, str) or not re.fullmatch("[0-9a-f]{64}", value)
                   for value in credentials.values())
            or len(set(credentials.values())) != len(ROLES)):
        raise ValueError("invalid generated qualification credentials")
    private_file(root / "ca.pem")
    return manifest, credentials


def verify_certificate(root, address):
    # Verify one private snapshot; the caller must keep the original bundle
    # immutable until NATS has opened its own configuration and key files.
    inputs = {"ca.pem": private_file(root / "ca.pem"),
              "node.key": private_file(root / "node.key"),
              "node.pem": read_file(root / "node.pem", private=False)}
    for name in ("ca.pem", "node.pem"):
        if not re.fullmatch(r"\s*-----BEGIN CERTIFICATE-----\s+[A-Za-z0-9+/=\r\n]+-----END CERTIFICATE-----\s*", inputs[name]):
            raise ValueError("expected single qualification certificate")
    with tempfile.TemporaryDirectory(prefix="apexes-node-pki-") as directory:
        snapshot = pathlib.Path(directory)
        for name, data in inputs.items():
            private_write(snapshot / name, data)
        def run(*args):
            result = subprocess.run(["openssl", *args], cwd=snapshot,
                                    stdin=subprocess.DEVNULL, capture_output=True, timeout=10)
            if result.returncode:
                raise ValueError("qualification certificate verification failed")
            return result.stdout
        for purpose in ("sslserver", "sslclient"):
            run("verify", "-CAfile", "ca.pem", "-no-CApath", "-no-CAstore",
                "-purpose", purpose, "-verify_ip", address, "-x509_strict", "node.pem")
        san = run("x509", "-in", "node.pem", "-noout", "-ext", "subjectAltName")
        if san.decode("ascii").splitlines()[-1].strip() != "IP Address:" + address:
            raise ValueError("qualification certificate IP SAN mismatch")
        eku = run("x509", "-in", "node.pem", "-noout", "-ext", "extendedKeyUsage")
        if set(eku.decode("ascii").splitlines()[-1].strip().split(", ")) != {
                "TLS Web Server Authentication", "TLS Web Client Authentication"}:
            raise ValueError("qualification certificate purpose mismatch")
        if run("x509", "-in", "node.pem", "-noout", "-pubkey") != run(
                "pkey", "-in", "node.key", "-passin", "pass:", "-pubout"):
            raise ValueError("qualification certificate key mismatch")


def validate_node(root, name):
    manifest, credentials = load_bundle(root)
    if private_file(root / "nats.conf") != node_config(manifest, name):
        raise ValueError("broker configuration differs from generated configuration")
    if private_file(root / "accounts.conf") != ACCOUNTS.read_text():
        raise ValueError("account permissions differ from checked-in configuration")
    verify_certificate(root, manifest["nodes"][name])
    return manifest, credentials


def acquire_node_lock(root):
    path = root / "node.lock"
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                or stat.S_IMODE(info.st_mode) != 0o600 or info.st_nlink != 1):
            raise ValueError("invalid qualification lock")
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        check_lock_path(root, fd)
        return fd
    except BaseException:
        os.close(fd)
        raise


def check_lock_path(root, fd):
    info = os.fstat(fd)
    named = (root / "node.lock").lstat()
    if (not stat.S_ISREG(named.st_mode) or info.st_nlink != 1
            or named.st_nlink != 1 or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) != 0o600
            or (info.st_dev, info.st_ino) != (named.st_dev, named.st_ino)):
        raise ValueError("qualification lock identity changed")


def supervise_broker(root, binary, env, lock):
    # Keep a parent-held lock even if NATS closes inherited descriptors.
    # A separate child session avoids duplicate terminal signal delivery.
    pending = []
    child = None

    def forward(signum, _frame):
        if child is None:
            pending.append(signum)
        elif child.poll() is None:
            try:
                child.send_signal(signum)
            except ProcessLookupError:
                pass

    handlers = {}
    try:
        for signum in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            handlers[signum] = signal.signal(signum, forward)
        check_lock_path(root, lock)
        if pending:
            return 128 + pending[0]
        child = subprocess.Popen([binary, "-c", "nats.conf"], cwd=root, env=env,
                                 pass_fds=(lock,), start_new_session=True, umask=0o077)
        for signum in pending:
            forward(signum, None)
        status = child.wait()
        return status if status >= 0 else 128 - status
    finally:
        try:
            if child is not None and child.poll() is None:
                child.terminate()
                child.wait()
        finally:
            for signum, handler in handlers.items():
                signal.signal(signum, handler)


def launch(root, name, binary, restart, check):
    manifest, credentials = validate_node(root, name)
    version = subprocess.check_output([binary, "-v"], text=True, timeout=5).strip()
    if version != "nats-server: v2.15.3":
        raise ValueError("qualification requires pinned NATS 2.15.3")
    env = {"PATH": os.defpath, "LANG": "C", **credentials}
    subprocess.run([binary, "-t", "-c", "nats.conf"], cwd=root, env=env,
                   check=True, timeout=10, stdout=subprocess.DEVNULL,
                   stderr=subprocess.DEVNULL)
    if check:
        return
    if os.getuid() == 0:
        raise ValueError("run dedicated broker as an unprivileged user")
    lock = acquire_node_lock(root)
    try:
        marker = root / "started.json"
        store = root / "store"
        identity = {"run": manifest["run"], "node": name}
        if restart:
            if json.loads(private_file(marker), object_pairs_hook=unique_pairs) != identity:
                raise ValueError("restart requires matching started marker")
            private_directory(store)
        else:
            if os.path.lexists(store) or os.path.lexists(marker):
                raise ValueError("first launch refuses existing store or marker")
            store.mkdir(mode=0o700)
            private_write(marker, json.dumps(identity))
        check_lock_path(root, lock)
        return supervise_broker(root, binary, env, lock)
    finally:
        os.close(lock)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=pathlib.Path, required=True)
    parser.add_argument("--node", choices=NODES, required=True)
    parser.add_argument("--nats-server", type=pathlib.Path, required=True)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--restart", action="store_true")
    mode.add_argument("--check", action="store_true")
    args = parser.parse_args()
    return launch(args.directory.absolute(), args.node, str(args.nats_server.resolve(strict=True)),
           args.restart, args.check)


if __name__ == "__main__":
    raise SystemExit(main())
