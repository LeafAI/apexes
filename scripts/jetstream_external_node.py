#!/usr/bin/env python3
"""Start a generated qualification broker in its private, dedicated directory."""
import argparse
import fcntl
import json
import os
import pathlib
import re
import stat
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


def validate_node(root, name):
    manifest, credentials = load_bundle(root)
    if private_file(root / "nats.conf") != node_config(manifest, name):
        raise ValueError("broker configuration differs from generated configuration")
    if private_file(root / "accounts.conf") != ACCOUNTS.read_text():
        raise ValueError("account permissions differ from checked-in configuration")
    private_file(root / "node.key")
    # Leaf certificates are public; directory still restricts access.
    cert = root / "node.pem"
    if cert.is_symlink() or not cert.is_file():
        raise ValueError("missing node certificate")
    return manifest, credentials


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
    lock = os.open(root / "node.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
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
        # Hold the exclusive lock over exec and the lifetime of the broker.
        os.set_inheritable(lock, True)
        os.chdir(root)
        os.umask(0o077)
        os.execve(binary, [binary, "-c", "nats.conf"], env)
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
    launch(args.directory.absolute(), args.node, str(args.nats_server.resolve(strict=True)),
           args.restart, args.check)


if __name__ == "__main__":
    main()
