"""Explicit private-CA and client-certificate selection for fleet observations."""
from contextlib import ExitStack
import os
from pathlib import Path
import ssl
import stat
import tempfile

import attest_execution_export as attestation
import canary_audit as audit

MAX_BUNDLE = 256 * 1024
require = audit.require


def path(value):
    require(type(value) is str and 0 < len(value) <= 2048
            and not any(ord(c) < 32 or ord(c) == 127 for c in value),
            "invalid TLS file path")
    result = Path(value)
    require(result.is_absolute() and ".." not in result.parts, "TLS files must be absolute")
    return result


def bundle_selection(value):
    attestation.exact_fields(value, ("server_ca", "client_cert", "client_key"))
    for name in ("server_ca", "client_cert"):
        selected = value[name]
        attestation.exact_fields(selected, ("path", "sha256"))
        path(selected["path"])
        audit.sha(selected["sha256"])
    path(value["client_key"])


def private_parent(file):
    parent = file.parent.lstat()
    require(stat.S_ISDIR(parent.st_mode) and parent.st_uid == os.geteuid()
            and parent.st_mode & 0o077 == 0, "TLS file parent must be private")


def read_bundle(stack, file, pin=None, secret=False):
    private_parent(file)
    raw, info = stack.enter_context(audit.pinned_regular(file, MAX_BUNDLE, pin))
    require(info.st_uid == os.geteuid() and info.st_mode & 0o022 == 0,
            "TLS file owner or permissions refused")
    if secret:
        require(stat.S_IMODE(info.st_mode) in (0o400, 0o600), "TLS key permissions refused")
    private_parent(file)
    return raw


def context(selection):
    """Admit all exact selected bytes before creating a network client.

    Python SSL needs filenames for load_cert_chain. Use a private short-lived
    snapshot of the admitted bytes rather than reopening mutable source paths.
    The source key is never printed, and copies are unlinked before return.
    """
    bundle_selection(selection)
    ca, cert = selection["server_ca"], selection["client_cert"]
    with ExitStack() as stack:
        ca_bytes = read_bundle(stack, path(ca["path"]), ca["sha256"])
        cert_bytes = read_bundle(stack, path(cert["path"]), cert["sha256"])
        key_bytes = read_bundle(stack, path(selection["client_key"]), secret=True)
        result = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        result.minimum_version = ssl.TLSVersion.TLSv1_2
        # No ambient system trust, proxy, client identity, or key logging.
        # Hostname checking and CERT_REQUIRED remain mandatory.
        result.load_verify_locations(cadata=ca_bytes.decode("ascii"))
        with tempfile.TemporaryDirectory(prefix="apexes-fleet-tls-") as directory:
            root = Path(directory)
            cert_path, key_path = root / "cert.pem", root / "key.pem"
            audit.write_exclusive(cert_path, cert_bytes)
            audit.write_exclusive(key_path, key_bytes)
            # A protected key must refuse rather than prompt or look elsewhere.
            result.load_cert_chain(cert_path, key_path, password=lambda: "")
    return result


def default_context():
    """Ordinary HTTPS retains system roots, without SSLKEYLOGFILE inheritance."""
    result = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    result.minimum_version = ssl.TLSVersion.TLSv1_2
    result.load_default_certs(ssl.Purpose.SERVER_AUTH)
    return result
