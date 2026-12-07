"""Constrain canary health transport to loopback HTTP or pinned mutual TLS."""

import hashlib
import ipaddress
import os
import re
import ssl
import stat
import tempfile
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

from canary_release import require

MAX_CA_BYTES = 256 * 1024
MAX_CERT_BYTES = 64 * 1024
MAX_KEY_BYTES = 64 * 1024
SHA256 = re.compile(r"[0-9a-f]{64}\Z")
HEALTH_PATH = "/canary/healthz"


@dataclass(frozen=True)
class HealthTransport:
    """A validated health endpoint and the evidence identity it uses."""

    ssl_context: ssl.SSLContext | None
    receipt: dict


def is_loopback_host(hostname):
    if type(hostname) is not str or not hostname:
        return False
    if hostname.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(hostname).is_loopback
    except ValueError:
        return False


def parse_health_url(url):
    require(type(url) is str and len(url) <= 2048, "invalid health URL")
    parsed = urlsplit(url)
    try:
        port = parsed.port
    except ValueError as error:
        raise ValueError("invalid health URL port") from error
    require(
        parsed.scheme in ("http", "https")
        and parsed.hostname is not None
        and port is not None
        and 0 < port <= 65535
        and parsed.path == HEALTH_PATH
        and not parsed.query
        and not parsed.fragment
        and parsed.username is None
        and parsed.password is None,
        "health URL must have an explicit host/port and exact path without credentials or query",
    )
    require(
        parsed.hostname == parsed.hostname.lower()
        and parsed.hostname.isascii()
        and not parsed.hostname.endswith("."),
        "health URL hostname must be canonical lowercase ASCII without a trailing dot",
    )
    return parsed, port


def read_private_file(path, maximum, label):
    """Read one owner-only file and refuse links, path swaps and growth."""
    path = Path(path).absolute()
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    flags |= getattr(os, "O_CLOEXEC", 0)
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parent_before = os.fstat(directory)
        descriptor = os.open(path.name, flags, dir_fd=directory)
        try:
            before = os.fstat(descriptor)
            require(
                stat.S_ISREG(before.st_mode) and before.st_nlink == 1,
                f"{label} must be a singly linked regular file",
            )
            require(
                before.st_uid == os.getuid(),
                f"{label} must be owned by the collector user",
            )
            require(
                before.st_mode & 0o077 == 0,
                f"{label} permissions must be 0600 or stricter",
            )
            require(0 < before.st_size <= maximum, f"{label} is empty or oversized")
            content = bytearray()
            while len(content) <= maximum:
                block = os.read(descriptor, min(8192, maximum + 1 - len(content)))
                if not block:
                    break
                content.extend(block)
            after = os.fstat(descriptor)
            named = os.stat(path.name, dir_fd=directory, follow_symlinks=False)
            parent_after = os.fstat(directory)
            parent_named = os.stat(path.parent, follow_symlinks=False)

            def file_identity(item):
                return item.st_dev, item.st_ino, item.st_size, item.st_mtime_ns

            require(
                file_identity(before) == file_identity(after) == file_identity(named),
                f"{label} identity changed while it was read",
            )
            require(
                (parent_before.st_dev, parent_before.st_ino)
                == (parent_after.st_dev, parent_after.st_ino)
                and (parent_before.st_dev, parent_before.st_ino)
                == (parent_named.st_dev, parent_named.st_ino),
                f"{label} parent directory changed while it was read",
            )
            require(len(content) <= maximum, f"{label} is oversized")
            return bytes(content)
        finally:
            os.close(descriptor)
    finally:
        os.close(directory)


def _write_private(directory, name, content):
    path = Path(directory) / name
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        view = memoryview(content)
        while view:
            written = os.write(descriptor, view)
            require(written > 0, "could not write private TLS material")
            view = view[written:]
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    return path


def _mutual_tls_context(ca_bytes, certificate_bytes, key_bytes):
    """Load only the supplied CA and client identity; never system-wide trust."""
    try:
        ca_text = ca_bytes.decode("ascii")
        certificate_bytes.decode("ascii")
        key_bytes.decode("ascii")
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.check_hostname = True
        context.verify_mode = ssl.CERT_REQUIRED
        context.options |= getattr(ssl, "OP_NO_COMPRESSION", 0)
        context.load_verify_locations(cadata=ca_text)
        with tempfile.TemporaryDirectory(prefix="apexes-canary-mtls-") as temporary:
            os.chmod(temporary, 0o700)
            certificate_path = _write_private(
                temporary, "client-cert.pem", certificate_bytes
            )
            key_path = _write_private(temporary, "client-key.pem", key_bytes)
            context.load_cert_chain(certfile=certificate_path, keyfile=key_path)
        return context
    except (UnicodeError, OSError, ssl.SSLError, ValueError) as error:
        raise ValueError(
            "mutual TLS trust or client identity could not be loaded"
        ) from error


def prepare_transport(
    url, *, ca_file=None, ca_sha256=None, client_cert_file=None, client_key_file=None
):
    """Validate endpoint and construct an isolated TLS context when required.

    Plain HTTP is deliberately limited to loopback fixtures. HTTPS always
    requires an explicit SHA-256-pinned CA bundle and a client certificate/key.
    The returned receipt contains only public trust identities, never key bytes.
    """
    parsed, port = parse_health_url(url)
    supplied = (
        ca_file is not None,
        ca_sha256 is not None,
        client_cert_file is not None,
        client_key_file is not None,
    )
    if parsed.scheme == "http":
        require(
            is_loopback_host(parsed.hostname),
            "non-loopback health endpoints require mutual TLS HTTPS",
        )
        require(not any(supplied), "TLS credentials are not accepted for loopback HTTP")
        return HealthTransport(
            None,
            {
                "scheme": "http",
                "hostname": parsed.hostname,
                "port": port,
            },
        )

    require(
        all(supplied),
        "HTTPS health endpoints require a pinned CA and mutual TLS client identity",
    )
    require(
        type(ca_sha256) is str and SHA256.fullmatch(ca_sha256),
        "invalid pinned CA SHA-256",
    )
    ca_bytes = read_private_file(ca_file, MAX_CA_BYTES, "health CA bundle")
    certificate_bytes = read_private_file(
        client_cert_file, MAX_CERT_BYTES, "health client certificate"
    )
    key_bytes = read_private_file(
        client_key_file, MAX_KEY_BYTES, "health client private key"
    )
    actual_ca_sha256 = hashlib.sha256(ca_bytes).hexdigest()
    require(
        actual_ca_sha256 == ca_sha256, "health CA bundle digest does not match its pin"
    )
    context = _mutual_tls_context(ca_bytes, certificate_bytes, key_bytes)
    return HealthTransport(
        context,
        {
            "scheme": "https",
            "hostname": parsed.hostname,
            "port": port,
            "ca_sha256": actual_ca_sha256,
            "client_certificate_sha256": hashlib.sha256(certificate_bytes).hexdigest(),
            "tls_min_version": "1.2",
        },
    )
