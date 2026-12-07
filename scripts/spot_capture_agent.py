"""Bounded, pinned Ed25519 SSH-agent signing for read-only Spot capture."""
import base64
import hashlib
import os
from pathlib import Path
import socket
import stat
import struct
import subprocess
import time

import canary_audit as audit

require = audit.require
ALGORITHM = b"ssh-ed25519"
MAX_FRAME = 256 * 1024
MAX_IDENTITIES = 128
MAX_FIELD = 16384
SIGN_TIMEOUT = 3
SOCKET_ENV = "APEXES_SPOT_CAPTURE_AGENT_SOCKET"


def string(data):
    return struct.pack(">I", len(data)) + data


class Reader:
    def __init__(self, raw):
        self.raw = raw
        self.offset = 0

    def take(self, size):
        require(0 <= size <= len(self.raw) - self.offset, "truncated agent response")
        start = self.offset
        self.offset += size
        return self.raw[start:self.offset]

    def integer(self):
        return int.from_bytes(self.take(4), "big")

    def string(self):
        size = self.integer()
        require(size <= MAX_FIELD, "oversized agent field")
        return self.take(size)

    def finish(self):
        require(self.offset == len(self.raw), "trailing agent response bytes")


def public_key(blob):
    reader = Reader(blob)
    require(reader.string() == ALGORITHM, "selected agent key is not Ed25519")
    raw = reader.string()
    require(len(raw) == 32, "invalid Ed25519 key size")
    reader.finish()
    return raw


def fingerprint(blob):
    return hashlib.sha256(audit.SPKI_PREFIX + public_key(blob)).hexdigest()


def socket_identity(path):
    value = Path(path)
    require(value.is_absolute(), "agent socket must be absolute")
    parent = value.parent.lstat()
    leaf = value.lstat()
    require(stat.S_ISDIR(parent.st_mode) and parent.st_uid == os.geteuid()
            and parent.st_mode & 0o077 == 0, "agent socket parent must be private")
    require(stat.S_ISSOCK(leaf.st_mode) and leaf.st_uid == os.geteuid()
            and leaf.st_mode & 0o077 == 0, "agent socket must be private")
    return parent.st_dev, parent.st_ino, leaf.st_dev, leaf.st_ino


class Agent:
    def __init__(self, path, expected_sha256):
        require(type(path) is str and path, "missing explicit agent socket")
        self.path = path
        self.pin = audit.sha(expected_sha256)
        self.socket_identity = socket_identity(path)
        response = self.call(11, b"", 12)
        reader = Reader(response)
        count = reader.integer()
        require(count <= MAX_IDENTITIES, "too many agent identities")
        selected = []
        for _ in range(count):
            blob, _comment = reader.string(), reader.string()
            # Non-Ed25519 identities may coexist; they are never selected.
            if not blob.startswith(string(ALGORITHM)):
                continue
            if fingerprint(blob) == self.pin:
                selected.append(blob)
        reader.finish()
        require(len(selected) == 1, "pinned agent identity missing or ambiguous")
        self.blob = selected[0]
        der = audit.SPKI_PREFIX + public_key(self.blob)
        self.pem = (b"-----BEGIN PUBLIC KEY-----\n" + base64.b64encode(der)
                    + b"\n-----END PUBLIC KEY-----\n")

    def call(self, message_type, payload, expected_type):
        require(socket_identity(self.path) == self.socket_identity, "agent socket changed")
        deadline = time.monotonic() + SIGN_TIMEOUT
        body = bytes([message_type]) + payload
        require(0 < len(body) <= MAX_FRAME, "agent request exceeds capacity")
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
            def remaining():
                value = deadline - time.monotonic()
                require(value > 0, "agent request timed out")
                connection.settimeout(value)

            def read(size):
                data = bytearray()
                while len(data) < size:
                    remaining()
                    chunk = connection.recv(size - len(data))
                    require(chunk, "agent closed connection")
                    data.extend(chunk)
                return bytes(data)

            remaining()
            connection.connect(self.path)
            require(socket_identity(self.path) == self.socket_identity, "agent socket changed")
            remaining()
            connection.sendall(struct.pack(">I", len(body)) + body)
            length = int.from_bytes(read(4), "big")
            require(1 <= length <= MAX_FRAME, "invalid agent frame length")
            response = read(length)
        require(response[0] == expected_type, "agent refused request")
        return response[1:]

    def sign(self, query):
        require(type(query) is bytes and 0 < len(query) <= 2048, "invalid signing payload")
        response = self.call(13, string(self.blob) + string(query) + b"\0"*4, 14)
        reader = Reader(response)
        signature_blob = Reader(reader.string())
        reader.finish()
        require(signature_blob.string() == ALGORITHM, "unexpected agent signature algorithm")
        signature = signature_blob.string()
        signature_blob.finish()
        require(len(signature) == 64, "invalid agent signature size")
        try:
            audit.verify_signature(query, self.pem, signature, self.pin)
        except subprocess.TimeoutExpired:
            raise ValueError("agent signature verification timed out") from None
        return base64.b64encode(signature).decode("ascii")
