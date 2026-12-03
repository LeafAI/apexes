"""Bounded original candidate observation bytes and independent offline review."""
import base64
import binascii
import hashlib
import json
import math
import os
from pathlib import Path
import re
import stat

import probe_eastmoney_quotes as probe
from production_release_gate import identity, read_regular, unique_pairs

MAX_RECEIPT = 2 * 1024 * 1024
MAX_RECORDS = 12
MAX_ENCODED_BODY = 4 * ((probe.MAX_BODY + 2) // 3)
SHA256 = re.compile(r"[0-9a-f]{64}")
FIELDS = {"schema_version", "kind", "endpoint", "requested_fields", "samples_per_scope",
          "min_interval_seconds", "max_source_age_seconds", "observations",
          "market_event_qualified", "reconnect_qualified"}
RECORD_FIELDS = {"scope", "sample", "body_base64", "body_sha256", "received_unix_seconds",
                 "started_monotonic_seconds", "ended_monotonic_seconds"}


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(value):
    return type(value) is str and SHA256.fullmatch(value) is not None


def clock(value):
    require(type(value) in (float, int) and 0 <= value <= 10**12 and math.isfinite(value),
            "invalid recorded clock")
    return value


def record(scope, sample, body, received, start, end):
    require(type(body) is bytes and 0 < len(body) <= probe.MAX_BODY, "invalid original body")
    return {"scope": scope, "sample": sample, "body_base64": base64.b64encode(body).decode("ascii"),
            "body_sha256": hashlib.sha256(body).hexdigest(), "received_unix_seconds": clock(received),
            "started_monotonic_seconds": clock(start), "ended_monotonic_seconds": clock(end)}


def decode_body(item):
    encoded = item["body_base64"]
    require(type(encoded) is str and 0 < len(encoded) <= MAX_ENCODED_BODY and encoded.isascii(),
            "invalid encoded body")
    try:
        raw = base64.b64decode(encoded, validate=True)
    except (ValueError, binascii.Error) as error:
        raise ValueError("invalid encoded body") from error
    require(0 < len(raw) <= probe.MAX_BODY and base64.b64encode(raw).decode("ascii") == encoded,
            "noncanonical or oversized original body")
    require(digest(item["body_sha256"]) and hashlib.sha256(raw).hexdigest() == item["body_sha256"],
            "original body digest mismatch")
    return raw


def validate(receipt, samples):
    require(type(samples) is int and 2 <= samples <= 6, "invalid selected sample count")
    require(type(receipt) is dict and set(receipt) == FIELDS, "unexpected receipt fields")
    require(type(receipt["schema_version"]) is int and receipt["schema_version"] == 1
            and receipt["kind"] == "eastmoney_candidate_observation_receipt", "unexpected receipt version")
    require(receipt["endpoint"] == probe.ENDPOINT and receipt["requested_fields"] == probe.FIELDS,
            "unexpected observation scope")
    for field, expected in (("samples_per_scope", samples), ("min_interval_seconds", probe.INTERVAL),
                            ("max_source_age_seconds", probe.MAX_AGE)):
        require(type(receipt[field]) is int and receipt[field] == expected, "unexpected observation policy")
    require(receipt["market_event_qualified"] is False and receipt["reconnect_qualified"] is False,
            "unexpected qualification claim")
    items = receipt["observations"]
    require(type(items) is list and len(items) == len(probe.SCOPES) * samples <= MAX_RECORDS,
            "incomplete observation selection")
    previous_end = None
    previous_received = None
    results = []
    for index, scope in enumerate(probe.SCOPES):
        previous = None
        advanced = False
        for sample in range(samples):
            item = items[index * samples + sample]
            require(type(item) is dict and set(item) == RECORD_FIELDS, "unexpected observation fields")
            require(item["scope"] == scope and type(item["sample"]) is int and item["sample"] == sample,
                    "observation sequence mismatch")
            start = clock(item["started_monotonic_seconds"])
            end = clock(item["ended_monotonic_seconds"])
            received = clock(item["received_unix_seconds"])
            require(start <= end, "regressed monotonic observation clock")
            if previous_end is not None:
                require(start - previous_end >= probe.INTERVAL, "recorded request cadence too short")
                require(received >= previous_received, "regressed receipt wall clock")
            previous_end, previous_received = end, received
            raw = decode_body(item)
            data = probe.parse(raw, scope, received)
            if previous is not None:
                require(data["f86"] >= previous["f86"] and
                        (data["f86"] != previous["f86"] or data == previous), "regressed or conflicting source observation")
                advanced |= data["f86"] > previous["f86"]
            previous = data
        require(advanced, "selected scope lacks advancing timestamp")
        results.append({"scope": scope, "samples": samples, "last_source_timestamp": previous["f86"]})
    return results


def encode(samples, observations):
    receipt = {"schema_version": 1, "kind": "eastmoney_candidate_observation_receipt",
               "endpoint": probe.ENDPOINT, "requested_fields": probe.FIELDS,
               "samples_per_scope": samples, "min_interval_seconds": probe.INTERVAL,
               "max_source_age_seconds": probe.MAX_AGE, "observations": observations,
               "market_event_qualified": False, "reconnect_qualified": False}
    validate(receipt, samples)
    data = json.dumps(receipt, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
                      allow_nan=False).encode("ascii") + b"\n"
    require(len(data) <= MAX_RECEIPT, "receipt exceeds capacity")
    return data


def check_identity(parent, path, fd, before, parent_before):
    require(before == identity(os.fstat(fd)) == identity(os.stat(path.name, dir_fd=parent, follow_symlinks=False)),
            "observation receipt changed")
    require(parent_before == identity(os.fstat(parent)) == identity(path.parent.lstat()), "receipt parent changed")


def retain(path, data):
    require(0 < len(data) <= MAX_RECEIPT, "invalid receipt size")
    path = Path(path).absolute()
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fd = os.open(path.name, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_NONBLOCK,
                     0o600, dir_fd=parent)
        try:
            with os.fdopen(fd, "wb", closefd=False) as stream:
                stream.write(data)
                stream.flush()
            os.fsync(fd)
            meta = os.fstat(fd)
            require(meta.st_uid == os.geteuid() and stat.S_IMODE(meta.st_mode) == 0o600, "receipt must be private")
            before = identity(meta)
            os.lseek(fd, 0, os.SEEK_SET)
            retained = bytearray()
            read_regular(fd, MAX_RECEIPT, retained.extend)
            require(retained == data, "receipt bytes changed")
            parent_before = identity(os.fstat(parent))
            os.fsync(parent)
            check_identity(parent, path, fd, before, parent_before)
        finally:
            os.close(fd)
    finally:
        os.close(parent)
    return hashlib.sha256(data).hexdigest()


def verify(path, selected_digest, samples):
    require(digest(selected_digest), "invalid independently selected digest")
    path = Path(path).absolute()
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parent_before = identity(os.fstat(parent))
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        try:
            before = identity(os.fstat(fd))
            raw = bytearray()
            read_regular(fd, MAX_RECEIPT, raw.extend)
            require(hashlib.sha256(raw).hexdigest() == selected_digest, "selected receipt digest mismatch")
            receipt = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                                 parse_constant=probe.invalid_constant)
            results = validate(receipt, samples)
            require(encode(samples, receipt["observations"]) == raw, "noncanonical receipt")
            check_identity(parent, path, fd, before, parent_before)
            return {"schema_version": 1, "kind": "offline_eastmoney_candidate_observation_review",
                    "receipt_sha256": selected_digest, "observations": results,
                    "original_body_bytes_verified": True, "recorded_observation_contract_verified": True,
                    "live_source_authenticated": False, "market_event_qualified": False,
                    "reconnect_qualified": False, "deployment_authorized": False}
        finally:
            os.close(fd)
    finally:
        os.close(parent)
