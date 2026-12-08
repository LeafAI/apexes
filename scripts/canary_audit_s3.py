"""Retain a reviewer-signed canary audit snapshot in versioned S3 Object Lock."""

import argparse
import base64
import hashlib
import hmac
import ipaddress
import json
import os
import re
import ssl
import stat
import sys
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlsplit
from urllib.request import (
    HTTPRedirectHandler,
    HTTPSHandler,
    ProxyHandler,
    Request,
    build_opener,
)

import canary_audit as audit

MAX_CREDENTIAL_BYTES = 8192
MAX_CA_BYTES = 256 * 1024
MAX_ARCHIVE_BYTES = 96 * 1024 * 1024
MAX_RESPONSE_BYTES = 128 * 1024
MAX_VERSION_ID_BYTES = 1024
MAX_RETENTION_DAYS = 36500
REGION = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\Z")
ACCESS_KEY = re.compile(r"[A-Z0-9]{16,128}\Z")
BUCKET = re.compile(r"[a-z0-9](?:[a-z0-9.-]{1,61}[a-z0-9])\Z")
NAMESPACE = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\Z")


class S3Error(ValueError):
    """A bounded refusal from the S3-compatible retention endpoint."""


def require(condition, message):
    if not condition:
        raise ValueError(message)


def file_identity(info):
    return (
        info.st_dev,
        info.st_ino,
        info.st_mode,
        info.st_nlink,
        info.st_size,
        info.st_mtime_ns,
        info.st_ctime_ns,
    )


def read_private_file(path, maximum, label, *, private=True):
    """Read an owner-owned single-link leaf without following links."""
    path = Path(path).absolute()
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parent_stat = os.fstat(parent)
        require(
            stat.S_ISDIR(parent_stat.st_mode)
            and parent_stat.st_uid == os.getuid()
            and parent_stat.st_mode & 0o022 == 0,
            f"{label} parent directory must be owner-controlled",
        )
        parent_before = file_identity(parent_stat)
        descriptor = os.open(
            path.name,
            os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | getattr(os, "O_CLOEXEC", 0),
            dir_fd=parent,
        )
        try:
            before = os.fstat(descriptor)
            require(
                stat.S_ISREG(before.st_mode) and before.st_nlink == 1,
                f"{label} must be a singly linked regular file",
            )
            require(before.st_uid == os.getuid(), f"{label} must be owned by this user")
            if private:
                require(
                    before.st_mode & 0o077 == 0,
                    f"{label} permissions must be 0600 or stricter",
                )
            else:
                require(
                    before.st_mode & 0o022 == 0,
                    f"{label} must not be group- or world-writable",
                )
            require(0 < before.st_size <= maximum, f"{label} is empty or oversized")
            content = bytearray()
            while len(content) <= maximum:
                block = os.read(descriptor, min(8192, maximum + 1 - len(content)))
                if not block:
                    break
                content.extend(block)
            after = file_identity(os.fstat(descriptor))
            named = file_identity(
                os.stat(path.name, dir_fd=parent, follow_symlinks=False)
            )
            parent_after = file_identity(os.fstat(parent))
            parent_named = file_identity(os.stat(path.parent, follow_symlinks=False))
            require(
                file_identity(before) == after == named,
                f"{label} changed while it was read",
            )
            require(
                parent_before == parent_after == parent_named,
                f"{label} parent changed while it was read",
            )
            require(len(content) <= maximum, f"{label} is oversized")
            return bytes(content)
        finally:
            os.close(descriptor)
    finally:
        os.close(parent)


def credentials(path):
    data = read_private_file(path, MAX_CREDENTIAL_BYTES, "AWS credential file")
    value = audit.parse(data, maximum=MAX_CREDENTIAL_BYTES)
    require(
        audit.canonical(value) == data, "AWS credential file must be canonical JSON"
    )
    require(
        type(value) is dict
        and set(value)
        in (
            {"version", "access_key_id", "secret_access_key"},
            {"version", "access_key_id", "secret_access_key", "session_token"},
        ),
        "invalid AWS credential schema",
    )
    require(
        type(value["version"]) is int and value["version"] == 1,
        "unsupported AWS credential version",
    )
    access_key = value["access_key_id"]
    secret_key = value["secret_access_key"]
    require(
        type(access_key) is str and ACCESS_KEY.fullmatch(access_key),
        "invalid AWS access key ID",
    )
    require(
        type(secret_key) is str
        and 20 <= len(secret_key) <= 256
        and all(33 <= ord(char) <= 126 for char in secret_key),
        "invalid AWS secret access key",
    )
    session_token = value.get("session_token")
    if session_token is not None:
        require(
            type(session_token) is str
            and 16 <= len(session_token) <= 4096
            and all(33 <= ord(char) <= 126 for char in session_token),
            "invalid AWS session token",
        )
    return access_key, secret_key, session_token


def validate_endpoint(endpoint):
    require(type(endpoint) is str and len(endpoint) <= 2048, "invalid S3 endpoint")
    parsed = urlsplit(endpoint)
    try:
        port = parsed.port
    except ValueError as error:
        raise ValueError("invalid S3 endpoint port") from error
    require(
        parsed.scheme == "https"
        and parsed.hostname is not None
        and parsed.hostname == parsed.hostname.lower()
        and parsed.hostname.isascii()
        and not parsed.hostname.endswith(".")
        and (port is None or 0 < port <= 65535)
        and parsed.path in ("", "/")
        and not parsed.query
        and not parsed.fragment
        and parsed.username is None
        and parsed.password is None,
        "S3 endpoint must be an HTTPS origin without credentials or path",
    )
    try:
        ipaddress.ip_address(parsed.hostname)
    except ValueError:
        labels = parsed.hostname.split(".")
        require(
            all(
                1 <= len(label) <= 63
                and re.fullmatch(r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?", label)
                for label in labels
            ),
            "invalid S3 endpoint hostname",
        )
    host_name = f"[{parsed.hostname}]" if ":" in parsed.hostname else parsed.hostname
    host = host_name if port is None else f"{host_name}:{port}"
    return parsed, host


def validate_bucket(bucket):
    require(
        type(bucket) is str
        and BUCKET.fullmatch(bucket)
        and ".." not in bucket
        and ".-" not in bucket
        and "-." not in bucket
        and not re.fullmatch(r"\d+\.\d+\.\d+\.\d+", bucket),
        "invalid S3 bucket name",
    )
    return bucket


def canonical_query(parameters):
    pairs = []
    for key, value in parameters:
        pairs.append((quote(str(key), safe="-_.~"), quote(str(value), safe="-_.~")))
    return "&".join(f"{key}={value}" for key, value in sorted(pairs))


def _hmac(key, value):
    return hmac.new(key, value.encode("utf-8"), hashlib.sha256).digest()


def signing_key(secret, date_stamp, region):
    date_key = _hmac(("AWS4" + secret).encode("utf-8"), date_stamp)
    region_key = _hmac(date_key, region)
    service_key = _hmac(region_key, "s3")
    return _hmac(service_key, "aws4_request")


def sign_headers(
    method,
    path,
    query,
    headers,
    payload_hash,
    access_key,
    secret_key,
    region,
    timestamp,
):
    """Apply AWS Signature Version 4 to a path-style S3 request."""
    date_stamp = timestamp[:8]
    signed = {
        key.lower(): " ".join(str(value).strip().split())
        for key, value in headers.items()
    }
    signed["x-amz-content-sha256"] = payload_hash
    signed["x-amz-date"] = timestamp
    names = sorted(signed)
    canonical_headers = "".join(f"{name}:{signed[name]}\n" for name in names)
    signed_headers = ";".join(names)
    canonical_request = (
        f"{method}\n{path}\n{query}\n{canonical_headers}\n"
        f"{signed_headers}\n{payload_hash}"
    )
    scope = f"{date_stamp}/{region}/s3/aws4_request"
    string_to_sign = "\n".join(
        (
            "AWS4-HMAC-SHA256",
            timestamp,
            scope,
            hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        )
    )
    signature = hmac.new(
        signing_key(secret_key, date_stamp, region),
        string_to_sign.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()
    authorization = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )
    return authorization, signed_headers


def _retention_time(value):
    require(
        type(value) is str and len(value) <= 64, "invalid object-lock retention date"
    )
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise S3Error("S3 returned an invalid object-lock retention date") from error
    require(parsed.tzinfo is not None, "S3 retention date has no timezone")
    return parsed.astimezone(timezone.utc)


def _xml_status(document, element_name):
    require(
        0 < len(document) <= MAX_RESPONSE_BYTES
        and b"<!DOCTYPE" not in document.upper()
        and b"<!ENTITY" not in document.upper(),
        "invalid S3 XML response",
    )
    try:
        root = ET.fromstring(document)
    except ET.ParseError as error:
        raise S3Error("S3 returned malformed XML") from error
    for item in root.iter():
        if item.tag.rsplit("}", 1)[-1] == element_name:
            return item.text
    return None


class NoRedirect(HTTPRedirectHandler):
    """Never forward SigV4 credentials to an endpoint redirect target."""

    def redirect_request(self, request, response, code, message, headers, new_url):
        return None


class S3Client:
    def __init__(
        self,
        endpoint,
        region,
        credentials_file,
        ca_file=None,
        ca_sha256=None,
        opener=None,
        clock=None,
    ):
        _parsed, host = validate_endpoint(endpoint)
        require(type(region) is str and REGION.fullmatch(region), "invalid S3 region")
        access_key, secret_key, session_token = credentials(credentials_file)
        require(
            (ca_file is None) == (ca_sha256 is None),
            "a custom S3 CA bundle requires its SHA-256 pin",
        )
        if ca_file is None:
            context = ssl.create_default_context()
        else:
            ca = read_private_file(ca_file, MAX_CA_BYTES, "S3 CA bundle")
            require(
                type(ca_sha256) is str and audit.sha(ca_sha256),
                "invalid S3 CA SHA-256 pin",
            )
            require(
                hashlib.sha256(ca).hexdigest() == ca_sha256,
                "S3 CA bundle digest does not match its pin",
            )
            try:
                context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
                context.minimum_version = ssl.TLSVersion.TLSv1_2
                context.check_hostname = True
                context.verify_mode = ssl.CERT_REQUIRED
                context.load_verify_locations(cadata=ca.decode("ascii"))
            except (UnicodeError, OSError, ssl.SSLError, ValueError) as error:
                raise ValueError("S3 CA trust could not be loaded") from error
        self.endpoint = endpoint.rstrip("/")
        self.host = host
        self.region = region
        self.access_key = access_key
        self.secret_key = secret_key
        self.session_token = session_token
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.opener = (
            opener
            or build_opener(
                ProxyHandler({}), NoRedirect(), HTTPSHandler(context=context)
            ).open
        )
        self.context = context

    def _request(
        self,
        method,
        path,
        *,
        query=(),
        body=b"",
        headers=None,
        maximum=MAX_RESPONSE_BYTES,
        allowed_statuses=(),
    ):
        require(
            path.startswith("/") and not path.startswith("//"),
            "invalid S3 request path",
        )
        parameters = canonical_query(query)
        payload_hash = hashlib.sha256(body).hexdigest()
        timestamp = self.clock().astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        outgoing = {"Host": self.host}
        if self.session_token is not None:
            outgoing["x-amz-security-token"] = self.session_token
        if headers:
            outgoing.update(headers)
        authorization, _signed_headers = sign_headers(
            method,
            path,
            parameters,
            outgoing,
            payload_hash,
            self.access_key,
            self.secret_key,
            self.region,
            timestamp,
        )
        outgoing["x-amz-content-sha256"] = payload_hash
        outgoing["x-amz-date"] = timestamp
        outgoing["Authorization"] = authorization
        url = self.endpoint + path + (f"?{parameters}" if parameters else "")
        request = Request(
            url,
            data=body if method in ("PUT", "POST") else None,
            headers=outgoing,
            method=method,
        )
        opener_arguments = {"timeout": 20}
        try:
            try:
                response = self.opener(request, **opener_arguments)
                with response:
                    status = response.status
                    response_headers = response.headers
                    raw = response.read(maximum + 1) if method != "HEAD" else b""
            except HTTPError as error:
                if error.code not in allowed_statuses:
                    error.close()
                    raise S3Error(
                        f"S3 {method} request failed with HTTP {error.code}"
                    ) from None
                status = error.code
                response_headers = error.headers
                raw = error.read(maximum + 1) if method != "HEAD" else b""
                error.close()
        except (URLError, TimeoutError, OSError) as error:
            raise S3Error(
                f"S3 {method} request failed: {type(error).__name__}"
            ) from None
        require(len(raw) <= maximum, "S3 response exceeded its size bound")
        return status, response_headers, raw

    def _bucket_path(self, bucket):
        return "/" + quote(bucket, safe="-_.~")

    def _object_path(self, bucket, key):
        return self._bucket_path(bucket) + "/" + quote(key, safe="/-_.~")

    def require_object_lock(self, bucket):
        path = self._bucket_path(bucket)
        status, _headers, body = self._request(
            "GET",
            path,
            query=(("object-lock", ""),),
            maximum=32 * 1024,
        )
        require(
            status == 200 and _xml_status(body, "ObjectLockEnabled") == "Enabled",
            "S3 bucket does not have Object Lock enabled",
        )
        status, _headers, body = self._request(
            "GET",
            path,
            query=(("versioning", ""),),
            maximum=32 * 1024,
        )
        require(
            status == 200 and _xml_status(body, "Status") == "Enabled",
            "S3 bucket versioning is not enabled",
        )

    def put_locked(self, bucket, key, body, retain_until, bundle_sha256):
        path = self._object_path(bucket, key)
        headers = {
            "Content-Type": "application/json",
            "Content-MD5": base64.b64encode(
                hashlib.md5(body, usedforsecurity=False).digest()
            ).decode("ascii"),
            "If-None-Match": "*",
            "x-amz-object-lock-mode": "COMPLIANCE",
            "x-amz-object-lock-retain-until-date": retain_until,
            "x-amz-meta-apexes-sha256": bundle_sha256,
        }
        status, response_headers, _body = self._request(
            "PUT",
            path,
            body=body,
            headers=headers,
            allowed_statuses=(409, 412),
        )
        if status in (409, 412):
            return None, False
        require(status in (200, 201), f"S3 PUT returned HTTP {status}")
        version_id = response_headers.get("x-amz-version-id")
        require(
            type(version_id) is str
            and version_id
            and version_id != "null"
            and len(version_id.encode("utf-8")) <= MAX_VERSION_ID_BYTES,
            "S3 PUT did not return an immutable object version ID",
        )
        return version_id, True

    def verify_locked(self, bucket, key, body, bundle_sha256, minimum_retention):
        path = self._object_path(bucket, key)
        status, headers, _ = self._request("HEAD", path)
        require(status == 200, f"S3 HEAD returned HTTP {status}")
        version_id = headers.get("x-amz-version-id")
        require(
            type(version_id) is str
            and version_id
            and version_id != "null"
            and len(version_id.encode("utf-8")) <= MAX_VERSION_ID_BYTES,
            "S3 object has no immutable version ID",
        )
        mode = headers.get("x-amz-object-lock-mode")
        retain_until = _retention_time(
            headers.get("x-amz-object-lock-retain-until-date")
        )
        require(mode == "COMPLIANCE", "S3 object is not retained in COMPLIANCE mode")
        require(
            retain_until >= minimum_retention,
            "S3 object retention is shorter than requested",
        )
        require(
            headers.get("x-amz-meta-apexes-sha256") == bundle_sha256,
            "S3 object metadata digest mismatch",
        )
        require(
            headers.get("Content-Length") == str(len(body)),
            "S3 object content length mismatch",
        )
        status, get_headers, downloaded = self._request(
            "GET",
            path,
            query=(("versionId", version_id),),
            maximum=MAX_ARCHIVE_BYTES,
        )
        require(
            status == 200 and get_headers.get("x-amz-version-id") == version_id,
            "S3 version readback returned the wrong version",
        )
        require(
            downloaded == body
            and hashlib.sha256(downloaded).hexdigest() == bundle_sha256,
            "S3 version readback bytes or digest mismatch",
        )
        return version_id, retain_until

    def read_locked_version(self, bucket, key, version_id, expected_sha256, minimum_retention):
        """Read one independently pinned immutable version, not the current object."""
        require(type(version_id) is str and version_id and version_id != "null"
                and len(version_id.encode("utf-8")) <= MAX_VERSION_ID_BYTES
                and not any(ord(c) < 32 or ord(c) == 127 for c in version_id),
                "invalid selected S3 version")
        audit.sha(expected_sha256)
        path = self._object_path(bucket, key)
        query = (("versionId", version_id),)
        status, headers, _ = self._request("HEAD", path, query=query)
        require(status == 200 and headers.get("x-amz-version-id") == version_id,
                "S3 HEAD did not return selected version")
        require(headers.get("x-amz-object-lock-mode") == "COMPLIANCE",
                "S3 selected version is not retained in COMPLIANCE mode")
        retained = _retention_time(headers.get("x-amz-object-lock-retain-until-date"))
        require(retained >= minimum_retention, "S3 retention shorter than selected deadline")
        require(headers.get("x-amz-meta-apexes-sha256") == expected_sha256,
                "S3 selected version metadata digest differs")
        length = headers.get("Content-Length")
        require(type(length) is str and length.isascii() and length.isdecimal()
                and len(length) <= 10 and 0 < int(length) <= MAX_ARCHIVE_BYTES,
                "invalid selected version length")
        status, headers, raw = self._request(
            "GET", path, query=query, maximum=int(length))
        require(status == 200 and headers.get("x-amz-version-id") == version_id
                and len(raw) == int(length) and hashlib.sha256(raw).hexdigest() == expected_sha256,
                "S3 selected version readback differs")
        return raw, retained


def _base64(value):
    return base64.b64encode(value).decode("ascii")


def _decode_base64(value, maximum, label):
    require(
        type(value) is str and len(value) <= ((maximum + 2) // 3) * 4,
        f"{label} is oversized",
    )
    try:
        decoded = base64.b64decode(value, validate=True)
    except (ValueError, base64.binascii.Error) as error:
        raise ValueError(f"{label} is not valid base64") from error
    require(len(decoded) <= maximum, f"{label} is oversized")
    return decoded


def signed_archive(
    snapshot_bytes, snapshot_sha256, public_key, reviewer_key_sha256, signature
):
    require(
        hashlib.sha256(snapshot_bytes).hexdigest() == audit.sha(snapshot_sha256),
        "snapshot digest mismatch",
    )
    snapshot = audit.validate_snapshot(audit.parse(snapshot_bytes))
    require(audit.canonical(snapshot) == snapshot_bytes, "snapshot is not canonical")
    message = audit.signature_message(snapshot_sha256, snapshot["captured_at"])
    reviewer = audit.verify_signature(
        message, public_key, signature, reviewer_key_sha256
    )
    bundle = {
        "schema_version": 1,
        "kind": "canary_signed_audit_archive",
        "snapshot_sha256": snapshot_sha256,
        "snapshot_base64": _base64(snapshot_bytes),
        "reviewer_public_key_sha256": reviewer["reviewer_key_sha256"],
        "reviewer_public_key_base64": _base64(public_key),
        "reviewer_signature_sha256": reviewer["reviewer_signature_sha256"],
        "reviewer_signature_base64": _base64(signature),
        "signature_message_sha256": hashlib.sha256(message).hexdigest(),
    }
    return audit.canonical(bundle), snapshot


def validate_signed_archive(data):
    bundle = audit.parse(data, maximum=MAX_ARCHIVE_BYTES)
    require(
        type(bundle) is dict
        and set(bundle)
        == {
            "schema_version",
            "kind",
            "snapshot_sha256",
            "snapshot_base64",
            "reviewer_public_key_sha256",
            "reviewer_public_key_base64",
            "reviewer_signature_sha256",
            "reviewer_signature_base64",
            "signature_message_sha256",
        },
        "invalid signed audit archive schema",
    )
    require(
        type(bundle["schema_version"]) is int
        and bundle["schema_version"] == 1
        and bundle["kind"] == "canary_signed_audit_archive",
        "unsupported signed audit archive",
    )
    snapshot_bytes = _decode_base64(
        bundle["snapshot_base64"], audit.MAX_SNAPSHOT, "archived snapshot"
    )
    public_key = _decode_base64(
        bundle["reviewer_public_key_base64"],
        audit.MAX_PUBLIC_KEY,
        "archived reviewer public key",
    )
    signature = _decode_base64(
        bundle["reviewer_signature_base64"],
        audit.SIGNATURE_BYTES,
        "archived reviewer signature",
    )
    require(
        len(signature) == audit.SIGNATURE_BYTES,
        "archived reviewer signature has an invalid size",
    )
    snapshot_sha256 = audit.sha(bundle["snapshot_sha256"])
    require(
        hashlib.sha256(snapshot_bytes).hexdigest() == snapshot_sha256,
        "archived snapshot digest mismatch",
    )
    snapshot = audit.validate_snapshot(audit.parse(snapshot_bytes))
    require(
        audit.canonical(snapshot) == snapshot_bytes,
        "archived snapshot is not canonical",
    )
    message = audit.signature_message(snapshot_sha256, snapshot["captured_at"])
    reviewer = audit.verify_signature(
        message, public_key, signature, bundle["reviewer_public_key_sha256"]
    )
    require(
        reviewer["reviewer_signature_sha256"] == bundle["reviewer_signature_sha256"]
        and hashlib.sha256(message).hexdigest() == bundle["signature_message_sha256"],
        "archived reviewer evidence digest mismatch",
    )
    require(audit.canonical(bundle) == data, "signed audit archive is not canonical")
    return bundle, snapshot


def archive_command(args, *, now=None, client_factory=S3Client):
    require(
        type(args.retention_days) is int
        and 1 <= args.retention_days <= MAX_RETENTION_DAYS,
        "retention days must be 1–36500",
    )
    bucket = validate_bucket(args.bucket)
    require(
        type(args.namespace) is str and NAMESPACE.fullmatch(args.namespace),
        "invalid audit archive namespace",
    )
    snapshot_bytes = read_private_file(
        args.snapshot, audit.MAX_SNAPSHOT, "audit snapshot"
    )
    public_key = read_private_file(
        args.public_key, audit.MAX_PUBLIC_KEY, "reviewer public key", private=False
    )
    signature = read_private_file(
        args.signature, audit.SIGNATURE_BYTES, "reviewer signature"
    )
    require(len(signature) == audit.SIGNATURE_BYTES, "invalid reviewer signature size")
    bundle_bytes, snapshot = signed_archive(
        snapshot_bytes,
        args.snapshot_sha256,
        public_key,
        args.reviewer_key_sha256,
        signature,
    )
    require(
        len(bundle_bytes) <= MAX_ARCHIVE_BYTES,
        "signed audit archive exceeds size bound",
    )
    bundle_sha256 = hashlib.sha256(bundle_bytes).hexdigest()
    instant = now or datetime.now(timezone.utc)
    require(instant.tzinfo is not None, "archive clock must be timezone-aware")
    instant = instant.astimezone(timezone.utc)
    retain_until = (instant + timedelta(days=args.retention_days)).replace(
        microsecond=0
    )
    retain_until_text = retain_until.strftime("%Y-%m-%dT%H:%M:%S.000Z")
    key = f"apexes-canary-audit/{args.namespace}/{args.snapshot_sha256}.json"
    client = client_factory(
        args.endpoint,
        args.region,
        args.credentials_file,
        ca_file=args.ca_file,
        ca_sha256=args.ca_sha256,
    )
    client.require_object_lock(bucket)
    version_id, created = client.put_locked(
        bucket,
        key,
        bundle_bytes,
        retain_until_text,
        bundle_sha256,
    )
    verified_version, verified_retention = client.verify_locked(
        bucket,
        key,
        bundle_bytes,
        bundle_sha256,
        retain_until,
    )
    require(
        version_id is None or version_id == verified_version,
        "S3 HEAD returned a different object version than PUT",
    )
    validated_bundle, validated_snapshot = validate_signed_archive(bundle_bytes)
    require(
        validated_snapshot["chain_head_sha256"] == snapshot["chain_head_sha256"],
        "verified archive changed audit chain head",
    )
    verification_time = client.clock().astimezone(timezone.utc)
    receipt = {
        "schema_version": 1,
        "kind": "canary_external_audit_retention_receipt",
        "snapshot_sha256": args.snapshot_sha256,
        "archive_sha256": bundle_sha256,
        "chain_head_sha256": snapshot["chain_head_sha256"],
        "event_count": snapshot["event_count"],
        "reviewer_key_sha256": validated_bundle["reviewer_public_key_sha256"],
        "reviewer_signature_sha256": validated_bundle["reviewer_signature_sha256"],
        "endpoint": args.endpoint,
        "region": args.region,
        "bucket": bucket,
        "object_key": key,
        "version_id": verified_version,
        "object_lock_mode": "COMPLIANCE",
        "retain_until": verified_retention.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "verified_at": verification_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "uploaded": created,
        "readback_verified": True,
        "external_durability_verified": True,
        "deployment_authorized": False,
        "production_qualified": False,
    }
    audit.write_exclusive(args.receipt, audit.canonical(receipt))
    return receipt


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", type=Path, required=True)
    parser.add_argument("--snapshot-sha256", required=True)
    parser.add_argument("--public-key", type=Path, required=True)
    parser.add_argument("--reviewer-key-sha256", required=True)
    parser.add_argument("--signature", type=Path, required=True)
    parser.add_argument("--credentials-file", type=Path, required=True)
    parser.add_argument(
        "--endpoint", required=True, help="HTTPS S3-compatible endpoint origin"
    )
    parser.add_argument("--region", required=True)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--retention-days", type=int, default=3650)
    parser.add_argument(
        "--ca-file", type=Path, help="private PEM CA bundle for a private S3 endpoint"
    )
    parser.add_argument(
        "--ca-sha256", help="SHA-256 pin of the exact S3 CA bundle bytes"
    )
    parser.add_argument("--receipt", type=Path, required=True)
    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)
    try:
        result = archive_command(args)
        print(json.dumps(result, sort_keys=True, indent=2))
        return 0
    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
        audit.sqlite3.Error,
        audit.subprocess.SubprocessError,
    ) as error:
        print(f"Canary external audit archive refused: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
