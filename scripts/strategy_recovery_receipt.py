"""Retain and review selected synthetic recovery case results; never execute them."""
import hashlib
import json
import os
from pathlib import Path
import re
import stat

from production_release_gate import identity, read_regular, unique_pairs
from strategy_recovery_process import MAX_OUTPUT

MAX_RECEIPT = 64 * 1024
MAX_CASES = 128
SHA256 = re.compile(r'[0-9a-f]{64}')
CASE = re.compile(r'[a-zA-Z0-9_]+(?:::[a-zA-Z0-9_]+)*')
FIELDS = {'schema_version', 'kind', 'suite', 'cases', 'deployment_authorized',
          'live_exchange_qualified', 'production_recovery_qualified'}
CASE_FIELDS = {'name', 'package', 'target', 'output_sha256', 'output_bytes', 'exact_pass_observed'}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def case_record(name, package, target, output):
    data = output.encode('utf-8')
    require(0 < len(data) <= MAX_OUTPUT, 'invalid case output size')
    return {'name': name, 'package': package, 'target': target,
            'output_sha256': hashlib.sha256(data).hexdigest(), 'output_bytes': len(data),
            'exact_pass_observed': True}


def validate(receipt, suite, expected_cases):
    require(type(receipt) is dict and set(receipt) == FIELDS, 'unexpected receipt fields')
    require(type(receipt['schema_version']) is int and receipt['schema_version'] == 1
            and receipt['kind'] == 'synthetic_strategy_recovery_qualification'
            and receipt['suite'] == suite, 'incorrect receipt scope')
    for field in ('deployment_authorized', 'live_exchange_qualified', 'production_recovery_qualified'):
        require(receipt[field] is False, 'unexpected qualification claim')
    cases = receipt['cases']
    require(type(cases) is list and 0 < len(cases) <= MAX_CASES
            and len(cases) == len(expected_cases), 'incomplete case selection')
    require(len({name for name, _, _ in expected_cases}) == len(cases), 'duplicate expected case')
    for record, (name, package, target) in zip(cases, expected_cases, strict=True):
        require(type(record) is dict and set(record) == CASE_FIELDS, 'unexpected case fields')
        require(type(name) is str and len(name) <= 256 and CASE.fullmatch(name), 'invalid selected case')
        require((record['name'], record['package'], record['target']) == (name, package, target),
                'case selection or ordering mismatch')
        require(record['exact_pass_observed'] is True, 'case pass not observed')
        require(type(record['output_bytes']) is int and 0 < record['output_bytes'] <= MAX_OUTPUT,
                'invalid output size')
        require(type(record['output_sha256']) is str and SHA256.fullmatch(record['output_sha256']),
                'invalid output digest')
    return receipt


def encode(suite, expected_cases, cases):
    receipt = {'schema_version': 1, 'kind': 'synthetic_strategy_recovery_qualification',
               'suite': suite, 'cases': cases, 'deployment_authorized': False,
               'live_exchange_qualified': False, 'production_recovery_qualified': False}
    validate(receipt, suite, expected_cases)
    data = json.dumps(receipt, sort_keys=True, separators=(',', ':'), ensure_ascii=True,
                      allow_nan=False).encode('ascii') + b'\n'
    require(len(data) <= MAX_RECEIPT, 'receipt exceeds capacity')
    return data


def check_identity(parent, path, fd, before, parent_before):
    require(before == identity(os.fstat(fd)) == identity(os.stat(path.name, dir_fd=parent, follow_symlinks=False)),
            'receipt identity changed')
    require(parent_before == identity(os.fstat(parent)) == identity(path.parent.lstat()),
            'receipt parent changed')


def retain(path, data):
    require(0 < len(data) <= MAX_RECEIPT, 'invalid receipt size')
    path = Path(path).absolute()
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fd = os.open(path.name, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_NONBLOCK,
                     0o600, dir_fd=parent)
        try:
            with os.fdopen(fd, 'wb', closefd=False) as stream:
                stream.write(data)
                stream.flush()
            os.fsync(fd)
            meta = os.fstat(fd)
            require(meta.st_uid == os.geteuid() and stat.S_IMODE(meta.st_mode) == 0o600,
                    'receipt must be private')
            before = identity(meta)
            os.lseek(fd, 0, os.SEEK_SET)
            retained = bytearray()
            read_regular(fd, MAX_RECEIPT, retained.extend)
            require(retained == data, 'receipt bytes changed')
            parent_before = identity(os.fstat(parent))
            os.fsync(parent)
            check_identity(parent, path, fd, before, parent_before)
        finally:
            os.close(fd)
    finally:
        os.close(parent)
    return hashlib.sha256(data).hexdigest()


def reject_noninteger(_):
    raise ValueError('noninteger receipt JSON')


def verify(path, digest, suite, expected_cases):
    require(type(digest) is str and SHA256.fullmatch(digest), 'invalid selected digest')
    path = Path(path).absolute()
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parent_before = identity(os.fstat(parent))
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        try:
            before = identity(os.fstat(fd))
            data = bytearray()
            read_regular(fd, MAX_RECEIPT, data.extend)
            require(hashlib.sha256(data).hexdigest() == digest, 'selected digest mismatch')
            receipt = json.loads(data.decode('utf-8'), object_pairs_hook=unique_pairs,
                                 parse_float=reject_noninteger, parse_constant=reject_noninteger)
            validate(receipt, suite, expected_cases)
            require(encode(suite, expected_cases, receipt['cases']) == data, 'noncanonical receipt')
            result = {'schema_version': 1, 'kind': 'offline_strategy_recovery_receipt_review',
                      'suite': suite, 'receipt_sha256': digest, 'case_count': len(receipt['cases']),
                      'receipt_schema_validated': True, 'case_outputs_verified': False,
                      'live_exchange_qualified': False, 'production_recovery_qualified': False,
                      'deployment_authorized': False}
            check_identity(parent, path, fd, before, parent_before)
            return result
        finally:
            os.close(fd)
    finally:
        os.close(parent)
