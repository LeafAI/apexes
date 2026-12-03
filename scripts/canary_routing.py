#!/usr/bin/env python3
"""Offline shadow workload assignment; never executes workloads or orders."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys

from canary_release import (HEX, IDENT, Journal, canonical, cohort, identity,
                            number, read_document, require)
from production_release_gate import identity as file_identity, read_regular, unique_pairs

MAX_WORKLOADS = 10000
MAX_MANIFEST = 1024 * 1024


def digest(data):
    return hashlib.sha256(data).hexdigest()


def reject_number(_):
    raise ValueError("noninteger manifest number")


@contextmanager
def pinned_manifest(path, expected):
    require(isinstance(expected, str) and HEX.fullmatch(expected), 'invalid manifest digest')
    path = Path(path).absolute()
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parent_before = file_identity(os.fstat(parent))
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        try:
            before = file_identity(os.fstat(fd))
            data = bytearray()
            read_regular(fd, MAX_MANIFEST, data.extend)
            require(digest(data) == expected, 'manifest digest mismatch')
            def check_identity():
                require(before == file_identity(os.fstat(fd)) ==
                        file_identity(os.stat(path.name, dir_fd=parent, follow_symlinks=False)),
                        'manifest identity changed')
                require(parent_before == file_identity(os.fstat(parent)) ==
                        file_identity(path.parent.lstat()), 'manifest parent identity changed')
            check_identity()
            yield json.loads(data.decode('utf-8'), object_pairs_hook=unique_pairs,
                             parse_float=reject_number, parse_constant=reject_number)
            check_identity()
        finally:
            os.close(fd)
    finally:
        os.close(parent)


def read_manifest(path, expected):
    with pinned_manifest(path, expected) as manifest:
        return manifest


def validate_manifest(value):
    require(type(value) is dict and set(value) == {'schema_version', 'generation', 'policy_state_sha256', 'workloads', 'shadow_only'}, 'invalid manifest fields')
    require(type(value['schema_version']) is int and value['schema_version'] == 1, 'invalid schema version')
    require(number(value['generation'], 0, 10000), 'invalid generation')
    require(isinstance(value['policy_state_sha256'], str) and HEX.fullmatch(value['policy_state_sha256']), 'invalid policy digest')
    require(value['shadow_only'] is True, 'only shadow workloads supported')
    workloads = value['workloads']
    require(type(workloads) is list and 0 < len(workloads) <= MAX_WORKLOADS, 'invalid workload count')
    require(all(isinstance(item, str) and IDENT.fullmatch(item) for item in workloads), 'invalid workload identifier')
    require(len(set(workloads)) == len(workloads), 'duplicate workload identifier')
    return value


def assign(state, manifest):
    validate_manifest(manifest)
    state_digest = digest(canonical(state).encode())
    require(manifest['generation'] == state['generation'] and
            manifest['policy_state_sha256'] == state_digest, 'policy selection mismatch')
    stable = identity(state['stable'])
    candidate = identity(state['candidate']) if state['candidate'] is not None else None
    assignments = []
    selected = 0
    for workload in sorted(manifest['workloads']):
        use_candidate = candidate is not None and cohort(state['candidate'], workload, state['basis_points'])
        selected += int(use_candidate)
        assignments.append({'workload_id': workload, 'role': 'candidate' if use_candidate else 'stable',
                            'release_id': candidate if use_candidate else stable})
    return {'schema_version': 1, 'kind': 'offline_shadow_cohort_assignment',
            'generation': state['generation'], 'policy_state_sha256': state_digest,
            'stable_release_id': stable, 'candidate_release_id': candidate,
            'basis_points': state['basis_points'], 'candidate_count': selected,
            'stable_count': len(assignments) - selected, 'assignments': assignments,
            'assignments_sha256': digest(canonical(assignments).encode()),
            'shadow_only': True, 'deployment_authorized': False, 'execution_authorized': False}


def route(database, genesis, manifest_path, manifest_sha256):
    with pinned_manifest(manifest_path, manifest_sha256) as manifest:
        state = Journal.inspect_existing(database, genesis)
        result = assign(state, manifest)
        require(Journal.inspect_existing(database, genesis) == state, 'policy head changed')
    result['manifest_sha256'] = manifest_sha256
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--database', required=True, type=Path)
    parser.add_argument('--genesis-release', required=True, type=Path)
    parser.add_argument('--manifest', required=True, type=Path)
    parser.add_argument('--manifest-sha256', required=True)
    args = parser.parse_args()
    try:
        result = route(args.database, read_document(args.genesis_release),
                       args.manifest, args.manifest_sha256)
    except (ValueError, TypeError, KeyError, OSError, sqlite3.Error, RecursionError):
        print('Shadow cohort assignment refused', file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
