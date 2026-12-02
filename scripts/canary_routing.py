#!/usr/bin/env python3
"""Offline shadow workload assignment; never executes workloads or orders."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys

from canary_release import (HEX, IDENT, Journal, canonical, cohort, identity,
                            number, read_document, require)
from production_release_gate import read_regular, unique_pairs

MAX_WORKLOADS = 10000
MAX_MANIFEST = 1024 * 1024


def digest(data):
    return hashlib.sha256(data).hexdigest()


def read_manifest(path, expected):
    require(isinstance(expected, str) and HEX.fullmatch(expected), 'invalid manifest digest')
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        data = bytearray()
        read_regular(fd, MAX_MANIFEST, data.extend)
    finally:
        os.close(fd)
    require(digest(data) == expected, 'manifest digest mismatch')
    return json.loads(data, object_pairs_hook=unique_pairs)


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
