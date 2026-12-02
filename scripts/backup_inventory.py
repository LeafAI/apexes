#!/usr/bin/env python3
"""Read-only paired database backup inventory and retention review."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys

MAX_METADATA = 4 * 1024 * 1024
MAX_PAIRS = 1000
MAX_ARTIFACT = 1024 ** 4
MAX_EPOCH = 253402300799
DAY = 86400
ENGINES = ("postgres", "clickhouse")


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def fields(value, expected):
    require(type(value) is dict and set(value) == set(expected), "unexpected schema")


def integer(value, minimum, maximum):
    require(type(value) is int and minimum <= value <= maximum, "integer outside bounds")
    return value


def ident(value):
    require(type(value) is str and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", value),
            "invalid identifier")
    return value


def sha(value):
    require(type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value), "invalid digest")
    return value


def canonical(value):
    return (json.dumps(value, sort_keys=True, ensure_ascii=True,
                       separators=(",", ":")) + "\n").encode("ascii")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "duplicate JSON key")
        result[key] = value
    return result


def refuse_float(_):
    raise ValueError("noninteger JSON number")


def parse(data):
    require(0 < len(data) <= MAX_METADATA, "metadata size outside bounds")
    return json.loads(data, object_pairs_hook=unique_pairs,
                      parse_float=refuse_float, parse_constant=refuse_float)


def validate_policy(policy, as_of):
    fields(policy, ("schema_version", "policy_id", "deployment", "reviewer",
                    "min_pairs", "min_age_days", "max_latest_age_hours",
                    "max_restore_age_days", "max_pair_skew_seconds", "holds"))
    require(integer(policy["schema_version"], 1, 1) == 1, "unsupported version")
    for name in ("policy_id", "deployment", "reviewer"):
        ident(policy[name])
    integer(as_of, 1, MAX_EPOCH)
    integer(policy["min_pairs"], 2, MAX_PAIRS)
    integer(policy["min_age_days"], 1, 3650)
    integer(policy["max_latest_age_hours"], 1, 24 * 365)
    integer(policy["max_restore_age_days"], 1, 3650)
    integer(policy["max_pair_skew_seconds"], 0, DAY)
    holds = policy["holds"]
    require(type(holds) is list and len(holds) <= MAX_PAIRS, "invalid holds")
    require(len({ident(item) for item in holds}) == len(holds), "duplicate hold")
    return policy
