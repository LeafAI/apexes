#!/usr/bin/env python3
"""Local, transactional shadow-release policy; never authorizes real trading."""
import hashlib
import json
import re
import sqlite3
from pathlib import Path

HEX = re.compile(r"[0-9a-f]{64}")
COMMIT = re.compile(r"[0-9a-f]{40}")
IDENT = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}")
MAX_AGE = 60
MIN_SAMPLES = 100


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def release(value):
    require(isinstance(value, dict) and set(value) == {"commit", "artifact_sha256", "config_sha256"}, "invalid release")
    require(isinstance(value["commit"], str) and COMMIT.fullmatch(value["commit"]), "invalid commit")
    for key in ("artifact_sha256", "config_sha256"):
        require(isinstance(value[key], str) and HEX.fullmatch(value[key]), "invalid digest")
    return dict(value)


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def identity(value):
    return hashlib.sha256(canonical(release(value)).encode()).hexdigest()


def number(value, minimum, maximum):
    return type(value) is int and minimum <= value <= maximum


def health(value, expected, generation, now, started):
    """A health receipt describes the *whole* isolated candidate observation window.

    Integers avoid NaN, rounding and ambiguity. Unknown or incomplete evidence
    is refused; health claims are not authenticated by this module.
    """
    require(isinstance(value, dict) and set(value) == {
        "release_id", "generation", "start", "end", "samples",
        "errors", "p99_ms", "feed_fresh", "reconciled", "shadow_only",
    }, "invalid health receipt")
    require(value["release_id"] == identity(expected) and type(value["generation"]) is int
            and value["generation"] == generation, "wrong health binding")
    require(number(value["start"], started, now) and number(value["end"], value["start"], now)
            and 30 <= value["end"] - value["start"] <= 600
            and now - value["end"] <= MAX_AGE, "stale or incomplete health window")
    require(number(value["samples"], MIN_SAMPLES, 100_000_000)
            and number(value["errors"], 0, value["samples"])
            and number(value["p99_ms"], 0, 60_000), "invalid health counts")
    for flag in ("feed_fresh", "reconciled", "shadow_only"):
        require(type(value[flag]) is bool, "invalid health flag")
    require(value["shadow_only"], "live evidence not supported by shadow gate")
    return (value["feed_fresh"] and value["reconciled"]
            and value["errors"] * 100 <= value["samples"]
            and value["p99_ms"] <= 1000)


def cohort(candidate, workload, basis_points):
    require(isinstance(workload, str) and IDENT.fullmatch(workload), "invalid workload ID")
    require(number(basis_points, 1, 1000), "canary limit is 10 percent")
    digest = hashlib.sha256(("apexes-shadow-v1:" + identity(candidate) + ":" + workload).encode()).digest()
    return int.from_bytes(digest[:8], "big") % 10000 < basis_points


def initial(stable):
    return {"generation": 0, "stable": release(stable), "previous": None,
            "candidate": None, "basis_points": 0, "started": None, "updated": 0}


def transition(state, command, now):
    require(number(now, state["updated"], 2**63 - 1), "clock regression")
    require(isinstance(command, dict), "invalid command")
    kind = command.get("kind")
    fields = {"kind", "generation", "actor"}
    extra = {
        "stage": {"release", "basis_points"},
        "promote": {"health", "reviewer"},
        "rollback": {"target", "reviewer"},
    }
    require(isinstance(kind, str) and kind in extra and set(command) == fields | extra[kind], "invalid command fields")
    require(type(command["generation"]) is int and command["generation"] == state["generation"], "stale generation")
    actor = command["actor"]
    require(isinstance(actor, str) and IDENT.fullmatch(actor), "invalid actor")
    result = dict(state)
    if kind == "stage":
        candidate = release(command["release"])
        require(state["candidate"] is None and candidate != state["stable"]
                and candidate != state["previous"], "candidate conflict")
        require(number(command["basis_points"], 1, 1000), "invalid cohort")
        result.update(candidate=candidate, basis_points=command["basis_points"], started=now)
    else:
        reviewer = command["reviewer"]
        require(isinstance(reviewer, str) and IDENT.fullmatch(reviewer) and reviewer != actor,
                "independent reviewer required")
        if kind == "promote":
            require(state["candidate"] is not None, "no candidate")
            require(health(command["health"], state["candidate"], state["generation"], now, state["started"]),
                    "health gate failed")
            result.update(previous=state["stable"], stable=state["candidate"])
        else:
            # During a canary abort, keep stable. After promotion, restore
            # only the exact previously selected stable release.
            target = state["stable"] if state["candidate"] is not None else state["previous"]
            require(target is not None and release(command["target"]) == target, "wrong rollback target")
            if state["candidate"] is None:
                result.update(stable=target, previous=None)
        result.update(candidate=None, basis_points=0, started=None)
    result.update(generation=state["generation"] + 1, updated=now)
    return result
