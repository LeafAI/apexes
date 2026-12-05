#!/usr/bin/env python3
"""Local, transactional shadow-release policy; never authorizes real trading."""
import hashlib
import json
import os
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


GENESIS_SQL = "CREATE TABLE genesis (singleton INTEGER PRIMARY KEY CHECK(singleton=1), state TEXT NOT NULL)"
EVENTS_SQL = "CREATE TABLE events (sequence INTEGER PRIMARY KEY, operation TEXT UNIQUE NOT NULL, command TEXT NOT NULL, observed_at INTEGER NOT NULL, state TEXT NOT NULL)"
EXPECTED_SCHEMA = sorted([
    ("table", "genesis", "genesis", GENESIS_SQL),
    ("table", "events", "events", EVENTS_SQL),
    ("index", "sqlite_autoindex_events_1", "events", None),
])


def configure_connection(db):
    # Bound SQLite values/assembled rows before Python materializes them.
    db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 65536)
    db.execute("PRAGMA trusted_schema=OFF")


def validate_schema(db, *, allow_empty=False):
    rows = db.execute("SELECT type, name, tbl_name, sql FROM sqlite_schema ORDER BY type,name LIMIT 4").fetchall()
    require(rows == EXPECTED_SCHEMA or (allow_empty and not rows), "unexpected journal schema")
    return bool(rows)


class Journal:
    """Single-host SQLite journal, for a trusted coordinator.

    A transaction serializes cooperating writers. Exact retries are historical
    evidence only. Neither the database nor the actor labels authenticate users.
    """

    def __init__(self, path, stable):
        self.path = Path(path).absolute()
        genesis = canonical(initial(stable))
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            if not validate_schema(db, allow_empty=True):
                db.execute(GENESIS_SQL)
                db.execute(EVENTS_SQL)
                db.execute("INSERT INTO genesis VALUES (1, ?)", (genesis,))
            self.replay(db, genesis)
        self.expected_genesis = genesis

    @classmethod
    def open_existing(cls, path, stable):
        # Do not let a disappearing journal become a new generation zero.
        instance = cls.__new__(cls)
        instance.path = Path(path).absolute()
        instance.expected_genesis = canonical(initial(stable))
        return instance

    def connect(self):
        from contextlib import contextmanager

        @contextmanager
        def connection():
            if hasattr(self, "expected_genesis"):
                db = sqlite3.connect(self.path.absolute().as_uri() + "?mode=rw", uri=True, timeout=5)
            else:
                db = sqlite3.connect(self.path, timeout=5)
            try:
                configure_connection(db)
                db.execute("PRAGMA synchronous=FULL")
                with db:
                    yield db
            finally:
                db.close()
        return connection()

    @staticmethod
    def replay(db, expected_genesis):
        validate_schema(db)
        rows = db.execute("SELECT singleton, state FROM genesis LIMIT 2").fetchall()
        require(rows == [(1, expected_genesis)], "genesis mismatch")
        state = json.loads(expected_genesis)
        rows = db.execute("SELECT sequence, operation, command, observed_at, state FROM events ORDER BY sequence LIMIT 10001")
        for index, (seq, op, encoded, at, retained) in enumerate(rows, 1):
            require(index <= 10000 and type(seq) is int and seq == index
                    and type(op) is str and IDENT.fullmatch(op), "invalid journal sequence")
            require(type(encoded) is str and type(retained) is str
                    and len(encoded.encode("utf-8")) <= 8192
                    and len(retained.encode("utf-8")) <= 8192, "invalid journal row")
            from production_release_gate import unique_pairs
            command = json.loads(encoded, object_pairs_hook=unique_pairs)
            require(canonical(command) == encoded, "noncanonical command")
            state = transition(state, command, at)
            require(canonical(state) == retained, "journal replay mismatch")
        return state

    def read(self):
        with self.connect() as db:
            db.execute("BEGIN")
            return self.replay(db, self.expected_genesis)

    @classmethod
    def inspect_existing(cls, path, stable):
        """Read one coherent policy snapshot without creating or updating a journal."""
        uri = Path(path).absolute().as_uri() + "?mode=ro"
        db = sqlite3.connect(uri, uri=True, timeout=5)
        try:
            configure_connection(db)
            db.execute("PRAGMA query_only=ON")
            db.execute("BEGIN")
            return cls.replay(db, canonical(initial(stable)))
        finally:
            db.close()

    def apply(self, operation, command, now):
        require(isinstance(operation, str) and IDENT.fullmatch(operation), "invalid operation ID")
        encoded = canonical(command)
        require(len(encoded) <= 8192, "oversized command")
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            current = self.replay(db, self.expected_genesis)
            prior = db.execute("SELECT command, state FROM events WHERE operation=?", (operation,)).fetchone()
            if prior:
                require(prior[0] == encoded, "operation identity conflict")
                return {"historical_retry": True, "decision_state": json.loads(prior[1]), "current_state": current}
            require(current["generation"] < 10000, "journal capacity exhausted")
            updated = transition(current, command, now)
            db.execute("INSERT INTO events VALUES (?, ?, ?, ?, ?)", (updated["generation"], operation, encoded, now, canonical(updated)))
            return {"historical_retry": False, "decision_state": updated, "current_state": updated}

    def apply_intent(self, operation, intent, now, *, precommit_check=None):
        """Apply a typed operator intent against the current generation.

        Rollback resolves its exact target under the same SQLite write lock as
        the generation check and state transition. Operation IDs remain
        idempotent across retries even after the journal head has advanced.
        """
        require(isinstance(operation, str) and IDENT.fullmatch(operation), "invalid operation ID")
        require(isinstance(intent, dict) and isinstance(intent.get("kind"), str), "invalid intent")
        kind = intent["kind"]
        expected = {
            "stage": {"kind", "actor", "release", "basis_points"},
            "promote": {"kind", "actor", "reviewer", "health"},
            "rollback": {"kind", "actor", "reviewer"},
        }
        require(kind in expected and set(intent) == expected[kind], "invalid intent fields")
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            current = self.replay(db, self.expected_genesis)
            prior = db.execute("SELECT command, state FROM events WHERE operation=?", (operation,)).fetchone()
            if prior:
                previous = json.loads(prior[0])
                # For rollback, the target is intentionally derived from the
                # first attempt and retained in its event, not recomputed from
                # the newer state during a retry.
                require(all(previous.get(key) == value for key, value in intent.items()),
                        "operation identity conflict")
                return {"historical_retry": True, "decision_state": json.loads(prior[1]),
                        "current_state": current}
            require(current["generation"] < 10000, "journal capacity exhausted")
            command = dict(intent, generation=current["generation"])
            if kind == "rollback":
                target = current["stable"] if current["candidate"] is not None else current["previous"]
                require(target is not None, "no rollback target")
                command["target"] = target
            updated = transition(current, command, now)
            encoded = canonical(command)
            require(len(encoded) <= 8192, "oversized command")
            if precommit_check is not None:
                precommit_check()
            db.execute("INSERT INTO events VALUES (?, ?, ?, ?, ?)",
                       (updated["generation"], operation, encoded, now, canonical(updated)))
            # A second observation occurs before SQLite commits. The caller
            # must still protect artifact ancestors from untrusted writers;
            # this detects ordinary replacement during the journal operation.
            if precommit_check is not None:
                precommit_check()
            return {"historical_retry": False, "decision_state": updated, "current_state": updated}


def read_document(path):
    from production_release_gate import identity as file_identity, read_regular, unique_pairs

    path = Path(path).absolute()
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parent_before = file_identity(os.fstat(parent))
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        try:
            before = file_identity(os.fstat(fd))
            data = bytearray()
            read_regular(fd, 8192, data.extend)
            require(before == file_identity(os.fstat(fd)) ==
                    file_identity(os.stat(path.name, dir_fd=parent, follow_symlinks=False)),
                    "policy document identity changed")
            require(parent_before == file_identity(os.fstat(parent)) ==
                    file_identity(path.parent.lstat()), "policy parent identity changed")
        finally:
            os.close(fd)
    finally:
        os.close(parent)

    def reject_constant(_):
        raise ValueError("noninteger policy JSON")

    value = json.loads(data.decode("utf-8"), object_pairs_hook=unique_pairs,
                       parse_float=reject_constant, parse_constant=reject_constant)
    require(isinstance(value, dict), "policy document must be an object")
    return value


def main():
    import argparse
    import sys
    import time

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", required=True, type=Path)
    parser.add_argument("--genesis-release", required=True, type=Path)
    sub = parser.add_subparsers(dest="action", required=True)
    sub.add_parser("inspect")
    sub.add_parser("init")
    apply = sub.add_parser("apply", help="apply an exact, pre-authored transition command")
    apply.add_argument("--operation", required=True)
    apply.add_argument("--command", required=True, type=Path)
    stage = sub.add_parser("stage", help="stage a versioned candidate into a bounded shadow cohort")
    stage.add_argument("--operation", required=True)
    stage.add_argument("--actor", required=True)
    stage.add_argument("--release", required=True, type=Path)
    stage.add_argument("--artifact-root", required=True, type=Path,
                       help="directory containing the immutable release-ID/artifact+config bundle")
    stage.add_argument("--basis-points", required=True, type=int)
    promote = sub.add_parser("promote", help="promote only with a matching healthy shadow receipt")
    promote.add_argument("--operation", required=True)
    promote.add_argument("--actor", required=True)
    promote.add_argument("--reviewer", required=True)
    promote.add_argument("--health", required=True, type=Path)
    rollback = sub.add_parser("rollback", help="restore the exact previous version (or abort a canary)")
    rollback.add_argument("--operation", required=True)
    rollback.add_argument("--actor", required=True)
    rollback.add_argument("--reviewer", required=True)
    args = parser.parse_args()
    try:
        genesis = release(read_document(args.genesis_release))
        if args.action == "inspect":
            result = {"current_state": Journal.inspect_existing(args.database, genesis)}
        elif args.action == "init":
            journal = Journal(args.database, genesis)
            result = {"current_state": journal.read()}
        elif args.action == "apply":
            command = read_document(args.command)
            require(IDENT.fullmatch(args.operation), "invalid operation ID")
            journal = Journal.open_existing(args.database, genesis)
            result = journal.apply(args.operation, command, int(time.time()))
        else:
            journal = Journal.open_existing(args.database, genesis)
            if args.action == "stage":
                candidate = release(read_document(args.release))
                # A version hash is not a release until both immutable bundle
                # leaves are present and match it. Verify before mutating the
                # policy journal, under no-follow directory descriptors.
                import canary_artifacts

                def verify_candidate():
                    root_fd = os.open(args.artifact_root,
                                      os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                    try:
                        canary_artifacts.verify_release(root_fd, candidate)
                    finally:
                        os.close(root_fd)

                verify_candidate()
                intent = {"kind": "stage", "actor": args.actor,
                          "release": candidate, "basis_points": args.basis_points}
                result = journal.apply_intent(args.operation, intent, int(time.time()),
                                              precommit_check=verify_candidate)
                # Stage is already applied. Do not pass through the common
                # apply_intent call below a second time.
                print(canonical({"deployment_authorized": False,
                                 "shadow_policy_only": True, **result}))
                return 0
            elif args.action == "promote":
                intent = {"kind": "promote", "actor": args.actor,
                          "reviewer": args.reviewer, "health": read_document(args.health)}
            else:
                intent = {"kind": "rollback", "actor": args.actor, "reviewer": args.reviewer}
            result = journal.apply_intent(args.operation, intent, int(time.time()))
        print(canonical({"deployment_authorized": False, "shadow_policy_only": True, **result}))
    except (ValueError, TypeError, KeyError, OSError, sqlite3.Error, RecursionError):
        print("canary policy refused or unavailable", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
