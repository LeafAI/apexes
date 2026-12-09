#!/usr/bin/env python3
"""Local, transactional shadow-release policy; never authorizes real trading."""
import hashlib
import ipaddress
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
    base_fields = {
        "release_id", "generation", "start", "end", "samples",
        "errors", "p99_ms", "feed_fresh", "reconciled", "shadow_only",
    }
    require(type(value) is dict and set(value) in (base_fields, base_fields | {"transport"}),
            "invalid health receipt")
    if "transport" in value:
        transport = value["transport"]
        require(type(transport) is dict and transport.get("scheme") in ("http", "https"),
                "invalid health transport receipt")
        if transport["scheme"] == "http":
            require(set(transport) == {"scheme", "hostname", "port"},
                    "invalid loopback health transport receipt")
            hostname = transport["hostname"]
            require(type(hostname) is str and hostname == hostname.lower()
                    and not hostname.endswith("."), "invalid loopback health hostname")
            try:
                loopback = ipaddress.ip_address(hostname).is_loopback
            except (TypeError, ValueError):
                loopback = hostname == "localhost"
            require(loopback, "HTTP health transport must be loopback only")
        else:
            require(set(transport) == {
                "scheme", "hostname", "port", "ca_sha256",
                "client_certificate_sha256", "tls_min_version",
            }, "invalid mutual TLS health transport receipt")
            hostname = transport["hostname"]
            require(type(hostname) is str and hostname == hostname.lower()
                    and not hostname.endswith(".") and len(hostname) <= 253,
                    "invalid TLS server identity")
            try:
                ipaddress.ip_address(hostname)
            except ValueError:
                labels = hostname.split(".")
                require(all(1 <= len(label) <= 63
                            and re.fullmatch(r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?", label)
                            for label in labels), "invalid TLS server hostname")
            for digest_name in ("ca_sha256", "client_certificate_sha256"):
                require(type(transport[digest_name]) is str
                        and HEX.fullmatch(transport[digest_name]),
                        "invalid TLS trust digest")
            require(transport["tls_min_version"] == "1.2",
                    "health TLS minimum version must be 1.2 or newer")
        require(type(transport["port"]) is int and 0 < transport["port"] <= 65535,
                "invalid health transport port")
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


def validate_artifact_verification(value, selected):
    """Validate the immutable byte receipt generated by the artifact verifier."""
    require(isinstance(value, dict) and set(value) == {"release_id", "artifact", "config"},
            "invalid artifact verification receipt")
    require(value["release_id"] == identity(selected), "artifact verification release mismatch")
    for name, expected_digest, maximum in (
        ("artifact", selected["artifact_sha256"], 1 << 30),
        ("config", selected["config_sha256"], 4 << 20),
    ):
        item = value[name]
        require(isinstance(item, dict) and set(item) == {"bytes", "sha256"}
                and number(item["bytes"], 1, maximum)
                and isinstance(item["sha256"], str) and HEX.fullmatch(item["sha256"])
                and item["sha256"] == expected_digest,
                f"invalid {name} artifact verification")
    return value


def validate_approval_verification(value, state, now):
    """Validate the compact receipt produced by the independent signer gate."""
    fields = {"version", "operation", "namespace", "generation", "statement_sha256",
              "decision_sha256", "registry_sha256", "state_sha256", "reviewed_at",
              "signatures", "approval_verified", "deployment_authorized", "journal_mutated"}
    require(type(value) is dict and set(value) == fields,
            "invalid approval verification receipt")
    require(type(value["version"]) is int and value["version"] == 1
            and type(value["operation"]) is str and IDENT.fullmatch(value["operation"])
            and type(value["namespace"]) is str and IDENT.fullmatch(value["namespace"]),
            "invalid approval receipt identity")
    require(type(value["generation"]) is int and value["generation"] == state["generation"]
            and type(value["reviewed_at"]) is int and value["reviewed_at"] == now,
            "approval receipt generation or time mismatch")
    for key in ("statement_sha256", "decision_sha256", "registry_sha256", "state_sha256"):
        require(type(value[key]) is str and HEX.fullmatch(value[key]),
                "invalid approval receipt digest")
    state_digest = hashlib.sha256((canonical(state) + "\n").encode("ascii")).hexdigest()
    require(value["state_sha256"] == state_digest,
            "approval receipt does not bind current policy")
    signatures = value["signatures"]
    require(type(signatures) is dict and set(signatures) == {"actor", "reviewer"},
            "invalid approval signatures")
    identities, keys = set(), set()
    for role in ("actor", "reviewer"):
        item = signatures[role]
        require(type(item) is dict and set(item) == {"identity", "key_sha256", "signature_sha256"}
                and type(item["identity"]) is str and IDENT.fullmatch(item["identity"]),
                "invalid approval signature identity")
        identities.add(item["identity"])
        for key in ("key_sha256", "signature_sha256"):
            require(type(item[key]) is str and HEX.fullmatch(item[key]),
                    "invalid approval signature digest")
            if key == "key_sha256":
                keys.add(item[key])
    require(len(identities) == 2 and len(keys) == 2,
            "independent actor and reviewer required")
    require(value["approval_verified"] is True
            and value["deployment_authorized"] is False
            and value["journal_mutated"] is False,
            "invalid approval receipt claims")
    return value


def approval_selection(value):
    """An independently provisioned trust selection, never learned from an event."""
    require(type(value) is dict and set(value) == {"namespace", "registry_sha256"},
            "invalid approval trust selection fields")
    require(type(value["namespace"]) is str and IDENT.fullmatch(value["namespace"])
            and type(value["registry_sha256"]) is str and HEX.fullmatch(value["registry_sha256"]),
            "invalid approval trust selection")
    return dict(value)


def require_selected_approval(command, selection):
    """Admit a previously replay-validated receipt under the selected trust root.

    This is a local receipt check under a trusted journal/coordinator, not
    signature re-verification or protection against a database administrator.
    """
    receipt = command.get("approval_verification")
    require(type(receipt) is dict and receipt.get("approval_verified") is True,
            "policy transition lacks independently verified approval")
    require(receipt.get("namespace") == selection["namespace"]
            and receipt.get("registry_sha256") == selection["registry_sha256"],
            "approval registry or namespace differs from selected trust root")
    signatures = receipt.get("signatures")
    require(type(signatures) is dict and all(
        type(signatures.get(role)) is dict
        and signatures[role].get("identity") == command.get(role)
        and type(command.get(role)) is str
        for role in ("actor", "reviewer")), "approval signer does not bind command role")
    return receipt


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
    require(isinstance(kind, str) and kind in extra, "invalid command kind")
    expected_fields = fields | extra[kind]
    allowed = (expected_fields, expected_fields | {"artifact_verification"},
               expected_fields | {"approval_verification"},
               expected_fields | {"artifact_verification", "approval_verification"})
    require(set(command) in allowed, "invalid command fields")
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
    if "artifact_verification" in command:
        selected = result["candidate"] if kind == "stage" else result["stable"]
        validate_artifact_verification(command["artifact_verification"], selected)
    if "approval_verification" in command:
        require(kind in ("promote", "rollback"), "approval is only valid for promotion or rollback")
        receipt = validate_approval_verification(command["approval_verification"], state, now)
        require(all(receipt["signatures"][role]["identity"] == command[role]
                    for role in ("actor", "reviewer")),
                "approval signer does not bind command role")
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
    def replay_with_stable_change(db, expected_genesis, *, selected_approval=None):
        """Replay the journal and retain the last event that changed stable.

        The event is returned only after the complete chain, approval receipt
        bindings, and retained states have been replay-verified. It is evidence
        for a shadow-only watcher, not deployment authorization.
        """
        selection = approval_selection(selected_approval) if selected_approval is not None else None
        validate_schema(db)
        rows = db.execute("SELECT singleton, state FROM genesis LIMIT 2").fetchall()
        require(rows == [(1, expected_genesis)], "genesis mismatch")
        state = json.loads(expected_genesis)
        last_stable_change = None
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
            previous = state
            state = transition(state, command, at)
            if "approval_verification" in command:
                require(command["approval_verification"]["operation"] == op,
                        "approval operation does not match journal event")
            if selection is not None and command["kind"] in ("promote", "rollback"):
                require_selected_approval(command, selection)
            require(canonical(state) == retained, "journal replay mismatch")
            if state["stable"] != previous["stable"]:
                last_stable_change = {
                    "generation": state["generation"],
                    "operation": op,
                    "command": command,
                    "stable": state["stable"],
                }
        return state, last_stable_change

    @staticmethod
    def replay(db, expected_genesis):
        return Journal.replay_with_stable_change(db, expected_genesis)[0]

    def read(self):
        with self.connect() as db:
            db.execute("BEGIN")
            return self.replay(db, self.expected_genesis)

    @classmethod
    def inspect_existing_with_stable_change(cls, path, stable, *, selected_approval=None):
        """Read policy state and last stable-changing event in one read snapshot."""
        uri = Path(path).absolute().as_uri() + "?mode=ro"
        db = sqlite3.connect(uri, uri=True, timeout=5)
        try:
            configure_connection(db)
            db.execute("PRAGMA query_only=ON")
            db.execute("BEGIN")
            return cls.replay_with_stable_change(db, canonical(initial(stable)), selected_approval=selected_approval)
        finally:
            db.close()

    @classmethod
    def inspect_existing(cls, path, stable, *, selected_approval=None):
        """Read one coherent policy snapshot without creating or updating a journal."""
        return cls.inspect_existing_with_stable_change(path, stable, selected_approval=selected_approval)[0]

    def apply(self, operation, command, now):
        require(isinstance(operation, str) and IDENT.fullmatch(operation), "invalid operation ID")
        require(isinstance(command, dict)
                and "artifact_verification" not in command
                and "approval_verification" not in command,
                "artifact and approval verification receipts are coordinator-generated")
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

    def apply_intent(self, operation, intent, now, *, precommit_check=None,
                     authorization_check=None, historical_authorization_check=None):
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
            prior = db.execute("SELECT command, state, sequence, observed_at FROM events WHERE operation=?", (operation,)).fetchone()
            if prior:
                previous = json.loads(prior[0])
                # For rollback, the target is intentionally derived from the
                # first attempt and retained in its event, not recomputed from
                # the newer state during a retry.
                require(all(key in previous and canonical(previous[key]) == canonical(value)
                            for key, value in intent.items()),
                        "operation identity conflict")
                if historical_authorization_check is not None:
                    require(authorization_check is not None, "historical approval requires an authorization gate")
                    receipt = previous.get("approval_verification")
                    require(receipt is not None and previous.get("artifact_verification") is not None,
                            "historical operation lacks verified approval or artifacts")
                    before = self.expected_genesis if prior[2] == 1 else db.execute(
                        "SELECT state FROM events WHERE sequence=?", (prior[2] - 1,)).fetchone()[0]
                    original_command = {key: value for key, value in previous.items()
                                        if key not in ("approval_verification", "artifact_verification")}
                    checked = historical_authorization_check(
                        json.loads(before), original_command, json.loads(prior[1]), prior[3])
                    require(checked == receipt, "historical approval does not match retained receipt")
                return {"historical_retry": True, "decision_state": json.loads(prior[1]),
                        "current_state": current,
                        "artifact_verification": previous.get("artifact_verification"),
                        "approval_verification": previous.get("approval_verification")}
            require(current["generation"] < 10000, "journal capacity exhausted")
            command = dict(intent, generation=current["generation"])
            if kind == "rollback":
                target = current["stable"] if current["candidate"] is not None else current["previous"]
                require(target is not None, "no rollback target")
                command["target"] = target
            updated = transition(current, command, now)
            approval_receipt = None
            if authorization_check is not None:
                approval_receipt = authorization_check(current, dict(command), updated)
                require(isinstance(approval_receipt, dict), "approval verifier returned no receipt")
                command["approval_verification"] = approval_receipt
                verified_updated = transition(current, command, now)
                require(verified_updated == updated, "approval receipt changed policy selection")
                updated = verified_updated
            verification = None
            if precommit_check is not None:
                verification = precommit_check(updated)
                require(isinstance(verification, dict), "artifact verifier returned no receipt")
                command["artifact_verification"] = verification
                verified_updated = transition(current, command, now)
                require(verified_updated == updated, "artifact receipt changed policy selection")
                updated = verified_updated
            encoded = canonical(command)
            require(len(encoded) <= 8192, "oversized command")
            db.execute("INSERT INTO events VALUES (?, ?, ?, ?, ?)",
                       (updated["generation"], operation, encoded, now, canonical(updated)))
            # Re-hash the exact selected release before SQLite commits and
            # compare the second observation with the journaled byte receipt.
            if authorization_check is not None:
                retry_command = {key: value for key, value in command.items()
                                 if key not in ("approval_verification", "artifact_verification")}
                require(authorization_check(current, retry_command, updated) == approval_receipt,
                        "approval evidence changed before journal commit")
            if precommit_check is not None:
                require(precommit_check(updated) == verification,
                        "artifact changed before journal commit")
            return {"historical_retry": False, "decision_state": updated,
                    "current_state": updated, "artifact_verification": verification,
                    "approval_verification": approval_receipt}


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


def build_parser():
    import argparse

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
    promote.add_argument("--artifact-root", required=True, type=Path,
                         help="directory containing the exact candidate release bundle")
    rollback = sub.add_parser("rollback", help="restore the exact previous version (or abort a canary)")
    rollback.add_argument("--operation", required=True)
    rollback.add_argument("--actor", required=True)
    rollback.add_argument("--reviewer", required=True)
    rollback.add_argument("--artifact-root", required=True, type=Path,
                          help="directory containing the exact selected rollback release bundle")
    return parser


def apply_stage(journal, args, now):
    import canary_artifacts

    candidate = release(read_document(args.release))

    def verify_candidate(state=None):
        selected = candidate if state is None else state["candidate"]
        return canary_artifacts.verify_release_root(args.artifact_root, selected)

    # Fail before opening the write transaction, then recheck on both sides
    # of the journal insert while the generation lock is held.
    verify_candidate()
    intent = {"kind": "stage", "actor": args.actor,
              "release": candidate, "basis_points": args.basis_points}
    return journal.apply_intent(args.operation, intent, now,
                                precommit_check=verify_candidate)


def apply_promote(journal, args, now):
    import canary_artifacts

    intent = {"kind": "promote", "actor": args.actor,
              "reviewer": args.reviewer, "health": read_document(args.health)}

    def verify_promoted(state):
        return canary_artifacts.verify_release_root(args.artifact_root, state["stable"])

    return journal.apply_intent(args.operation, intent, now,
                                precommit_check=verify_promoted)


def apply_rollback(journal, args, now):
    import canary_artifacts

    intent = {"kind": "rollback", "actor": args.actor, "reviewer": args.reviewer}

    def verify_rollback_target(state):
        return canary_artifacts.verify_release_root(args.artifact_root, state["stable"])

    return journal.apply_intent(args.operation, intent, now,
                                precommit_check=verify_rollback_target)


def execute_action(args):
    import time

    genesis = release(read_document(args.genesis_release))
    if args.action == "inspect":
        return {"current_state": Journal.inspect_existing(args.database, genesis)}
    if args.action == "init":
        journal = Journal(args.database, genesis)
        return {"current_state": journal.read()}
    journal = Journal.open_existing(args.database, genesis)
    now = int(time.time())
    if args.action == "apply":
        require(IDENT.fullmatch(args.operation), "invalid operation ID")
        return journal.apply(args.operation, read_document(args.command), now)
    if args.action == "stage":
        return apply_stage(journal, args, now)
    if args.action == "promote":
        return apply_promote(journal, args, now)
    return apply_rollback(journal, args, now)


def main():
    import sys

    args = build_parser().parse_args()
    try:
        result = execute_action(args)
        print(canonical({"deployment_authorized": False, "shadow_policy_only": True, **result}))
    except (ValueError, TypeError, KeyError, OSError, sqlite3.Error, RecursionError):
        print("canary policy refused or unavailable", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
