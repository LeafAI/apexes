#!/usr/bin/env python3
"""Synthetic concurrent ownership and offline recovery qualification."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time

from qualify_postgres_backup import Cluster, run

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = ROOT / "deploy/ha/fenced-journal.sql"
from ha_fencing_history import (SCOPE, RACE_SCOPE, OWNERS, OPS, DIGESTS, rows,
                                check_phase, validate_history, exact)


def activate(epoch, owner, seq, digest, new_epoch, new_owner, *, scope=SCOPE):
    return (
        f"SELECT apexes_ha.activate('{scope}',{epoch},'{owner}',{seq},"
        f"'{digest}',{new_epoch},'{new_owner}','{DIGESTS[7]}');"
    )


def append(epoch, owner, seq, prior, digest, operation, *, scope=SCOPE):
    return (
        f"SELECT apexes_ha.append('{scope}',{epoch},'{owner}',{seq},"
        f"'{prior}','{digest}','{operation}');"
    )


def freeze(epoch, owner, *, scope=SCOPE):
    return f"SELECT apexes_ha.freeze('{scope}',{epoch},'{owner}');"


def refuse(cluster, statement, code="55000"):
    # Verify specific SQLSTATE; a syntax error cannot satisfy a refusal test.
    cluster.sql(f"""
        DO $$ BEGIN
            {statement.replace("SELECT ", "PERFORM ", 1)}
            RAISE EXCEPTION 'operation unexpectedly accepted';
        EXCEPTION WHEN SQLSTATE '{code}' THEN NULL; END $$;
    """)


def snapshot(cluster, scope=None):
    where = f" WHERE scope = '{scope}'" if scope else ""
    return {
        name: json.loads(cluster.sql(
            f"SELECT coalesce(json_agg(t ORDER BY {order}), '[]')::text "
            f"FROM apexes_ha.{name} t{where};"
        ))
        for name, order in [
            ("head", "scope"), ("ownership", "scope, epoch"),
            ("entries", "scope, sequence")
        ]
    }


def race_results(cluster, statements):
    if len(statements) != 2:
        raise ValueError("exactly two concurrent statements required")
    def call(statement):
        result = subprocess.run(
            [cluster.tool("psql"), "-X", "-qAt", "-v", "ON_ERROR_STOP=1",
             "-v", "VERBOSITY=verbose", *cluster.connection()],
            input=statement, text=True, capture_output=True, timeout=10,
            env={"PATH": os.defpath, "LC_ALL": "C", "TZ": "UTC"},
            check=False,
        )
        if result.returncode == 0:
            return True
        if result.returncode == 3 and "55000:" in result.stderr:
            return False
        raise RuntimeError("unexpected race failure")
    with ThreadPoolExecutor(max_workers=2) as workers:
        return list(workers.map(call, statements))


def race(cluster, statements):
    results = race_results(cluster, statements)
    if sum(results) != 1:
        raise RuntimeError("race did not admit exactly one owner or writer")
    return results.index(True)


def qualify_freeze_race(cluster, history):
    # The restored cluster has deliberately stripped grants. Install only
    # synthetic roles; exercise both function-level and table-level denial.
    cluster.sql(f"""
        BEGIN;
        REVOKE ALL ON SCHEMA apexes_ha FROM PUBLIC;
        REVOKE ALL ON ALL TABLES IN SCHEMA apexes_ha FROM PUBLIC;
        REVOKE ALL ON ALL FUNCTIONS IN SCHEMA apexes_ha FROM PUBLIC;
        CREATE ROLE fence_writer NOLOGIN;
        CREATE ROLE fence_coordinator NOLOGIN;
        CREATE ROLE fence_outsider NOLOGIN;
        GRANT USAGE ON SCHEMA apexes_ha TO fence_writer, fence_coordinator, fence_outsider;
        GRANT EXECUTE ON FUNCTION apexes_ha.append(uuid,bigint,uuid,bigint,text,text,uuid) TO fence_writer;
        GRANT EXECUTE ON FUNCTION apexes_ha.activate(uuid,bigint,uuid,bigint,text,bigint,uuid,text),
            apexes_ha.freeze(uuid,bigint,uuid) TO fence_coordinator;
        INSERT INTO apexes_ha.head(scope,epoch,owner,digest)
          VALUES ('{RACE_SCOPE}',1,'{OWNERS[0]}','{DIGESTS[0]}');
        INSERT INTO apexes_ha.ownership VALUES
          ('{RACE_SCOPE}',1,'{OWNERS[0]}','{DIGESTS[7]}');
        COMMIT;
    """)
    initial = rows(RACE_SCOPE, [(1, 0)], [], False)
    exact(snapshot(cluster, RACE_SCOPE), initial, "race genesis differs")
    activation = activate(1, OWNERS[0], 0, DIGESTS[0], 2, OWNERS[1], scope=RACE_SCOPE)
    write = append(2, OWNERS[1], 1, DIGESTS[0], DIGESTS[5], OPS[5], scope=RACE_SCOPE)
    freeze_call = freeze(2, OWNERS[1], scope=RACE_SCOPE)
    def denied(role, statement):
        # The command must fail with insufficient privilege, not a fence
        # conflict. SET ROLE and the DO block use the same connection.
        cluster.sql(f"""
            SET ROLE {role};
            DO $$ BEGIN
                {statement.replace("SELECT ", "PERFORM ", 1)}
                RAISE EXCEPTION 'unexpected privilege';
            EXCEPTION WHEN insufficient_privilege THEN NULL; END $$;
        """)
    for role, operations in (
            ("fence_writer", (activation, freeze_call)),
            ("fence_coordinator", (write,)),
            ("fence_outsider", (activation, freeze_call, write))):
        for operation in operations:
            denied(role, operation)
    for role in ("fence_writer", "fence_coordinator", "fence_outsider"):
        for table in ("head", "ownership", "entries"):
            denied(role, f"SELECT count(*) FROM apexes_ha.{table};")
            denied(role, f"DELETE FROM apexes_ha.{table};")
    exact(snapshot(cluster, RACE_SCOPE), initial, "denied operations changed genesis")
    if cluster.sql("SET ROLE fence_coordinator; " + activation).strip() != "2":
        raise RuntimeError("coordinator activation failed")
    exact(snapshot(cluster, RACE_SCOPE), rows(RACE_SCOPE, [(1, 0), (2, 1)], [], True),
          "race activation differs")
    freeze_ok, appended = race_results(cluster, [
        "SET ROLE fence_coordinator; " + freeze_call,
        "SET ROLE fence_writer; " + write,
    ])
    if not freeze_ok:
        raise RuntimeError("freeze must succeed in either serialization order")
    entries = [(2, 5, 5)] if appended else []
    expected = rows(RACE_SCOPE, [(1, 0), (2, 1)], entries, False)
    check_phase(cluster, snapshot, history, "freeze_race", expected, RACE_SCOPE)
    # Even an exact retry from the old epoch is refused after freezing.
    refuse(cluster, write)
    exact(snapshot(cluster, RACE_SCOPE), expected, "frozen retry changed rows")
    exact(snapshot(cluster, SCOPE), history["final"], "independent scope changed")
    return appended


def qualify(binaries):
    if os.geteuid() == 0:
        raise RuntimeError("run as an unprivileged user, never root")
    schema = SCHEMA.read_text()
    history = {}
    with tempfile.TemporaryDirectory(prefix="apexes-ha-") as directory:
        root = Path(directory)
        archive = root / "frozen.dump"
        with Cluster(root, binaries, "primary") as primary:
            primary.sql(schema)
            primary.sql(f"""
                INSERT INTO apexes_ha.head(scope, epoch, owner, digest)
                VALUES ('{SCOPE}',1,'{OWNERS[0]}','{DIGESTS[0]}');
                INSERT INTO apexes_ha.ownership VALUES
                ('{SCOPE}',1,'{OWNERS[0]}','{DIGESTS[7]}');
                CREATE ROLE wall_writer NOLOGIN;
                GRANT USAGE ON SCHEMA apexes_ha TO wall_writer;
                GRANT EXECUTE ON FUNCTION apexes_ha.append(uuid,bigint,uuid,bigint,text,text,uuid) TO wall_writer;
            """)
            check_phase(primary, snapshot, history, "genesis", rows(SCOPE, [(1, 0)], [], False))
            refuse(primary, append(1, OWNERS[0], 1, DIGESTS[0], DIGESTS[1], OPS[0]))
            candidates = [activate(1, OWNERS[0], 0, DIGESTS[0], 2, owner) for owner in OWNERS[1:3]]
            owner_index = 1 + race(primary, candidates)
            owner = OWNERS[owner_index]
            ownership = [(1, 0), (2, owner_index)]
            check_phase(primary, snapshot, history, "activated", rows(SCOPE, ownership, [], True))
            first = append(2, owner, 1, DIGESTS[0], DIGESTS[1], OPS[0])
            primary.sql("SET ROLE wall_writer; " + first)
            if primary.sql(first).strip() != "1":
                raise RuntimeError("exact append retry failed")
            refuse(primary, append(2, owner, 1, DIGESTS[0], DIGESTS[2], OPS[0]))
            check_phase(primary, snapshot, history, "first_append", rows(SCOPE, ownership, [(2, 1, 0)], True))
            # The writer cannot bypass the fence or activate ownership.
            primary.sql(f"""
                SET ROLE wall_writer;
                DO $$ BEGIN
                    UPDATE apexes_ha.head SET active = true;
                    RAISE EXCEPTION 'direct update accepted';
                EXCEPTION WHEN insufficient_privilege THEN NULL; END $$;
            """)
            candidates = [
                append(2, owner, 2, DIGESTS[1], DIGESTS[i], OPS[i])
                for i in (2, 3)
            ]
            winner = 2 + race(primary, candidates)
            second_digest = DIGESTS[winner]
            primary.sql("BEGIN; " + append(2, owner, 3, second_digest, DIGESTS[4], OPS[4]) + " ROLLBACK;")
            entries = [(2, 1, 0), (2, winner, winner)]
            check_phase(primary, snapshot, history, "after_rollback", rows(SCOPE, ownership, entries, True))
            primary.sql(freeze(2, owner))
            refuse(primary, append(2, owner, 3, second_digest, DIGESTS[4], OPS[4]))
            check_phase(primary, snapshot, history, "frozen", rows(SCOPE, ownership, entries, False))
            before = snapshot(primary)
            run(primary.tool("pg_dump"), *primary.connection(), "-Fc", "-f", str(archive))
        # Source is stopped; restore never activates the previous owner.
        backup_digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        with Cluster(root, binaries, "restore") as restored:
            run(restored.tool("pg_restore"), *restored.connection(),
                "--exit-on-error", "--single-transaction", "--no-owner",
                "--no-privileges", str(archive))
            exact(snapshot(restored), before, "restored rows differ")
            check_phase(restored, snapshot, history, "restored", rows(SCOPE, ownership, entries, False))
            refuse(restored, append(2, owner, 3, second_digest, DIGESTS[4], OPS[4]))
            refuse(restored, activate(2, owner, 1, second_digest, 3, OWNERS[3]))
            refuse(restored, activate(2, owner, 2, second_digest, 2, OWNERS[3]))
            start = time.monotonic_ns()
            restored.sql(activate(2, owner, 2, second_digest, 3, OWNERS[3]))
            handoff_ns = time.monotonic_ns() - start
            ownership = ownership + [(3, 3)]
            check_phase(restored, snapshot, history, "reactivated", rows(SCOPE, ownership, entries, True))
            refuse(restored, append(2, owner, 3, second_digest, DIGESTS[4], OPS[4]))
            restored.sql(append(3, OWNERS[3], 3, second_digest, DIGESTS[4], OPS[4]))
            check_phase(restored, snapshot, history, "final",
                        rows(SCOPE, ownership, entries + [(3, 4, 4)], True))
            race_appended = qualify_freeze_race(restored, history)
            validate_history(history, owner_index, winner, race_appended)
        return {
            "kind": "synthetic_frozen_postgres_handoff",
            "postgres": run(str(binaries / "postgres"), "--version").strip(),
            "schema_sha256": hashlib.sha256(schema.encode()).hexdigest(),
            "backup_sha256": backup_digest,
            "concurrent_activation_single_winner": True,
            "concurrent_append_single_winner": True,
            "stale_and_inactive_owner_refused": True,
            "writer_cannot_directly_mutate_head": True,
            "exact_frozen_rows_restored": True,
            "rolled_back_entry_not_retained": True,
            "local_post_restore_activation_ms": handoff_ns // 1_000_000,
            "local_post_restore_activation_ns": handoff_ns,
            "activation_winner": owner_index,
            "append_winner": winner,
            "freeze_race_append_committed": race_appended,
            "history": history,
            "role_matrix_refused": True,
            "freeze_race_serialized": True,
            "scope_isolation_verified": True,
            "deployment_failover_qualified": False,
            "exchange_fencing_qualified": False,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bindir", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(qualify(args.pg_bindir.resolve()), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
