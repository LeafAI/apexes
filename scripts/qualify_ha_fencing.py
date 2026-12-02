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
SCOPE = "00000000-0000-0000-0000-000000000001"
OWNERS = [f"00000000-0000-0000-0000-{n:012d}" for n in range(10, 14)]
OPS = [f"00000000-0000-0000-0000-{n:012d}" for n in range(20, 26)]
DIGESTS = [hashlib.sha256(f"synthetic-{n}".encode()).hexdigest() for n in range(8)]


def activate(epoch, owner, seq, digest, new_epoch, new_owner):
    return (
        f"SELECT apexes_ha.activate('{SCOPE}',{epoch},'{owner}',{seq},"
        f"'{digest}',{new_epoch},'{new_owner}','{DIGESTS[7]}');"
    )


def append(epoch, owner, seq, prior, digest, operation):
    return (
        f"SELECT apexes_ha.append('{SCOPE}',{epoch},'{owner}',{seq},"
        f"'{prior}','{digest}','{operation}');"
    )


def freeze(epoch, owner):
    return f"SELECT apexes_ha.freeze('{SCOPE}',{epoch},'{owner}');"


def refuse(cluster, statement, code="55000"):
    # Verify specific SQLSTATE; a syntax error cannot satisfy a refusal test.
    cluster.sql(f"""
        DO $$ BEGIN
            {statement.replace("SELECT ", "PERFORM ", 1)}
            RAISE EXCEPTION 'operation unexpectedly accepted';
        EXCEPTION WHEN SQLSTATE '{code}' THEN NULL; END $$;
    """)


def snapshot(cluster):
    return {
        name: json.loads(cluster.sql(
            f"SELECT coalesce(json_agg(t ORDER BY {order}), '[]')::text "
            f"FROM apexes_ha.{name} t;"
        ))
        for name, order in [
            ("head", "scope"), ("ownership", "scope, epoch"),
            ("entries", "scope, sequence")
        ]
    }


def race(cluster, statements):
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
        results = list(workers.map(call, statements))
    if sum(results) != 1:
        raise RuntimeError("race did not admit exactly one owner or writer")
    return results.index(True)


def qualify(binaries):
    if os.geteuid() == 0:
        raise RuntimeError("run as an unprivileged user, never root")
    schema = SCHEMA.read_text()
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
            refuse(primary, append(1, OWNERS[0], 1, DIGESTS[0], DIGESTS[1], OPS[0]))
            candidates = [activate(1, OWNERS[0], 0, DIGESTS[0], 2, owner) for owner in OWNERS[1:3]]
            owner = OWNERS[1 + race(primary, candidates)]
            first = append(2, owner, 1, DIGESTS[0], DIGESTS[1], OPS[0])
            primary.sql("SET ROLE wall_writer; " + first)
            assert primary.sql(first).strip() == "1"
            refuse(primary, append(2, owner, 1, DIGESTS[0], DIGESTS[2], OPS[0]))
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
            assert snapshot(primary)["head"][0]["sequence"] == 2
            primary.sql(freeze(2, owner))
            refuse(primary, append(2, owner, 3, second_digest, DIGESTS[4], OPS[4]))
            before = snapshot(primary)
            assert before["head"][0]["active"] is False
            run(primary.tool("pg_dump"), *primary.connection(), "-Fc", "-f", str(archive))
        # Source is stopped; restore never activates the previous owner.
        backup_digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        with Cluster(root, binaries, "restore") as restored:
            run(restored.tool("pg_restore"), *restored.connection(),
                "--exit-on-error", "--single-transaction", "--no-owner",
                "--no-privileges", str(archive))
            assert snapshot(restored) == before
            refuse(restored, append(2, owner, 3, second_digest, DIGESTS[4], OPS[4]))
            refuse(restored, activate(2, owner, 1, second_digest, 3, OWNERS[3]))
            refuse(restored, activate(2, owner, 2, second_digest, 2, OWNERS[3]))
            start = time.monotonic_ns()
            restored.sql(activate(2, owner, 2, second_digest, 3, OWNERS[3]))
            handoff_ms = (time.monotonic_ns() - start) / 1_000_000
            refuse(restored, append(2, owner, 3, second_digest, DIGESTS[4], OPS[4]))
            restored.sql(append(3, OWNERS[3], 3, second_digest, DIGESTS[4], OPS[4]))
            after = snapshot(restored)
            assert after["head"][0]["sequence"] == 3
            assert after["head"][0]["digest"] == DIGESTS[4]
            assert after["entries"][:2] == before["entries"]
            assert after["ownership"][:2] == before["ownership"]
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
            "local_post_restore_activation_ms": handoff_ms,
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
