from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import os
from pathlib import Path
import subprocess
import sys
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
import production_release_gate as gate

from canary_release import Journal, cohort, identity, read_document

A = {"commit": "a"*40, "artifact_sha256": "a"*64, "config_sha256": "b"*64}
B = {"commit": "b"*40, "artifact_sha256": "c"*64, "config_sha256": "d"*64}
C = {"commit": "c"*40, "artifact_sha256": "e"*64, "config_sha256": "f"*64}


class CanaryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "policy.db"
        self.j = Journal(self.path, A)

    def stage(self):
        return self.j.apply("stage", {"kind": "stage", "generation": 0, "actor": "operator", "release": B, "basis_points": 500}, 100)

    def promote_command(self):
        return {"kind": "promote", "generation": 1, "actor": "operator", "reviewer": "reviewer",
                "health": {"release_id": identity(B), "generation": 1, "start": 100, "end": 140,
                           "samples": 100, "errors": 1, "p99_ms": 1000, "feed_fresh": True,
                           "reconciled": True, "shadow_only": True}}

    def test_stage_promote_and_exact_rollback_restart(self):
        self.stage()
        command = self.promote_command()
        self.j.apply("promote", command, 141)
        reopened = Journal(self.path, A)
        self.assertEqual(reopened.read()["stable"], B)
        self.assertEqual(reopened.read()["previous"], A)
        rollback = {"kind": "rollback", "generation": 2, "actor": "operator", "reviewer": "reviewer", "target": A}
        reopened.apply("rollback", rollback, 142)
        self.assertEqual(reopened.read()["stable"], A)
        self.assertIsNone(reopened.read()["previous"])
        retry = reopened.apply("promote", command, 150)
        self.assertTrue(retry["historical_retry"])
        self.assertEqual(retry["decision_state"]["stable"], B)
        self.assertEqual(retry["current_state"]["stable"], A)
        with self.assertRaises(ValueError):
            reopened.apply("rollback", dict(rollback, target=C), 151)
        with self.assertRaises(ValueError):
            Journal(self.path, C)

    def test_bad_health_fails_closed_without_consuming_generation(self):
        self.stage()
        for key, value in [("release_id", identity(C)), ("generation", 0), ("start", 99),
                           ("end", 125), ("samples", 99), ("errors", 2), ("p99_ms", 1001),
                           ("feed_fresh", False), ("reconciled", False), ("shadow_only", False),
                           ("samples", True), ("end", 200)]:
            with self.subTest(key=key, value=value):
                cmd = self.promote_command()
                cmd["health"][key] = value
                with self.assertRaises(ValueError):
                    self.j.apply("bad", cmd, 141)
                self.assertEqual(self.j.read()["generation"], 1)
        with self.assertRaises(ValueError):
            self.j.apply("stale", self.promote_command(), 201)
        with self.assertRaises(ValueError):
            self.j.apply("same", dict(self.promote_command(), reviewer="operator"), 141)

    def test_canary_abort_preserves_stable(self):
        self.stage()
        cmd = {"kind": "rollback", "generation": 1, "actor": "a", "reviewer": "b", "target": C}
        with self.assertRaises(ValueError):
            self.j.apply("abort", cmd, 101)
        self.j.apply("abort", dict(cmd, target=A), 101)
        self.assertEqual(self.j.read()["stable"], A)
        self.assertIsNone(self.j.read()["candidate"])

    def test_generation_race_and_cohort(self):
        def attempt(candidate):
            try:
                self.j.apply(identity(candidate), {"kind": "stage", "generation": 0, "actor": "a",
                                                   "release": candidate, "basis_points": 1000}, 1)
                return True
            except ValueError:
                return False
        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual(sum(pool.map(attempt, [B, C])), 1)
        first = [cohort(B, f"worker-{i}", 1000) for i in range(1000)]
        self.assertEqual(first, [cohort(B, f"worker-{i}", 1000) for i in range(1000)])
        self.assertGreater(sum(first), 50)
        self.assertLess(sum(first), 150)
        with self.assertRaises(ValueError):
            cohort(B, "worker", 1001)

    def test_cli_inspect_and_apply_refuses_duplicate_keys(self):
        genesis = self.path.parent / "genesis.json"
        genesis.write_text(json.dumps(A))
        cmd = self.path.parent / "command.json"
        cmd.write_text('{"kind":"stage","kind":"rollback"}')
        cli = [sys.executable, str(Path(__file__).with_name("canary_release.py")),
               "--database", str(self.path), "--genesis-release", str(genesis)]
        result = subprocess.run(cli + ["inspect"], capture_output=True, text=True, check=True)
        self.assertFalse(json.loads(result.stdout)["deployment_authorized"])
        result = subprocess.run(cli + ["apply", "--operation", "dup", "--command", str(cmd)],
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(self.j.read()["generation"], 0)

    def test_document_rejects_unsafe_leaves_and_invalid_json(self):
        root = self.path.parent
        path = root / "input.json"
        path.write_text(json.dumps(A))
        self.assertEqual(read_document(path), A)
        alias = root / "alias"
        alias.symlink_to(path)
        with self.assertRaises(OSError):
            read_document(alias)
        alias.unlink()
        os.link(path, alias)
        with self.assertRaises(ValueError):
            read_document(path)
        alias.unlink()
        os.mkfifo(alias)
        with self.assertRaises(ValueError):
            read_document(alias)
        with self.assertRaises(ValueError):
            read_document(root)
        for data in (b"", b"[]", b"null", b'{"a":NaN}', b'{"a":Infinity}', b"\xff", b" " * 8193):
            with self.subTest(data=data[:20]):
                path.write_bytes(data)
                with self.assertRaises(ValueError):
                    read_document(path)

    def test_document_replacement_during_read(self):
        path = self.path.parent / "policy.json"
        raw = json.dumps(A).encode()
        path.write_bytes(raw)
        original = gate.read_regular
        def replaced(fd, limit, consume):
            original(fd, limit, consume)
            path.rename(path.with_name("old.json"))
            path.write_bytes(raw)
        with patch.object(gate, "read_regular", side_effect=replaced), self.assertRaises(ValueError):
            read_document(path)
        self.assertEqual(read_document(path), A)

    def test_document_parent_replacement_and_symlink_refused(self):
        parent = self.path.parent / "inputs"
        parent.mkdir()
        path = parent / "policy.json"
        raw = json.dumps(A).encode()
        path.write_bytes(raw)
        alias = parent.with_name("alias-parent")
        alias.symlink_to(parent, target_is_directory=True)
        with self.assertRaises(OSError):
            read_document(alias / path.name)
        original = gate.read_regular
        def replaced(fd, limit, consume):
            original(fd, limit, consume)
            parent.rename(parent.with_name("old-parent"))
            parent.mkdir()
            path.write_bytes(raw)
        with patch.object(gate, "read_regular", side_effect=replaced), self.assertRaises(ValueError):
            read_document(path)

    def test_document_rejects_noninteger_json(self):
        path = self.path.parent / "policy.json"
        for raw in (b'{"a":1.0}', b'{"a":1e999}', b'{"a":1e0}'):
            path.write_bytes(raw)
            with self.assertRaises(ValueError):
                read_document(path)

    def test_cli_requires_explicit_init_and_inspect_is_readonly(self):
        genesis = self.path.parent / "genesis.json"
        genesis.write_text(json.dumps(A))
        missing = self.path.parent / "missing.db"
        cmd = self.path.parent / "command.json"
        cmd.write_text(json.dumps({"kind": "stage", "generation": 0, "actor": "a", "release": B, "basis_points": 500}))
        cli = [sys.executable, str(Path(__file__).with_name("canary_release.py")),
               "--database", str(missing), "--genesis-release", str(genesis)]
        apply = ["apply", "--operation", "stage", "--command", str(cmd)]
        for action in (["inspect"], apply):
            result = subprocess.run(cli + action, capture_output=True, timeout=5)
            self.assertEqual(result.returncode, 1)
            self.assertEqual(result.stdout, b"")
            self.assertFalse(missing.exists())
        subprocess.run(cli + ["init"], capture_output=True, check=True, timeout=5)
        before = missing.read_bytes()
        result = subprocess.run(cli + ["inspect"], capture_output=True, check=True, timeout=5)
        self.assertEqual(json.loads(result.stdout)["current_state"]["generation"], 0)
        self.assertEqual(missing.read_bytes(), before)
        subprocess.run(cli + apply, capture_output=True, check=True, timeout=5)
        self.assertEqual(Journal.inspect_existing(missing, A)["generation"], 1)
        genesis.write_text(json.dumps(C))
        self.assertEqual(subprocess.run(cli + apply, capture_output=True, timeout=5).returncode, 1)
        self.assertEqual(Journal.inspect_existing(missing, A)["generation"], 1)

    def test_schema_refuses_unexpected_objects_before_mutation(self):
        for statement, cleanup in (
            ("CREATE TRIGGER surprise AFTER INSERT ON events BEGIN DELETE FROM events; END", "DROP TRIGGER surprise"),
            ("CREATE VIEW surprise AS SELECT * FROM events", "DROP VIEW surprise"),
            ("CREATE TABLE surprise (value TEXT)", "DROP TABLE surprise"),
            ("CREATE INDEX surprise ON events(observed_at)", "DROP INDEX surprise"),
        ):
            with self.subTest(statement=statement):
                with closing(sqlite3.connect(self.path)) as db, db:
                    db.execute(statement)
                for action in (self.j.read, self.stage, lambda: Journal(self.path, A),
                               lambda: Journal.inspect_existing(self.path, A)):
                    with self.assertRaises(ValueError):
                        action()
                with closing(sqlite3.connect(self.path)) as db, db:
                    self.assertEqual(db.execute("SELECT count(*) FROM events").fetchone(), (0,))
                    db.execute(cleanup)
        self.stage()
        self.assertEqual(self.j.read()["generation"], 1)

    def test_existing_read_binds_genesis_and_missing_db_is_not_created(self):
        with closing(sqlite3.connect(self.path)) as db, db:
            from canary_release import canonical, initial
            db.execute("UPDATE genesis SET state=?", (canonical(initial(C)),))
        for action in (self.j.read, self.stage, lambda: Journal.open_existing(self.path, A).read()):
            with self.assertRaises(ValueError):
                action()
        self.path.unlink()
        with self.assertRaises(sqlite3.Error):
            self.j.read()
        self.assertFalse(self.path.exists())

    def test_replay_refuses_oversized_and_nontext_rows(self):
        self.stage()
        with closing(sqlite3.connect(self.path)) as db, db:
            original = db.execute("SELECT command FROM events WHERE sequence=1").fetchone()[0]
        for bad in (b"{}", "é" * 4097, "x" * 70000, '{"kind":"stage","kind":"stage"}'):
            with self.subTest(length=len(bad)):
                with closing(sqlite3.connect(self.path)) as db, db:
                    db.execute("UPDATE events SET command=?", (bad,))
                for action in (self.j.read, self.stage, lambda: Journal.inspect_existing(self.path, A)):
                    with self.assertRaises((ValueError, sqlite3.Error)):
                        action()
                with closing(sqlite3.connect(self.path)) as db, db:
                    db.execute("UPDATE events SET command=?", (original,))
        self.assertEqual(self.j.read()["generation"], 1)

    def test_journal_connections_closed_on_success_and_refusal(self):
        connect = sqlite3.connect
        opened = []
        def tracked(*args, **kwargs):
            db = connect(*args, **kwargs)
            opened.append(db)
            return db
        with patch('canary_release.sqlite3.connect', side_effect=tracked):
            self.j.read()
            self.stage()
            Journal.inspect_existing(self.path, A)
            with self.assertRaises(ValueError):
                Journal.inspect_existing(self.path, C)
            with self.assertRaises(ValueError):
                self.j.apply("conflict", {"kind": "stage", "generation": 0,
                                           "actor": "a", "release": C, "basis_points": 500}, 101)
            with self.assertRaises(ValueError):
                Journal(self.path, C)
        self.assertEqual(len(opened), 6)
        for db in opened:
            with self.assertRaises(sqlite3.ProgrammingError):
                db.execute("SELECT 1")

    def test_replay_rejects_changed_retained_state(self):
        self.stage()
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE events SET state='{}'")
        with self.assertRaises(ValueError):
            self.j.read()


if __name__ == "__main__":
    unittest.main()
