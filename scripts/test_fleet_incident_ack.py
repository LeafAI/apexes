"""Disposable signed multi-operator acknowledgements and recurrence tests."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import sys
import hashlib
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import unittest

import canary_audit as audit
import fleet_incident_ack as ack
import record_fleet_incidents as history
from test_collect_fleet_observations import selection


def sign(path, statement, key):
    message = path / "message"
    signature = path / "signature"
    message.write_bytes(ack.SIGN_DOMAIN + audit.canonical(statement))
    subprocess.run(["openssl", "pkeyutl", "-sign", "-inkey", str(key),
                    "-rawin", "-in", str(message), "-out", str(signature)],
                   check=True, capture_output=True, timeout=5)
    return signature


class SharedAckTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="fleet-ack-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.selected = selection()
        config = self.root / "config.json"
        raw = audit.canonical({"schema_version": 1, "sessions": [self.selected]})
        config.write_bytes(raw)
        self.pin = history.sha(raw)
        self.history = self.root / "history.sqlite"
        self.db = self.root / "ack.sqlite"
        self.head = history.GENESIS
        self.ack_head = ack.GENESIS
        self.now = 10**12
        self.keys = {}
        operators = []
        for name in ("alice", "bob"):
            private = self.root / (name + ".pem")
            subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519", "-out", str(private)],
                           check=True, capture_output=True, timeout=5)
            public = subprocess.check_output(["openssl", "pkey", "-in", str(private), "-pubout"])
            der = subprocess.check_output(["openssl", "pkey", "-in", str(private), "-pubout", "-outform", "DER"])
            self.keys[name] = private
            operators.append({"identity": name, "key_sha256": hashlib.sha256(der).hexdigest(),
                              "public_key_pem": public.decode("ascii")})
        self.registry = self.root / "registry"
        self.registry_raw = audit.canonical({"schema_version": 1, "namespace": "team",
                                             "fleet_config_sha256": self.pin, "operators": operators})
        self.registry.write_bytes(self.registry_raw)
        self.args = argparse.Namespace(config=config, config_sha256=self.pin, history=self.history,
            registry=self.registry, registry_sha256=history.sha(self.registry_raw), head_sha256=self.head,
            ack_db=self.db, ack_head_sha256=self.ack_head)
        self.add("running", "fresh_priced")
        self.add("halted", "not_fresh")

    def add(self, health, snapshot, gap=False):
        rows = history.selected(self.args)
        with history.database(self.history, write=True) as db:
            history.initialize(db, self.pin, True)
            count, previous, head, _ = history.replay(db, rows, self.pin)
            self.now += 40 * 10**9 if gap else 10**9
            states = [history.identity(self.selected) | {"health": health, "snapshot": snapshot}]
            body = history.make_body(count + 1, head, self.pin, self.now, self.now, states,
                                     previous, "a" * 64)
            raw = audit.canonical(body)
            self.head = history.sha(history.DOMAIN + raw)
            db.execute("INSERT INTO sweeps VALUES (?,?,?)", (count + 1, raw, self.head))
        self.args.head_sha256 = self.head
        self.now += 1

    def active(self, axis="health"):
        with history.database(self.history, write=False) as db:
            active, _, _ = ack.selected_history(self.args, db)
        return active[("alpha", axis)]["occurrence_id"]

    def prepare(self, actor="alice", axis="health"):
        self.args.action, self.args.actor = "prepare", actor
        self.args.occurrence_id = self.active(axis)
        self.args.lifetime_seconds = 120
        return ack.operation(self.args, self.now)

    def submit(self, statement, signer="alice", *, now=None):
        path = self.root / "statement"
        path.write_bytes(audit.canonical(statement))
        self.args.action = "acknowledge"
        self.args.statement = path
        self.args.signature = sign(self.root, statement, self.keys[signer])
        result = ack.operation(self.args, self.now + 1 if now is None else now)
        self.ack_head = result["ack_head_sha256"]
        self.args.ack_head_sha256 = self.ack_head
        self.now += 2
        return result

    def status(self):
        self.args.action = "status"
        return ack.operation(self.args, self.now)

    def test_shared_first_ack_and_independent_axes(self):
        alice = self.submit(self.prepare())
        self.assertEqual(alice["acknowledged_by"], "alice")
        bob = self.submit(self.prepare("bob"), "bob")
        self.assertEqual(bob["outcome"], "already_acknowledged")
        self.assertEqual(alice["ack_head_sha256"], bob["ack_head_sha256"])
        self.submit(self.prepare("bob", "snapshot"), "bob")
        status = self.status()
        self.assertEqual(status["acknowledgement_count"], 2)
        self.assertEqual({row["axis"]: row["acknowledged_by"] for row in status["active"]},
                         {"health": "alice", "snapshot": "bob"})
        self.assertFalse(status["delivery_suppressed"])
        self.assertFalse(status["trading_authorized"])

    def test_recurrence_unavailable_and_gap_do_not_inherit_ack(self):
        first = self.active()
        self.submit(self.prepare())
        self.add("running", "fresh_priced")
        self.assertEqual(self.status()["active"], [])
        self.add("halted", "not_fresh")
        self.assertNotEqual(first, self.active())
        self.assertTrue(all(not row["acknowledged"] for row in self.status()["active"]))
        self.submit(self.prepare())
        second = self.active()
        self.add("unavailable", "unavailable")
        self.assertNotEqual(second, self.active())
        self.add("halted", "not_fresh")
        third = self.active()
        self.submit(self.prepare())
        self.add("halted", "not_fresh", gap=True)
        self.assertNotEqual(third, self.active())
        self.assertFalse(next(row for row in self.status()["active"] if row["axis"] == "health")["acknowledged"])

    def test_wrong_signer_and_expired_statement_refuse(self):
        statement = self.prepare()
        with self.assertRaises(ValueError):
            self.submit(statement, "bob")
        with self.assertRaises(ValueError):
            self.submit(statement, now=statement["expires_ns"])

    def test_history_advance_requires_new_statement_even_same_state(self):
        statement = self.prepare()
        self.add("halted", "not_fresh")
        with self.assertRaises(ValueError):
            self.submit(statement)
        self.submit(self.prepare())
        self.assertEqual(self.status()["acknowledgement_count"], 1)

    def test_ack_head_pin_refuses_stale_writer(self):
        statement = self.prepare()
        self.submit(statement)
        self.args.ack_head_sha256 = ack.GENESIS
        with self.assertRaises(ValueError):
            self.submit(self.prepare("bob", "snapshot"), "bob")
        self.args.ack_head_sha256 = self.ack_head
        self.assertEqual(self.status()["acknowledgement_count"], 1)

    def test_journal_tampering_refused_even_with_new_digest(self):
        self.submit(self.prepare())
        with closing(sqlite3.connect(self.db)) as db, db:
            raw, = db.execute("SELECT body FROM acknowledgements").fetchone()
            body = audit.parse(raw, history.MAX_ROW)
            body["statement"]["actor"] = "bob"
            new = ack.digest(ack.ROW_DOMAIN, body)
            db.execute("UPDATE acknowledgements SET body=?,digest=?", (audit.canonical(body), new))
        self.args.ack_head_sha256 = new
        with self.assertRaises(ValueError):
            self.status()

    def test_independent_registry_pin_and_scope(self):
        self.submit(self.prepare())
        self.registry.write_bytes(self.registry_raw + b" ")
        with self.assertRaises(ValueError):
            self.status()
        self.args.registry_sha256 = history.sha(self.registry_raw + b" ")
        with self.assertRaises(ValueError):
            self.status()

    def test_duplicate_operator_or_key_and_invalid_issuance(self):
        value = audit.parse(self.registry_raw, ack.MAX_REGISTRY)
        value["operators"][1]["key_sha256"] = value["operators"][0]["key_sha256"]
        with self.assertRaises(ValueError):
            ack.registry(audit.canonical(value))
        statement = self.prepare()
        statement["issued_ns"] = True
        with self.assertRaises(ValueError):
            self.submit(statement)

    def test_no_ack_for_healthy_and_history_head_pin(self):
        first = self.active()
        self.add("running", "fresh_priced")
        self.args.action = "prepare"
        self.args.actor, self.args.occurrence_id, self.args.lifetime_seconds = "alice", first, 120
        with self.assertRaises(ValueError):
            ack.operation(self.args, self.now)
        self.args.head_sha256 = "a" * 64
        with self.assertRaises(ValueError):
            ack.operation(self.args, self.now)

    def test_two_concurrent_writers_share_one_head_fence(self):
        statements = [self.prepare("alice"), self.prepare("bob", "snapshot")]
        args_list = []
        for actor, statement in zip(("alice", "bob"), statements, strict=True):
            directory = self.root / actor
            directory.mkdir()
            path = directory / "statement"
            path.write_bytes(audit.canonical(statement))
            signature = sign(directory, statement, self.keys[actor])
            args_list.append(argparse.Namespace(**(vars(self.args) | {
                "action": "acknowledge", "statement": path, "signature": signature,
            })))

        def attempt(args):
            try:
                return ack.operation(args, self.now + 1)
            except (ValueError, FileExistsError):
                return None

        # Initial creation is exclusive; either a lost initial-create race
        # or an independently pinned stale head must prevent a second write.
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(attempt, args_list))
        successes = [value for value in results if value is not None]
        self.assertEqual(len(successes), 1)
        self.args.ack_head_sha256 = successes[0]["ack_head_sha256"]
        self.assertEqual(self.status()["acknowledgement_count"], 1)

    def test_cli_list_prepare_sign_submit_status(self):
        script = Path(ack.__file__).resolve()
        common = [sys.executable, "-B", str(script), "--config", str(self.args.config),
                  "--config-sha256", self.pin, "--history", str(self.history),
                  "--head-sha256", self.head, "--registry", str(self.registry),
                  "--registry-sha256", self.args.registry_sha256]
        listed = json.loads(subprocess.check_output(common + ["list"], timeout=10))
        self.assertEqual(len(listed["active"]), 2)
        self.assertFalse(self.db.exists())
        occurrence = listed["active"][0]["occurrence_id"]
        raw = subprocess.check_output(common + ["prepare", "--actor", "alice",
                                                 "--occurrence-id", occurrence], timeout=10)
        statement = json.loads(raw)
        self.assertEqual(raw, audit.canonical(statement))
        path = self.root / "cli-statement"
        path.write_bytes(raw)
        signature = sign(self.root, statement, self.keys["alice"])
        result = json.loads(subprocess.check_output(common + ["acknowledge", "--ack-db", str(self.db),
            "--ack-head-sha256", ack.GENESIS, "--statement", str(path), "--signature", str(signature)], timeout=10))
        status = json.loads(subprocess.check_output(common + ["status", "--ack-db", str(self.db),
            "--ack-head-sha256", result["ack_head_sha256"]], timeout=10))
        self.assertEqual(status["acknowledgement_count"], 1)
        self.assertEqual(sum(row["acknowledged"] for row in status["active"]), 1)

    def test_same_file_cannot_be_ack_database(self):
        statement = self.prepare()
        self.args.ack_db = self.history
        with self.assertRaises(ValueError):
            self.submit(statement)


if __name__ == "__main__":
    unittest.main()
