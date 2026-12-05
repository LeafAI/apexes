"""Offline refusal regressions; no fabricated receipt claims a physical run."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import review_jetstream_external as review
from jetstream_external_manifest import NODES, validate_transition


def identity(letter):
    return "N" + letter * 55


def fixture():
    manifest = {"version": 1, "run": "1" * 32,
                "nodes": dict(zip(NODES, ("10.0.0.1", "172.16.0.2", "192.168.0.3")))}
    before = dict(zip(NODES, map(identity, "ABC")))
    after = {**before, "node-0": identity("D")}
    common = {"schema_version": 2, "run": manifest["run"], "server": review.SERVER,
              "client": review.CLIENT, "broker_addresses": manifest["nodes"],
              **dict.fromkeys(review.CLAIMS, False)}
    preflight = {**common, "kind": "external_jetstream_preflight", "broker_ids": before,
                 "accounts": {node: {account: {"server_id": before[node], "streams": 0,
                                              "consumers": 0, "storage": 0, "memory": 0}
                                     for account in ("testnet", "mainnet")} for node in NODES}}
    def cursor(count, floor, pending, leader):
        return {"messages": count, "first_sequence": 1, "last_sequence": count,
                "stream_leader": leader, "consumer_leader": leader, "ack_floor": floor,
                "ack_pending": pending, "unconsumed": 0}
    evidence = {**common, "kind": "external_jetstream_failover", "broker_ids_before": before,
                "broker_ids_after": after, "restarted_node": "node-0",
                "restarted_server_id": after["node-0"], "before_outage": cursor(2, 1, 1, "node-0"),
                "during_outage": cursor(2, 1, 1, "node-1"), "after_restart": cursor(3, 3, 0, "node-2"),
                "replayed_sequences": [1, 2, 3], "unavailable_before_continue": True,
                "unavailable_before_restart": True, "rust_worker_passed": True,
                "healed_replicas_current": True, "foreign_scope_empty": True,
                "foreign_scope_invisible": True, "operator_host_independence_attestation_required": True}
    # Separate record objects emulate independent JSON decoding.
    return tuple(json.loads(json.dumps(row)) for row in (manifest, preflight, evidence))


class ContractTests(unittest.TestCase):
    def test_complete_contract_not_execution(self):
        result = review.review(*fixture())
        self.assertTrue(result["recorded_identity_transition_verified"])
        self.assertTrue(result["recorded_cursor_boundaries_verified"])
        self.assertEqual(result["recorded_replayed_sequences"], [1, 2, 3])
        for claim in review.CLAIMS:
            self.assertIs(result[claim], False)
        self.assertNotIn("broker_addresses", result)
        self.assertNotIn("broker_ids_before", result)

    def refuse(self, index, path, replacement):
        records = fixture()
        target = records[index]
        for key in path[:-1]:
            target = target[key]
        target[path[-1]] = replacement
        with self.assertRaises(ValueError):
            review.review(*records)

    def test_run_topology_and_versions(self):
        for index, key, value in ((0, "version", True), (0, "run", "G"*32),
                                  (1, "run", "2"*32), (2, "run", "3"*32),
                                  (1, "server", "2.15.4"), (2, "client", "2.18.0"),
                                  (1, "schema_version", 1), (2, "schema_version", True),
                                  (2, "kind", "external_jetstream_preflight")):
            with self.subTest(index=index, key=key):
                self.refuse(index, [key], value)
        for index in (0, 1, 2):
            key = "nodes" if index == 0 else "broker_addresses"
            self.refuse(index, [key, "node-1"], "10.0.0.1")
        self.refuse(0, ["nodes", "node-0"], "8.8.8.8")

    def test_each_account_counter_and_identity(self):
        for node in NODES:
            for account in ("testnet", "mainnet"):
                for field in ("streams", "consumers", "storage", "memory"):
                    for value in (1, False, "0", -1):
                        with self.subTest(node=node, account=account, field=field, value=value):
                            self.refuse(1, ["accounts", node, account, field], value)
                self.refuse(1, ["accounts", node, account, "server_id"], identity("Z"))

    def test_identities_must_be_distinct_and_fresh(self):
        self.refuse(1, ["broker_ids", "node-0"], identity("B"))
        self.refuse(1, ["broker_ids", "node-0"], "not-nkey")
        self.refuse(2, ["broker_ids_before", "node-0"], identity("Z"))
        self.refuse(2, ["broker_ids_after", "node-0"], identity("A"))
        self.refuse(2, ["broker_ids_after", "node-0"], identity("B"))
        self.refuse(2, ["broker_ids_after", "node-1"], identity("E"))
        self.refuse(2, ["restarted_server_id"], identity("E"))
        self.refuse(2, ["restarted_node"], "node-3")
        self.refuse(2, ["restarted_node"], [])
        before = fixture()[1]["broker_ids"]
        after = {**before, "node-2": identity("E")}
        self.assertEqual(validate_transition(before, after, "node-2"), after)

    def test_cursor_boundaries_and_majority(self):
        for phase in ("before_outage", "during_outage", "after_restart"):
            for field in ("messages", "first_sequence", "last_sequence", "ack_floor", "ack_pending", "unconsumed"):
                for value in (99, False, "0"):
                    with self.subTest(phase=phase, field=field, value=value):
                        self.refuse(2, [phase, field], value)
            for field in ("stream_leader", "consumer_leader"):
                self.refuse(2, [phase, field], "node-3")
        self.refuse(2, ["before_outage", "stream_leader"], "node-1")
        self.refuse(2, ["during_outage", "stream_leader"], "node-0")
        self.refuse(2, ["during_outage", "consumer_leader"], "node-0")

    def test_exact_replay_and_flags(self):
        for seq in ([1, 3, 2], [1, 2], [1, 2, 2], [True, 2, 3], [1, 2, "3"], [1, 2, 3, 4]):
            self.refuse(2, ["replayed_sequences"], seq)
        for index in (1, 2):
            for claim in review.CLAIMS:
                for value in (True, 0, "false"):
                    self.refuse(index, [claim], value)
        for field in ("unavailable_before_continue", "unavailable_before_restart", "rust_worker_passed",
                      "healed_replicas_current", "foreign_scope_empty", "foreign_scope_invisible",
                      "operator_host_independence_attestation_required"):
            for value in (False, 1, "true"):
                self.refuse(2, [field], value)

    def test_missing_unknown_nested_fields(self):
        for index, path in ((1, ()), (2, ()), (1, ("accounts", "node-0")),
                            (1, ("accounts", "node-0", "testnet")), (2, ("after_restart",))):
            for add in (True, False):
                rows = fixture()
                target = rows[index]
                for field in path:
                    target = target[field]
                if add:
                    target["credential"] = "secret"
                else:
                    del target[next(iter(target))]
                with self.assertRaises(ValueError):
                    review.review(*rows)


class SelectionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.digests = {}
        for name, value in zip(review.RECORDS, fixture()):
            self.write(name, json.dumps(value).encode())

    def write(self, name, raw):
        (self.root / name).write_bytes(raw)
        self.digests[name] = hashlib.sha256(raw).hexdigest()

    def run_review(self):
        return review.selected(self.root, self.digests)

    def test_selected_records_and_ignore_credentials(self):
        # An unrelated FIFO would hang a recursive scan; it is never opened.
        os.mkfifo(self.root / "credentials.json")
        result = self.run_review()
        self.assertEqual(result["selected_sha256"], self.digests)
        self.assertIs(result["selected_record_bytes_verified"], True)

    def test_mismatch_each_record(self):
        for name in review.RECORDS:
            with self.subTest(name=name):
                self.digests[name], expected = "0" * 64, self.digests[name]
                with self.assertRaises(ValueError):
                    self.run_review()
                self.digests[name] = expected

    def test_strict_digest_shape(self):
        name = review.RECORDS[0]
        for digest in ("A" * 64, "a" * 63, 7, None):
            self.digests[name] = digest
            with self.assertRaises(ValueError):
                self.run_review()

    def test_duplicate_noninteger_and_bad_utf8(self):
        name = review.RECORDS[0]
        original = (self.root / name).read_bytes()
        for raw in (b'{"version": 1,' + original[1:], original.replace(b'"version": 1', b'"version": 1.0'),
                    original.replace(b'"version": 1', b'"version": NaN'), b'\xff', b'['*3000):
            self.write(name, raw)
            with self.assertRaises((ValueError, RecursionError)):
                self.run_review()

    def test_empty_and_oversize(self):
        for raw in (b'', b'x' * (review.MAX_BYTES + 1)):
            self.write(review.RECORDS[0], raw)
            with self.assertRaises(ValueError):
                self.run_review()

    def test_symlink_hardlink_fifo_directory_and_missing(self):
        name = review.RECORDS[0]
        path = self.root / name
        other = self.root / "other"
        path.rename(other)
        for make in (lambda: path.symlink_to(other), lambda: os.link(other, path),
                     lambda: os.mkfifo(path), lambda: path.mkdir(), lambda: None):
            make()
            with self.assertRaises((ValueError, OSError)):
                self.run_review()
            if path.is_dir():
                path.rmdir()
            elif os.path.lexists(path):
                path.unlink()

    def test_changed_selected_leaf_during_review(self):
        original = review.review
        def tamper(*args):
            path = self.root / review.RECORDS[0]
            path.write_bytes(path.read_bytes() + b' ')
            return original(*args)
        with patch.object(review, "review", side_effect=tamper):
            with self.assertRaises(ValueError):
                self.run_review()

    def test_cli_sanitized_failure_and_success(self):
        args = [sys.executable, "-B", review.__file__, "--root", str(self.root)]
        for option, name in zip(("--manifest-sha256", "--preflight-sha256", "--evidence-sha256"), review.RECORDS):
            args += [option, self.digests[name]]
        success = subprocess.run(args, capture_output=True, text=True, timeout=5)
        self.assertEqual(success.returncode, 0, success.stderr)
        self.assertTrue(json.loads(success.stdout)["selected_record_contract_verified"])
        self.write(review.RECORDS[-1], b'{"credentials":"never-print-this"}')
        args[-1] = self.digests[review.RECORDS[-1]]
        failure = subprocess.run(args, capture_output=True, text=True, timeout=5)
        self.assertEqual(failure.returncode, 1)
        self.assertEqual(failure.stdout, "")
        self.assertNotIn("never-print-this", failure.stderr)
        self.assertIn("refused", failure.stderr)


if __name__ == "__main__":
    unittest.main()
