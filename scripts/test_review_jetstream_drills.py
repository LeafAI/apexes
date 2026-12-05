"""Offline strict receipt review tests with synthetic drill summaries."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import review_jetstream_drills as review

SCRIPT = Path(__file__).with_name("review_jetstream_drills.py")


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def encode(value):
    return (json.dumps(value, sort_keys=True) + "\n").encode()


def fixture(kind):
    value = {
        "server": review.SERVER, "client": review.CLIENTS[kind],
        "isolated_leader": "node-1", "healed_replicas_current": True,
        "replayed_sequences": [1, 2, 3], "physical_multi_host_qualified": False,
    }
    if kind == "partition":
        value.update(namespace_nodes=3, dropped_packets=49,
                     minority_publish_not_acknowledged=True,
                     majority_publish_dedup_redelivery=True,
                     post_heal_replay_retries=0)
    else:
        value.update(broker_namespaces=3, route_drops=49, client_drops=9,
                     original_clients_reconnected=True, rust_adapter=kind == "rust_tls",
                     cross_account_denied_after_reconnect=True, heal_convergence_ms=6000,
                     heal_convergence_budget_ms=60000, tls=True, scoped_acl=True)
    return value


class ParseTests(unittest.TestCase):
    def parse(self, kind, value):
        raw = encode(value)
        return review.parse(raw, sha(raw), kind)

    def test_all_actual_receipt_shapes(self):
        for kind in review.CLIENTS:
            value = fixture(kind)
            self.assertEqual(self.parse(kind, value),
                             {"receipt_sha256": sha(encode(value)), **value})

    def test_closed_fields_and_component_versions(self):
        for kind in review.CLIENTS:
            for key in fixture(kind):
                value = fixture(kind)
                del value[key]
                with self.subTest(kind=kind, missing=key), self.assertRaises(ValueError):
                    self.parse(kind, value)
            for key, val in (("secret", "private"), ("server", "v2.15.3"),
                             ("client", "nats-py 2.16.0"),
                             ("isolated_leader", "node-3"), ("isolated_leader", [])):
                with self.subTest(kind=kind, key=key), self.assertRaises(ValueError):
                    self.parse(kind, dict(fixture(kind), **{key: val}))

    def test_strict_booleans_for_all_assertions(self):
        for kind in review.CLIENTS:
            for key, expected in fixture(kind).items():
                if type(expected) is not bool:
                    continue
                for val in (not expected, int(expected), "true", None, []):
                    with self.subTest(kind=kind, key=key, val=val), self.assertRaises(ValueError):
                        self.parse(kind, dict(fixture(kind), **{key: val}))

    def test_replay_sequence_exact_and_typed(self):
        for kind in review.CLIENTS:
            for val in ([1, 3, 2], [1, 2], [1, 2, 3, 4], [True, 2, 3],
                        [1, 2, "3"], [1.0, 2, 3], None, {"1": 1}):
                with self.subTest(kind=kind, val=val), self.assertRaises(ValueError):
                    self.parse(kind, dict(fixture(kind), replayed_sequences=val))

    def test_packet_counts_positive_bounded_integers(self):
        for kind, keys in (("partition", ("dropped_packets",)),
                           ("python_tls", ("route_drops", "client_drops")),
                           ("rust_tls", ("route_drops", "client_drops"))):
            for key in keys:
                for val in (0, -1, True, 1.0, "1", 2**64, None):
                    with self.subTest(kind=kind, key=key, val=val), self.assertRaises(ValueError):
                        self.parse(kind, dict(fixture(kind), **{key: val}))
                self.parse(kind, dict(fixture(kind), **{key: review.MAX_COUNT}))

    def test_namespace_count_and_retry_budget(self):
        for key, values in (
            ("namespace_nodes", (2, 4, True, 3.0)),
            ("post_heal_replay_retries", (-1, 29, False, 0.0, "0")),
        ):
            for val in values:
                with self.subTest(key=key, val=val), self.assertRaises(ValueError):
                    self.parse("partition", dict(fixture("partition"), **{key: val}))
        self.parse("partition", dict(fixture("partition"), post_heal_replay_retries=28))
        for kind in ("python_tls", "rust_tls"):
            for val in (2, 4, True, 3.0):
                with self.assertRaises(ValueError):
                    self.parse(kind, dict(fixture(kind), broker_namespaces=val))

    def test_fixed_shared_heal_deadline(self):
        for kind in ("python_tls", "rust_tls"):
            for key, values in (("heal_convergence_ms", (-1, 60001, True, 0.0)),
                                ("heal_convergence_budget_ms", (0, 59999, 60001, "60000"))):
                for val in values:
                    with self.subTest(kind=kind, key=key, val=val), self.assertRaises(ValueError):
                        self.parse(kind, dict(fixture(kind), **{key: val}))
            for val in (0, 60000):
                self.parse(kind, dict(fixture(kind), heal_convergence_ms=val))

    def test_drill_kind_is_selected_not_inferred(self):
        for source in review.CLIENTS:
            for dest in review.CLIENTS:
                if source != dest:
                    with self.subTest(source=source, dest=dest), self.assertRaises(ValueError):
                        self.parse(dest, fixture(source))
        with self.assertRaises(ValueError):
            self.parse("external", fixture("partition"))

    def test_exact_digest_and_strict_json(self):
        raw = encode(fixture("partition"))
        for digest in ("0"*64, sha(raw).upper(), None, ""):
            with self.assertRaises(ValueError):
                review.parse(raw, digest, "partition")
        for invalid in (
            b"", b"\xff", b"{}", b"[]", raw+b"{}",
            raw.replace(b'"namespace_nodes": 3', b'"namespace_nodes": NaN'),
            raw.replace(b'"namespace_nodes": 3', b'"namespace_nodes": 3.0'),
            raw.replace(b'"namespace_nodes": 3', b'"namespace_nodes": 3, "namespace_nodes": 3'),
            raw+b" "*review.MAX_RECEIPT,
        ):
            with self.subTest(raw=invalid[:100]), self.assertRaises(ValueError):
                review.parse(invalid, sha(invalid), "partition")


class SuiteTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.paths = {}
        for kind in review.CLIENTS:
            path = self.root/(kind+".json")
            path.write_bytes(encode(fixture(kind)))
            self.paths[kind] = (path, sha(path.read_bytes()))

    def selected(self, **overrides):
        args = {**self.paths, **overrides}
        return review.review(**args)

    def test_full_and_python_only_suites(self):
        full = self.selected()
        partial = self.selected(rust_tls=None)
        self.assertEqual(full["drill_count"], 3)
        self.assertEqual(partial["drill_count"], 2)
        self.assertTrue(full["rust_adapter_receipt_selected"])
        self.assertFalse(partial["rust_adapter_receipt_selected"])
        self.assertEqual(full["drills"]["partition"], partial["drills"]["partition"])
        self.assertNotIn("rust_tls", partial["drills"])
        for item in (full, partial):
            for key in ("selected_receipt_bytes_verified", "recorded_drill_contracts_verified"):
                self.assertIs(item[key], True)
            for key in ("independent_execution_verified", "physical_multi_host_qualified",
                        "production_transport_qualified", "deployment_authorized"):
                self.assertIs(item[key], False)

    def test_distinct_leader_observations_do_not_imply_one_shared_run(self):
        path, _ = self.paths["rust_tls"]
        path.write_bytes(encode(dict(fixture("rust_tls"), isolated_leader="node-2")))
        result = self.selected(rust_tls=(path, sha(path.read_bytes())))
        self.assertEqual(result["drills"]["rust_tls"]["isolated_leader"], "node-2")
        self.assertEqual(result["drills"]["partition"]["isolated_leader"], "node-1")
        self.assertFalse(result["independent_execution_verified"])

    def test_alias_and_mismatched_selected_kind_refused(self):
        with self.assertRaises(ValueError):
            self.selected(rust_tls=self.paths["python_tls"])
        with self.assertRaises(ValueError):
            self.selected(partition=self.paths["python_tls"], python_tls=self.paths["partition"])
        with self.assertRaises(ValueError):
            self.selected(python_tls=(self.paths["python_tls"][0], "0"*64))

    def test_relocated_evidence_is_deterministic(self):
        expected = self.selected()
        other = self.root/"copy"
        other.mkdir()
        relocated = {}
        for kind, (path, digest) in self.paths.items():
            target = other/path.name
            target.write_bytes(path.read_bytes())
            relocated[kind] = (target, digest)
        self.assertEqual(expected, review.review(**relocated))
        self.assertNotIn(str(self.root), json.dumps(expected))

    def test_unsafe_types_and_immediate_parent_symlinks(self):
        path, digest = self.paths["python_tls"]
        for make, error in ((lambda x: x.symlink_to(path), OSError),
                            (lambda x: x.hardlink_to(path), ValueError),
                            (lambda x: os.mkfifo(x), ValueError),
                            (lambda x: x.mkdir(), ValueError)):
            alias = self.root/"alias"
            make(alias)
            with self.assertRaises(error):
                self.selected(python_tls=(alias, digest))
            if alias.is_dir() and not alias.is_symlink():
                alias.rmdir()
            else:
                alias.unlink()
        linked = self.root/"linked"
        linked.symlink_to(self.root, target_is_directory=True)
        with self.assertRaises(OSError):
            self.selected(python_tls=(linked/path.name, digest))

    def test_all_receipts_pinned_before_semantic_review_and_closed(self):
        descriptors = []
        original_init, original_parse = review.Leaf.__init__, review.parse
        def track(leaf, *args):
            original_init(leaf, *args)
            descriptors.extend((leaf.parent, leaf.fd))
        def parse(*args):
            self.assertEqual(len(set(descriptors)), 6)
            for fd in descriptors:
                os.fstat(fd)
            return original_parse(*args)
        with patch.object(review.Leaf, "__init__", track), patch.object(review, "parse", parse):
            self.selected()
        for fd in descriptors:
            with self.assertRaises(OSError):
                os.fstat(fd)

    def test_descriptor_cleanup_on_last_invalid_receipt(self):
        descriptors = []
        original_init = review.Leaf.__init__
        def track(leaf, *args):
            original_init(leaf, *args)
            descriptors.extend((leaf.parent, leaf.fd))
        with patch.object(review.Leaf, "__init__", track), self.assertRaises(ValueError):
            self.selected(rust_tls=(self.paths["rust_tls"][0], "0"*64))
        self.assertEqual(len(descriptors), 6)
        for fd in descriptors:
            with self.assertRaises(OSError):
                os.fstat(fd)

    def test_late_same_byte_replacement_of_any_receipt_refused(self):
        original = review.report
        for kind, (path, _) in self.paths.items():
            def replace(observations):
                result = original(observations)
                swap = self.root/"swap"
                swap.write_bytes(path.read_bytes())
                os.replace(swap, path)
                return result
            with self.subTest(kind=kind), patch.object(review, "report", replace), self.assertRaises(ValueError):
                self.selected()

    def test_final_digest_detects_same_size_late_mutations(self):
        original, actual_identity = review.report, review.identity
        for kind, (path, _) in self.paths.items():
            saved = path.read_bytes()
            def mutate(observations):
                result = original(observations)
                path.write_bytes(bytes([saved[0]^1])+saved[1:])
                return result
            with self.subTest(kind=kind), patch.object(review, "report", mutate), \
                    patch.object(review, "identity", side_effect=lambda info: actual_identity(info)[:5]), \
                    self.assertRaises(ValueError):
                self.selected()
            path.write_bytes(saved)

    def test_directory_replacement_refused(self):
        other = self.root/"bundle"
        other.mkdir()
        path, digest = self.paths["rust_tls"]
        selected = other/path.name
        selected.write_bytes(path.read_bytes())
        original = review.report
        def replace(observations):
            result = original(observations)
            other.rename(self.root/"old")
            other.mkdir()
            selected.write_bytes(path.read_bytes())
            return result
        with patch.object(review, "report", replace), self.assertRaises(ValueError):
            self.selected(rust_tls=(selected, digest))

    def test_size_limit_and_missing_receipt(self):
        with patch.object(review, "MAX_RECEIPT", 1), self.assertRaises(ValueError):
            self.selected()
        self.paths["rust_tls"][0].unlink()
        with self.assertRaises(OSError):
            self.selected()

    def test_actual_cli_success_and_redacted_refusal(self):
        cmd = [sys.executable, "-B", str(SCRIPT)]
        for flag, kind in (("--partition", "partition"), ("--python-tls", "python_tls"),
                           ("--rust-tls", "rust_tls")):
            path, digest = self.paths[kind]
            cmd.extend((flag, str(path), digest))
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=5)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), self.selected())
        path, _ = self.paths["rust_tls"]
        path.write_bytes(encode(dict(fixture("rust_tls"), secret="private-marker")))
        cmd[-1] = sha(path.read_bytes())
        refused = subprocess.run(cmd, capture_output=True, text=True, timeout=5)
        self.assertEqual(refused.returncode, 1)
        self.assertEqual(refused.stdout, "")
        self.assertNotIn("private-marker", refused.stderr)
        self.assertNotIn(str(self.root), refused.stderr)
        self.assertIn("refused", refused.stderr)


if __name__ == "__main__":
    unittest.main()
