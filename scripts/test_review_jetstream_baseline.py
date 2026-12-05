"""Strict offline baseline summary and example binding regressions."""
from copy import deepcopy
import io
import json
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch

import jetstream_example_contract as examples
import review_jetstream_baseline as baseline
import review_jetstream_drills as common


def encode(value):
    return (json.dumps(value, sort_keys=True) + "\n").encode()


def fixture(role, digests):
    value = dict(baseline.VERSION)
    value.update({flag: True for flag in baseline.FLAGS[role]})
    if role in ("baseline", "replicas"):
        value["replayed_sequences"] = [1, 2, 3]
    if role == "replicas":
        value.update(failed_stream_leader="node-0", elected_stream_leader="node-2")
    if role == "scopes":
        value.update(network_scoped_streams=2, example_sha256=dict(digests))
    if role == "acl":
        value.update(accounts=2, runtime_roles=4, confirmed_denials=100,
                     example_sha256=dict(digests))
    return value


def parse(role, value):
    raw = encode(value)
    return baseline.parse(raw, common.sha(raw), role)


class ReceiptTests(unittest.TestCase):
    def setUp(self):
        self.digests = examples.load_examples().sha256

    def test_all_producer_shapes(self):
        for role in baseline.ROLES:
            value = fixture(role, self.digests)
            self.assertEqual(parse(role, value), {"receipt_sha256": common.sha(encode(value)), **value})

    def test_exact_schema_and_versions(self):
        for role in baseline.ROLES:
            original = fixture(role, self.digests)
            for field in original:
                value = deepcopy(original)
                del value[field]
                with self.subTest(role=role, field=field), self.assertRaises(ValueError):
                    parse(role, value)
            for changes in ({"extra": 1}, {"server": "nats-server: v2.15.2"},
                            {"client": "nats-py 2.16.0"}, {"server": None}):
                with self.subTest(role=role, changes=changes), self.assertRaises(ValueError):
                    parse(role, dict(original, **changes))

    def test_every_flag_strict_true(self):
        for role in baseline.ROLES:
            for flag in baseline.FLAGS[role]:
                for wrong in (False, 1, "true", None, []):
                    with self.subTest(role=role, flag=flag, wrong=wrong), self.assertRaises(ValueError):
                        parse(role, dict(fixture(role, self.digests), **{flag: wrong}))

    def test_roles_not_inferred(self):
        for role in baseline.ROLES:
            for other in baseline.ROLES:
                if role != other:
                    with self.subTest(role=role, other=other), self.assertRaises(ValueError):
                        parse(other, fixture(role, self.digests))

    def test_replay_order_types_and_exact_count(self):
        for role in ("baseline", "replicas"):
            for wrong in ([1, 3, 2], [1, 2, 2], [True, 2, 3], [1, 2, "3"],
                          [1, 2], [1, 2, 3, 4], [1.0, 2, 3], None):
                with self.subTest(role=role, wrong=wrong), self.assertRaises(ValueError):
                    parse(role, dict(fixture(role, self.digests), replayed_sequences=wrong))

    def test_leader_must_move_to_other_known_node(self):
        value = fixture("replicas", self.digests)
        for wrong in ("node-0", "node-3", "", None, []):
            with self.subTest(wrong=wrong), self.assertRaises(ValueError):
                parse("replicas", dict(value, elected_stream_leader=wrong))
        for failed in common.NODES:
            for elected in common.NODES:
                if failed != elected:
                    parse("replicas", dict(value, failed_stream_leader=failed,
                                           elected_stream_leader=elected))

    def test_scope_and_acl_counts(self):
        for role, field, expected in (("scopes", "network_scoped_streams", 2),
                                      ("acl", "accounts", 2),
                                      ("acl", "runtime_roles", 4)):
            for wrong in (True, expected-1, expected+1, str(expected), float(expected)):
                with self.subTest(field=field, wrong=wrong), self.assertRaises(ValueError):
                    parse(role, dict(fixture(role, self.digests), **{field: wrong}))
        for wrong in (0, -1, True, 2**64, "100", 100.0):
            with self.subTest(wrong=wrong), self.assertRaises(ValueError):
                parse("acl", dict(fixture("acl", self.digests), confirmed_denials=wrong))

    def test_example_digest_map_is_closed_and_typed(self):
        for role in ("scopes", "acl"):
            for field in baseline.EXAMPLE_NAMES:
                missing = dict(self.digests)
                del missing[field]
                for value in (missing, dict(self.digests, **{field: "A"*64}),
                              dict(self.digests, **{field: 7}),
                              dict(self.digests, **{field: "a"*63})):
                    with self.subTest(role=role, field=field), self.assertRaises(ValueError):
                        parse(role, dict(fixture(role, self.digests), example_sha256=value))
            with self.assertRaises(ValueError):
                parse(role, dict(fixture(role, self.digests), example_sha256=dict(self.digests, extra="a"*64)))

    def test_untrusted_bytes_and_nested_duplicate_keys(self):
        raw = encode(fixture("baseline", self.digests))
        for selected in ("0"*64, "", None, common.sha(raw).upper()):
            with self.subTest(selected=selected), self.assertRaises(ValueError):
                baseline.parse(raw, selected, "baseline")
        for raw in (b"", b" "* (common.MAX_RECEIPT+1), b"\xff", b"[]",
                    b'{"server":"a","server":"b"}', b'{"x":{"a":1,"a":2}}',
                    b'{"x":NaN}', b'{"x":Infinity}', b'{"x":1.0}'):
            with self.subTest(raw=raw[:30]), self.assertRaises(ValueError):
                baseline.parse(raw, common.sha(raw), "baseline")


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.example_root = self.root / "examples"
        shutil.copytree(examples.ROOT, self.example_root)
        self.receipt_root = self.root / "receipts"
        self.receipt_root.mkdir()
        self.digests = examples.load_examples(self.example_root).sha256
        self.values = {role: fixture(role, self.digests) for role in baseline.ROLES}
        self.selections = {}
        self.publish()

    def publish(self):
        for role, value in self.values.items():
            raw = encode(value)
            path = self.receipt_root / (role + ".json")
            path.write_bytes(raw)
            self.selections[role] = path, common.sha(raw)

    def select_examples(self):
        self.digests = {name: common.sha((self.example_root/name).read_bytes())
                        for name in baseline.EXAMPLE_NAMES}
        for role in ("scopes", "acl"):
            self.values[role]["example_sha256"] = dict(self.digests)
        self.publish()

    def review(self):
        return baseline.review(self.selections, self.example_root)

    def test_complete_review_and_claim_ceiling(self):
        result = self.review()
        self.assertEqual(result, self.review())
        self.assertEqual(result["drill_count"], 4)
        self.assertEqual(result["example_file_count"], 9)
        self.assertEqual(result["expected_acl_denials"], 100)
        self.assertEqual(result["example_sha256"], self.digests)
        for flag in ("selected_receipt_bytes_verified", "recorded_drill_contracts_verified",
                     "selected_example_bytes_verified", "example_scope_contract_verified",
                     "acl_denial_count_verified"):
            self.assertIs(result[flag], True)
        for flag in ("individual_acl_denial_events_verified", "account_configuration_semantics_verified",
                     "independent_execution_verified", "physical_multi_host_qualified",
                     "production_transport_qualified", "deployment_authorized"):
            self.assertIs(result[flag], False)

    def test_example_maps_must_agree(self):
        self.values["acl"]["example_sha256"]["accounts.conf"] = "a"*64
        self.publish()
        with self.assertRaisesRegex(ValueError, "examples differ"):
            self.review()

    def test_actual_denial_matrix_not_unverified_count(self):
        for wrong in (99, 101, 1):
            self.values["acl"]["confirmed_denials"] = wrong
            self.publish()
            with self.subTest(wrong=wrong), self.assertRaisesRegex(ValueError, "denial count"):
                self.review()

    def test_changed_example_even_if_valid_json(self):
        target = self.example_root / "testnet-stream.json"
        target.write_bytes(target.read_bytes() + b"\n")
        with self.assertRaisesRegex(ValueError, "example bytes differ"):
            self.review()

    def test_rehashed_incorrect_example_contract(self):
        target = self.example_root / "testnet-stream.json"
        value = json.loads(target.read_bytes())
        value["max_msgs"] += 1
        target.write_bytes(encode(value))
        self.select_examples()
        with self.assertRaises(ValueError):
            self.review()

    def test_rehashed_invalid_account_bytes(self):
        target = self.example_root / "accounts.conf"
        for raw in (b"\xff", b"abc\x00def"):
            target.write_bytes(raw)
            self.select_examples()
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                self.review()

    def test_rehashed_account_text_not_treated_as_authorization_proof(self):
        (self.example_root/"accounts.conf").write_text("# example semantics not verified\n")
        self.select_examples()
        self.assertFalse(self.review()["account_configuration_semantics_verified"])

    def test_missing_swapped_or_duplicate_receipts(self):
        for selected in (
            {role: pair for role, pair in self.selections.items() if role != "acl"},
            dict(self.selections, unknown=self.selections["acl"]),
            dict(self.selections, acl=self.selections["scopes"]),
            dict(self.selections, acl=self.selections["scopes"], scopes=self.selections["acl"]),
        ):
            with self.subTest(selected=selected), self.assertRaises(ValueError):
                baseline.review(selected, self.example_root)

    def test_missing_example(self):
        (self.example_root/"accounts.conf").unlink()
        with self.assertRaises(OSError):
            self.review()

    def test_reject_linked_example(self):
        import os
        target = self.example_root / "accounts.conf"
        alternate = self.root / "other.conf"
        target.replace(alternate)
        target.symlink_to(alternate)
        with self.assertRaises(OSError):
            self.review()
        target.unlink()
        os.link(alternate, target)
        with self.assertRaises(ValueError):
            self.review()

    def test_detect_late_example_or_receipt_replacement(self):
        actual = baseline.denial_count
        for path in (self.example_root/"accounts.conf", self.receipt_root/"baseline.json"):
            def replace(scopes):
                result = actual(scopes)
                alternate = self.root/"replacement"
                alternate.write_bytes(path.read_bytes())
                alternate.replace(path)
                return result
            with self.subTest(path=path), patch.object(baseline, "denial_count", side_effect=replace):
                with self.assertRaises(ValueError):
                    self.review()

    def test_same_size_change_detected_even_with_coalesced_metadata(self):
        actual = baseline.denial_count
        path = self.example_root/"accounts.conf"
        original_identity = common.identity

        def change(scopes):
            result = actual(scopes)
            raw = path.read_bytes()
            path.write_bytes(bytes([raw[0]^1])+raw[1:])
            return result

        with patch.object(common, "identity", side_effect=lambda info: original_identity(info)[:5]), \
                patch.object(baseline, "denial_count", side_effect=change), self.assertRaises(ValueError):
            self.review()

    def test_cli_refusal_emits_no_success_report(self):
        args = ["--example-root", str(self.example_root)]
        for role, (path, digest) in self.selections.items():
            args.extend(["--"+role, str(path), digest])
        with patch("sys.stdout", new_callable=io.StringIO) as output:
            self.assertEqual(baseline.main(args), 0)
            self.assertEqual(json.loads(output.getvalue()), self.review())
        (self.receipt_root/"acl.json").write_bytes(b"{}")
        with patch("sys.stdout", new_callable=io.StringIO) as output, patch("sys.stderr", new_callable=io.StringIO):
            self.assertEqual(baseline.main(args), 1)
            self.assertEqual(output.getvalue(), "")


if __name__ == "__main__":
    unittest.main()
