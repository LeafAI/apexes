"""Independent offline receipt consistency, file custody and CLI regressions."""
import copy
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import review_jetstream_inbox_audit as r


IDENTITY = {"network": "testnet", "symbol": "BTCUSDT", "stream": "binance-testnet-market",
            "producer": "binance-testnet-feed", "durable": "worker"}
POLICY = "a" * 64
FALSE = {key: False for key in r.AUDIT_FLAGS}
STATUSES = {"local": 0, "ack": 0, "retained": 0}


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def checkpoint_bytes(snapshot, count):
    # Independent implementation of the documented length-framing contract.
    parts = [b"apexes-inbox-prefix-checkpoint-v1", snapshot["scope"].encode(),
             snapshot["durable"].encode(), POLICY.encode()]
    frames = [len(item).to_bytes(8, "big") + item for item in parts]
    body = frames[0] + b"\x02" + frames[1] + frames[2] + b"\x01" + frames[3]
    body += count.to_bytes(2, "big")
    for payload in snapshot["payloads"][:count]:
        data = payload.encode()
        body += len(data).to_bytes(8, "big") + data
    return sha(body)


def fixture(count=3, selected=2, floor=2):
    payloads = []
    for index in range(1, count + 1):
        payloads.append(r.compact({
            "version": 1, "producer": IDENTITY["producer"], "sequence": index,
            "event": {"Trade": {"symbol": "BTCUSDT", "venue": "Binance", "price": "100.50",
                                "quantity": "0.01", "side": None, "trade_id": f"event-{index}",
                                "timestamp": "2023-11-14T22:13:20Z"}},
        }).decode())
    snapshot = {"version": 2, "scope": r.scope_bytes(IDENTITY).decode(),
                "durable": IDENTITY["durable"], "policy_sha256": POLICY, "payloads": payloads}
    prior = {"count": selected, "sha256": checkpoint_bytes(snapshot, selected)}
    observation = {"policy_sha256": POLICY, "checkpoint": prior, "committed_high_water": count,
                   "staging_present": True, "progress": {
                       "ack_floor_consumer_sequence": floor, "ack_floor_stream_sequence": 2 * floor,
                       "delivered_consumer_sequence": count, "delivered_stream_sequence": 2 * count,
                       "num_ack_pending": int(floor < count), "num_redelivered": 0, "num_pending": 0}}
    local = {**IDENTITY, "version": "apexes-inbox-prefix-observation-v1",
             "policy_sha256": POLICY, "checkpoint": prior, "committed_high_water": count,
             "staging_present": True, "prior_checkpoint_matched": True, "local_observation_only": True,
             **{flag: False for flag in ("broker_provenance_verified", "broker_ack_state_verified",
                                         "staging_removed", "journal_mutated", "pull_attempted", "ack_attempted")}}
    ack = {**IDENTITY, "version": "apexes-inbox-ack-floor-observation-v1",
           **FALSE, "point_in_time_only": True, "observation": {**observation,
               "retained_producer_sequence": floor or None,
               "retained_payload_sha256": sha(payloads[floor - 1].encode()) if floor else None,
               "retained_floor_bytes_match": bool(floor),
               "floor_within_independent_checkpoint": 0 < floor <= selected}}
    retained = {**IDENTITY, "version": "apexes-inbox-retained-prefix-observation-v1",
                **FALSE, "complete_stream_history_verified": False, "point_in_time_only": True,
                "observation": {**observation,
                    "rows": [{"producer_sequence": i, "stream_sequence": i * 2,
                              "payload_sha256": sha(payloads[i - 1].encode())}
                             for i in range(1, selected + 1)],
                    "ack_floor_mapped_producer_sequence": floor if 0 < floor <= selected else None}}
    return {key: copy.deepcopy(value) for key, value in {"snapshot": snapshot, "local": local, "ack": ack, "retained": retained}.items()}, prior


def encode(values):
    return {key: r.compact(value) + (b"" if key == "snapshot" else b"\n")
            for key, value in values.items()}


def verify(values, prior, statuses=STATUSES, selected=IDENTITY):
    raw = encode(values)
    return r.review_bytes(raw, {key: sha(value) for key, value in raw.items()},
                          statuses, selected, POLICY, prior)


class ReviewTests(unittest.TestCase):
    def test_independent_checkpoint_and_interleaved_mapping(self):
        values, prior = fixture()
        result = verify(values, prior)
        self.assertEqual(result["retained_rows"][1]["stream_sequence"], 4)
        self.assertEqual(result["retained_floor_producer_sequence"], 2)
        self.assertTrue(result["floor_within_independent_checkpoint"])
        self.assertTrue(result["local_checkpoint_recomputed"])
        self.assertTrue(result["recorded_payload_hashes_match"])
        for field in ("independent_execution_verified", "process_status_independently_verified",
                      "full_rust_event_validation_independently_verified", "atomic_snapshot_verified",
                      "complete_ack_history_verified", "complete_stream_history_verified",
                      "cleanup_authorized", "resume_authorized", "deployment_authorized"):
            self.assertIs(result[field], False)

    def test_zero_floor_and_unselected_suffix_are_not_mapped(self):
        for floor in (0, 3):
            values, prior = fixture(floor=floor)
            result = verify(values, prior)
            self.assertIs(result["floor_within_independent_checkpoint"], False)
            self.assertEqual(result["retained_floor_producer_sequence"], floor or None)

    def test_refuses_nonzero_or_boolean_exit_status(self):
        values, prior = fixture()
        for role in STATUSES:
            for status in (1, -1, 256, False, None):
                with self.subTest(role=role, status=status), self.assertRaises(ValueError):
                    verify(values, prior, {**STATUSES, role: status})

    def test_independent_snapshot_checkpoint_refuses_repinned_prefix(self):
        values, prior = fixture()
        values["snapshot"]["payloads"][0] = values["snapshot"]["payloads"][0].replace("event-1", "changed")
        with self.assertRaisesRegex(ValueError, "checkpoint"):
            verify(values, prior)

    def test_refuses_snapshot_rollback_and_scope_drift(self):
        for key, value in (("version", 1), ("version", True), ("scope", "changed"),
                           ("durable", "other"), ("policy_sha256", "b" * 64),
                           ("payloads", [])):
            values, prior = fixture()
            values["snapshot"][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                verify(values, prior)

    def test_payload_envelope_scope_and_sequence(self):
        for old, new in (('"sequence":1', '"sequence":2'), ('"version":1', '"version":true'),
                         ('"Binance"', '"Okx"'), ('"BTCUSDT"', '"ETHUSDT"'),
                         ('"binance-testnet-feed"', '"other"')):
            values, prior = fixture()
            values["snapshot"]["payloads"][0] = values["snapshot"]["payloads"][0].replace(old, new)
            with self.subTest(old=old), self.assertRaises(ValueError):
                verify(values, prior)

    def test_refuses_rows_that_are_missing_reordered_duplicate_or_hash_conflicting(self):
        for mutation in ("missing", "reorder", "duplicate", "hash", "sequence", "bool"):
            values, prior = fixture()
            rows = values["retained"]["observation"]["rows"]
            if mutation == "missing":
                rows.pop()
            elif mutation == "reorder":
                rows.reverse()
            elif mutation == "duplicate":
                rows[1]["stream_sequence"] = rows[0]["stream_sequence"]
            elif mutation == "hash":
                rows[0]["payload_sha256"] = "f" * 64
            elif mutation == "sequence":
                rows[0]["producer_sequence"] = 2
            else:
                rows[0]["producer_sequence"] = True
            with self.subTest(mutation=mutation), self.assertRaises(ValueError):
                verify(values, prior)

    def test_refuses_contradictory_floor_and_progress(self):
        for field, bad in (("ack_floor_consumer_sequence", 9), ("ack_floor_stream_sequence", 0),
                           ("num_ack_pending", 2), ("num_pending", True),
                           ("delivered_stream_sequence", 1), ("num_redelivered", -1)):
            values, prior = fixture()
            values["ack"]["observation"]["progress"][field] = bad
            with self.subTest(field=field), self.assertRaises(ValueError):
                verify(values, prior)
        values, prior = fixture()
        values["retained"]["observation"]["progress"]["num_pending"] = 1
        with self.assertRaisesRegex(ValueError, "progress observations differ"):
            verify(values, prior)

    def test_floor_hash_and_classification_cannot_be_fabricated(self):
        for field, bad in (("retained_producer_sequence", 4), ("retained_payload_sha256", "f" * 64),
                           ("retained_floor_bytes_match", False),
                           ("floor_within_independent_checkpoint", False)):
            values, prior = fixture()
            values["ack"]["observation"][field] = bad
            with self.subTest(field=field), self.assertRaises(ValueError):
                verify(values, prior)
        values, prior = fixture()
        values["retained"]["observation"]["ack_floor_mapped_producer_sequence"] = None
        with self.assertRaises(ValueError):
            verify(values, prior)
        values, prior = fixture(floor=3)
        for role in ("ack", "retained"):
            values[role]["observation"]["progress"]["ack_floor_stream_sequence"] = 1
        with self.assertRaisesRegex(ValueError, "suffix floor"):
            verify(values, prior)

    def test_identity_and_authority_flags_require_exact_types(self):
        for role in ("local", "ack", "retained"):
            for field, bad in (("network", "mainnet"), ("broker_provenance_verified", 0),
                               ("pull_attempted", True), ("unknown", False)):
                values, prior = fixture()
                values[role][field] = bad
                with self.subTest(role=role, field=field), self.assertRaises(ValueError):
                    verify(values, prior)
        for role in ("ack", "retained"):
            values, prior = fixture()
            values[role]["resume_authorized"] = True
            with self.assertRaises(ValueError):
                verify(values, prior)

    def test_stage_and_highwater_are_exact_not_inferred(self):
        for key, bad in (("staging_present", 1), ("staging_present", False),
                         ("committed_high_water", 2), ("committed_high_water", True)):
            values, prior = fixture()
            values["ack"]["observation"][key] = bad
            with self.subTest(key=key), self.assertRaises(ValueError):
                verify(values, prior)

    def test_exact_byte_pins_and_extra_stdout(self):
        values, prior = fixture()
        raw = encode(values)
        pins = {key: sha(value) for key, value in raw.items()}
        for role in r.ROLES:
            with self.subTest(role=role), self.assertRaises(ValueError):
                r.review_bytes(raw, {**pins, role: "f" * 64}, STATUSES, IDENTITY, POLICY, prior)
        for role in ("local", "ack", "retained"):
            changed = {**raw, role: raw[role] + b"\n"}
            with self.assertRaises(ValueError):
                r.review_bytes(changed, {k: sha(v) for k, v in changed.items()},
                               STATUSES, IDENTITY, POLICY, prior)

    def test_duplicate_keys_and_invalid_numeric_representations(self):
        for raw in (b'{"a":1,"a":2}', b'{"a":NaN}', b'{"a":1.0}', b'{"a":1e2}'):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                r.decode(raw, 1024)

    def test_file_identity_symlink_hardlink_and_cli(self):
        values, prior = fixture()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw = encode(values)
            selections = {}
            for role, data in raw.items():
                path = root / role
                path.write_bytes(data)
                selections[role] = (path, sha(data))
            expected = r.review(selections, STATUSES, IDENTITY, POLICY, prior)
            args = [sys.executable, str(Path(r.__file__))]
            for role, (path, pin) in selections.items():
                args += ["--" + role, str(path), pin]
            for key, value in IDENTITY.items():
                args += ["--" + key, value]
            for role in STATUSES:
                args += ["--" + role + "-exit", "0"]
            args += ["--policy-sha256", POLICY, "--checkpoint-count", str(prior["count"]),
                     "--checkpoint-sha256", prior["sha256"]]
            completed = subprocess.run(args, capture_output=True, check=True)
            self.assertEqual(json.loads(completed.stdout), expected)
            refused = subprocess.run(args + ["--ack-exit", "1"], capture_output=True)
            self.assertEqual(refused.returncode, 1)
            self.assertEqual(refused.stdout, b"")
            self.assertNotIn(str(root).encode(), refused.stderr)
            link = root / "link"
            link.symlink_to(root / "ack")
            with self.assertRaises(OSError):
                r.review({**selections, "ack": (link, selections["ack"][1])},
                         STATUSES, IDENTITY, POLICY, prior)
            link.unlink()
            link.hardlink_to(root / "ack")
            with self.assertRaises(ValueError):
                r.review(selections, STATUSES, IDENTITY, POLICY, prior)

    def test_maximum_count_bounded_and_supported_unicode_bytes(self):
        values, prior = fixture(count=1024, selected=1024, floor=1024)
        result = verify(values, prior)
        self.assertEqual(len(result["retained_rows"]), 1024)
        with self.assertRaises(ValueError):
            r.checkpoint({"count": 1025, "sha256": "a" * 64})
        with self.assertRaises(ValueError):
            r.checkpoint({"count": False, "sha256": "a" * 64})


if __name__ == "__main__":
    unittest.main()
