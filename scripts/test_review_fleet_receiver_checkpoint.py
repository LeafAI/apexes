"""Portable receiver checkpoint continuity and independent signature qualification."""
import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

import canary_audit as audit
import record_fleet_incidents as history
import retain_fleet_receiver as ledger
import review_fleet_receiver as receiver
import review_fleet_receiver_checkpoint as checkpoint
import test_retain_fleet_receiver as fixtures

ROOT = Path(__file__).resolve().parent


class CheckpointTests(unittest.TestCase):
    setUp = fixtures.LedgerTests.setUp
    init = fixtures.LedgerTests.init
    send_one = fixtures.LedgerTests.send_one
    sync = fixtures.LedgerTests.sync
    received = fixtures.LedgerTests.received
    payload = fixtures.LedgerTests.payload
    append = fixtures.LedgerTests.append
    mutate = fixtures.LedgerTests.mutate
    event_key = fixtures.LedgerTests.event_key
    changed = fixtures.LedgerTests.changed

    def select_prior(self):
        self.args.prior_receiver_head_sha256 = self.args.receiver_head_sha256
        self.args.prior_claim_count = ledger.inspect(self.args)["retained_claim_count"]

    def setup_checkpoint(self):
        self.init()
        self.select_prior()
        self.args.checkpoint = self.delivery.root / "checkpoint.json"
        self.args.output = self.delivery.root / "checkpoint-output"
        self.args.signature = self.f.args.signature
        self.args.public_key = self.f.args.public_key
        self.args.receiver_key_sha256 = self.f.args.receiver_key_sha256

    def transfer(self):
        self.sync()
        args = copy.copy(self.args)
        args.output = args.checkpoint
        before = self.args.ledger.read_bytes()
        result = checkpoint.export(args)
        self.assertEqual(before, self.args.ledger.read_bytes())
        self.args.checkpoint_sha256 = result["checkpoint_sha256"]
        self.assertEqual(result["checkpoint_sha256"], history.sha(args.checkpoint.read_bytes()))
        self.assertEqual(args.checkpoint.stat().st_mode & 0o777, 0o600)
        self.f.select()
        self.args.sender_inventory_sha256 = self.f.args.sender_inventory_sha256
        self.sign()
        return result, checkpoint.checkpoint(args.checkpoint.read_bytes())

    def sign(self):
        message = self.delivery.root / "checkpoint-message"
        message.unlink(missing_ok=True)
        args = copy.copy(self.args)
        args.output = message
        result = checkpoint.prepare(args)
        self.assertEqual(message.read_bytes(), checkpoint.DOMAIN + args.checkpoint.read_bytes())
        self.assertEqual(result["message_sha256"], history.sha(message.read_bytes()))
        self.assertFalse(result["selected_history_verified"])
        self.f.openssl("pkeyutl", "-sign", "-inkey", self.f.private, "-rawin",
                       "-in", message, "-out", args.signature)

    def resign(self, value):
        raw = audit.canonical(value)
        self.args.checkpoint.write_bytes(raw)
        self.args.checkpoint_sha256 = history.sha(raw)
        # Adversarial key holder signs the malformed bytes without using prepare.
        message = self.delivery.root / "adversarial-message"
        message.write_bytes(checkpoint.DOMAIN + raw)
        self.f.openssl("pkeyutl", "-sign", "-inkey", self.f.private, "-rawin",
                       "-in", message, "-out", self.args.signature)

    def verify(self):
        with patch.object(ledger, "replay", side_effect=AssertionError("receiver DB accessed")), \
                patch.object(ledger, "record", side_effect=AssertionError("receiver DB written")):
            result = checkpoint.verify(self.args)
        self.assertEqual(self.args.output.read_bytes(), audit.canonical(result))
        self.f.no_authority(result)
        self.assertFalse(result["receiver_ledger_database_inspected"])
        self.assertFalse(result["receiver_ledger_completeness_attested"])
        self.assertFalse(result["http_sender_authenticated"])
        return result

    def refused(self, args=None, regex=None):
        args = self.args if args is None else args
        if regex:
            with self.assertRaisesRegex(ValueError, regex):
                checkpoint.verify(args)
        else:
            with self.assertRaises((ValueError, OSError, TypeError)):
                checkpoint.verify(args)
        self.assertFalse(args.output.exists())

    def advance(self):
        self.delivery.fixture.b.status = 503
        self.delivery.record()
        self.delivery.run_delivery()
        self.sync()
        self.delivery.fixture.b.status = 200
        self.delivery.record()
        self.delivery.run_delivery()
        self.sync()
        return self.received()

    def test_empty_checkpoint_is_not_positive_delivery_evidence(self):
        self.setup_checkpoint()
        self.delivery.run_delivery()
        out, value = self.transfer()
        self.assertEqual(value["claims"], [])
        self.assertEqual(out["new_claim_count"], 0)
        result = self.verify()
        self.assertTrue(result["prior_prefix_verified"])
        self.assertTrue(result["receiver_signature_verified"])
        self.assertFalse(result["all_selected_events_have_receiver_claim"])

    def test_portable_signed_extension_from_prior_nonzero_checkpoint(self):
        self.setup_checkpoint()
        self.append(*self.send_one())
        first, value = self.transfer()
        self.assertEqual(first["new_claim_count"], 1)
        initial = self.verify()
        self.assertEqual(initial["recorded_accepted_with_receiver_claim"], 1)
        self.assertEqual(initial["receiver_inventory_sha256"], first["receiver_inventory_sha256"])
        self.args.output.unlink()
        self.args.checkpoint.unlink()
        self.select_prior()
        rows = self.advance()
        # Arrival order deliberately differs from sweep order.
        self.append(*rows[2])
        self.append(*rows[1])
        final, next_value = self.transfer()
        self.assertEqual(next_value["claims"][:1], value["claims"])
        self.assertEqual([r["sequence"] for r in next_value["claims"]], [2, 4, 3])
        self.assertEqual(final["new_claim_count"], 2)
        self.args.ledger.unlink()
        self.f.private.unlink()
        result = self.verify()
        self.assertEqual(result["prior_receiver_head_sha256"], initial["receiver_ledger_head_sha256"])
        self.assertEqual(result["prior_claim_count"], 1)
        self.assertEqual(result["new_claim_count"], 2)
        self.assertEqual(result["recorded_accepted_with_receiver_claim"], 3)
        self.assertEqual([r["sequence"] for r in result["events"]], [2, 3, 4])

    def test_same_head_noop_checkpoint_preserves_sparse_and_pending_claims(self):
        self.setup_checkpoint()
        self.delivery.receiver.fail = True
        self.append(*self.send_one())
        self.select_prior()
        result, value = self.transfer()
        self.assertEqual(result["new_claim_count"], 0)
        self.assertEqual(value["prior_receiver_head_sha256"], value["receiver_ledger_head_sha256"])
        review = self.verify()
        self.assertEqual(review["recorded_pending_with_receiver_claim"], 1)
        self.assertEqual(review["sender_receiver_disagreement_count"], 1)

    def test_pinned_prefix_mismatch_refused_even_with_valid_signature(self):
        self.setup_checkpoint()
        self.append(*self.send_one())
        self.select_prior()
        rows = self.advance()
        self.append(*rows[-1])
        _, value = self.transfer()
        # A signed alternative arrival order has a valid chain but a
        # different historical prefix. Never silently adopt its prior pin.
        swapped = copy.deepcopy(value)
        swapped["claims"].reverse()
        selected = ledger.scope(self.args)
        head = ledger.genesis(selected)
        for i, row in enumerate(swapped["claims"], 1):
            row["ordinal"] = i
            head = ledger.digest_row(selected, i, head, row["sequence"],
                                     row["idempotency_key"], row["body_sha256"])
            row["ledger_sha256"] = head
        swapped["prior_receiver_head_sha256"] = swapped["claims"][0]["ledger_sha256"]
        swapped["receiver_ledger_head_sha256"] = head
        self.resign(swapped)
        checkpoint.checkpoint(self.args.checkpoint.read_bytes())
        bad = copy.copy(self.args)
        bad.receiver_head_sha256 = head
        self.refused(bad, "independent pins")

    def test_every_independent_pin_is_enforced(self):
        self.setup_checkpoint()
        self.append(*self.send_one())
        self.transfer()
        for field in ("config_sha256", "delivery_config_sha256", "baseline_head_sha256",
                      "head_sha256", "prior_receiver_head_sha256", "receiver_head_sha256",
                      "checkpoint_sha256", "receiver_key_sha256", "sender_inventory_sha256"):
            with self.subTest(field=field):
                bad = copy.copy(self.args)
                setattr(bad, field, "f"*64)
                self.refused(bad)
        bad = copy.copy(self.args)
        bad.prior_claim_count = 1
        self.refused(bad)

    def test_signed_invalid_chain_and_malformed_rows_refused(self):
        self.setup_checkpoint()
        self.append(*self.send_one())
        _, value = self.transfer()
        for key, replacement in (("schema_version", True), ("prior_claim_count", True),
                                 ("prior_claim_count", 2), ("selected_sequence", True),
                                 ("selected_sequence", 1), ("kind", receiver.KIND),
                                 ("receiver_ledger_head_sha256", "a"*64),
                                 ("claims", []), ("unknown", True)):
            with self.subTest(key=key):
                self.resign(value | {key: replacement})
                self.refused()
        for key, replacement in (("ordinal", True), ("ordinal", 2), ("sequence", False),
                                 ("sequence", 99), ("idempotency_key", "a"*64),
                                 ("body_sha256", "b"*64), ("ledger_sha256", "c"*64),
                                 ("unknown", True)):
            with self.subTest(key=key):
                bad = copy.deepcopy(value)
                bad["claims"][0][key] = replacement
                self.resign(bad)
                self.refused()
        bad = copy.deepcopy(value)
        bad["claims"].append(bad["claims"][0] | {"ordinal": 2})
        self.resign(bad)
        self.refused()

    def test_valid_chain_for_forged_event_does_not_pass_selected_history(self):
        self.setup_checkpoint()
        key, raw = self.send_one()
        self.append(key, raw)
        _, value = self.transfer()
        altered = copy.deepcopy(value)
        row = altered["claims"][0]
        row["body_sha256"] = "e"*64
        row["ledger_sha256"] = ledger.digest_row(ledger.scope(self.args), 1,
            self.args.prior_receiver_head_sha256, row["sequence"], key, row["body_sha256"])
        altered["receiver_ledger_head_sha256"] = row["ledger_sha256"]
        self.args.receiver_head_sha256 = row["ledger_sha256"]
        self.resign(altered)
        checkpoint.checkpoint(self.args.checkpoint.read_bytes())
        self.refused(regex="claim differs")

    def test_export_rejects_wrong_prior_pin_and_does_not_mutate_ledger(self):
        self.setup_checkpoint()
        self.append(*self.send_one())
        before = self.args.ledger.read_bytes()
        for prior, count in (("a"*64, 0), ("a"*64, 1), (self.args.receiver_head_sha256, 0)):
            args = copy.copy(self.args)
            args.prior_receiver_head_sha256 = prior
            args.prior_claim_count = count
            with self.assertRaises(ValueError):
                checkpoint.export(args)
            self.assertFalse(args.output.exists())
            self.assertEqual(self.args.ledger.read_bytes(), before)

    def test_export_rejects_ledger_chain_valid_but_outside_selected_history(self):
        self.setup_checkpoint()
        _, raw = self.send_one()
        altered = self.changed(raw, sweep_sha256="a"*64)
        self.append(self.event_key(altered), altered)
        with self.assertRaisesRegex(ValueError, "event differs"):
            checkpoint.export(self.args)
        self.assertFalse(self.args.output.exists())

    def test_domain_separation_prevents_inventory_signature_reuse(self):
        self.setup_checkpoint()
        self.append(*self.send_one())
        _, value = self.transfer()
        raw = self.args.checkpoint.read_bytes()
        message = self.delivery.root / "wrong-domain"
        message.write_bytes(receiver.DOMAIN + raw)
        self.f.openssl("pkeyutl", "-sign", "-inkey", self.f.private, "-rawin",
                       "-in", message, "-out", self.args.signature)
        self.refused()

    def test_mutation_aliases_and_existing_outputs_fail_closed(self):
        self.setup_checkpoint()
        self.append(*self.send_one())
        self.transfer()
        for hard in (True, False):
            path = self.delivery.root / "alias"
            if hard:
                os.link(self.args.checkpoint, path)
            else:
                path.symlink_to(self.args.checkpoint)
            bad = copy.copy(self.args)
            bad.checkpoint = path
            self.refused(bad)
            path.unlink()
        self.args.output.write_bytes(b"prior")
        with self.assertRaises(FileExistsError):
            checkpoint.verify(self.args)
        self.assertEqual(self.args.output.read_bytes(), b"prior")
        self.args.output.unlink()
        original = checkpoint.inventory
        def mutate(*a):
            result = original(*a)
            self.args.checkpoint.write_bytes(b"modified")
            return result
        with patch.object(checkpoint, "inventory", side_effect=mutate):
            self.refused(regex="identity changed")

    def test_cli_export_prepare_verify_disagreement_and_refusal(self):
        self.setup_checkpoint()
        self.delivery.receiver.fail = True
        self.append(*self.send_one())
        self.f.select()
        self.args.sender_inventory_sha256 = self.f.args.sender_inventory_sha256
        def cli(action, **values):
            args = vars(self.args) | values
            fields = ("config_sha256", "delivery_config_sha256", "baseline_head_sha256",
                      "head_sha256", "prior_receiver_head_sha256", "prior_claim_count",
                      "receiver_head_sha256", "output")
            if action in ("export", "verify"):
                fields += ("config", "delivery_config", "history")
            if action == "export":
                fields += ("ledger",)
            else:
                fields += ("checkpoint", "checkpoint_sha256")
            if action == "verify":
                fields += ("sender_inventory", "sender_inventory_sha256", "public_key",
                           "signature", "receiver_key_sha256")
            command = [sys.executable, "-B", str(ROOT / "review_fleet_receiver_checkpoint.py"), action]
            for name in fields:
                command += ["--" + name.replace("_", "-"), str(args[name])]
            return subprocess.run(command, capture_output=True, timeout=10)
        p = cli("export", output=self.args.checkpoint)
        self.assertEqual(p.returncode, 0, p.stderr)
        self.args.checkpoint_sha256 = json.loads(p.stdout)["checkpoint_sha256"]
        message = self.delivery.root / "cli-message"
        p = cli("prepare", output=message)
        self.assertEqual(p.returncode, 0, p.stderr)
        self.f.openssl("pkeyutl", "-sign", "-inkey", self.f.private, "-rawin",
                       "-in", message, "-out", self.args.signature)
        self.args.ledger.unlink()
        p = cli("verify")
        self.assertEqual(p.returncode, 2, p.stderr)
        self.assertEqual(p.stdout, self.args.output.read_bytes())
        self.assertEqual(json.loads(p.stdout)["recorded_pending_with_receiver_claim"], 1)
        self.args.output.unlink()
        p = cli("verify", prior_receiver_head_sha256="f"*64)
        self.assertEqual(p.returncode, 1)
        self.assertEqual(p.stdout, b"")
        self.assertFalse(self.args.output.exists())
        self.assertNotIn(str(self.delivery.root).encode(), p.stderr)


if __name__ == "__main__":
    unittest.main()
