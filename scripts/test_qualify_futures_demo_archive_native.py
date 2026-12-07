"""Pure harness boundary tests; actual PostgreSQL/binary qualification is separate."""
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import unittest
from unittest.mock import patch

import qualify_futures_demo_archive_native as q
import review_futures_demo_operator as r


def encoded(value):
    return (json.dumps(value, sort_keys=True, indent=2, ensure_ascii=False) + "\n").encode()


class QualificationTests(unittest.TestCase):
    def payload(self):
        order = {"id": "order-a", "terminal_delivery_seq": 12, "quantity": 1}
        fill = {"id": "fill-a", "order_id": "order-a", "delivery_seq": 42, "quantity": 1}
        value = {"version": "apexes-futures-demo-local-archive-v1", "schema": q.SCHEMA,
                 "migration_database_sha256": "a"*64,
                 "owner": {"epoch": 1, "session_id": q.SESSION}, "baseline": {"wallet_usdt": 250},
                 "orders": [order], "fills": [fill]}
        before = json.dumps({"owner": [value["owner"]], "baseline": [value["baseline"]],
                             "orders": [order], "fills": [fill]})
        return value, before

    def receipt(self, raw, orders=1, fills=1):
        return {"archive_sha256": hashlib.sha256(raw).hexdigest(),
                "archive_bytes": len(raw), "order_count": orders, "fill_count": fills}

    def test_exact_canonical_native_receipt(self):
        value = {"archive": True, "epoch": 1}
        self.assertEqual(q.canonical(encoded(value)), value)
        for raw in (b'{"epoch":1}', b'{"epoch":1,"epoch":2}', b'\xff'):
            with self.subTest(raw=raw):
                with self.assertRaises((q.binary_evidence.Refusal, r.Refusal)):
                    q.canonical(raw)

    def test_flag_replacement_never_changes_input_or_accepts_duplicates(self):
        flags = ["--one", "old", "--two", "original"]
        self.assertEqual(q.change(flags, "--one", 5), ["--one", "5", "--two", "original"])
        self.assertEqual(flags[1], "old")
        for bad in ("--unknown",):
            with self.assertRaises(q.binary_evidence.Refusal):
                q.change(flags, bad, 5)
        with self.assertRaises(q.binary_evidence.Refusal):
            q.change(flags + ["--one", "again"], "--one", 5)

    def test_select_archive_args_rejects_unbounded_and_boolean_counts(self):
        receipt = self.receipt(b"payload")
        self.assertEqual(q.select_archive_args(receipt)[-4:],
                         ["--confirm-order-count", "1", "--confirm-fill-count", "1"])
        for key, bad in (("archive_sha256", "bad"), ("archive_bytes", 0),
                         ("archive_bytes", 2*1024*1024+1), ("order_count", True),
                         ("order_count", 21), ("fill_count", 1000)):
            with self.subTest(key=key, bad=bad), self.assertRaises(r.Refusal):
                q.select_archive_args({**receipt, key: bad})

    def test_exact_payload_and_independent_byte_pin(self):
        value, before = self.payload()
        raw = encoded(value)
        receipt = self.receipt(raw)
        q.validate_exact_payload(raw, receipt, before, "a"*64)
        with self.assertRaises(q.binary_evidence.Refusal):
            q.validate_exact_payload(raw + b" ", receipt, before, "a"*64)
        with self.assertRaises(q.binary_evidence.Refusal):
            q.validate_exact_payload(raw, receipt, before, "b"*64)

    def test_repin_does_not_make_changed_rows_valid(self):
        value, before = self.payload()
        for key, changed in (("owner", {"epoch": 2}), ("baseline", {"wallet_usdt": 251}),
                             ("orders", [{"id": "order-a", "terminal_delivery_seq": 13, "quantity": 1}]),
                             ("fills", [{"id": "fill-a", "order_id": "order-a", "delivery_seq": 43, "quantity": 1}])):
            with self.subTest(key=key):
                raw = encoded({**value, key: changed})
                with self.assertRaises(q.binary_evidence.Refusal):
                    q.validate_exact_payload(raw, self.receipt(raw), before, "a"*64)

    def test_empty_archive_counts_and_missing_rows(self):
        value, before = self.payload()
        original = json.loads(before)
        for key in ("orders", "fills"):
            original[key] = None
            value[key] = []
        raw = encoded(value)
        q.validate_exact_payload(raw, self.receipt(raw, 0, 0), json.dumps(original), "a"*64)
        with self.assertRaises(q.binary_evidence.Refusal):
            q.validate_exact_payload(raw, self.receipt(raw, 1, 0), json.dumps(original), "a"*64)

    def test_decimal_values_never_rounded_through_float(self):
        value, before = self.payload()
        raw = encoded(value).replace(b'"wallet_usdt": 250', b'"wallet_usdt": 250.000000000000000001')
        before = before.replace('"wallet_usdt": 250', '"wallet_usdt": 250.000000000000000001')
        self.assertEqual(json.loads(raw, parse_float=Decimal)["baseline"]["wallet_usdt"],
                         Decimal("250.000000000000000001"))
        q.validate_exact_payload(raw, self.receipt(raw), before, "a"*64)
        changed = before.replace("250.000000000000000001", "250.000000000000000002")
        with self.assertRaises(q.binary_evidence.Refusal):
            q.validate_exact_payload(raw, self.receipt(raw), changed, "a"*64)

    def fake_qualification(self):
        instance = q.Qualification.__new__(q.Qualification)
        instance.binary = Path("/fixture/native")
        instance.directory = Path("/fixture")
        instance.install = Path("/fixture/install")
        instance.binary_pin = "c"*64
        instance.migration = {q.MIGRATION: "synthetic-migration-url"}
        instance.runtime = {q.RUNTIME: "synthetic-runtime-url"}
        return instance

    def test_no_exchange_credentials_or_arbitrary_action(self):
        instance = self.fake_qualification()
        with patch.object(q.binary_evidence, "run") as run:
            for action, env in (("execute", instance.migration),
                                ("finalize-archived-flat", {**instance.migration, "APEXES_FUTURES_DEMO_API_KEY": "secret"}),
                                ("inspect-local-archive", {q.MIGRATION: "different-url"}),
                                ("inspect-local-archive", {**instance.migration, **instance.runtime})):
                with self.subTest(action=action), self.assertRaises(q.binary_evidence.Refusal):
                    instance.invoke(action, [], 1, env=env)
            run.assert_not_called()

    def test_installed_native_pin_and_refusal_boundary(self):
        instance = self.fake_qualification()
        with patch.object(q.binary_evidence, "run", return_value=(b"", b"missing credentials", 1)) as run:
            instance.invoke("finalize-archived-flat", ["--fixture"], 1, installed=True)
            executable, directory, args, status, env = run.call_args.args
            self.assertEqual(directory, instance.directory)
            self.assertEqual(status, 1)
            self.assertEqual(env, instance.migration)
            self.assertEqual(args[-4:], ["--binary-sha256", instance.binary_pin,
                                          "finalize-archived-flat", "--fixture"])
        for out, err in ((b"unexpected success", b"refused"), (b"", b""),
                         (b"", instance.migration[q.MIGRATION].encode())):
            with patch.object(q.binary_evidence, "run", return_value=(out, err, 1)):
                with self.assertRaises(q.binary_evidence.Refusal):
                    instance.invoke("finalize-archived-flat", [], 1)


if __name__ == "__main__":
    unittest.main()
