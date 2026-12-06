"""Workspace regressions; native qualification separately exercises real binary."""
import argparse
import copy
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import prepare_futures_demo_workspace as w
import review_futures_demo_operator as r
import review_futures_demo_setup as setup


def selection():
    return {"plan": {
        "product": r.PRODUCT, "parameters": {"period": "2.00", "size": "0.010"},
        "symbol": "BTCUSDT", "leverage": 2, "margin_mode": "isolated",
        "minimum_available_usdt": "100.00", "max_order_notional_usdt": "50.00",
        "max_position_notional_usdt": "100.00", "fee_reserve_rate": "0.010",
        "credential_sha256": "a" * 64, "migration_database_sha256": "b" * 64,
        "runtime_database_sha256": "c" * 64,
    }, "execution": {
        "duration_seconds": 10, "drain_seconds": 5, "max_orders": 1,
        "max_market_events": 10, "market_source": "direct",
        "drain_policy": "observe-only", "relay_port": None,
    }}


def plan_for(canonical):
    p = {**canonical, "strategy_execution_enabled": False,
         "schema": "apexes_futures_demo_" + canonical["credential_sha256"][:40]}
    p["strategy_sha256"] = r.sha(json.dumps({
        "domain": r.VERSION, "source_sha256": p["source_sha256"],
        "parameters": dict(sorted(p["parameters"].items())),
    }, separators=(",", ":")).encode())
    p["configuration_sha256"] = r.sha(":".join([
        "apexes-futures-dispatch-v1", p["strategy_sha256"],
        p["max_order_notional_usdt"], p["max_position_notional_usdt"],
        p["fee_reserve_rate"]]).encode())
    p["owner_sha256"] = r.sha("\0".join([
        "apexes:binance-usdm-demo-owner:v1", p["credential_sha256"],
        p["configuration_sha256"], p["symbol"], str(p["leverage"]),
        p["margin_mode"], p["minimum_available_usdt"]]).encode())
    return p


def receipt_for(plan, plan_raw, execution):
    identity = {k: plan[k] for k in setup.IDENTITY - {"migration_database_sha256"}}
    identity.update(plan_sha256=r.sha(plan_raw), market_source=execution["market_source"],
                    execution_contract=r.contract(argparse.Namespace(**execution)))
    return {"preparation_version": r.VERSION, "identity": identity,
            "offline_preparation_only": True, **dict.fromkeys(setup.AUTHORITY, False)}


class WorkspaceTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.input = self.root / "selection.json"
        self.source = self.root / "original strategy.drift"
        self.source.write_bytes(b"function on_market_event(event, ctx) { return []; }\n")
        self.source_pin = r.sha(self.source.read_bytes())
        self.install = self.root / "native install"
        self.install.mkdir(mode=0o700)
        self.output = self.root / "private rehearsal"
        self.binary_pin = "f" * 64
        self.value = selection()
        self.calls = []

    def inputs(self):
        self.input.write_bytes(w.encoded(self.value))
        self.selection_pin = r.sha(self.input.read_bytes())
        return (self.input, self.selection_pin, self.source, self.source_pin,
                self.install, self.binary_pin, self.output)

    def fake(self, install, pin, root, action, flags):
        self.assertEqual((install, pin, root), (self.install, self.binary_pin, self.output))
        self.calls.append(action)
        config, canonical, execution = w.selected(self.input.read_bytes(), self.source_pin)
        self.assertEqual((root / w.CONFIG).read_bytes(), w.encoded(config))
        plan = plan_for(canonical)
        raw = w.encoded(plan)
        if action == "plan":
            self.assertEqual(flags, [])
            return raw
        self.assertEqual(action, "prepare-execute")
        self.assertEqual(flags, w.confirmations(plan, raw) + w.execution_flags(execution))
        return w.encoded(receipt_for(plan, raw, execution))

    def create(self, effect=None):
        with patch.object(w, "invoke", side_effect=effect or self.fake):
            return w.prepare(*self.inputs())

    def check(self, result, **pins):
        values = dict(manifest_pin=result["manifest_sha256"], selection_pin=self.selection_pin,
                      source_pin=self.source_pin, binary_pin=self.binary_pin)
        values.update(pins)
        return w.verify(self.output, **values)

    def rewrite(self, name, raw):
        path = self.output / name
        path.chmod(0o600)
        path.write_bytes(raw)
        path.chmod(0o400)

    def test_portable_workspace_exact_bytes_and_no_authority(self):
        result = self.create()
        self.assertEqual(self.calls, ["plan", "prepare-execute"])
        self.assertEqual(result, self.check(result))
        self.assertEqual(set(os.listdir(self.output)), w.MEMBERS | {w.MANIFEST})
        self.assertEqual((self.output / w.SOURCE).read_bytes(), self.source.read_bytes())
        self.assertEqual((self.output / w.SELECTION).read_bytes(), self.input.read_bytes())
        self.assertEqual(self.output.stat().st_mode & 0o777, 0o700)
        for path in self.output.iterdir():
            self.assertEqual(path.stat().st_mode & 0o777, 0o400)
        for field in w.AUTHORITY:
            self.assertIs(result[field], False)
        self.assertIs(result["independent_operator_review_required"], True)
        moved = self.root / "moved"
        self.output.rename(moved)
        self.output = moved
        self.assertEqual(result, self.check(result))

    def test_relay_selection_preserved(self):
        self.value["execution"].update(market_source="loopback-relay", relay_port=9123,
                                       drain_policy="cancel-owned-order")
        result = self.create()
        self.assertEqual(result["execution_contract"]["relay_port"], 9123)
        self.assertEqual(result, self.check(result))

    def test_bad_pins_before_creation(self):
        args = list(self.inputs())
        for idx in (1, 3, 5):
            invalid = args.copy()
            invalid[idx] = "?" * 64 if idx == 5 else "0" * 64
            with self.assertRaises(r.Refusal):
                w.prepare(*invalid)
            self.assertFalse(self.output.exists())

    def test_source_utf8_and_extension_required(self):
        self.source.write_bytes(b"\xff")
        self.source_pin = r.sha(self.source.read_bytes())
        with self.assertRaisesRegex(r.Refusal, "UTF-8"):
            self.create()
        self.assertFalse(self.output.exists())
        original = self.source
        self.source = self.root / "source.txt"
        original.rename(self.source)
        with self.assertRaisesRegex(r.Refusal, "Drift source"):
            self.create()
        self.assertFalse(self.output.exists())

    def test_no_overwrite_even_with_valid_selection(self):
        result = self.create()
        with self.assertRaises(FileExistsError):
            self.create()
        self.assertEqual(result, self.check(result))

    def test_unrecognized_secret_and_product_fields_rejected(self):
        for name, value in [("api_key", "secret"), ("product", "binance-usdm-mainnet"),
                            ("strategy_path", "/unknown/path"), ("leverage", True)]:
            with self.subTest(name=name):
                self.value = selection()
                self.value["plan"][name] = value
                with self.assertRaises(r.Refusal):
                    self.create()
                self.assertFalse(self.output.exists())

    def test_invalid_risk_and_execution_rejected(self):
        for field, value in [("fee_reserve_rate", "0.001"), ("max_position_notional_usdt", "1001"),
                             ("minimum_available_usdt", "0"), ("max_order_notional_usdt", "101"),
                             ("runtime_database_sha256", "b" * 64), ("parameters", {"bad": 3})]:
            with self.subTest(field=field):
                self.value = selection()
                self.value["plan"][field] = value
                with self.assertRaises(r.Refusal):
                    self.create()
        for field, value in [("max_orders", 0), ("duration_seconds", 3601),
                             ("relay_port", 80), ("market_source", "mainnet")]:
            self.value = selection()
            self.value["execution"][field] = value
            with self.assertRaises(r.Refusal):
                self.create()
        self.assertFalse(self.output.exists())

    def test_decimal_precision_and_duplicate_keys(self):
        self.assertEqual(w.canonical_decimal("79228162514264337593543950335"),
                         "79228162514264337593543950335")
        self.assertEqual(w.canonical_decimal("-0.000"), "0")
        with self.assertRaises(r.Refusal):
            w.selected(b'{"plan":{},"plan":{},"execution":{}}', self.source_pin)

    def test_different_valid_plan_rejected(self):
        def wrong(install, pin, root, action, flags):
            _, canon, _ = w.selected(self.input.read_bytes(), self.source_pin)
            canon["symbol"] = "ETHUSDT"
            return w.encoded(plan_for(canon))
        with self.assertRaisesRegex(r.Refusal, "differs from selection"):
            self.create(wrong)
        self.assertFalse((self.output / w.MANIFEST).exists())

    def test_failed_or_false_authority_preparation_not_complete(self):
        def wrong(install, pin, root, action, flags):
            raw = self.fake(install, pin, root, action, flags)
            if action == "prepare-execute":
                value = r.decode_artifact(raw)
                value["strategy_execution_enabled"] = True
                return w.encoded(value)
            return raw
        with self.assertRaisesRegex(r.Refusal, "preparation does not match"):
            self.create(wrong)
        self.assertFalse((self.output / w.MANIFEST).exists())

    def test_workspace_verification_refuses_extra_missing_or_changed_member(self):
        result = self.create()
        extra = self.output / "unexpected"
        extra.write_bytes(b"extra")
        with self.assertRaisesRegex(r.Refusal, "membership"):
            self.check(result)
        extra.unlink()
        self.rewrite(w.CONFIG, b"{}")
        with self.assertRaisesRegex(r.Refusal, "SHA-256 mismatch"):
            self.check(result)

    def test_manifest_forgery_refused_even_with_new_manifest_pin(self):
        result = self.create()
        forged = copy.deepcopy(result)
        del forged["manifest_sha256"]
        forged["authenticated_demo_qualification_claimed"] = True
        raw = w.encoded(forged)
        self.rewrite(w.MANIFEST, raw)
        with self.assertRaisesRegex(r.Refusal, "manifest mismatch"):
            self.check(result, manifest_pin=r.sha(raw))

    def test_manifest_cannot_substitute_external_selection(self):
        result = self.create()
        for field in ("selection_pin", "source_pin", "binary_pin", "manifest_pin"):
            with self.subTest(field=field), self.assertRaises(r.Refusal):
                self.check(result, **{field: "0" * 64})

    def test_private_members_reject_symlink_hardlink_and_writable(self):
        result = self.create()
        path = self.output / w.SOURCE
        path.chmod(0o600)
        with self.assertRaises(r.Refusal):
            self.check(result)
        path.chmod(0o400)
        link = self.root / "hardlink"
        os.link(path, link)
        with self.assertRaises(r.Refusal):
            self.check(result)
        link.unlink()
        path.unlink()
        path.symlink_to(self.source)
        with self.assertRaises(r.Refusal):
            self.check(result)

    def test_invoke_refuses_live_actions_and_strips_environment(self):
        with self.assertRaisesRegex(r.Refusal, "offline actions"):
            w.invoke(self.install, self.binary_pin, self.root, "execute", [])
        with patch.dict(os.environ, {"APEXES_FUTURES_DEMO_API_KEY": "SECRET",
                                    "APEXES_FUTURES_DEMO_DATABASE_URL": "SECRET"}):
            def run(command, **kwargs):
                self.assertEqual(command[-2:], ["plan", str(self.root / w.CONFIG)])
                self.assertNotIn("APEXES_FUTURES_DEMO_API_KEY", kwargs["env"])
                self.assertNotIn("APEXES_FUTURES_DEMO_DATABASE_URL", kwargs["env"])
                kwargs["stdout"].write(b"{}")
                return subprocess.CompletedProcess(command, 0)
            with patch.object(w.subprocess, "run", side_effect=run):
                self.assertEqual(w.invoke(self.install, self.binary_pin, self.root, "plan", []), b"{}")

    def test_native_failure_and_stderr_are_not_accepted(self):
        for code, errors in [(1, b""), (0, b"unexpected stderr")]:
            def run(command, **kwargs):
                kwargs["stdout"].write(b"{}")
                kwargs["stderr"].write(errors)
                return subprocess.CompletedProcess(command, code)
            with patch.object(w.subprocess, "run", side_effect=run):
                with self.assertRaisesRegex(r.Refusal, "native offline action failed"):
                    w.invoke(self.install, self.binary_pin, self.root, "plan", [])


if __name__ == "__main__":
    unittest.main()
