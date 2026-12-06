"""Deterministic paired acquisition tests; no external market or store."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import acquire_depth_evidence as acquisition
import qualify_paired_depth as paired
from prepare_paired_depth_instruments import prepare
from test_acquire_depth_evidence import FAKE, RUN_ID

SECOND_RUN = "165cf16e-8402-4b60-8e36-a3942c7659d9"
SCRIPT = Path(__file__).with_name("qualify_paired_depth.py")


def instrument(market):
    return {
        "symbol": "BTCUSDT", "market_type": "Crypto", "venue": "Binance",
        "asset_class": "Spot" if market == "spot" else "Perpetual",
        "base_currency": "BTC", "quote_currency": "USDT",
        "tick_size": "0.01", "lot_size": "0.001", "multiplier": "1",
    }


def fixture(path, mode="ok"):
    # Existing subprocess stand-in; a second market must have a distinct run ID.
    code = FAKE.replace("MODE", repr(mode), 1)
    code = code.replace('run_id = "' + RUN_ID + '"',
                        'run_id = "' + SECOND_RUN + '" if any("usd_m_perpetual" in arg '
                        'for arg in sys.argv[1:]) else "' + RUN_ID + '"', 1)
    if mode == "second_failure":
        code = code.replace('mode = "second_failure"',
                            'mode = "collector_error" if any("usd_m_perpetual" in arg '
                            'for arg in sys.argv[1:]) else "ok"')
        # repr() normally uses single quotes.
        code = code.replace("mode = 'second_failure'",
                            'mode = "collector_error" if any("usd_m_perpetual" in arg '
                            'for arg in sys.argv[1:]) else "ok"')
    if mode == "reuse":
        code = FAKE.replace("MODE", repr("ok"), 1)
    path.write_text("#!" + sys.executable + "\n" + code)
    path.chmod(0o700)
    return path


def arguments(root, mode="ok", output="pair"):
    tool = fixture(root / "tool", mode)
    paths = []
    for market in paired.MARKETS:
        path = root / (market + ".json")
        path.write_text(json.dumps(instrument(market)))
        paths.append(path)
    return SimpleNamespace(collector=tool, manifest=tool,
                           spot_instrument=paths[0], perpetual_instrument=paths[1],
                           output=root / output, symbol="BTCUSDT", duration_seconds=1)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


class InstrumentTests(unittest.TestCase):
    def test_hosted_fixture_inputs_are_exclusive_and_valid(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            prepare(root)
            for market in paired.MARKETS:
                path = root / (market + ".json")
                value = paired.validate_instrument(path.read_bytes(), market, "BTCUSDT")
                self.assertEqual(value["symbol"], "BTCUSDT")
            original = (root / "spot.json").read_bytes()
            with self.assertRaises(FileExistsError):
                prepare(root)
            self.assertEqual((root / "spot.json").read_bytes(), original)

    def test_valid_instruments(self):
        for market in paired.MARKETS:
            self.assertEqual(paired.validate_instrument_value(instrument(market),
                             market, "BTCUSDT"), instrument(market))

    def test_bad_instruments(self):
        for field, value in (
            ("asset_class", "Perpetual"), ("venue", "Okx"),
            ("market_type", "AShare"), ("symbol", "ETHUSDT"),
            ("base_currency", "ETH"), ("quote_currency", None),
            ("tick_size", 1), ("lot_size", "0"), ("multiplier", "-1"),
            ("tick_size", "1e-9"), ("tick_size", "NaN"), ("lot_size", "1"*41),
            ("extra", "field"),
        ):
            with self.subTest(field=field, value=value), self.assertRaises(paired.PairError):
                paired.validate_instrument_value(dict(instrument("spot"), **{field: value}),
                                                 "spot", "BTCUSDT")

    def test_duplicate_keys_and_nonfinite_numbers(self):
        for raw in (b'{"symbol":"BTCUSDT","symbol":"ETHUSDT"}', b'{"tick_size":NaN}'):
            with self.assertRaises(acquisition.AcquisitionError):
                paired.validate_instrument(raw, "spot", "BTCUSDT")

    def test_bad_symbol_and_duration(self):
        for value in ("", "btc", "BTC/USDT", "A"*33, None):
            with self.subTest(value=value), self.assertRaises(paired.PairError):
                paired.validate_symbol(value)
        for value in (0, 3601, True, "30", -1):
            with self.subTest(value=value), self.assertRaises(paired.PairError):
                paired.validate_duration(value)


class QualificationTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.environment = patch.dict(os.environ, {"APEXES_CAPTURE_CLICKHOUSE_URL": "http://fixture.invalid"})
        self.environment.start()
        self.addCleanup(self.environment.stop)

    def test_qualification_and_repeat_refusal(self):
        args = arguments(self.root)
        result = paired.qualify(args)
        self.assertEqual([e["run_id"] for e in result["markets"]], [RUN_ID, SECOND_RUN])
        self.assertEqual(result["pair_sha256"], digest(args.output / paired.PAIR_NAME))
        self.assertEqual(result, paired.verify_pair(args.output, result["pair_sha256"]))
        for market in paired.MARKETS:
            self.assertTrue((args.output / market / "selection.json").is_file())
            self.assertEqual((args.output / market / "instrument.json").read_bytes(),
                             (args.output / "inputs" / (market + ".json")).read_bytes())
        with self.assertRaises(FileExistsError):
            paired.qualify(args)
        self.assertEqual(result, paired.verify_pair(args.output, result["pair_sha256"]))

    def test_second_market_failure_never_publishes_pair(self):
        args = arguments(self.root, "second_failure")
        with self.assertRaises(acquisition.AcquisitionError):
            paired.qualify(args)
        self.assertTrue((args.output / "spot" / "selection.json").exists())
        self.assertFalse((args.output / "usd_m_perpetual" / "selection.json").exists())
        self.assertFalse((args.output / paired.PAIR_NAME).exists())

    def test_reused_run_id_never_publishes_pair(self):
        args = arguments(self.root, "reuse")
        with self.assertRaisesRegex(paired.PairError, "reused run ID"):
            paired.qualify(args)
        self.assertFalse((args.output / paired.PAIR_NAME).exists())

    def test_both_instruments_prevalidated(self):
        args = arguments(self.root)
        args.perpetual_instrument.write_text(json.dumps(instrument("spot")))
        with self.assertRaises(paired.PairError):
            paired.qualify(args)
        self.assertFalse(args.output.exists())

    def test_shared_prepublication_recheck_blocks_pair_on_late_mutation(self):
        args = arguments(self.root)
        original = paired.review_market
        def mutate(prepared, market, symbol, selected_digest):
            result = original(prepared, market, symbol, selected_digest)
            # The shared review has a parent directory; the individual
            # acquisition review opens each market as its own root.
            if prepared.directory.parent is not None and market == "usd_m_perpetual":
                path = args.output / "spot" / "replay.json"
                replacement = self.root / "same-replay"
                replacement.write_bytes(path.read_bytes())
                os.replace(replacement, path)
            return result
        with patch.object(paired, "review_market", side_effect=mutate):
            with self.assertRaises(ValueError):
                paired.qualify(args)
        self.assertFalse((args.output / paired.PAIR_NAME).exists())

    def test_final_review_refuses_tampering_after_publication(self):
        args = arguments(self.root)
        original = paired.verify_pair
        def mutate(root, selected_digest):
            self.assertTrue((root / paired.PAIR_NAME).exists())
            path = root / "spot" / "replay.json"
            path.write_bytes(path.read_bytes() + b" ")
            return original(root, selected_digest)
        with patch.object(paired, "verify_pair", side_effect=mutate):
            with self.assertRaises(ValueError):
                paired.qualify(args)
        # An ambiguous published marker is not a successful report.
        self.assertTrue((args.output / paired.PAIR_NAME).exists())

    def test_missing_store_refused_before_output(self):
        args = arguments(self.root)
        with patch.dict(os.environ, clear=True), self.assertRaises(acquisition.AcquisitionError):
            paired.qualify(args)
        self.assertFalse(args.output.exists())


class ReviewTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        args = arguments(Path(tmp.name))
        with patch.dict(os.environ, {"APEXES_CAPTURE_CLICKHOUSE_URL": "http://fixture.invalid"}):
            cls.report = paired.qualify(args)
        cls.source = args.output

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "relocated"
        shutil.copytree(self.source, self.root)
        self.marker = self.root / paired.PAIR_NAME
        self.pair = json.loads(self.marker.read_bytes())
        self.expected = digest(self.marker)

    def reselect(self):
        self.marker.write_text(json.dumps(self.pair))
        return digest(self.marker)

    def reselect_child(self, market, artifact, value):
        directory = self.root / market
        path = directory / artifact
        path.write_text(json.dumps(value))
        selection_path = directory / "selection.json"
        selection = json.loads(selection_path.read_bytes())
        selection["sha256"][artifact] = digest(path)
        selection_path.write_text(json.dumps(selection))
        entry = next(e for e in self.pair["markets"] if e["market"] == market)
        entry["selection_sha256"] = digest(selection_path)
        return self.reselect()

    def test_relocated_offline_review_never_executes(self):
        with patch.object(acquisition.depth_capture_process.subprocess, "Popen") as execute:
            result = paired.verify_pair(self.root, self.expected)
            execute.assert_not_called()
        self.assertEqual(self.report, result)
        self.assertIs(result["retained_contract_verified"], True)
        for field in ("replay_executed", "upstream_completeness_verified",
                      "independently_attested", "deployment_authorized",
                      "duration_independently_verified"):
            self.assertIs(result[field], False)

    def test_wrong_pair_digest(self):
        for value in ("0"*64, self.expected.upper(), None, ""):
            with self.subTest(value=value), self.assertRaises(paired.PairError):
                paired.verify_pair(self.root, value)

    def test_reordered_and_reused_children(self):
        self.pair["markets"].reverse()
        with self.assertRaises(paired.PairError):
            paired.verify_pair(self.root, self.reselect())
        self.pair["markets"].reverse()
        self.pair["markets"][1]["run_id"] = self.pair["markets"][0]["run_id"]
        with self.assertRaises(paired.PairError):
            paired.verify_pair(self.root, self.reselect())

    def test_false_claims_and_unknown_fields(self):
        original = dict(self.pair)
        for key, value in (("schema_version", True), ("duration_seconds", True),
                           ("independently_attested", True),
                           ("upstream_completeness_verified", 0),
                           ("deployment_authorized", True), ("extra", 1)):
            self.pair = dict(original, **{key: value})
            with self.subTest(key=key), self.assertRaises(paired.PairError):
                paired.verify_pair(self.root, self.reselect())

    def test_rehashed_wrong_count(self):
        self.pair["markets"][0]["event_count"] += 1
        with self.assertRaisesRegex(paired.PairError, "market entry mismatch"):
            paired.verify_pair(self.root, self.reselect())

    def test_instrument_mismatch_even_with_reselected_child(self):
        wrong = dict(instrument("spot"), asset_class="Perpetual")
        expected = self.reselect_child("spot", "instrument.json", wrong)
        with self.assertRaisesRegex(paired.PairError, "instrument identity mismatch"):
            paired.verify_pair(self.root, expected)

    def test_changed_child_artifact(self):
        path = self.root / "spot" / "replay.json"
        path.write_bytes(path.read_bytes() + b" ")
        with self.assertRaises(ValueError):
            paired.verify_pair(self.root, self.expected)

    def test_missing_market_or_symlink(self):
        path = self.root / "spot"
        moved = self.root / "old-spot"
        path.rename(moved)
        with self.assertRaises(OSError):
            paired.verify_pair(self.root, self.expected)
        path.symlink_to(moved, target_is_directory=True)
        with self.assertRaises(OSError):
            paired.verify_pair(self.root, self.expected)

    def test_pair_changed_during_review(self):
        original = paired.review_market
        def mutate(*args):
            result = original(*args)
            self.marker.write_bytes(self.marker.read_bytes() + b" ")
            return result
        with patch.object(paired, "review_market", side_effect=mutate):
            with self.assertRaises(ValueError):
                paired.verify_pair(self.root, self.expected)

    def mutate_during_market(self, selected_market, mutate):
        original = paired.review_market
        calls = []
        def wrapped(prepared, market, symbol, selected_digest):
            result = original(prepared, market, symbol, selected_digest)
            calls.append(market)
            if market == selected_market:
                mutate()
            return result
        with patch.object(paired, "review_market", side_effect=wrapped):
            with self.assertRaises((ValueError, OSError)):
                paired.verify_pair(self.root, self.expected)
        self.assertIn(selected_market, calls)

    def test_late_same_bytes_spot_leaf_replacement_during_perpetual_review(self):
        path = self.root / "spot" / "replay.json"
        def replace():
            replacement = self.root.parent / "same-bytes"
            replacement.write_bytes(path.read_bytes())
            os.replace(replacement, path)
        self.mutate_during_market("usd_m_perpetual", replace)

    def test_future_market_leaf_already_pinned_before_spot_validation(self):
        path = self.root / "usd_m_perpetual" / "qualified.json"
        def replace():
            replacement = self.root.parent / "same-bytes"
            replacement.write_bytes(path.read_bytes())
            os.replace(replacement, path)
        self.mutate_during_market("spot", replace)

    def test_future_market_selection_already_pinned(self):
        path = self.root / "usd_m_perpetual" / "selection.json"
        def replace():
            replacement = self.root.parent / "same-selection"
            replacement.write_bytes(path.read_bytes())
            os.replace(replacement, path)
        self.mutate_during_market("spot", replace)

    def test_previously_reviewed_receipt_replaced_during_second_market(self):
        receipt = self.root / "spot" / "receipts" / (RUN_ID + ".jsonl")
        def replace():
            replacement = self.root.parent / "same-receipt"
            replacement.write_bytes(receipt.read_bytes())
            os.replace(replacement, receipt)
        self.mutate_during_market("usd_m_perpetual", replace)

    def test_previously_reviewed_receipt_directory_replaced(self):
        directory = self.root / "spot" / "receipts"
        def replace():
            saved = self.root.parent / "old-receipts"
            directory.rename(saved)
            shutil.copytree(saved, directory)
        self.mutate_during_market("usd_m_perpetual", replace)

    def test_previously_reviewed_market_directory_replaced(self):
        directory = self.root / "spot"
        def replace():
            saved = self.root.parent / "old-market"
            directory.rename(saved)
            shutil.copytree(saved, directory)
        self.mutate_during_market("usd_m_perpetual", replace)

    def test_same_bytes_pair_marker_replaced_during_review(self):
        def replace():
            replacement = self.root.parent / "same-marker"
            replacement.write_bytes(self.marker.read_bytes())
            os.replace(replacement, self.marker)
        self.mutate_during_market("usd_m_perpetual", replace)

    def test_late_in_place_spot_bytes_changed_even_if_metadata_coalesces(self):
        from depth_evidence_pinning import identity
        import depth_evidence_pinning as pinning
        path = self.root / "spot" / "replay.json"
        def mutate():
            raw = path.read_bytes()
            path.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
        # The final content check must not depend on timestamp precision.
        with patch.object(pinning, "identity", side_effect=lambda info: identity(info)[:5]):
            self.mutate_during_market("usd_m_perpetual", mutate)

    def test_missing_future_leaf_refused_before_any_market_validation(self):
        (self.root / "usd_m_perpetual" / "instrument.json").unlink()
        with patch.object(paired, "review_market") as semantic:
            with self.assertRaises(OSError):
                paired.verify_pair(self.root, self.expected)
            semantic.assert_not_called()

    def test_both_closures_pinned_before_first_semantic_validation(self):
        from depth_evidence_pinning import Directory
        original = paired.review_market
        snapshots = []
        def inspect(prepared, market, symbol, selected_digest):
            parent = prepared.directory.parent
            self.assertIsInstance(parent, Directory)
            self.assertEqual(set(parent.children), set(paired.MARKETS))
            self.assertEqual(set(parent.leaves), {paired.PAIR_NAME})
            descriptors = [parent.fd, parent.leaves[paired.PAIR_NAME].fd]
            for directory in parent.children.values():
                self.assertEqual(len(directory.leaves), 5)
                self.assertEqual(set(directory.children), {"receipts"})
                receipts = directory.children["receipts"]
                self.assertEqual(len(receipts.leaves), 1)
                descriptors.extend([directory.fd, receipts.fd])
                descriptors.extend(leaf.fd for leaf in directory.leaves.values())
                descriptors.extend(leaf.fd for leaf in receipts.leaves.values())
            self.assertEqual(len(set(descriptors)), 18)
            for fd in descriptors:
                os.fstat(fd)
            snapshots.append(descriptors)
            return original(prepared, market, symbol, selected_digest)
        with patch.object(paired, "review_market", side_effect=inspect):
            result = paired.verify_pair(self.root, self.expected)
        self.assertEqual(result, self.report)
        self.assertEqual(snapshots[0], snapshots[1])
        for fd in snapshots[0]:
            with self.assertRaises(OSError):
                os.fstat(fd)

    def test_cli_success_and_failure(self):
        for expected, status in ((self.expected, 0), ("0"*64, 1)):
            result = subprocess.run([sys.executable, str(SCRIPT), "verify", str(self.root),
                                     "--sha256", expected], capture_output=True, text=True, timeout=10)
            self.assertEqual(result.returncode, status, result.stderr)
            if status == 0:
                self.assertEqual(json.loads(result.stdout), self.report)
            else:
                self.assertEqual(result.stdout, "")
                self.assertIn("refused", result.stderr)


if __name__ == "__main__":
    unittest.main()
