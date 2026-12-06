"""Subprocess workflow regressions; no network, database or trading credentials."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).with_name("acquire_depth_evidence.py")
RUN_ID = "ba82015c-1a34-4ea7-a193-0eccbd29fa62"

# These stand-ins exercise the orchestration contract only. The real Rust
# collector/replay semantics have their own integration suites.
FAKE = r'''
import hashlib, json, os, pathlib, shutil, sys
mode = MODE
run_id = "ba82015c-1a34-4ea7-a193-0eccbd29fa62"
assert "APEXES_CRED_TEST_API_KEY" not in os.environ
if sys.argv[1] == "--symbol":
    assert "APEXES_CAPTURE_CLICKHOUSE_URL" in os.environ
    args = dict(zip(sys.argv[1::2], sys.argv[2::2]))
    path = pathlib.Path(args["--receipt-dir"]) / (run_id + ".jsonl")
    header = dict(kind="header", schema_version=1, run_id=run_id,
                  symbol=args["--symbol"], market=args["--market"])
    if mode == "wrong_symbol":
        header["symbol"] = "ETHUSDT"
    path.write_text(json.dumps(header) + "\n")
    if mode == "overflow_completion":
        os.write(1,b"x"*(1024*1024+1))
    if mode == "overflow_stderr":
        os.write(2,b"PRIVATE_LOG"*(1024*1024))
    if mode == "replaced_receipt_directory":
        folder = path.parent
        old = folder.with_name("old-receipts")
        folder.rename(old)
        shutil.copytree(old, folder)
    if mode == "collector_error":
        sys.exit(9)
    print(json.dumps(dict(run_id=run_id, receipt_path=str(path),
                          stop_reason="interrupt" if mode == "interrupted" else "duration_elapsed",
                          upstream_completeness_verified=False)))
elif sys.argv[1] == "qualify-collector":
    assert "APEXES_CAPTURE_CLICKHOUSE_URL" in os.environ
    journal = pathlib.Path(sys.argv[2]).read_text()
    if mode == "overflow_qualify_stderr":
        os.write(2,b"PRIVATE_LOG"*(1024*1024))
    if mode == "qualify_error":
        sys.exit(5)
    if mode == "replaced_completion":
        completion = pathlib.Path(sys.argv[2]).parent.parent / "completion.json"
        raw = completion.read_bytes()
        completion.rename(completion.with_name("old-completion.json"))
        completion.write_bytes(raw)
    if mode == "changed_journal":
        journal += "\n"
    header = json.loads(journal.splitlines()[0])
    source = "binance-raw:" + header["market"] + ":" + run_id
    dataset = dict(manifest=dict(definition=dict(dataset_id="binance-raw-" + run_id,
                                                source_id=source)),
                   event_count=1, upstream_completeness_verified=False,
                   collector_receipts=dict(run_id=run_id, symbol=header["symbol"],
                       market=header["market"], source_id=source, event_count=1,
                       journal_sha256=hashlib.sha256(journal.encode()).hexdigest(),
                       independently_attested=False, upstream_completeness_verified=False))
    if mode == "wrong_count":
        dataset["event_count"] = 2
    if mode == "wrong_digest":
        dataset["collector_receipts"]["journal_sha256"] = "0" * 64
    print(json.dumps(dict(qualification_method="complete_export_supplied"
                          if mode == "wrong_method" else "direct_click_house_read",
                          journal=journal, dataset=dataset, events=[{}])))
elif sys.argv[1] == "verify-collector-replay":
    assert "APEXES_CAPTURE_CLICKHOUSE_URL" not in os.environ
    path = pathlib.Path(sys.argv[2])
    dataset = json.loads(path.read_text())["dataset"]
    if mode == "replaced_bundle":
        raw = path.read_bytes()
        path.rename(path.with_name("old-qualified.json"))
        path.write_bytes(raw)
    if mode == "replaced_instrument":
        instrument = pathlib.Path(sys.argv[3])
        raw = instrument.read_bytes()
        instrument.rename(instrument.with_name("old-instrument.json"))
        instrument.write_bytes(raw)
    if mode == "changed_bundle":
        path.write_text(path.read_text() + "\n")
    if mode == "changed_instrument":
        pathlib.Path(sys.argv[3]).write_text("{}")
    if mode == "replaced_receipt":
        receipt = next((path.parent / "receipts").glob("*.jsonl"))
        raw = receipt.read_bytes()
        receipt.rename(receipt.with_suffix(".old"))
        receipt.write_bytes(raw)
    if mode == "changed_original":
        receipt = next((path.parent / "receipts").glob("*.jsonl"))
        receipt.write_text(receipt.read_text() + "\n")
    if mode == "overflow_replay_stderr":
        os.write(2,b"PRIVATE_LOG"*(1024*1024))
    if mode == "overflow_replay_stdout":
        os.write(1,b"x"*65536)
    if mode == "replay_error":
        sys.exit(4)
    report = dict(dataset=dataset, declared_qualification_method="direct_click_house_read",
                  events_observed=1, fills=1 if mode == "fill" else 0,
                  independently_attested=False,
                  simulated_depth=dict(sequence="contiguous" if mode == "wrong_policy"
                                       else "verified_ranges"))
    if mode == "wrong_report":
        report["dataset"]["manifest"]["definition"]["source_id"] = "other"
    print(json.dumps(report))
else:
    sys.exit(3)
'''


class AcquisitionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.instrument = self.root / "instrument.json"
        self.instrument.write_text('{"symbol":"BTCUSDT"}')

    def run_capture(self, mode="ok", *, output="capture", url=True):
        tool = self.root / "fixture"
        tool.write_text("#!" + sys.executable + "\n" +
                        FAKE.replace("MODE", repr(mode), 1))
        tool.chmod(0o700)
        env = dict(os.environ, APEXES_CRED_TEST_API_KEY="synthetic-not-a-secret")
        env.pop("APEXES_CAPTURE_CLICKHOUSE_URL", None)
        if url:
            env["APEXES_CAPTURE_CLICKHOUSE_URL"] = "http://fixture.invalid"
        return subprocess.run(
            [sys.executable, str(SCRIPT), "--collector", str(tool), "--manifest",
             str(tool), "--instrument", str(self.instrument), "--output",
             str(self.root / output), "--symbol", "BTCUSDT", "--market", "spot",
             "--duration-seconds", "1"], env=env, capture_output=True, text=True,
            timeout=20)

    def test_success_commits_exact_retained_bytes(self):
        result = self.run_capture()
        self.assertEqual(result.returncode, 0, result.stderr)
        folder = self.root / "capture"
        marker = folder / "selection.json"
        selection = json.loads(marker.read_text())
        self.assertEqual(selection["run_id"], RUN_ID)
        self.assertEqual(selection["event_count"], 1)
        self.assertFalse(selection["independently_attested"])
        self.assertFalse(selection["upstream_completeness_verified"])
        self.assertEqual(len(selection["sha256"]), 5)
        for name, digest in selection["sha256"].items():
            self.assertEqual(hashlib.sha256((folder / name).read_bytes()).hexdigest(),
                             digest)
        self.assertEqual(folder.stat().st_mode & 0o777, 0o700)
        self.assertFalse((folder / ".selection.tmp").exists())
        self.assertEqual(result.stdout.strip(), str(marker))

    def test_no_overwrite(self):
        self.assertEqual(self.run_capture().returncode, 0)
        marker = self.root / "capture" / "selection.json"
        before = marker.read_bytes()
        self.assertNotEqual(self.run_capture().returncode, 0)
        self.assertEqual(marker.read_bytes(), before)

    def test_explicit_store_required(self):
        result = self.run_capture(url=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse((self.root / "capture").exists())

    def test_failure_retains_diagnostics_but_never_selection(self):
        for mode in ("collector_error", "interrupted", "wrong_symbol", "replaced_receipt_directory",
                     "qualify_error", "changed_journal", "wrong_count", "replaced_completion",
                     "wrong_digest", "wrong_method", "changed_bundle",
                     "changed_instrument", "changed_original", "replaced_receipt", "replaced_bundle", "replaced_instrument", "replay_error",
                     "fill", "wrong_policy", "wrong_report"):
            with self.subTest(mode=mode):
                result = self.run_capture(mode, output=mode)
                self.assertNotEqual(result.returncode, 0, mode)
                self.assertIn("Acquisition refused", result.stderr)
                self.assertNotIn("fixture.invalid", result.stderr)
                folder = self.root / mode
                self.assertTrue((folder / "completion.json").is_file())
                self.assertFalse((folder / "selection.json").exists())


if __name__ == "__main__":
    unittest.main()
