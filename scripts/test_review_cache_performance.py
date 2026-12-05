"""Regression fixtures for selected cache qualification receipts."""
import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import review_cache_performance as review

SYNTHETIC_FIELDS = (
    "updates=256, peer_deliveries=1024, rounds=32, elapsed_ms=43, "
    "batch_latency_us_p50=1694, batch_latency_us_p95=2269, "
    "batch_latency_us_p99=2390, process_peak_rss_before_bytes=Some(17645568), "
    "process_peak_rss_after_bytes=Some(18071552)"
)
LIVE_FIELDS = (
    "symbol=BTCUSDT, subscribers=4, depth_samples=400, elapsed_ms=9988, "
    "source_age_ms_p50=1, source_age_ms_p95=7, source_age_ms_p99=15, "
    "cache_levels_before=1998, cache_levels_after=2124, "
    "process_peak_rss_before_bytes=Some(24150016), "
    "process_peak_rss_after_bytes=Some(26820608)"
)
SUMMARY = ("test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; "
           "5 filtered out; finished in 0.05s")
SCRIPT = Path(review.__file__).resolve()


def log(kind="synthetic", fields=None, layout="inline"):
    spec = review.SPECS[kind]
    fields = fields if fields is not None else (
        SYNTHETIC_FIELDS if kind == "synthetic" else LIVE_FIELDS
    )
    measurement = spec["prefix"] + fields
    test = f"test {spec['test']} ... "
    body = {
        "inline": test + measurement + "\nok",
        "separate": test + "\n" + measurement + "\nok",
        "finished-first": test + "ok\n" + measurement,
        "measurement-first": measurement + "\n" + test + "ok",
    }[layout]
    return (
        "    Finished test profile [unoptimized + debuginfo] target(s) in 3.14s\n"
        "     Running tests/cache_network_load.rs (target/debug/deps/cache_network_load)\n\n"
        f"running 1 test\n{body}\n\n{SUMMARY}\n\n"
    ).encode()


class SelectedReceiptTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / "selected.log"

    def select(self, raw):
        self.path.write_bytes(raw)
        return hashlib.sha256(raw).hexdigest()

    def check(self, raw, kind="synthetic"):
        return review.review(self.path, self.select(raw), kind)

    def reject(self, raw, kind="synthetic", reason=None):
        digest = self.select(raw)
        with self.assertRaisesRegex(review.ReviewError, reason or ".+"):
            review.review(self.path, digest, kind)

    def test_synthetic_contract_and_exact_hash(self):
        raw = log()
        result = self.check(raw)
        self.assertEqual(result["schema_version"], 1)
        self.assertEqual(result["qualification"], "synthetic")
        self.assertEqual(result["test"], review.SYNTHETIC)
        self.assertEqual(result["selected_log"], {
            "sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw),
        })
        self.assertEqual(result["measurements"], {
            "updates": 256, "peer_deliveries": 1024, "rounds": 32,
            "elapsed_ms": 43, "batch_latency_us_p50": 1694,
            "batch_latency_us_p95": 2269, "batch_latency_us_p99": 2390,
            "process_peak_rss_before_bytes": 17645568,
            "process_peak_rss_after_bytes": 18071552,
        })
        self.assertEqual(result["interpretation"]["latency_metric"],
                         "loopback_batch_fanout")
        self.assertNotIn(str(self.root), json.dumps(result))

    def test_live_contract_and_limited_claim(self):
        result = self.check(log("live"), "live")
        self.assertEqual(result["test"], review.LIVE)
        self.assertEqual(result["measurements"]["symbol"], "BTCUSDT")
        self.assertEqual(result["measurements"]["depth_samples"], 400)
        self.assertEqual(result["measurements"]["cache_levels_after"], 2124)
        self.assertEqual(result["interpretation"], {
            "selected_test_reported_success": True,
            "rss_includes_test_harness": True,
            "production_sla_verified": False,
            "distributed_cache_coherence_verified": False,
            "external_attestation_verified": False,
            "latency_metric": "nonnegative_exchange_source_age",
        })

    def test_combined_stream_layouts(self):
        for kind in review.SPECS:
            for layout in ("inline", "separate", "finished-first", "measurement-first"):
                with self.subTest(kind=kind, layout=layout):
                    self.check(log(kind, layout=layout), kind)

    def test_crlf_supported_and_exact_bytes_bound(self):
        raw = log().replace(b"\n", b"\r\n")
        result = self.check(raw)
        self.assertEqual(result["selected_log"]["bytes"], len(raw))
        self.assertEqual(result["selected_log"]["sha256"], hashlib.sha256(raw).hexdigest())

    def test_no_sla_and_no_assumed_latency_threshold(self):
        fields = SYNTHETIC_FIELDS.replace("elapsed_ms=43", "elapsed_ms=0")
        fields = fields.replace("batch_latency_us_p99=2390",
                                "batch_latency_us_p99=18446744073709551615")
        result = self.check(log(fields=fields))
        self.assertEqual(result["measurements"]["elapsed_ms"], 0)
        self.assertFalse(result["interpretation"]["production_sla_verified"])

    def test_digest_wrong_noncanonical_or_modified(self):
        raw = log()
        correct = self.select(raw)
        for bad in ("", "x" * 64, correct.upper(), "0" * 64, correct + "\n"):
            with self.subTest(bad=bad):
                with self.assertRaises(review.ReviewError):
                    review.review(self.path, bad, "synthetic")
        self.path.write_bytes(raw + b"changed\n")
        with self.assertRaisesRegex(review.ReviewError, "SHA-256 mismatch"):
            review.review(self.path, correct, "synthetic")

    def test_unknown_kind(self):
        digest = self.select(log())
        with self.assertRaisesRegex(review.ReviewError, "unknown qualification kind"):
            review.review(self.path, digest, "unknown")

    def test_empty_oversized_and_truncated(self):
        for raw in (b"", b"x" * (review.MAX_BYTES + 1), log().rstrip(b"\n")):
            with self.subTest(length=len(raw)):
                self.reject(raw)

    def test_symlink_directory_fifo_not_accepted(self):
        digest = self.select(log())
        symlink = self.root / "link"
        symlink.symlink_to(self.path)
        fifo = self.root / "pipe"
        os.mkfifo(fifo)
        for path in (symlink, self.root, fifo):
            with self.subTest(path=path.name):
                with self.assertRaises((OSError, review.ReviewError)):
                    review.review(path, digest, "synthetic")

    def test_bad_encoding_and_control_chars(self):
        self.reject(log() + b"\x00\n", reason="control characters")
        self.reject(log() + b"noise\rbad\n", reason="bare carriage return")
        digest = self.select(log() + b"\xff\n")
        with self.assertRaises(UnicodeError):
            review.review(self.path, digest, "synthetic")

    def test_missing_measurement_stdout_only(self):
        self.reject(log().replace(
            (review.SPECS["synthetic"]["prefix"] + SYNTHETIC_FIELDS + "\n").encode(),
            b""), reason="selected measurement")

    def test_duplicate_and_other_kind_measurements(self):
        raw = log()
        summary = SUMMARY.encode()
        for kind, fields in (("synthetic", SYNTHETIC_FIELDS), ("live", LIVE_FIELDS)):
            extra = (review.SPECS[kind]["prefix"] + fields + "\n").encode()
            with self.subTest(kind=kind):
                self.reject(raw.replace(summary, extra + summary))

    def test_unselected_test_wrong_kind_and_extra_test(self):
        self.reject(log().replace(review.SYNTHETIC.encode(), b"other_test"),
                    reason="selected test")
        self.reject(log(), "live", reason="selected test")
        self.reject(log().replace(SUMMARY.encode(), b"test other ... ok\n" + SUMMARY.encode()),
                    reason="selected test")

    def test_failure_ignored_or_multiple_summaries(self):
        for replacement in (
            "test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; "
            "5 filtered out; finished in 0.05s",
            SUMMARY.replace("1 passed", "0 passed").replace("0 ignored", "1 ignored"),
            SUMMARY.replace("1 passed", "2 passed"),
            SUMMARY + "\n" + SUMMARY,
            "",
        ):
            with self.subTest(replacement=replacement):
                self.reject(log().replace(SUMMARY.encode(), replacement.encode()))

    def test_run_count_completion_and_order(self):
        raw = log()
        for changed in (
            raw.replace(b"running 1 test", b"running 2 tests"),
            raw.replace(b"running 1 test", b"running 1 test\nrunning 1 test"),
            raw.replace(b"\nok\n", b"\nFAILED\n"),
            raw.replace(b"\nok\n", b"\nok\nok\n"),
            raw.replace(b"\nok\n", b"\n"),
            raw.replace(b"\nok\n\n" + SUMMARY.encode(),
                        b"\n" + SUMMARY.encode() + b"\nok\n"),
        ):
            with self.subTest(changed=changed):
                self.reject(changed)

    def test_field_schema_rejects_missing_duplicate_unknown_reordered(self):
        for fields in (
            SYNTHETIC_FIELDS.replace("updates=256, ", ""),
            SYNTHETIC_FIELDS + ", updates=256",
            SYNTHETIC_FIELDS + ", secret=unexpected",
            SYNTHETIC_FIELDS.replace("updates=256, peer_deliveries=1024",
                                     "peer_deliveries=1024, updates=256"),
            SYNTHETIC_FIELDS.replace("updates=256", "updates:256"),
            SYNTHETIC_FIELDS.replace(", ", ",", 1),
        ):
            with self.subTest(fields=fields):
                self.reject(log(fields=fields))

    def test_unsigned_invalid_overflow_or_noncanonical(self):
        for value in ("-1", "+43", "043", "4.3", "NaN", "inf", " 43", "４３",
                      "18446744073709551616", "1" * 100):
            with self.subTest(value=value):
                self.reject(log(fields=SYNTHETIC_FIELDS.replace("elapsed_ms=43",
                                                                f"elapsed_ms={value}")))

    def test_synthetic_workload(self):
        for old, new in (("updates=256", "updates=255"),
                         ("peer_deliveries=1024", "peer_deliveries=1023"),
                         ("rounds=32", "rounds=33")):
            with self.subTest(old=old):
                self.reject(log(fields=SYNTHETIC_FIELDS.replace(old, new)),
                            reason="synthetic workload")

    def test_live_workload_bounds_and_symbol(self):
        for old, new in (
            ("BTCUSDT", "ETHUSDT"), ("subscribers=4", "subscribers=3"),
            ("depth_samples=400", "depth_samples=401"),
            ("cache_levels_before=1998", "cache_levels_before=0"),
            ("cache_levels_after=2124", "cache_levels_after=20001"),
            ("cache_levels_after=2124", "cache_levels_after=0"),
        ):
            with self.subTest(new=new):
                self.reject(log("live", LIVE_FIELDS.replace(old, new)), "live")

    def test_ordered_percentiles(self):
        self.reject(log(fields=SYNTHETIC_FIELDS.replace("p95=2269", "p95=1")),
                    reason="unordered")
        self.reject(log("live", LIVE_FIELDS.replace("p99=15", "p99=6")),
                    "live", reason="unordered")

    def test_rss_required_positive_and_monotonic(self):
        for val in ("None", "Some(0)", "Some(-1)", "Some(01)", "Some(18446744073709551616)",
                    "Some(1)", "18071552"):
            with self.subTest(val=val):
                self.reject(log(fields=SYNTHETIC_FIELDS.replace("Some(18071552)", val)))

    def test_cli_success_and_no_partial_output_on_failure(self):
        raw = log()
        digest = self.select(raw)
        command = [sys.executable, "-B", str(SCRIPT), "--kind", "synthetic",
                   "--log", str(self.path), "--sha256"]
        successful = subprocess.run(command + [digest], capture_output=True, check=True)
        self.assertEqual(json.loads(successful.stdout), self.check(raw))
        self.assertEqual(successful.stderr, b"")
        failure = subprocess.run(command + ["0" * 64], capture_output=True)
        self.assertEqual(failure.returncode, 1)
        self.assertEqual(failure.stdout, b"")
        self.assertIn(b"SHA-256 mismatch", failure.stderr)

    def test_cli_missing_receipt(self):
        stdout, stderr = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            result = review.main(["--kind", "live", "--log", str(self.path),
                                  "--sha256", "0" * 64])
        self.assertEqual(result, 1)
        self.assertEqual(stdout.getvalue(), "")
        self.assertIn("review rejected", stderr.getvalue())


if __name__ == "__main__":
    unittest.main()
