import contextlib
import io
import json
import struct
import unittest
from unittest.mock import patch

import qualify_public_observation_clock as clock


class ClockTest(unittest.TestCase):
    start = 1_800_000_000_000_000_000
    end = start + 100_000_000

    def packet(self):
        data = bytearray(48)
        data[0:2] = bytes([0x24, 1])
        data[16:24] = clock.encode(self.start - clock.NANO)
        data[24:32] = clock.encode(self.start)
        data[32:40] = clock.encode(self.start + 30_000_000)
        data[40:48] = clock.encode(self.start + 40_000_000)
        return data

    def validate(self, data, end=None, elapsed=100_000_000):
        return clock.validate(data, clock.encode(self.start), self.start,
                              self.end if end is None else end, elapsed)

    def test_offset_interval_and_era(self):
        result = self.validate(self.packet())
        self.assertLessEqual(result["offset_lower_ns"], -60_000_000)
        self.assertGreaterEqual(result["offset_upper_ns"], 30_000_000)
        for ns in (self.start, 2_200_000_000_123_456_789):
            self.assertLessEqual(abs(clock.decode(clock.encode(ns), ns) - ns), 1)

    def test_retained_sample_replay_rejects_changed_calculations_and_packets(self):
        packet = self.packet()
        stamp = clock.encode(self.start)
        result = self.validate(packet)
        evidence = {**result, "request_stamp_hex": stamp.hex(), "response_hex": packet.hex()}
        self.assertEqual(clock.replay_sample(evidence), result)
        for key, value in (
            ("offset_lower_ns", result["offset_lower_ns"] + 1),
            ("stratum", True), ("rtt_ns", -1),
            ("request_stamp_hex", "00" * 8),
            ("response_hex", packet.hex().upper()),
            ("response_hex", "00" * 513),
            ("response_hex", packet[:47].hex()),
            ("local_start_ns", self.start + 1000),
        ):
            with self.subTest(key=key, value=value):
                with self.assertRaises(ValueError):
                    clock.replay_sample({**evidence, key: value})
        with self.assertRaises(ValueError):
            clock.replay_sample({})

    def test_reject_invalid_evidence(self):
        mutations = [
            (0, bytes([0xe4])), (0, bytes([0x23])),
            (1, bytes([0])), (1, bytes([16])),
            (24, bytes(8)), (16, bytes(8)), (32, bytes(8)),
            (40, clock.encode(self.start)),
            (32, clock.encode(self.end + clock.NANO)),
            (4, struct.pack("!i", -1)),
            (8, struct.pack("!I", 65536)),
        ]
        for offset, replacement in mutations:
            with self.subTest(offset=offset, replacement=replacement):
                packet = self.packet()
                packet[offset:offset + len(replacement)] = replacement
                with self.assertRaises(ValueError):
                    self.validate(packet)
        for end, elapsed in ((self.start - 1, 100_000_000),
                             (self.end + clock.NANO, 100_000_000),
                             (self.start + 2 * clock.NANO, 2 * clock.NANO)):
            with self.assertRaises(ValueError):
                self.validate(self.packet(), end, elapsed)
        with self.assertRaises(ValueError):
            self.validate(self.packet()[:47])

    @patch.object(clock.subprocess, "run", side_effect=clock.subprocess.CalledProcessError(1, []))
    @patch.object(clock, "sample", return_value={})
    @patch.object(clock.socket, "getaddrinfo", return_value=[(0, 0, 0, "", ("test", 123))])
    def test_failed_probe_never_qualifies(self, _resolve, sample, _run):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            with self.assertRaises(clock.subprocess.CalledProcessError):
                clock.run("test")
        sample.assert_called_once()
        lines = output.getvalue().splitlines()
        self.assertEqual(json.loads(lines[-1])["status"], "failed")
        self.assertEqual(json.loads(lines[-1])["returncode"], 1)
        self.assertNotIn("PASS:", output.getvalue())


    def test_ntp_failure_phases_are_explicit_and_never_pass(self):
        address = (0, 0, 0, "", ("test", 123))
        for phase in ("resolve", "before", "after", "span"):
            with self.subTest(phase=phase), contextlib.redirect_stdout(io.StringIO()) as output:
                with patch.object(clock.socket, "getaddrinfo", return_value=[] if phase == "resolve" else [address]), \
                     patch.object(clock, "sample", side_effect=[TimeoutError("sample timed out")] if phase == "before" else [{}, TimeoutError("sample timed out")] if phase == "after" else [{}, {}]) as sample, \
                     patch.object(clock.subprocess, "run") as probe, \
                     patch.object(clock.time, "sleep"), \
                     patch.object(clock, "wall_check", side_effect=ValueError("wall step") if phase == "span" else None):
                    with self.assertRaises((OSError, ValueError)):
                        clock.run("test")
                records = [json.loads(line) for line in output.getvalue().splitlines()]
                self.assertEqual(records[-1]["phase"], phase)
                self.assertEqual(records[-1]["status"], "failed")
                if phase in ("resolve", "before"):
                    probe.assert_not_called()
                if phase == "resolve":
                    sample.assert_not_called()
                self.assertNotIn("PASS:", output.getvalue())
                self.assertFalse(any(r["phase"] == "qualification" for r in records))

    @patch.object(clock.time, "sleep")
    @patch.object(clock.subprocess, "run")
    @patch.object(clock, "sample", return_value={})
    @patch.object(clock.socket, "getaddrinfo", return_value=[(0, 0, 0, "", ("test", 123))])
    def test_explicit_trade_capture_probe_is_bracketed(self, _resolve, sample, run, _sleep):
        with contextlib.redirect_stdout(io.StringIO()) as output:
            clock.run("test", clock.TRADE_CAPTURE_PROBE)
        run.assert_called_once_with(clock.TRADE_CAPTURE_PROBE, check=True, timeout=180)
        self.assertEqual(sample.call_count, 2)
        lines = output.getvalue().splitlines()
        records = [json.loads(line) for line in lines[:-1]]
        self.assertEqual([r["phase"] for r in records], ["before", "probe", "after", "span", "qualification"])
        self.assertTrue(all(r["status"] == "passed" for r in records))
        self.assertEqual(records[0]["address"], records[2]["address"])
        self.assertEqual(records[3]["server"], "test")
        self.assertGreaterEqual(records[3]["elapsed_ns"], 0)
        self.assertFalse(records[-1]["authenticated_utc_traceability"])
        self.assertFalse(records[-1]["continuous_clock_verified"])
        self.assertTrue(lines[-1].startswith("PASS:"))


if __name__ == "__main__":
    unittest.main()
