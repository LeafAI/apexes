import contextlib
import hashlib
import tempfile
from pathlib import Path
import io
import os
import stat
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

    def selected_records(self):
        def sample(phase, shift):
            start = self.start + shift
            packet = bytearray(self.packet())
            for offset in (16, 24, 32, 40):
                packet[offset:offset+8] = clock.encode(clock.decode(packet[offset:offset+8], self.start) + shift)
            stamp = clock.encode(start)
            return {"phase": phase, "status": "passed", "server": "test", "address": "192.0.2.1",
                    **clock.validate(packet, stamp, start, start + 100_000_000, 100_000_000),
                    "request_stamp_hex": stamp.hex(), "response_hex": packet.hex()}
        records = [sample("before", 0), {"phase": "probe", "status": "passed", "probe": "observation"},
                   sample("after", 5 * clock.NANO),
                   {"phase": "span", "status": "passed", "server": "test", "local_start_ns": self.start,
                    "local_end_ns": self.end + 5 * clock.NANO, "elapsed_ns": 5 * clock.NANO + 100_000_000},
                   {"phase": "qualification", "version": 1, "status": "passed", "server": "test",
                    "address": "192.0.2.1", "probe": "observation", "authenticated_utc_traceability": False,
                    "continuous_clock_verified": False}]
        return records

    def test_selected_qualification_replay(self):
        from copy import deepcopy
        records = self.selected_records()
        def replay(r):
            return clock.replay_qualification(r, "test", "192.0.2.1", "observation")
        self.assertEqual(replay(records)["before"], clock.replay_sample(records[0]))
        for idx, key, value in ((0, "address", "192.0.2.2"), (1, "probe", "testnet-trade-capture"),
                                (2, "status", "failed"), (3, "local_end_ns", self.end),
                                (4, "authenticated_utc_traceability", True), (4, "version", True)):
            with self.subTest(idx=idx, key=key):
                changed = deepcopy(records)
                changed[idx][key] = value
                with self.assertRaises(ValueError):
                    replay(changed)
        for changed in (records[:-1], [records[2], *records[1:2], records[0], *records[3:]]):
            with self.assertRaises(ValueError):
                replay(changed)

    def test_exclusive_clock_receipt_retention_and_readback(self):
        records = self.selected_records()
        scope = ("test", "192.0.2.1", "observation")
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "clock.json"
            digest = clock.retain_receipt(path, records, *scope)
            data = path.read_bytes()
            self.assertEqual(digest, hashlib.sha256(data).hexdigest())
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            self.assertEqual(clock.read_receipt(path, digest, *scope), records)
            with self.assertRaises(FileExistsError):
                clock.retain_receipt(path, records, *scope)
            self.assertEqual(path.read_bytes(), data)
            with self.assertRaises(ValueError):
                clock.read_receipt(path, "0" * 64, *scope)
            with self.assertRaises(ValueError):
                clock.read_receipt(path, digest, "other", *scope[1:])
            for altered in (data + b" ", b" " * (clock.MAX_RECEIPT_BYTES + 1), data.replace(b'"version":1', b'"version":true', 1)):
                changed = Path(directory) / "changed.json"
                changed.write_bytes(altered)
                with self.assertRaises(ValueError):
                    clock.read_receipt(changed, hashlib.sha256(altered).hexdigest(), *scope)
            link = Path(directory) / "link.json"
            link.symlink_to(path)
            with self.assertRaises(OSError):
                clock.read_receipt(link, digest, *scope)
            refused = Path(directory) / "refused.json"
            with self.assertRaises(ValueError):
                clock.retain_receipt(refused, records[:-1], *scope)
            self.assertFalse(refused.exists())

    def test_replay_refuses_hardlink_fifo_and_parent_symlink(self):
        scope = ("test", "192.0.2.1", "observation")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            store = root / "store"
            store.mkdir()
            path = store / "clock.json"
            digest = clock.retain_receipt(path, self.selected_records(), *scope)
            alias = store / "alias"
            os.link(path, alias)
            with self.assertRaises(ValueError):
                clock.read_receipt(path, digest, *scope)
            alias.unlink()
            os.mkfifo(alias)
            with self.assertRaises(ValueError):
                clock.read_receipt(alias, digest, *scope)
            linked = root / "linked"
            linked.symlink_to(store, target_is_directory=True)
            with self.assertRaises(OSError):
                clock.read_receipt(linked / path.name, digest, *scope)
            with self.assertRaises(OSError):
                clock.retain_receipt(linked / "new.json", self.selected_records(), *scope)
            self.assertFalse((store / "new.json").exists())

    def test_replay_observed_same_bytes_replacement_refused(self):
        scope = ("test", "192.0.2.1", "observation")
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "clock.json"
            digest = clock.retain_receipt(path, self.selected_records(), *scope)
            original = clock.read_regular
            def replaced(fd, limit, consume):
                original(fd, limit, consume)
                raw = path.read_bytes()
                path.rename(path.with_name("old.json"))
                path.write_bytes(raw)
            with patch.object(clock, "read_regular", side_effect=replaced), self.assertRaises(ValueError):
                clock.read_receipt(path, digest, *scope)

    def test_publication_sync_failure_and_replacement_retain_evidence(self):
        scope = ("test", "192.0.2.1", "observation")
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "clock.json"
            original = os.fsync
            def replaced(fd):
                original(fd)
                if stat.S_ISDIR(os.fstat(fd).st_mode):
                    raw = path.read_bytes()
                    path.rename(path.with_name("old.json"))
                    path.write_bytes(raw)
            with patch.object(clock.os, "fsync", side_effect=replaced), self.assertRaises(ValueError):
                clock.retain_receipt(path, self.selected_records(), *scope)
            self.assertTrue(path.exists())
            self.assertTrue(path.with_name("old.json").exists())
            path = Path(directory) / "failure.json"
            with patch.object(clock.os, "fsync", side_effect=OSError("sync failed")), self.assertRaises(OSError):
                clock.retain_receipt(path, self.selected_records(), *scope)
            self.assertTrue(path.exists())
            with self.assertRaises(FileExistsError):
                clock.retain_receipt(path, self.selected_records(), *scope)

    def test_replay_parent_replacement_refused(self):
        scope = ("test", "192.0.2.1", "observation")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            store = root / "store"
            store.mkdir()
            path = store / "clock.json"
            digest = clock.retain_receipt(path, self.selected_records(), *scope)
            original = clock.read_regular
            def replaced(fd, limit, consume):
                original(fd, limit, consume)
                raw = path.read_bytes()
                store.rename(root / "old")
                store.mkdir()
                path.write_bytes(raw)
            with patch.object(clock, "read_regular", side_effect=replaced), self.assertRaises(ValueError):
                clock.read_receipt(path, digest, *scope)

    def test_offline_receipt_cli_never_accesses_network_or_runs_probe(self):
        records = self.selected_records()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "clock.json"
            digest = clock.retain_receipt(path, records, "test", "192.0.2.1", "observation")
            args = ["clock", "--server", "test", "--read-receipt", str(path), "--sha256", digest, "--address", "192.0.2.1"]
            with patch("sys.argv", args), patch.object(clock, "run") as run, contextlib.redirect_stdout(io.StringIO()) as out:
                clock.main()
                run.assert_not_called()
            self.assertEqual(json.loads(out.getvalue())["phase"], "offline-verification")
            for bad in (args[:-2], args[:-1] + ["192.0.2.2"], args + ["--receipt", str(path)]):
                with patch("sys.argv", bad), patch.object(clock, "run") as run, contextlib.redirect_stderr(io.StringIO()):
                    with self.assertRaises(SystemExit) as error:
                        clock.main()
                    self.assertNotEqual(error.exception.code, 0)
                    run.assert_not_called()

    def test_requested_retention_failure_prevents_overall_pass(self):
        records = self.selected_records()
        endpoint = [(0, 0, 0, "", ("192.0.2.1", 123))]
        with patch.object(clock.socket, "getaddrinfo", return_value=endpoint), patch.object(clock, "sample_phase", side_effect=[records[0], records[2]]), patch.object(clock.subprocess, "run"), patch.object(clock.time, "sleep"), patch.object(clock.time, "time_ns", side_effect=[self.start, self.end + 5 * clock.NANO]), patch.object(clock.time, "monotonic_ns", side_effect=[0, 4 * clock.NANO, 5 * clock.NANO + 100_000_000]), patch.object(clock, "retain_receipt", side_effect=FileExistsError("already exists")), contextlib.redirect_stdout(io.StringIO()) as out:
            with self.assertRaises(FileExistsError):
                clock.run("test", receipt_path="unused.json")
        self.assertEqual(json.loads(out.getvalue().splitlines()[-1])["status"], "failed")
        self.assertNotIn("PASS:", out.getvalue())

    def test_datagram_size_boundary_and_receive_sentinel(self):
        packet = self.packet()
        packet.extend(bytes(clock.MAX_NTP_PACKET_BYTES - len(packet)))
        self.assertEqual(self.validate(packet), self.validate(self.packet()))
        with self.assertRaises(ValueError):
            self.validate(packet + b"\x00")
        endpoint = (0, 0, 0, "", ("192.0.2.1", 123))
        for oversized in (False, True):
            with self.subTest(oversized=oversized), patch.object(clock.socket, "socket") as factory, patch.object(clock.time, "time_ns", side_effect=[self.start, self.end]), patch.object(clock.time, "monotonic_ns", side_effect=[0, 100_000_000]):
                sock = factory.return_value.__enter__.return_value
                sock.recv.return_value = bytes(packet) + (b"\x00" if oversized else b"")
                if oversized:
                    with self.assertRaises(ValueError):
                        clock.sample(endpoint)
                else:
                    self.assertEqual(clock.sample(endpoint)["response_hex"], packet.hex())
                sock.recv.assert_called_once_with(clock.MAX_NTP_PACKET_BYTES + 1)

    def test_selected_clock_source_requires_bounded_text_and_numeric_address(self):
        from copy import deepcopy
        original = self.selected_records()
        for server, address in [(None, "192.0.2.1"), ("", "192.0.2.1"),
                                ("bad server", "192.0.2.1"), ("x" * 254, "192.0.2.1"),
                                ("test", None), ("test", 123), ("test", "example.org"),
                                ("test", "192.0.2.1\n"), ("test", "999.0.0.1")]:
            with self.subTest(server=server, address=address):
                records = deepcopy(original)
                for record in records:
                    if "server" in record:
                        record["server"] = server
                    if "address" in record:
                        record["address"] = address
                with self.assertRaises(ValueError):
                    clock.encode_receipt(records, server, address, "observation")
        records = deepcopy(original)
        for record in records:
            if "address" in record:
                record["address"] = "2001:db8::1"
        self.assertTrue(clock.encode_receipt(records, "test", "2001:db8::1", "observation"))

    def test_receipt_phase_schema_rejects_extra_fields_even_with_selected_digest(self):
        from copy import deepcopy
        records = self.selected_records()
        scope = ("test", "192.0.2.1", "observation")
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "modified.json"
            for index in range(len(records)):
                with self.subTest(phase=records[index]["phase"]):
                    changed = deepcopy(records)
                    changed[index]["unrecognized_claim"] = True
                    data = json.dumps({"version": 1, "records": changed}, sort_keys=True, separators=(",", ":")).encode("ascii")
                    path.write_bytes(data)
                    with self.assertRaises(ValueError):
                        clock.read_receipt(path, hashlib.sha256(data).hexdigest(), *scope)
                    with self.assertRaises(ValueError):
                        clock.encode_receipt(changed, *scope)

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
            returned = clock.run("test", clock.TRADE_CAPTURE_PROBE)
        run.assert_called_once_with(clock.TRADE_CAPTURE_PROBE, check=True, timeout=180)
        self.assertEqual(sample.call_count, 2)
        lines = output.getvalue().splitlines()
        records = [json.loads(line) for line in lines[:-1]]
        self.assertEqual(returned, records)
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
