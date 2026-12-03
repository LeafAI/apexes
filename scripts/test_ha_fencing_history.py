"""Synthetic receipt and exact phase regression tests without PostgreSQL."""
import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

import ha_fencing_history as history
import qualify_ha_fencing as drill
import verify_ha_fencing_history as review


def receipt(owner=1, writer=2, appended=False):
    return {
        **dict.fromkeys(review.FLAGS, True),
        "kind": "synthetic_frozen_postgres_handoff",
        "postgres": "postgres (PostgreSQL) 17.11",
        "schema_sha256": hashlib.sha256(drill.SCHEMA.read_text().encode()).hexdigest(),
        "backup_sha256": "a" * 64,
        "local_post_restore_activation_ns": 1234567,
        "local_post_restore_activation_ms": 1,
        "activation_winner": owner,
        "append_winner": writer,
        "freeze_race_append_committed": appended,
        "history": history.expected_history(owner, writer, appended),
        "deployment_failover_qualified": False,
        "exchange_fencing_qualified": False,
    }


class HistoryTests(unittest.TestCase):
    def test_all_eight_possible_serializations(self):
        for owner in (1, 2):
            for writer in (2, 3):
                for appended in (False, True):
                    with self.subTest(owner=owner, writer=writer, appended=appended):
                        value = receipt(owner, writer, appended)
                        review.validate(value)
                        self.assertEqual(len(value["history"]), 9)
                        before = value["history"]["frozen"]
                        self.assertEqual(before, value["history"]["restored"])
                        self.assertFalse(before["head"][0]["active"])
                        final = value["history"]["final"]
                        self.assertEqual(final["entries"][:2], before["entries"])
                        self.assertEqual(final["head"][0]["sequence"], 3)
                        self.assertEqual(value["history"]["freeze_race"]["head"][0]["sequence"], int(appended))

    def test_every_phase_and_row_field_is_checked(self):
        value = receipt()
        for name, phase in value["history"].items():
            for table, rows in phase.items():
                for index, row in enumerate(rows):
                    for field, original in row.items():
                        with self.subTest(phase=name, table=table, index=index, field=field):
                            changed = copy.deepcopy(value)
                            changed["history"][name][table][index][field] = (
                                not original if type(original) is bool else
                                True if type(original) is int else "incorrect")
                            with self.assertRaises(ValueError):
                                review.validate(changed)
        for name in value["history"]:
            changed = copy.deepcopy(value)
            del changed["history"][name]
            with self.assertRaises(ValueError):
                review.validate(changed)

    def test_entry_order_duplicate_and_unexpected_phase_refused(self):
        original = receipt()
        for change in ("reverse", "duplicate", "extra_scope", "extra_phase"):
            value = copy.deepcopy(original)
            entries = value["history"]["final"]["entries"]
            if change == "reverse":
                entries.reverse()
            elif change == "duplicate":
                entries.append(entries[0])
            elif change == "extra_scope":
                value["history"]["final"]["head"].append(value["history"]["freeze_race"]["head"][0])
            else:
                value["history"]["unknown"] = {}
            with self.subTest(change=change), self.assertRaises(ValueError):
                review.validate(value)

    def test_exact_phase_must_use_observed_snapshot(self):
        cluster = Mock()
        expected = history.expected_history(1, 2, False)["genesis"]
        snapshot = Mock(return_value=expected)
        records = {}
        history.check_phase(cluster, snapshot, records, "genesis", expected)
        snapshot.assert_called_once_with(cluster, history.SCOPE)
        self.assertIs(records["genesis"], expected)
        snapshot.return_value = {}
        with self.assertRaises(ValueError):
            history.check_phase(cluster, snapshot, records, "bad", expected)
        self.assertNotIn("bad", records)

    def test_race_requires_exactly_one_winner(self):
        cluster = Mock()
        for values, result in (([True, False], 0), ([False, True], 1)):
            with patch.object(drill, "race_results", return_value=values):
                self.assertEqual(drill.race(cluster, ["one", "two"]), result)
        for values in ([True, True], [False, False]):
            with patch.object(drill, "race_results", return_value=values), self.assertRaises(RuntimeError):
                drill.race(cluster, ["one", "two"])
        with patch.object(drill.subprocess, "run") as run, self.assertRaises(ValueError):
            drill.race_results(cluster, ["one"])
        run.assert_not_called()

    def test_receipt_fields_strict_scope_and_duration(self):
        original = receipt()
        for field, value in (("kind", "production"), ("postgres", "latest"), ("schema_sha256", "b"*64),
                             ("backup_sha256", "A"*64), ("activation_winner", True), ("append_winner", 4),
                             ("freeze_race_append_committed", 0), ("local_post_restore_activation_ns", True),
                             ("local_post_restore_activation_ns", 301*10**9),
                             ("local_post_restore_activation_ms", 2), ("deployment_failover_qualified", 0),
                             ("exchange_fencing_qualified", True), ("extra", True)):
            with self.subTest(field=field), self.assertRaises(ValueError):
                review.validate(dict(original, **{field: value}))
        for field in review.FLAGS:
            with self.subTest(flag=field), self.assertRaises(ValueError):
                review.validate(dict(original, **{field: 1}))
        for field in original:
            changed = dict(original)
            del changed[field]
            with self.subTest(missing=field), self.assertRaises(ValueError):
                review.validate(changed)


class SelectedReceiptTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.path = self.root / "receipt.json"
        self.raw = json.dumps(receipt(), sort_keys=True).encode()
        self.selected = self.write(self.raw)

    def write(self, raw):
        self.path.write_bytes(raw)
        return hashlib.sha256(raw).hexdigest()

    def test_deterministic_offline_review(self):
        with patch.object(drill, "qualify") as execute:
            result = review.verify(self.path, self.selected)
            self.assertEqual(result, review.verify(self.path, self.selected))
            execute.assert_not_called()
        self.assertTrue(result["recorded_history_verified"])
        self.assertEqual(result["phase_count"], 9)
        for field in ("database_execution_verified", "backup_bytes_verified",
                      "deployment_authorized", "deployment_failover_qualified", "exchange_fencing_qualified"):
            self.assertIs(result[field], False)

    def test_invalid_selected_digest_and_json(self):
        for digest in ("0"*64, self.selected.upper(), "", None):
            with self.assertRaises(ValueError):
                review.verify(self.path, digest)
        for raw in (b"", b"\xff", b'{"kind":1,"kind":2}', b'{"x":NaN}', b" " * 65537):
            with self.subTest(raw=raw[:25]), self.assertRaises(ValueError):
                review.verify(self.path, self.write(raw))

    def test_symlink_hardlink_fifo_and_parent_replacement(self):
        alias = self.root / "alias"
        os.link(self.path, alias)
        with self.assertRaises(ValueError):
            review.verify(self.path, self.selected)
        alias.unlink()
        alias.symlink_to(self.path)
        with self.assertRaises(OSError):
            review.verify(alias, self.selected)
        alias.unlink()
        os.mkfifo(alias)
        with self.assertRaises(ValueError):
            review.verify(alias, self.selected)
        original = review.validate
        def replaced(value):
            original(value)
            self.path.rename(self.root / "old")
            self.path.write_bytes(self.raw)
        with patch.object(review, "validate", side_effect=replaced), self.assertRaises(ValueError):
            review.verify(self.path, self.selected)

    def test_cli_rejects_without_echoing_private_paths(self):
        cmd = [sys.executable, str(Path(review.__file__)), str(self.path), "--sha256"]
        result = subprocess.run(cmd+[self.selected], capture_output=True, check=True, timeout=5)
        self.assertTrue(json.loads(result.stdout)["recorded_history_verified"])
        result = subprocess.run(cmd+["0"*64], capture_output=True, timeout=5)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, b"")
        self.assertNotIn(str(self.root).encode(), result.stderr)


if __name__ == "__main__":
    unittest.main()
