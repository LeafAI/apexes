"""Offline engine audit role comparison regressions."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import review_engine_audit as review
import review_gateway_audit as gateway


def record(actor, action, detail, timestamp="2026-12-01T12:00:00.123456789Z"):
    return {"ts": timestamp, "actor": actor, "action": action, "detail": detail}


def encode(rows):
    return b"".join((json.dumps(row, ensure_ascii=False)+"\n").encode() for row in rows)


class Fixture(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.log = self.root / "engine.jsonl"
        self.policy = self.root / "roles.json"
        self.roles = {"schema_version": 1, "actors": {
            "fixture-admin": "operator", "fixture-observer": "viewer"}}
        self.policy.write_text(json.dumps(self.roles))

    def evaluate(self, rows):
        self.log.write_bytes(encode(rows))
        return self.selected()

    def selected(self, **overrides):
        options = {"path": self.log, "expected": review.sha(self.log.read_bytes()),
                   "policy_path": self.policy, "policy_sha": review.sha(self.policy.read_bytes())}
        options.update(overrides)
        return review.review(**options)

    def normal(self):
        a, v = "fixture-admin", "fixture-observer"
        rows = [record("anonymous", "unauthorized_request", {"path": path}) for path in review.PATHS]
        rows.extend([record(a, "ws_connect", {"role": "operator"}),
                     record(v, "ws_connect", {"role": "viewer"})])
        commands = ["Pause", "Resume", "Stop", "ResumeTrading",
                    {"SetParam": {"name": "private-param", "value": "123.456"}},
                    {"Halt": {"reason": "confidential incident", "flatten": True}}]
        for detail in commands:
            rows.append(record(a, "command", detail))
            rows.append(record(v, "command_denied", detail))
        rows.extend([
            record(a, "command_denied", {"command": "ResumeTrading", "reason": review.HEALTH_REFUSAL}),
            record(v, "canary_health_read", {"ready": True, "managed": True}),
            record(a, "canary_health_read", {"ready": False, "managed": True}),
            record(v, "canary_health_read", {"ready": False, "managed": False}),
        ])
        return rows

    def test_all_current_commands_and_health_denials_are_distinguished(self):
        result = self.evaluate(self.normal())
        self.assertEqual(result, self.selected())
        self.assertEqual(result["record_count"], 21)
        self.assertEqual(result["actions"], {"unauthorized_request": 3, "ws_connect": 2,
                                             "command": 6, "command_denied": 7, "canary_health_read": 3})
        for key in review.PATHS:
            self.assertEqual(result["unauthorized_paths"][key], 1)
        operator = result["by_expected_role"]["operator"]
        viewer = result["by_expected_role"]["viewer"]
        self.assertEqual(operator["pre_effect_commands"], dict.fromkeys(review.COMMANDS, 1))
        self.assertEqual(viewer["role_denied_commands"], dict.fromkeys(review.COMMANDS, 1))
        self.assertEqual(operator["managed_resume_denials"], 1)
        self.assertEqual(operator["canary_health_reads"]["managed_not_ready"], 1)
        self.assertEqual(viewer["canary_health_reads"], {"ready": 1, "managed_not_ready": 0, "unmanaged": 1})
        self.assertTrue(all(value == 0 for value in result["discrepancies"].values()))
        raw = json.dumps(result)
        for secret in ("fixture-admin", "fixture-observer", "private-param", "123.456", "confidential incident"):
            self.assertNotIn(secret, raw)
        for flag in ("runtime_token_configuration_verified", "command_application_verified",
                     "request_session_correlation_verified", "audit_completeness_verified",
                     "independently_attested", "deployment_authorized"):
            self.assertIs(result[flag], False)

    def test_discrepancies_preserved_without_claiming_application(self):
        rows = [
            record("fixture-observer", "command", "Pause"),
            record("fixture-observer", "ws_connect", {"role": "operator"}),
            record("fixture-observer", "command_denied", {"command": "ResumeTrading", "reason": review.HEALTH_REFUSAL}),
            record("fixture-admin", "ws_connect", {"role": "viewer"}),
            record("fixture-admin", "command_denied", "Pause"),
            record("fixture-admin", "command_denied", {"command": "ResumeTrading", "reason": review.HEALTH_REFUSAL}),
            record("unlisted-fixture", "ws_connect", {"role": "operator"}),
            record("unlisted-fixture", "command", "Stop"),
        ]
        result = self.evaluate(rows)
        self.assertEqual(result["discrepancies"], {
            "unlisted_actor_records": 2, "connection_role_mismatches": 2,
            "command_records_without_preceding_actor_connection": 1,
            "managed_resume_denials_for_expected_viewers": 1,
            "pre_effect_commands_for_expected_viewers": 1,
            "role_denials_for_expected_operators": 1,
            "aggregate_excess_managed_resume_denials": 2,
        })
        self.assertEqual(result["by_expected_role"]["unlisted"]["pre_effect_commands"]["Stop"], 1)
        self.assertFalse(result["command_application_verified"])

    def test_aggregate_refusals_are_not_paired_to_attempts(self):
        a, v = "fixture-admin", "fixture-observer"
        denial = {"command": "ResumeTrading", "reason": review.HEALTH_REFUSAL}
        result = self.evaluate([record(a, "command_denied", denial),
                                record(v, "command", "ResumeTrading"),
                                record(v, "command", "ResumeTrading")])
        self.assertEqual(result["discrepancies"]["aggregate_excess_managed_resume_denials"], 1)
        result = self.evaluate([record(a, "command_denied", denial),
                                record(a, "command", "ResumeTrading")])
        self.assertEqual(result["discrepancies"]["aggregate_excess_managed_resume_denials"], 0)
        self.assertFalse(result["request_session_correlation_verified"])

    def test_health_read_without_socket_is_legitimate_and_clock_can_regress(self):
        a = "fixture-admin"
        result = self.evaluate([
            record(a, "canary_health_read", {"managed": True, "ready": True}),
            record(a, "canary_health_read", {"managed": False, "ready": False},
                   "2026-11-30T00:00:00+09:00"),
        ])
        self.assertEqual(result["discrepancies"]["command_records_without_preceding_actor_connection"], 0)
        self.assertEqual(result["record_count"], 2)

    def test_anonymous_actor_name_is_not_confused_with_unauthorized_action(self):
        self.roles["actors"]["anonymous"] = "viewer"
        self.policy.write_text(json.dumps(self.roles))
        result = self.evaluate([record("anonymous", "unauthorized_request", {"path": "/metrics"}),
                                record("anonymous", "ws_connect", {"role": "viewer"})])
        self.assertEqual(result["unauthorized_paths"]["/metrics"], 1)
        self.assertEqual(result["by_expected_role"]["viewer"]["connection_observations_by_recorded_role"]["viewer"], 1)

    def test_invalid_shapes_and_values_fail_closed(self):
        a = "fixture-admin"
        invalid = [
            record("wrong", "unauthorized_request", {"path": "/metrics"}),
            record("anonymous", "unauthorized_request", {"path": "/private"}),
            record(a, "ws_connect", {"role": "admin"}),
            record(a, "ws_connect", {"role": "operator", "extra": True}),
            record(a, "canary_health_read", {"ready": True, "managed": False}),
            record(a, "canary_health_read", {"ready": 1, "managed": True}),
            record(a, "command", "Unknown"),
            record(a, "command", {"Pause": None}),
            record(a, "command", {"Halt": {"reason": "x", "flatten": 1}}),
            record(a, "command", {"Halt": {"reason": "x"}}),
            record(a, "command", {"SetParam": {"name": "x", "value": "1e3"}}),
            record(a, "command", {"SetParam": {"name": "x", "value": "79228162514264337593543950336"}}),
            record(a, "command", {"SetParam": {"name": "x", "value": 3}}),
            record(a, "command", {"SetParam": {"name": "x", "value": "1", "extra": "x"}}),
            record(a, "command_denied", {"command": "ResumeTrading", "reason": "unknown"}),
            record(a, "command", {"command": "ResumeTrading", "reason": review.HEALTH_REFUSAL}),
            record(a, "unknown", {}),
            record("bad actor", "command", "Stop"),
            record(a, "command", None),
        ]
        for row in invalid:
            with self.subTest(row=row), self.assertRaises(ValueError):
                self.evaluate([row])

    def test_role_manifest_exact_digest_schema_and_bounds(self):
        raw = self.policy.read_bytes()
        selected = review.sha(raw)
        self.assertEqual(review.parse_policy(raw, selected), self.roles["actors"])
        with self.assertRaises(ValueError):
            review.parse_policy(raw+b" ", selected)
        for policy in ({"schema_version": True, "actors": self.roles["actors"]},
                       {"schema_version": 2, "actors": self.roles["actors"]},
                       {"schema_version": 1, "actors": {}},
                       {"schema_version": 1, "actors": {"x": "admin"}},
                       {"schema_version": 1, "actors": {"bad name": "viewer"}},
                       {"schema_version": 1, "actors": {"x": {"role": "viewer", "token": "secret"}}},
                       dict(self.roles, token="secret")):
            data = json.dumps(policy).encode()
            with self.assertRaises(ValueError):
                review.parse_policy(data, review.sha(data))
        data = b'{"schema_version":1,"actors":{"x":"viewer","x":"operator"}}'
        with self.assertRaises(ValueError):
            review.parse_policy(data, review.sha(data))
        with patch.object(review, "MAX_ACTORS", 1), self.assertRaises(ValueError):
            review.parse_policy(raw, selected)

    def test_audit_exact_bytes_and_framing(self):
        self.evaluate(self.normal())
        selected = review.sha(self.log.read_bytes())
        self.log.write_bytes(self.log.read_bytes()+b" ")
        with self.assertRaises(ValueError):
            self.selected(expected=selected)
        for raw in (b"", b"{}\n", b'{"ts":"2026-12-01T24:00:00Z","actor":"x","action":"command","detail":"Stop"}\n',
                    b'{"ts":"2026-12-01T00:00:00Z","actor":"x","action":"command","detail":"Stop","detail":"Pause"}\n',
                    encode([record("fixture-admin", "command", "Stop")]).rstrip(b"\n")):
            self.log.write_bytes(raw)
            with self.assertRaises((ValueError, OSError)):
                self.selected()

    def test_actor_and_record_limits(self):
        with patch.object(review, "MAX_ACTORS", 2):
            with self.assertRaises(ValueError):
                self.evaluate([record(f"x{i}", "command", "Pause") for i in range(3)])
        with patch.object(gateway, "MAX_RECORDS", 1), self.assertRaises(ValueError):
            self.evaluate([record("fixture-admin", "command", "Pause")]*2)

    def test_stream_chunking_and_gateway_default_remain_strict(self):
        raw = encode(self.normal())
        stream = gateway.Stream(review.Accumulator(self.roles["actors"], review.sha(self.policy.read_bytes())),
                                review.parse_record)
        for offset in range(0, len(raw), 7):
            stream.consume(raw[offset:offset+7])
        self.assertEqual(stream.finish(review.sha(raw)), self.evaluate(self.normal()))
        with self.assertRaises(ValueError):
            gateway.parse_record(encode([record("fixture-admin", "command", "Stop")]).rstrip(b"\n"))

    def test_selected_files_are_not_followed_through_symlinks_or_hardlinks(self):
        self.evaluate(self.normal())
        for path, argument in ((self.policy, "policy_path"), (self.log, "path")):
            link = path.with_suffix(".link")
            link.symlink_to(path)
            with self.assertRaises(OSError):
                self.selected(**{argument: link})
            link.unlink()
            link.hardlink_to(path)
            with self.assertRaises(ValueError):
                self.selected(**{argument: link})
            link.unlink()

    def test_cli_refuses_without_echoing_raw_rows(self):
        self.evaluate(self.normal())
        args = [sys.executable, "-B", review.__file__, str(self.log), "--sha256",
                review.sha(self.log.read_bytes()), "--roles", str(self.policy),
                "--roles-sha256", review.sha(self.policy.read_bytes())]
        result = subprocess.run(args, capture_output=True, timeout=5)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), self.selected())
        self.log.write_bytes(encode([record("fixture-admin", "command", "private-unrecognized-value")]))
        args[5] = review.sha(self.log.read_bytes())
        result = subprocess.run(args, capture_output=True, timeout=5)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, b"")
        self.assertEqual(result.stderr, b"Engine audit review refused\n")


if __name__ == "__main__":
    unittest.main()
