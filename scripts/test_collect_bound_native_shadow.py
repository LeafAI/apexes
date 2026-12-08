"""Independent result checks and refusal tests; no real credentials."""
import json
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import collect_bound_native_shadow as native
import collect_bound_canary_health as bound
from qualify_native_shadow_workload import config


def wire(value):
    return json.dumps(value, separators=(",", ":")).encode()


class BoundNativeShadowTests(unittest.TestCase):
    def setUp(self):
        self.token = "disposable-1234567890"
        self.config = config(12345, self.token)
        self.raw = wire(self.config)
        self.binding = SimpleNamespace(
            entry={"release_id": "a" * 64, "fence": 3, "workload_id": "selected"},
            policy={"candidate": {"config_sha256": native.digest(self.raw)}},
        )
        self.report = wire({"trades": [{"price": "42"}], "simulated_execution": {"fees": 0.2}})
        self.receipt = {
            "version": 1, "binding": dict(self.binding.entry),
            "config_sha256": native.digest(self.raw),
            "strategy_sha256": self.config["strategy_sha256"],
            "observations": len(self.config["events"]), "simulated_fills": 1,
            "report_sha256": native.digest(self.report),
            "shadow_only": True, "orders_disabled": True,
            "deployment_authorized": False, "live_ready": False,
        }

    def validate(self, receipt):
        return native.validate_receipt(wire(receipt), self.binding, self.config)

    def test_exact_result(self):
        self.assertEqual(native.selected_config(self.raw, 12345, self.token), self.config)
        self.assertEqual(self.validate(self.receipt), self.receipt)
        self.assertIsNone(native.check_report(self.report, self.receipt))

    def test_selected_config_port_token_and_source(self):
        for port, token in [(12346, self.token), (12345, "different-token-123456")]:
            with self.assertRaises(ValueError):
                native.selected_config(self.raw, port, token)
        for key, value in [("strategy_source", "changed"), ("strategy_sha256", "a" * 64),
                           ("events", []), ("version", True), ("health_port", True)]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                native.selected_config(wire(dict(self.config, **{key: value})), 12345, self.token)

    def test_receipt_shape_identity_and_counts(self):
        for key, value in [
            ("version", True), ("version", 2), ("config_sha256", "b" * 64),
            ("strategy_sha256", "b" * 64), ("observations", True), ("observations", 0),
            ("simulated_fills", True), ("simulated_fills", -1), ("report_sha256", "bad"),
            ("unexpected", True),
        ]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.validate(dict(self.receipt, **{key: value}))
        for key, value in [("fence", True), ("fence", 4), ("release_id", "b" * 64),
                           ("workload_id", "other")]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.validate(dict(self.receipt, binding=dict(self.binding.entry, **{key: value})))

    def test_every_authority_flag_refuses_nonboolean_and_inversion(self):
        for key in ("shadow_only", "orders_disabled", "deployment_authorized", "live_ready"):
            for value in (not self.receipt[key], int(self.receipt[key])):
                with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                    self.validate(dict(self.receipt, **{key: value}))

    def test_report_digest_count_and_shape(self):
        with self.assertRaises(ValueError):
            native.check_report(self.report + b" ", self.receipt)
        for bad in [
            b'{"trades":[],"simulated_execution":{}}',
            b'{"trades":[{}],"simulated_execution":null}',
            b'{"trades":[{}],"trades":[{}],"simulated_execution":{}}',
            b'{"trades":[{}],"simulated_execution":{"v":NaN}}',
            b'{"trades":[{}],"simulated_execution":{"v":Infinity}}',
        ]:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                native.check_report(bad, dict(self.receipt, report_sha256=native.digest(bad)))

    def test_finite_health_cannot_report_ready_or_numeric_flags(self):
        native.check_health(wire(native.NOT_READY))
        for key, value in [("status", "ok"), ("ready", True), ("ready", 0),
                           ("reconciled", True), ("feed_fresh", True), ("health_state", "Running")]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                native.check_health(wire(dict(native.NOT_READY, **{key: value})))

    def test_challenges_both_endpoints_and_no_valid_token(self):
        with patch.object(bound, "attributed_request", return_value=(401, {}, b"", 0)) as req:
            native.challenges(self.binding, self.token)
        self.assertEqual(req.call_count, 4)
        self.assertEqual([call.args[2] for call in req.call_args_list],
                         ["/canary/healthz"] * 2 + ["/canary/shadow-receipt"] * 2)
        self.assertTrue(all(call.args[1] != self.token for call in req.call_args_list))
        with patch.object(bound, "attributed_request", return_value=(200, {}, b"", 0)):
            with self.assertRaises(ValueError):
                native.challenges(self.binding, self.token)

    def test_non_read_only_path_refused_before_socket(self):
        with patch.object(bound.socket, "socket") as sock:
            with self.assertRaises(ValueError):
                bound.attributed_request(self.binding, self.token, "/orders")
            sock.assert_not_called()

    def test_no_cache_and_exact_status_required(self):
        for status, headers in [(200, {"content-type": "application/json"}),
                                (503, {"content-type": "application/json", "cache-control": "no-store"}),
                                (200, {"content-type": "text/plain", "cache-control": "no-store"})]:
            with patch.object(bound, "attributed_request", return_value=(status, headers, b"{}", 0)):
                with self.assertRaises(ValueError):
                    native.read_endpoint(self.binding, self.token, "/canary/shadow-receipt", 200)


if __name__ == "__main__":
    unittest.main()
