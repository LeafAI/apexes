"""Independent selection, producer compatibility and adversarial receipt tests."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import qualify_monitoring_delivery as delivery
import qualify_monitoring_chain as chain
import qualify_monitoring_outages as outage
import qualify_alertmanager_routing as routing
import review_monitoring_chain_receipts as review

RULES = delivery.RULES.read_bytes()
START = datetime(2026, 12, 5, tzinfo=timezone.utc)
INSTANCE = "127.0.0.1:12345"


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def encode(value):
    return json.dumps(value, sort_keys=True).encode()


def at(seconds):
    return START+timedelta(seconds=seconds)


def producer_fixture():
    exporter = Mock()
    exporter.snapshot.return_value = (10, 2, [])
    capture = Mock()
    transitions = {}
    batches = []
    for i, name in enumerate(chain.ALERTS):
        start, end = at(i*20), at(i*20+10)
        firing, resolved = (name, "firing", start, at(i*20+120)), (name, "resolved", start, end)
        transitions[name] = (firing, resolved)
        batches.extend(("page", INSTANCE, (event,)) for event in (firing, resolved))
    capture.snapshot.return_value = batches
    chain_value = chain.evidence(RULES, b"prom", b"manager", INSTANCE, transitions, exporter, capture)
    cases = []
    batches = []
    for i, name in enumerate(outage.ALERTS):
        offset = i*80
        start = at(offset+61)
        firing = (name, "firing", start, at(offset+120))
        resolved = (name, "resolved", start, at(offset+64))
        cases.append(outage.Incident(name, at(offset), at(offset+63), 1.125, 62.25, firing, resolved))
        batches.extend(("page", INSTANCE, (event,)) for event in (firing, resolved))
    capture.snapshot.return_value = batches
    outage_value = outage.receipt(RULES, b"other prom", b"other manager", INSTANCE,
                                  cases, exporter, capture)
    delivery_value = {
        "schema_version": 1, "kind": review.KINDS["delivery"],
        "prometheus_version": delivery.VERSION, "rules_sha256": sha(RULES),
        "alert": delivery.ALERT, "severity": "page", "selected_notification_count": 3,
        "external_pager_qualified": False, "deployment_authorized": False,
        **{key: True for key in review.DELIVERY_FLAGS},
    }
    return {"delivery": delivery_value, "chain": chain_value, "outages": outage_value}


def parse(role, value):
    raw = encode(value)
    return review.parse(raw, sha(raw), role, sha(RULES))


class ReceiptTests(unittest.TestCase):
    def setUp(self):
        self.values = producer_fixture()

    def test_producer_contracts_and_exact_timing(self):
        delivery_result = parse("delivery", self.values["delivery"])
        self.assertFalse(delivery_result["lifecycle_timestamps_retained"])
        chain_result = parse("chain", self.values["chain"])
        self.assertEqual([r["recorded_lifecycle_seconds"] for r in chain_result["incidents"]], ["10", "10"])
        result = parse("outages", self.values["outages"])
        self.assertEqual(result["required_hold_seconds"], 60)
        for row in result["incidents"]:
            self.assertEqual(row["pending_observed_after_seconds"], "1.125")
            self.assertEqual(row["firing_observed_after_seconds"], "62.25")
            self.assertEqual(row["recorded_pending_to_firing_seconds"], "61.125")
            self.assertEqual(row["firing_observation_above_hold_seconds"], "2.25")
            self.assertEqual(row["recorded_degradation_to_alert_start_seconds"], "61")
            self.assertEqual(row["recorded_degradation_to_recovery_seconds"], "63")
            self.assertEqual(row["recorded_recovery_to_resolution_seconds"], "1")
            self.assertEqual(row["recorded_alert_lifecycle_seconds"], "3")

    def test_closed_receipt_fields_and_pinned_versions(self):
        for role, original in self.values.items():
            for key in original:
                value = dict(original)
                del value[key]
                with self.subTest(role=role, key=key), self.assertRaises(ValueError):
                    parse(role, value)
            for changes in ({"extra": 1}, {"schema_version": True}, {"schema_version": 2},
                            {"prometheus_version": "3.15.0"}, {"kind": "other"},
                            {"rules_sha256": "a"*64}, {"external_pager_qualified": True},
                            {"deployment_authorized": 0}):
                with self.subTest(role=role, changes=changes), self.assertRaises(ValueError):
                    parse(role, dict(original, **changes))

    def test_summary_flags_and_notification_counts(self):
        value = self.values["delivery"]
        for key in review.DELIVERY_FLAGS:
            for wrong in (False, 1, "true"):
                with self.subTest(key=key, wrong=wrong), self.assertRaises(ValueError):
                    parse("delivery", dict(value, **{key: wrong}))
        for wrong in (True, 0, 1, delivery.MAX_NOTIFICATIONS+1, "2", 2.0):
            with self.subTest(wrong=wrong), self.assertRaises(ValueError):
                parse("delivery", dict(value, selected_notification_count=wrong))
        parse("delivery", dict(value, selected_notification_count=2))

    def test_chain_counts_versions_and_endpoint(self):
        for role, count_key in (("chain", "authenticated_scrapes"), ("outages", "accepted_scrapes")):
            value = self.values[role]
            for key in (count_key, "rejected_scrapes", "webhook_batches"):
                for wrong in (True, 0, -1, review.MAX_SCRAPES+1, "4", 4.0):
                    with self.subTest(role=role, key=key, wrong=wrong), self.assertRaises(ValueError):
                        parse(role, dict(value, **{key: wrong}))
            for wrong in ("localhost:12", "127.0.0.2:80", "127.0.0.1:0",
                          "127.0.0.1:65536", "127.0.0.1:0001", "127.0.0.1:١", None):
                with self.subTest(wrong=wrong), self.assertRaises(ValueError):
                    parse(role, dict(value, instance=wrong))
            for changes in ({"alertmanager_version": "0.35.0"}, {"synthetic_exporter": 1},
                            {"production_stack_qualified": True}, {"webhook_batches": 3},
                            {"prometheus_config_sha256": "A"*64}, {"alertmanager_config_sha256": None}):
                with self.subTest(role=role, changes=changes), self.assertRaises(ValueError):
                    parse(role, dict(value, **changes))

    def test_incidents_are_exact_ordered_and_nonoverlapping(self):
        for role in ("chain", "outages"):
            original = self.values[role]
            rows = original["incidents"]
            for wrong in ([], rows[:1], rows[::-1], rows+[rows[0]], [rows[0], rows[0]], None):
                with self.subTest(role=role, wrong=wrong), self.assertRaises(ValueError):
                    parse(role, dict(original, incidents=wrong))
            value = deepcopy(original)
            value["incidents"][1]["starts_at"] = at(1).isoformat()
            with self.assertRaises(ValueError):
                parse(role, value)
            for key in rows[0]:
                value = deepcopy(original)
                del value["incidents"][0][key]
                with self.subTest(role=role, key=key), self.assertRaises(ValueError):
                    parse(role, value)

    def test_outage_hold_pending_and_lifecycle_bounds(self):
        original = self.values["outages"]
        for key, wrong in (
            ("pending_observed_after_seconds", True), ("pending_observed_after_seconds", -1),
            ("pending_observed_after_seconds", 62.25), ("pending_observed_after_seconds", "1"),
            ("firing_observed_after_seconds", 59.999), ("firing_observed_after_seconds", 301),
            ("firing_observed_after_seconds", float("inf")), ("recovered", 1),
            ("degradation_started_at", at(62).isoformat()),
            ("recovery_started_at", at(60).isoformat()), ("resolved_at", at(62).isoformat()),
            ("starts_at", "2026-12-05T00:01:01"), ("starts_at", "2026-12-05T01:01:01+01:00"),
        ):
            value = deepcopy(original)
            value["incidents"][0][key] = wrong
            with self.subTest(key=key, wrong=wrong), self.assertRaises(ValueError):
                parse("outages", value)
        with self.assertRaises(ValueError):
            parse("outages", dict(original, required_hold_seconds=59))
        value = deepcopy(original)
        value["incidents"][0]["firing_observed_after_seconds"] = 60
        self.assertEqual(parse("outages", value)["incidents"][0]["firing_observation_above_hold_seconds"], "0")

    def test_decimal_parser_bounds_and_no_binary_rounding(self):
        raw = encode(self.values["outages"])
        for bad in (b"1e-999999", b"1e999999", b"NaN", b"Infinity",
                    b"1.12345678901234567890123456789"):
            modified = raw.replace(b"1.125", bad)
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                review.parse(modified, sha(modified), "outages", sha(RULES))
        modified = raw.replace(b"1.125", b"0.000000000000000000000001")
        result = review.parse(modified, sha(modified), "outages", sha(RULES))
        self.assertEqual(result["incidents"][0]["recorded_pending_to_firing_seconds"],
                         "62.249999999999999999999999")

    def test_malformed_or_wrong_selected_bytes(self):
        for raw in (b"", b" "* (review.MAX_RECEIPT+1), b"\xff", b"[]",
                    b'{"schema_version":1,"schema_version":1}', b'{"x":{"a":1,"a":2}}'):
            with self.subTest(raw=raw[:30]), self.assertRaises(ValueError):
                review.parse(raw, sha(raw), "delivery", sha(RULES))
        with self.assertRaises(ValueError):
            review.parse(encode(self.values["delivery"]), "0"*64, "delivery", sha(RULES))
        with self.assertRaises(ValueError):
            parse("chain", self.values["delivery"])


class SelectedClosureTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.values = producer_fixture()
        self.rules = RULES
        self.publish()

    def publish(self):
        (self.root/"alerts.yml").write_bytes(self.rules)
        self.selections = {}
        for role, value in self.values.items():
            raw = encode(value)
            (self.root/(role+".json")).write_bytes(raw)
            self.selections[role] = sha(raw)

    def verify(self):
        return review.review(self.root, self.selections, sha(self.rules))

    def test_selected_closure_and_claim_limits(self):
        result = self.verify()
        self.assertEqual(result, self.verify())
        self.assertEqual(result["rules_sha256"], sha(RULES))
        for key in ("selected_receipt_bytes_verified", "selected_rule_bytes_verified",
                    "recorded_rule_digest_binding_verified", "recorded_contracts_verified"):
            self.assertIs(result[key], True)
        for key in ("rule_semantics_independently_verified", "configuration_bytes_verified",
                    "raw_scrape_samples_verified", "raw_webhook_events_verified",
                    "clock_synchronization_verified", "independent_execution_verified",
                    "production_stack_qualified", "external_pager_qualified", "deployment_authorized"):
            self.assertIs(result[key], False)

    def test_rule_change_and_rehash_do_not_match_receipts(self):
        path = self.root/"alerts.yml"
        path.write_bytes(self.rules+b"\n")
        with self.assertRaises(ValueError):
            self.verify()
        self.rules += b"\n"
        with self.assertRaises(ValueError):
            self.verify()

    def test_rehashed_rule_content_not_semantic_attestation(self):
        for content in (b"\xff", b"x\x00y", b""):
            self.rules = content
            for value in self.values.values():
                value["rules_sha256"] = sha(content)
            self.publish()
            with self.subTest(content=content), self.assertRaises(ValueError):
                self.verify()
        self.rules = b"# not an independently validated rule\n"
        for value in self.values.values():
            value["rules_sha256"] = sha(self.rules)
        self.publish()
        self.assertFalse(self.verify()["rule_semantics_independently_verified"])

    def test_missing_duplicate_and_alias_inputs(self):
        import os
        for selections in ({}, dict(self.selections, extra="a"*64),
                           dict(self.selections, chain=self.selections["delivery"])):
            with self.assertRaises(ValueError):
                review.review(self.root, selections, sha(self.rules))
        path = self.root/"chain.json"
        alternate = self.root/"alternate"
        path.replace(alternate)
        with self.assertRaises(OSError):
            self.verify()
        path.symlink_to(alternate)
        with self.assertRaises(OSError):
            self.verify()
        path.unlink()
        os.link(alternate, path)
        with self.assertRaises(ValueError):
            self.verify()

    def test_late_replacement_of_rule_or_prior_receipt(self):
        actual = review.parse
        for path in (self.root/"alerts.yml", self.root/"delivery.json"):
            def replace(raw, selected, role, rule_digest):
                result = actual(raw, selected, role, rule_digest)
                if role == "outages":
                    alternate = self.root/"replacement"
                    alternate.write_bytes(path.read_bytes())
                    alternate.replace(path)
                return result
            with self.subTest(path=path), patch.object(review, "parse", side_effect=replace):
                with self.assertRaises(ValueError):
                    self.verify()

    def test_cli_no_positive_output_on_refusal(self):
        args = ["--root", str(self.root), "--rules-sha256", sha(self.rules)]
        for role, selected in self.selections.items():
            args.extend(["--"+role+"-sha256", selected])
        with patch("sys.stdout", new_callable=io.StringIO) as output:
            self.assertEqual(review.main(args), 0)
            self.assertEqual(json.loads(output.getvalue()), self.verify())
        (self.root/"chain.json").write_bytes(b"{}")
        with patch("sys.stdout", new_callable=io.StringIO) as output, patch("sys.stderr", new_callable=io.StringIO) as error:
            self.assertEqual(review.main(args), 1)
            self.assertEqual(output.getvalue(), "")
            self.assertNotIn(str(self.root), error.getvalue())


if __name__ == "__main__":
    unittest.main()
