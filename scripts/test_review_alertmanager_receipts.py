"""Adversarial and producer-contract tests for offline receipt selection."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import qualify_alertmanager_retry as retry
import qualify_alertmanager_routing as routing
import qualify_alertmanager_silence as silence
import review_alertmanager_receipts as review

START = datetime(2026, 12, 5, tzinfo=timezone.utc)
RELEASE = START + timedelta(seconds=10)
RESOLVE = START + timedelta(seconds=20)
EXPIRY = START + timedelta(minutes=5)
CONFIG = b"synthetic fixture configuration"


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def encode(value):
    return json.dumps(value, sort_keys=True).encode()


def routing_receipt():
    return {"schema_version": 1, "kind": review.ROLES["routing"],
            "alertmanager_version": routing.VERSION, "configuration_sha256": sha(CONFIG),
            "grouped_page": True, "instance_inhibition": True, "independent_warning": True,
            "warning_released": True, "resolved_delivery": True, "webhook_count": 6,
            "external_pager_qualified": False, "deployment_authorized": False}


def retry_receipt():
    attempts = []
    for phase in ("firing", "resolved"):
        for target in retry.TARGETS:
            for code in ([503, 503, 200] if target == retry.PAGE_TARGET else [200]):
                end = EXPIRY if phase == "firing" else RESOLVE
                observed = START + timedelta(seconds=5) if phase == "firing" else RESOLVE
                attempts.append(retry.Attempt(*target, phase, START, end, code, observed))
    return retry.receipt(CONFIG, attempts, START, RESOLVE)


def silence_receipt():
    capture = silence.Capture(START, EXPIRY)
    capture.release_at, capture.resolved_at = RELEASE, RESOLVE
    capture.notifications = [
        silence.Notification(target, "firing", START, EXPIRY,
                             RELEASE if target == silence.SELECTED else START)
        for target in silence.TARGETS]
    capture.notifications += [
        silence.Notification(target, "resolved", START, RESOLVE, RESOLVE)
        for target in silence.TARGETS]
    return silence.receipt(CONFIG, capture, 21)


def fixtures():
    return {"routing": routing_receipt(), "retry": retry_receipt(), "silence": silence_receipt()}


def parse(value, role):
    raw = encode(value)
    return review.parse(raw, sha(raw), role)


class SchemaTests(unittest.TestCase):
    def test_current_producer_contracts(self):
        for role, value in fixtures().items():
            with self.subTest(role=role):
                result = parse(value, role)
                self.assertEqual(result["receipt_sha256"], sha(encode(value)))
                self.assertEqual(result["configuration_sha256"], sha(CONFIG))
                self.assertEqual(result["lifecycle_arithmetic_verified"], role != "routing")

    def test_schema_is_exact_and_bools_not_ints(self):
        for role, value in fixtures().items():
            for mutate in (
                lambda v: v.update(schema_version=True),
                lambda v: v.update(schema_version=2),
                lambda v: v.update(schema_version=1.0),
                lambda v: v.update(kind="other"),
                lambda v: v.update(alertmanager_version="0.35.2"),
                lambda v: v.update(configuration_sha256="f"*63),
                lambda v: v.update(configuration_sha256="A"*64),
                lambda v: v.update(configuration_sha256=None),
                lambda v: v.update(deployment_authorized=True),
                lambda v: v.update(deployment_authorized=0),
                lambda v: v.update(external_pager_qualified=True),
                lambda v: v.update(external_pager_qualified=0),
                lambda v: v.update(extra="unknown"),
                lambda v: v.pop("kind"),
            ):
                candidate = deepcopy(value)
                mutate(candidate)
                with self.subTest(role=role, candidate=candidate), self.assertRaises(ValueError):
                    parse(candidate, role)

    def test_role_not_inferred_from_receipt(self):
        for role, value in fixtures().items():
            for selected in set(review.ROLES) - {role}:
                with self.subTest(role=role, selected=selected), self.assertRaises(ValueError):
                    parse(value, selected)

    def test_reject_invalid_selected_bytes(self):
        raw = encode(routing_receipt())
        for selected in ("0"*64, sha(raw).upper(), None, "x"):
            with self.subTest(selected=selected), self.assertRaises(ValueError):
                review.parse(raw, selected, "routing")
        for raw in (b"", b" "* (review.MAX_RECEIPT+1), b"\xff", b"[]",
                    b'{"x":1,"x":2}', b'{"x":{"a":1,"a":2}}',
                    b'{"x":NaN}', b'{"x":Infinity}', b'{"x":1.5}'):
            with self.subTest(raw=raw[:40]), self.assertRaises(ValueError):
                review.parse(raw, sha(raw), "routing")

    def test_routing_summary_not_event_reconstruction(self):
        value = routing_receipt()
        self.assertFalse(parse(value, "routing")["lifecycle_arithmetic_verified"])
        for field in review.ROUTING_FLAGS:
            for wrong in (False, 1, "true"):
                with self.subTest(field=field, wrong=wrong), self.assertRaises(ValueError):
                    parse(dict(value, **{field: wrong}), "routing")
        for wrong in (True, 5, 129, -1):
            with self.subTest(wrong=wrong), self.assertRaises(ValueError):
                parse(dict(value, webhook_count=wrong), "routing")


class RetryTests(unittest.TestCase):
    def test_response_totals_and_duplicate_successes(self):
        value = retry_receipt()
        self.assertEqual(parse(value, "retry")["attempts"], 8)
        value["lifecycles"][0]["responses"].append(200)
        value["attempts"] += 1
        value["accepted_200_responses"] += 1
        self.assertEqual(parse(value, "retry")["accepted_200_responses"], 5)

    def test_explicit_zero_firing_expiry_supported(self):
        value = retry_receipt()
        value["lifecycles"][0]["ends_at"] = "0001-01-01T00:00:00Z"
        self.assertTrue(parse(value, "retry")["lifecycle_arithmetic_verified"])

    def test_invalid_response_sequence_and_counts(self):
        for changes in (
            {"responses": [503, 200]},
            {"responses": [503, 503]},
            {"responses": [503, 503, 503, 200]},
            {"responses": [503, 503, 200, 503]},
            {"responses": [503, 503, 201]},
            {"responses": [503, 503, True]},
            {"responses": [503, 503, 200.0]},
            {"responses": [503, 503] + [200]*127},
            {"responses": "503,503,200"},
        ):
            value = retry_receipt()
            value["lifecycles"][0].update(changes)
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                parse(value, "retry")
        for key, wrong in (("attempts", 9), ("attempts", True),
                           ("deliberate_503_responses", 3), ("accepted_200_responses", 5),
                           ("exactly_once_qualified", True)):
            with self.subTest(key=key, wrong=wrong), self.assertRaises(ValueError):
                parse(dict(retry_receipt(), **{key: wrong}), "retry")
        value = retry_receipt()
        value["lifecycles"][1]["responses"] = [503, 200]
        with self.assertRaises(ValueError):
            parse(value, "retry")

    def test_lifecycle_set_and_time_boundaries(self):
        for mutate in (
            lambda v: v["lifecycles"].pop(),
            lambda v: v["lifecycles"].append(deepcopy(v["lifecycles"][0])),
            lambda v: v["lifecycles"].__setitem__(1, deepcopy(v["lifecycles"][0])),
            lambda v: v["lifecycles"][0].update(receiver="warn"),
            lambda v: v["lifecycles"][0].update(instance="engine-z"),
            lambda v: v["lifecycles"][0].update(alert="other"),
            lambda v: v["lifecycles"][0].update(phase="unknown"),
            lambda v: v["lifecycles"][0].update(extra=True),
            lambda v: v["lifecycles"][0].update(starts_at=RELEASE.isoformat()),
            lambda v: v["lifecycles"][0].update(ends_at=RELEASE.isoformat()),
            lambda v: v["lifecycles"][0].update(first_accepted_at=EXPIRY.isoformat()),
            lambda v: v["lifecycles"][-1].update(ends_at=RELEASE.isoformat()),
            lambda v: v["lifecycles"][-1].update(first_accepted_at=RELEASE.isoformat()),
            lambda v: v.update(resolution_boundary=EXPIRY.isoformat()),
            lambda v: v.update(resolution_boundary=START.replace(tzinfo=None).isoformat()),
        ):
            value = retry_receipt()
            mutate(value)
            with self.subTest(value=value), self.assertRaises(ValueError):
                parse(value, "retry")
        value = retry_receipt()
        value["lifecycles"].reverse()
        self.assertEqual(parse(value, "retry")["selected_lifecycles"], 4)


class SilenceTests(unittest.TestCase):
    def test_controls_and_lifecycle_order(self):
        value = silence_receipt()
        result = parse(value, "silence")
        self.assertEqual(result["selected_lifecycles"], 3)
        self.assertFalse(result["raw_suppression_samples_verified"])
        value["lifecycles"].reverse()
        self.assertEqual(parse(value, "silence"), {
            **result, "receipt_sha256": sha(encode(value))})

    def test_matcher_and_suppression_contract(self):
        for mutate in (
            lambda v: v["selected_exact_matchers"].update(instance="engine-b"),
            lambda v: v["selected_exact_matchers"].update(severity=".*"),
            lambda v: v["selected_exact_matchers"].update(extra="unknown"),
            lambda v: v["selected_exact_matchers"].pop("job"),
            lambda v: v.update(selected_exact_matchers=[]),
            lambda v: v.update(suppression_min_seconds=2),
            lambda v: v.update(suppression_min_seconds=True),
            lambda v: v.update(suppression_polls=1),
            lambda v: v.update(suppression_polls=True),
            lambda v: v.update(suppression_polls=1025),
            lambda v: v.update(notification_count=5),
            lambda v: v.update(notification_count=129),
            lambda v: v.update(operator_acknowledgement_qualified=True),
        ):
            value = silence_receipt()
            mutate(value)
            with self.subTest(value=value), self.assertRaises(ValueError):
                parse(value, "silence")

    def test_time_and_identity_failures(self):
        for mutate in (
            lambda v: v["lifecycles"].pop(),
            lambda v: v["lifecycles"].__setitem__(1, deepcopy(v["lifecycles"][0])),
            lambda v: v["lifecycles"][0].update(instance="engine-b"),
            lambda v: v["lifecycles"][0].update(alert="foreign"),
            lambda v: v["lifecycles"][0].update(starts_at=RELEASE.isoformat()),
            lambda v: v["lifecycles"][0].update(firing_observed_at=START.isoformat()),
            lambda v: v["lifecycles"][1].update(firing_observed_at=RESOLVE.isoformat()),
            lambda v: v["lifecycles"][1].update(firing_observed_at=EXPIRY.isoformat()),
            lambda v: v["lifecycles"][2].update(ends_at=RELEASE.isoformat()),
            lambda v: v["lifecycles"][2].update(resolved_observed_at=RELEASE.isoformat()),
            lambda v: v.update(release_requested_at=EXPIRY.isoformat()),
            lambda v: v.update(resolution_requested_at=EXPIRY.isoformat()),
            lambda v: v.update(resolution_requested_at="2026-12-05 00:00:20+00:00"),
            lambda v: v.update(resolution_requested_at="2026-12-05T00:00:20+01:00"),
        ):
            value = silence_receipt()
            mutate(value)
            with self.subTest(value=value), self.assertRaises(ValueError):
                parse(value, "silence")


class SelectedEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.selections = {}
        for role, value in fixtures().items():
            raw = encode(value)
            self.root.joinpath(role+".json").write_bytes(raw)
            self.selections[role] = sha(raw)

    def test_complete_suite_and_claim_ceiling(self):
        result = review.review(self.root, self.selections)
        self.assertEqual(set(result["drills"]), set(review.ROLES))
        self.assertTrue(result["selected_receipt_bytes_verified"])
        self.assertTrue(result["recorded_receipt_contracts_verified"])
        for key in ("independent_execution_verified", "configuration_bytes_verified",
                    "external_pager_qualified", "exactly_once_qualified",
                    "operator_acknowledgement_qualified", "deployment_authorized"):
            self.assertIs(result[key], False)

    def test_missing_wrong_duplicate_and_swapped_selection(self):
        for selection in (
            {"routing": self.selections["routing"]},
            dict(self.selections, extra="a"*64),
            dict(self.selections, retry="0"*64),
            dict(self.selections, retry=self.selections["routing"]),
            dict(self.selections, retry=self.selections["silence"],
                 silence=self.selections["retry"]),
        ):
            with self.subTest(selection=selection), self.assertRaises(ValueError):
                review.review(self.root, selection)
        self.root.joinpath("retry.json").unlink()
        with self.assertRaises(OSError):
            review.review(self.root, self.selections)

    def test_refuse_symlink_hardlink_and_fifo(self):
        selected = self.root / "retry.json"
        original = selected.read_bytes()
        other = self.root / "other.json"
        other.write_bytes(original)
        selected.unlink()
        selected.symlink_to(other)
        with self.assertRaises(OSError):
            review.review(self.root, self.selections)
        selected.unlink()
        os.link(other, selected)
        with self.assertRaises(ValueError):
            review.review(self.root, self.selections)
        selected.unlink()
        os.mkfifo(selected)
        with self.assertRaises(ValueError):
            review.review(self.root, self.selections)

    def test_refuse_symlink_root(self):
        with tempfile.TemporaryDirectory() as parent:
            alias = Path(parent) / "alias"
            alias.symlink_to(self.root, target_is_directory=True)
            with self.assertRaises(OSError):
                review.review(alias, self.selections)

    def test_detect_replacement_of_previously_parsed_receipt(self):
        actual = review.parse
        path = self.root / "routing.json"

        def replace_after(raw, selected, role):
            result = actual(raw, selected, role)
            if role == "silence":
                original = path.read_bytes()
                replacement = path.with_suffix(".new")
                replacement.write_bytes(original)
                replacement.replace(path)
            return result

        with patch.object(review, "parse", side_effect=replace_after), self.assertRaises(ValueError):
            review.review(self.root, self.selections)

    def test_detect_same_size_edit_of_previously_parsed_receipt(self):
        actual = review.parse
        path = self.root / "routing.json"

        def mutate_after(raw, selected, role):
            result = actual(raw, selected, role)
            if role == "silence":
                original = path.read_bytes()
                path.write_bytes(original.replace(b'"webhook_count": 6', b'"webhook_count": 7'))
            return result

        with patch.object(review, "parse", side_effect=mutate_after), self.assertRaises(ValueError):
            review.review(self.root, self.selections)

    def test_cli_fails_without_report_on_digest_mismatch(self):
        args = ["--root", str(self.root)]
        for role, selected in self.selections.items():
            args.extend(["--"+role+"-sha256", selected])
        with patch("sys.stdout", new_callable=io.StringIO) as output:
            self.assertEqual(review.main(args), 0)
            self.assertTrue(json.loads(output.getvalue())["recorded_receipt_contracts_verified"])
        self.root.joinpath("retry.json").write_bytes(b"{}")
        with patch("sys.stdout", new_callable=io.StringIO) as output, \
                patch("sys.stderr", new_callable=io.StringIO) as errors:
            self.assertEqual(review.main(args), 1)
            self.assertEqual(output.getvalue(), "")
            self.assertIn("refused", errors.getvalue())


if __name__ == "__main__":
    unittest.main()
