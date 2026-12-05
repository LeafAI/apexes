"""Offline review tests with receipts emitted by the existing synthetic producers."""
import copy
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import prepare_monitoring_dashboard as prepare
import qualify_wall_datasource as datasource
import qualify_wall_provisioning as provisioning
import review_wall_receipts as review
from test_qualify_wall_datasource import AT, encode, vector
from test_qualify_wall_provisioning import Fixture


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


class ReceiptReview(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Exercise the same prepared engine bytes and exact producer
        # contracts as the Docker integration, without a running service.
        with tempfile.TemporaryDirectory() as tmp:
            engine = Path(tmp) / "apexes-engine.json"
            engine.write_bytes(prepare.prepare(prepare.read_source(prepare.SOURCE)))
            fixture = Fixture(engine)
            cls.provisioning = provisioning.qualify(
                "127.0.0.1:12345", engine, get=fixture.get)
            targets = {expr: case for case, expr, _ in datasource.selected_targets(
                engine, fixture.get)}

            def proxy(expr, at, *, authorized=True):
                if not authorized:
                    return 401, b"{}"
                return 200, encode(vector(targets[expr], at))

            cls.datasource = datasource.qualify(
                "127.0.0.1:12345", engine, get=fixture.get, proxy=proxy,
                clock=lambda: 0.0, wall_clock=lambda: AT)

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.p = self.root / review.PROVISIONING_NAME
        self.q = self.root / review.DATASOURCE_NAME
        self.write()

    def write(self, p=None, q=None):
        self.p.write_bytes(encode(self.provisioning if p is None else p))
        self.q.write_bytes(encode(self.datasource if q is None else q))

    def selected(self):
        return sha(self.p.read_bytes()), sha(self.q.read_bytes())

    def run_review(self):
        return review.review(self.root, *self.selected())

    def refuse(self, *, p=None, q=None):
        self.write(p, q)
        with self.assertRaises(ValueError):
            self.run_review()

    def test_producer_receipts_reconcile_all_models_and_series(self):
        result = self.run_review()
        self.assertEqual(result["kind"], "offline_synthetic_grafana_wall_review")
        self.assertEqual(result["query_count"], 7)
        self.assertEqual(result["recorded_series_count"], 17)
        self.assertEqual(result["evaluation_unix_seconds"], AT)
        self.assertEqual(result["dashboards"], self.provisioning["dashboards"])
        self.assertEqual(result["authenticated_queries"], self.datasource["authenticated_queries"])
        self.assertEqual((result["selected_provisioning_sha256"],
                          result["selected_datasource_sha256"]), self.selected())
        self.assertEqual(result["anonymous_protected_routes_recorded"], 7)
        self.assertIs(result["anonymous_proxy_refusal_recorded"], True)
        for key in ("selected_receipt_bytes_verified", "checkout_model_bindings_verified",
                    "checkout_fixture_bindings_verified", "recorded_contracts_verified"):
            self.assertIs(result[key], True)
        for key in ("rule_semantics_independently_verified", "raw_api_responses_verified",
                    "sample_timestamps_independently_verified", "common_run_identity_verified",
                    "independent_execution_verified", "browser_rendering_qualified",
                    "live_datasource_qualified", "production_access_qualified",
                    "deployment_authorized"):
            self.assertIs(result[key], False)
        self.assertNotIn(provisioning.PASSWORD, json.dumps(result))

    def test_both_digest_selections_are_mandatory_and_exact(self):
        p, q = self.selected()
        for a, b in (("0" * 64, q), (p, "0" * 64), (p, p),
                     (p.upper(), q), (p, q[:-1]), (None, q), (p, True)):
            with self.subTest(a=a, b=b), self.assertRaises(ValueError):
                review.review(self.root, a, b)

    def test_appended_bytes_invalidate_original_selection(self):
        p, q = self.selected()
        self.q.write_bytes(self.q.read_bytes() + b"\n")
        with self.assertRaises(ValueError):
            review.review(self.root, p, q)
        # New independently selected bytes may legitimately differ in whitespace.
        self.assertEqual(self.run_review()["query_count"], 7)

    def test_schema_kind_version_and_scope_are_strict(self):
        for field, changed in (
            ("schema_version", True), ("schema_version", 2),
            ("kind", "other"), ("grafana_version", "13.3.1"),
            ("synthetic_instance", 1), ("synthetic_instance", False),
            ("browser_rendering_qualified", True),
            ("live_datasource_qualified", True),
            ("production_access_qualified", True),
            ("deployment_authorized", True),
        ):
            for role, original in (("p", self.provisioning), ("q", self.datasource)):
                with self.subTest(field=field, changed=changed, role=role):
                    value = copy.deepcopy(original)
                    value[field] = changed
                    self.refuse(**{role: value})

    def test_top_level_missing_unknown_and_malformed_objects(self):
        for role, original in (("p", self.provisioning), ("q", self.datasource)):
            for value in (None, [], 1, {"extra": "field"}, {**original, "extra": "field"}):
                if value is None:
                    continue  # write() uses None for the default fixture.
                with self.subTest(role=role, value=type(value)):
                    self.refuse(**{role: value})
            value = copy.deepcopy(original)
            del value["synthetic_instance"]
            self.refuse(**{role: value})

    def test_provisioning_datasource_and_route_refusal(self):
        for change in (
            {"url": "http://other:9090"}, {"access": "direct"},
            {"isDefault": 1}, {"readOnly": False}, {"uid": "other"},
            {"secureJsonFields": {}},
        ):
            value = copy.deepcopy(self.provisioning)
            value["datasource"].update(change)
            self.refuse(p=value)
        for routes in (0, 6, 8, True, "7"):
            self.refuse(p={**self.provisioning, "anonymous_protected_routes_refused": routes})

    def test_provisioning_order_cardinality_and_nested_fields(self):
        for operation in (
            lambda rows: rows.pop(),
            lambda rows: rows.append(copy.deepcopy(rows[0])),
            lambda rows: rows.reverse(),
            lambda rows: rows[0].update(extra=True),
            lambda rows: rows[0].pop("editable"),
        ):
            value = copy.deepcopy(self.provisioning)
            operation(value["dashboards"])
            self.refuse(p=value)

    def test_model_identity_count_editability_and_digest(self):
        for index in (0, 1, 2, 3, 4):
            for change in (
                {"uid": "wrong"}, {"panels": 0}, {"panels": True},
                {"editable": 0}, {"provisioned": 1}, {"provisioned": False},
                {"can_save_reported": 0}, {"selected_source_sha256": "0" * 64},
                {"selected_source_sha256": "ABC"},
            ):
                with self.subTest(model=index, change=change):
                    value = copy.deepcopy(self.provisioning)
                    value["dashboards"][index].update(change)
                    self.refuse(p=value)
        value = copy.deepcopy(self.provisioning)
        value["dashboards"][0]["editable"] = False
        self.refuse(p=value)

    def test_save_capability_is_reported_not_inferred(self):
        value = copy.deepcopy(self.provisioning)
        value["dashboards"][0]["can_save_reported"] = True
        self.write(p=value)
        self.assertIs(self.run_review()["dashboards"][0]["can_save_reported"], True)

    def test_query_scope_and_timestamp(self):
        for key, bad in (
            ("prometheus_fixture_version", "wrong"), ("datasource_uid", "wrong"),
            ("anonymous_proxy_refused", False), ("anonymous_proxy_refused", 1),
            ("evaluation_unix_seconds", 0), ("evaluation_unix_seconds", -1),
            ("evaluation_unix_seconds", 4_102_444_801),
            ("evaluation_unix_seconds", True), ("evaluation_unix_seconds", str(AT)),
        ):
            self.refuse(q={**self.datasource, key: bad})

    def test_timestamp_upper_boundary(self):
        self.write(q={**self.datasource, "evaluation_unix_seconds": 4_102_444_800})
        self.assertEqual(self.run_review()["evaluation_unix_seconds"], 4_102_444_800)

    def test_every_fixture_digest_is_rechecked(self):
        for key in ("synthetic_config_sha256", "synthetic_rules_sha256", "wall_rules_sha256"):
            self.refuse(q={**self.datasource, key: "0" * 64})
            self.refuse(q={**self.datasource, key: "not-a-digest"})

    def test_query_order_cardinality_and_exact_fields(self):
        for change in (
            lambda rows: rows.pop(),
            lambda rows: rows.append(copy.deepcopy(rows[0])),
            lambda rows: rows.reverse(),
            lambda rows: rows[0].update(extra=True),
            lambda rows: rows[0].pop("job"),
            lambda rows: rows.__setitem__(1, copy.deepcopy(rows[0])),
        ):
            value = copy.deepcopy(self.datasource)
            change(value["authenticated_queries"])
            self.refuse(q=value)

    def test_query_binding_to_panel_ref_job_family_and_expression(self):
        for index in range(7):
            for change in (
                {"panel": True}, {"panel": 999}, {"ref": "Z"},
                {"job": "wrong"}, {"family": "wrong"}, {"dashboard": "wrong"},
                {"dashboard_sha256": "0" * 64}, {"expression_sha256": "0" * 64},
            ):
                with self.subTest(index=index, change=change):
                    value = copy.deepcopy(self.datasource)
                    value["authenticated_queries"][index].update(change)
                    self.refuse(q=value)

    def test_cross_receipt_dashboard_digest_binding(self):
        value = copy.deepcopy(self.datasource)
        value["authenticated_queries"][0]["dashboard_sha256"] = (
            self.provisioning["dashboards"][0]["selected_source_sha256"])
        self.refuse(q=value)

    def test_missing_unknown_and_numeric_alias_series_are_refused(self):
        for index in range(7):
            for mode in ("missing", "unknown", "bool", "wrong", "string"):
                value = copy.deepcopy(self.datasource)
                values = value["authenticated_queries"][index]["values"]
                key = next(iter(values))
                if mode == "missing":
                    del values[key]
                elif mode == "unknown":
                    values["unknown"] = 0
                elif mode == "bool":
                    values[key] = bool(values[key])
                elif mode == "string":
                    values[key] = str(values[key])
                else:
                    values[key] += 1
                with self.subTest(index=index, mode=mode):
                    self.refuse(q=value)

    def test_inconsistent_cache_sample_is_not_zero_filled(self):
        value = copy.deepcopy(self.datasource)
        value["authenticated_queries"][-1]["values"]["gateway-degraded"] = 0
        self.refuse(q=value)

    def test_strict_json_and_size_limit(self):
        good = self.q.read_bytes()
        for raw in (
            b'null', b'{"x": 1, "x": 2}', b'{"x": NaN}', b'{"x": Infinity}',
            b'{"x": 1e0}', b'{"x": 12345678901234567890}',
            b'\xff', b'{} trailing', b' ' * (review.MAX_RECEIPT + 1),
            good.replace(b'"schema_version": 1', b'"schema_version": 1.0'),
            good.replace(b'"schema_version": 1', b'"schema_version": 1, "schema_version": 1'),
        ):
            self.q.write_bytes(raw)
            with self.subTest(raw=raw[:60]), self.assertRaises((ValueError, UnicodeError)):
                self.run_review()

    def test_selected_leaf_must_be_regular_unaliased(self):
        p, q = self.selected()
        outside = self.root / "outside.json"
        self.q.rename(outside)
        self.q.symlink_to(outside)
        with self.assertRaises((OSError, ValueError)):
            review.review(self.root, p, q)
        self.q.unlink()
        os.link(outside, self.q)
        with self.assertRaises(ValueError):
            review.review(self.root, p, q)
        self.q.unlink()
        os.mkfifo(self.q)
        with self.assertRaises(ValueError):
            review.review(self.root, p, q)

    def test_checkout_source_mutation_even_with_same_receipts(self):
        with tempfile.TemporaryDirectory() as tmp:
            copied = Path(tmp) / "wall"
            shutil.copytree(review.WALL, copied)
            for relative in ("execution.json", "qualification/synthetic.yml", "rules.yml"):
                path = copied / relative
                original = path.read_bytes()
                path.write_bytes(original + b"\n")
                with patch.object(review, "WALL", copied), self.assertRaises(ValueError):
                    self.run_review()
                path.write_bytes(original)
            with patch.object(review, "WALL", copied):
                self.assertEqual(self.run_review()["query_count"], 7)

    def test_engine_preparation_digest_is_reproduced(self):
        with tempfile.TemporaryDirectory() as tmp:
            engine = Path(tmp) / "apexes-engine.json"
            original = json.loads(prepare.SOURCE.read_text())
            original["title"] += " modified"
            engine.write_text(json.dumps(original))
            with patch.object(review, "ENGINE", Path(tmp)), self.assertRaises(ValueError):
                self.run_review()

    def test_final_recheck_detects_receipt_replacement_during_validation(self):
        original = review.queries

        def change(value, models, wall):
            result = original(value, models, wall)
            raw = self.q.read_bytes()
            self.q.unlink()
            self.q.write_bytes(raw)
            return result

        with patch.object(review, "queries", side_effect=change), self.assertRaises(ValueError):
            self.run_review()

    def test_cli_emits_only_complete_review_or_refusal(self):
        p, q = self.selected()
        command = [
            sys.executable, "-B", str(Path(review.__file__).resolve()),
            "--root", str(self.root), "--provisioning-sha256", p,
            "--datasource-sha256", q,
        ]
        success = subprocess.run(command, capture_output=True, check=True)
        self.assertEqual(json.loads(success.stdout), self.run_review())
        self.q.write_bytes(b"{}")
        refusal = subprocess.run(command, capture_output=True, check=False)
        self.assertEqual(refusal.returncode, 1)
        self.assertEqual(refusal.stdout, b"")
        self.assertIn(b"receipt review refused", refusal.stderr)
        self.assertNotIn(str(self.root).encode(), refusal.stderr)


if __name__ == "__main__":
    unittest.main()
