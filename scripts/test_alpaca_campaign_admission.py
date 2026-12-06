"""Receipt-local admission diagnostics for selected synthetic Alpaca records."""
from copy import deepcopy
import json
import unittest
from unittest.mock import patch

import alpaca_campaign_admission as admission
import qualify_alpaca_collection as collection
import review_alpaca_collection_campaign as campaign
import review_alpaca_observation as obs
import review_alpaca_reconnect as reconnect
import test_review_alpaca_collection_campaign as fixtures
import test_review_alpaca_reconnect as traces
import test_review_alpaca_observation as reports


def reviewed(report, trace):
    report = deepcopy(report)
    trace = deepcopy(trace)
    report["subscription_elapsed_ns"] = trace["elapsed_ns"] + 17
    status = int(not (report["observed_all_symbols"] and
                     report["stop"]["reason"] in ("duration_limit", "count_limit")))
    return report, obs.review(report, status), reconnect.startup(
        trace, report["subscription_elapsed_ns"])


def normal(*retries):
    return reviewed(reports.fixture(), traces.trace(retries=retries))


def refused(failure, retries=(), zero=False):
    report = reports.empty_report("admission_failure")
    report["stop"]["failure"] = failure
    return reviewed(report, traces.trace(failure, retries, zero))


def stream_failure(failure):
    report = reports.empty_report("stream_failure")
    report["stop"]["failure"] = failure
    return reviewed(report, traces.trace())


def summarize(*rows):
    coverage = admission.Coverage()
    for ordinal, row in enumerate(rows, 1):
        coverage.add_collection(ordinal, "single", [row])
    return coverage.summarize()


class AdmissionTests(unittest.TestCase):
    def test_first_attempt_admission(self):
        result = summarize(normal())
        self.assertEqual(result["admission_class_counts"], {
            name: int(name == "admitted_first_attempt") for name in admission.OUTCOMES})
        self.assertEqual(result["recorded_connection_attempts"], 1)
        self.assertEqual(result["recorded_retry_count"], 0)
        self.assertEqual(result["attempt_outcomes_by_phase"]["subscription"]["admitted"], 1)
        row = result["epochs_by_selection"][0]
        self.assertEqual((row["collection"], row["epoch"], row["mode"]), (1, 1, "single"))
        self.assertEqual(row["symbol_support"], "all_symbols")
        self.assertEqual(row["subscription_outside_startup_ns"], 17)

    def test_successful_two_retries(self):
        result = summarize(normal("transport", "timeout"))
        self.assertEqual(result["admission_class_counts"]["admitted_after_retry"], 1)
        self.assertEqual(result["recorded_connection_attempts"], 3)
        self.assertEqual(result["recorded_retry_count"], 2)
        self.assertEqual(result["recorded_retry_causes_by_configured_delay"]["2"]["transport"], 1)
        self.assertEqual(result["recorded_retry_causes_by_configured_delay"]["4"]["timeout"], 1)
        self.assertEqual(result["receipt_local_retry_transitions"], [
            {"configured_delay_seconds": 2, "prior_failure": "transport",
             "following_attempt_outcome": "timeout", "count": 1},
            {"configured_delay_seconds": 4, "prior_failure": "timeout",
             "following_attempt_outcome": "admitted", "count": 1},
        ])
        self.assertEqual(result["retry_delay_excess_ns"]["2"],
                         {"count": 1, "minimum": 0, "maximum": 0, "median_lower": 0})
        self.assertEqual(result["recorded_attempt_failure_counts"],
                         {"timeout": 1, "transport": 1})

    def test_local_refusal_has_no_fabricated_attempt(self):
        result = summarize(refused("scope", zero=True), refused("busy", zero=True))
        self.assertEqual(result["admission_class_counts"]["refused_without_attempt"], 2)
        self.assertEqual(result["recorded_connection_attempts"], 0)
        self.assertEqual(result["recorded_admitted_epochs"], 0)
        self.assertEqual(result["symbol_support_counts"]["not_admitted"], 2)
        self.assertEqual(result["terminal_failures_by_stage"]["admission_failure"]["busy"], 1)
        self.assertEqual(result["terminal_failures_by_stage"]["admission_failure"]["scope"], 1)
        self.assertEqual(result["recorded_attempt_failure_counts"], {})

    def test_terminal_failure_after_retry(self):
        result = summarize(refused("authentication", ("disconnected",)))
        self.assertEqual(result["admission_class_counts"]["refused_terminal_attempt"], 1)
        self.assertEqual(result["receipt_local_retry_transitions"], [
            {"configured_delay_seconds": 2, "prior_failure": "disconnected",
             "following_attempt_outcome": "authentication", "count": 1},
        ])
        self.assertEqual(result["recorded_attempt_failure_counts"],
                         {"authentication": 1, "disconnected": 1})

    def test_exhausted_transient_budget_distinct_from_terminal_failure(self):
        result = summarize(refused("timeout", ("transport", "disconnected")))
        self.assertEqual(result["admission_class_counts"]["refused_exhausted_transient_budget"], 1)
        self.assertEqual(result["recorded_retry_count"], 2)
        self.assertEqual(result["recorded_admitted_epochs"], 0)
        self.assertEqual(result["terminal_failures_by_stage"]["admission_failure"]["timeout"], 1)

    def test_rate_capacity_refusal_stage_separation(self):
        result = summarize(refused("limit"), refused("slow_client"),
                           stream_failure("limit"), stream_failure("slow_client"))
        self.assertEqual(result["rate_or_capacity_refusals_by_stage"], {
            stage: dict.fromkeys(admission.RATE_FAILURES, 1) for stage in admission.STAGES})
        self.assertEqual(result["recorded_attempt_failure_counts"],
                         {"limit": 1, "slow_client": 1})
        self.assertEqual(result["unobserved_rate_or_capacity_refusals"], [])
        self.assertEqual(result["symbol_support_counts"]["not_admitted"], 2)
        self.assertEqual(result["symbol_support_counts"]["no_rows"], 2)
        for claim in admission.CLAIMS:
            self.assertIs(result[claim], False)

    def test_partial_scope_and_zero_row_admission_are_distinct(self):
        result = summarize(normal(), reviewed(traces.partial(), traces.trace()),
                           stream_failure("disconnected"), refused("busy", zero=True))
        self.assertEqual(result["symbol_support_counts"], dict.fromkeys(admission.SUPPORT, 1))
        self.assertEqual(result["epochs_with_rows_by_symbol"], {"AAPL": 2, "IBM": 1})
        self.assertEqual(result["recorded_rows_by_symbol"], {"AAPL": 4, "IBM": 1})

    def test_mode_inventory_and_no_cross_boundary_retries(self):
        c = admission.Coverage()
        c.add_collection(1, "reconnect", [stream_failure("disconnected"), normal()])
        c.add_collection(2, "single", [normal("transport")])
        result = c.summarize()
        self.assertEqual(result["recorded_retry_count"], 1)
        self.assertEqual(result["admission_class_counts_by_mode"]["reconnect"]["admitted_first_attempt"], 2)
        self.assertEqual(result["admission_class_counts_by_mode"]["single"]["admitted_after_retry"], 1)
        self.assertEqual([(row["collection"], row["epoch"]) for row in result["epochs_by_selection"]],
                         [(1, 1), (1, 2), (2, 1)])
        self.assertFalse(result["retry_transitions_cross_collection_boundaries"])

    def test_empty_distributions_do_not_invent_delays(self):
        result = summarize(normal())
        for delay in ("2", "4"):
            self.assertEqual(result["retry_delay_excess_ns"][delay],
                             {"count": 0, "minimum": None, "maximum": None, "median_lower": None})
            self.assertEqual(result["unobserved_retry_causes_by_configured_delay"][delay],
                             list(reconnect.TRANSIENT))

    def test_delay_excess_distribution_uses_actual_recorded_gap(self):
        rows = []
        for excess in (17, 2, 30, 11):
            trace = traces.trace(retries=("transport",))
            trace["attempts"][1]["started_elapsed_ns"] += excess
            trace["attempts"][1]["ended_elapsed_ns"] += excess
            trace["elapsed_ns"] += excess
            rows.append(reviewed(reports.fixture(), trace))
        result = summarize(*rows)
        self.assertEqual(result["retry_delay_excess_ns"]["2"],
                         {"count": 4, "minimum": 2, "maximum": 30, "median_lower": 11})

    def test_attempt_phases_are_independent_of_failure_class(self):
        trace = traces.trace(retries=("transport", "timeout"))
        trace["attempts"][0]["phase"] = "connect"
        trace["attempts"][1]["phase"] = "authentication"
        result = summarize(reviewed(reports.fixture(), trace))
        phases = result["attempt_outcomes_by_phase"]
        self.assertEqual(phases["connect"]["transport"], 1)
        self.assertEqual(phases["authentication"]["timeout"], 1)
        self.assertEqual(phases["subscription"]["admitted"], 1)
        self.assertEqual(sum(sum(p.values()) for p in phases.values()), 3)

    def test_receipt_local_refusal_after_retry_then_another_collection(self):
        result = summarize(refused("limit", ("transport",)), normal())
        self.assertEqual(result["receipt_local_retry_transitions"], [
            {"configured_delay_seconds": 2, "prior_failure": "transport",
             "following_attempt_outcome": "limit", "count": 1},
        ])
        self.assertFalse(result["cross_collection_recovery_verified"])

    def test_maximum_bounded_inventory(self):
        c = admission.Coverage()
        for ordinal in range(1, 5):
            c.add_collection(ordinal, "reconnect", [normal("transport", "timeout")]*4)
        result = c.summarize()
        self.assertEqual(result["selected_epoch_count"], 16)
        self.assertEqual(result["recorded_connection_attempts"], 48)
        self.assertEqual(result["recorded_retry_count"], 32)
        with self.assertRaises(ValueError):
            c.add_collection(5, "single", [normal()])

    def test_invalid_collection_and_epoch_inventory(self):
        for ordinal, mode, rows in (
                (True, "single", [normal()]), (2, "single", [normal()]),
                (1, "invalid", [normal()]), (1, "single", []),
                (1, "single", [normal(), normal()]),
                (1, "reconnect", [normal()]*5)):
            c = admission.Coverage()
            with self.subTest(ordinal=ordinal, mode=mode, count=len(rows)), self.assertRaises(ValueError):
                c.add_collection(ordinal, mode, rows)
            self.assertEqual(c.rows, [])
            self.assertEqual(c.collections, 0)

    def test_inconsistent_reviewed_inputs_refused(self):
        mutations = (
            lambda report, summary, startup: startup.update(admitted=False),
            lambda report, summary, startup: summary.update(stop={"reason": "unexpected_eof"}),
            lambda report, summary, startup: startup.update(terminal_failure="busy"),
            lambda report, summary, startup: summary.update(count=0),
            lambda report, summary, startup: summary["scopes"]["AAPL"].update(count=0),
            lambda report, summary, startup: report.update(observed_all_symbols=False),
            lambda report, summary, startup: startup.update(elapsed_ns=obs.MAX_U64),
            lambda report, summary, startup: startup.update(attempt_count=2),
            lambda report, summary, startup: startup["attempts"][0].update(ordinal=2),
            lambda report, summary, startup: startup["attempts"][0].update(phase="unknown"),
            lambda report, summary, startup: startup["attempts"][0].update(failure="unknown"),
            lambda report, summary, startup: startup["attempts"][0].update(duration_ns=-1),
            lambda report, summary, startup: startup["attempts"][0].update(preceding_attempt_end_to_start_ns=0),
            lambda report, summary, startup: startup["attempts"][0].update(configured_next_delay_seconds=2),
            lambda report, summary, startup: startup.update(phase_counts={}),
        )
        for change in mutations:
            record = normal()
            change(*record)
            with self.subTest(change=change), self.assertRaises(ValueError):
                summarize(record)

    def test_invalid_retry_delay_refused(self):
        for change in (
            lambda trace: trace["attempts"][0].update(configured_next_delay_seconds=4),
            lambda trace: trace["attempts"][1].update(preceding_attempt_end_to_start_ns=1),
            lambda trace: trace["attempts"][0].update(failure="limit"),
        ):
            record = normal("transport")
            change(record[2])
            with self.subTest(change=change), self.assertRaises(ValueError):
                summarize(record)


class IntegrationTests(unittest.TestCase):
    def setUp(self):
        self.builder = fixtures.CampaignTests()
        self.builder.setUp()
        self.addCleanup(self.builder.doCleanups)

    def test_selected_campaign_reconciles_independent_totals(self):
        result = self.builder.run_campaign()
        coverage = result["admission_coverage"]
        for field in ("recorded_admitted_epochs", "recorded_connection_attempts"):
            self.assertEqual(coverage[field], result[field])
        self.assertEqual(coverage["selected_epoch_count"], result["recorded_epoch_count"])
        self.assertEqual(coverage["recorded_attempt_failure_counts"],
                         result["recorded_startup_attempt_failure_counts"])
        self.assertEqual(coverage["recorded_rows_by_symbol"], {
            symbol: state["recorded_rows"]
            for symbol, state in result["cross_collection_id_accounting"].items()})
        self.assertEqual(coverage["admission_class_counts"]["admitted_after_retry"], 1)
        self.assertEqual(coverage["symbol_support_counts"]["partial_scope"], 1)
        self.assertEqual(coverage["recorded_retry_count"], 2)

    def test_selected_refusal_without_false_recovery(self):
        self.builder.records = [fixtures.refusal(), fixtures.recovered()]
        result = self.builder.run_campaign()
        coverage = result["admission_coverage"]
        self.assertEqual(coverage["rate_or_capacity_refusals_by_stage"]["admission_failure"]["limit"], 1)
        self.assertEqual(coverage["admission_class_counts"]["refused_terminal_attempt"], 1)
        self.assertFalse(result["rate_limit_recovery_verified"])
        self.assertFalse(coverage["cross_collection_recovery_verified"])

    def test_new_diagnostic_redacts_identifiers_and_absolute_times(self):
        result = self.builder.run_campaign()["admission_coverage"]
        serialized = json.dumps(result)
        self.assertNotIn("subscription_started_at", serialized)
        self.assertNotIn("ended_at", serialized)
        self.assertNotIn("trade_id", serialized)
        self.assertNotIn("2026-", serialized)
        self.assertNotIn("binary_sha256", serialized)
        self.assertNotIn("APEXES_ALPACA", serialized)

    def test_selected_source_mutation_during_accounting_refused(self):
        digest = self.builder.write_selection()
        path = self.builder.directory(1) / "startup.json"
        original = admission.Coverage.summarize
        def mutate(instance):
            result = original(instance)
            path.write_bytes(path.read_bytes()+b" ")
            return result
        with patch.object(admission.Coverage, "summarize", mutate):
            with self.assertRaises(ValueError):
                campaign.selected(self.builder.root, digest)

    def test_aggregate_reconciliation_refuses_tampered_coverage(self):
        original = admission.Coverage.summarize
        for field in ("selected_epoch_count", "recorded_connection_attempts",
                      "recorded_admitted_epochs"):
            def mutate(instance):
                result = original(instance)
                result[field] += 1
                return result
            with self.subTest(field=field), patch.object(admission.Coverage, "summarize", mutate):
                with self.assertRaisesRegex(ValueError, "campaign admission coverage mismatch"):
                    self.builder.run_campaign()


if __name__ == "__main__":
    unittest.main()
