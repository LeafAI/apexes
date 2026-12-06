"""Receipt-local cadence regression tests; synthetic selected evidence only."""
from copy import deepcopy
import itertools
import json
import unittest
from unittest.mock import patch

import alpaca_campaign_cadence as cadence
import review_alpaca_collection_campaign as campaign
import review_alpaca_observation as obs
import test_review_alpaca_collection_campaign as fixtures
import test_review_alpaca_observation as reports


def record(report=None, status=0):
    report = deepcopy(report if report is not None else reports.fixture())
    return report, obs.review(report, status), None


def summarize(*records):
    coverage = cadence.Coverage()
    for i, selected in enumerate(records, 1):
        coverage.add_collection(i, "single", [selected])
    return coverage.summarize()


def gap_counts(gaps):
    return gaps["counts_by_inclusive_lower_bound_ns"]


class GapTests(unittest.TestCase):
    def test_every_fixed_bucket_exact_boundary(self):
        bounds = cadence.GAP_BOUNDS
        for i, bound in enumerate(bounds):
            self.assertEqual(cadence.gap_bucket(bound), bound)
            if i:
                self.assertEqual(cadence.gap_bucket(bound-1), bounds[i-1])
        self.assertEqual(cadence.gap_bucket(obs.MAX_U64), bounds[-1])

    def test_invalid_gap_values_refused(self):
        for value in (-1, True, False, 0.5, "1", obs.MAX_U64+1, None):
            with self.subTest(value=value), self.assertRaises(ValueError):
                cadence.gap_bucket(value)

    def test_exact_extrema_count_sum_and_no_float_rounding(self):
        samples = (0, 1, 999999, 1000000, obs.MAX_U64)
        gaps = cadence.Gaps()
        for value in samples:
            gaps.add(value)
        result = gaps.report()
        self.assertEqual(result["count"], len(samples))
        self.assertEqual(result["minimum_ns"], 0)
        self.assertEqual(result["maximum_ns"], obs.MAX_U64)
        self.assertEqual(result["sum_ns"], sum(samples))
        self.assertEqual(gap_counts(result)["0"], 1)
        self.assertEqual(gap_counts(result)["1"], 2)
        self.assertEqual(gap_counts(result)["1000000"], 1)
        self.assertEqual(gap_counts(result)["10000000000"], 1)

    def test_merge_does_not_add_boundary_gap(self):
        first, second, combined = cadence.Gaps(), cadence.Gaps(), cadence.Gaps()
        a, b = [0, 999999], [1, 10000000001, 20]
        for values, target in ((a, first), (b, second), (a+b, combined)):
            for value in values:
                target.add(value)
        first.merge(second)
        self.assertEqual(first.report(), combined.report())
        self.assertEqual(second.report()["count"], len(b))

    def test_empty_gaps_have_no_extrema(self):
        result = cadence.Gaps().report()
        self.assertEqual(result["count"], 0)
        self.assertEqual(result["sum_ns"], 0)
        self.assertIsNone(result["minimum_ns"])
        self.assertIsNone(result["maximum_ns"])
        self.assertEqual(set(gap_counts(result).values()), {0})

    def test_tampered_inventory_refused(self):
        for mutate in (
            lambda g: g.buckets.update({0:1}),
            lambda g: g.buckets.update({-1:0}),
            lambda g: setattr(g, "total", 0),
            lambda g: setattr(g, "minimum", 20),
        ):
            gaps = cadence.Gaps()
            gaps.add(10)
            mutate(gaps)
            with self.subTest(mutate=mutate), self.assertRaises(ValueError):
                gaps.report()


class WindowTests(unittest.TestCase):
    def test_unadmitted_has_no_observed_duration_or_bounds(self):
        window = cadence.Window(False, 0, source_order=True)
        report = window.report()
        self.assertEqual(report["support"], "not_admitted")
        for key in ("first_elapsed_ns", "last_elapsed_ns", "before_first_row_ns",
                    "after_last_row_ns", "admitted_window_without_rows_ns"):
            self.assertIsNone(report[key])
        with self.assertRaises(ValueError):
            window.add(0, 1)
        with self.assertRaises(ValueError):
            cadence.Window(False, 1)

    def test_admitted_empty_window_distinct_from_refusal(self):
        window = cadence.Window(True, 77)
        value = window.report()
        self.assertEqual(value["support"], "no_rows")
        self.assertEqual(value["admitted_window_without_rows_ns"], 77)
        self.assertIsNone(value["before_first_row_ns"])
        self.assertIsNone(value["after_last_row_ns"])

    def test_single_row_exact_edges(self):
        for elapsed in (0, 50, 100):
            window = cadence.Window(True, 100)
            window.add(elapsed)
            value = window.report()
            self.assertEqual(value["support"], "one_row")
            self.assertEqual(value["before_first_row_ns"], elapsed)
            self.assertEqual(value["after_last_row_ns"], 100-elapsed)
            self.assertEqual(value["adjacent_elapsed_gaps"]["count"], 0)
            self.assertIsNone(value["admitted_window_without_rows_ns"])

    def test_zero_duration_admitted_rows_can_share_timestamp(self):
        window = cadence.Window(True, 0, source_order=True)
        window.add(0, 100)
        window.add(0, 100)
        value = window.report()
        self.assertEqual(value["support"], "multiple_rows")
        self.assertEqual(value["elapsed_and_source_order_counts"]["equal"]["equal"],1)
        self.assertEqual(gap_counts(value["adjacent_elapsed_gaps"])["0"],1)

    def test_joint_elapsed_and_source_order_all_six_cells(self):
        # Build independent two-row observations for every pair of classes.
        windows = []
        for gap, source in itertools.product((0, 10), (99,100,101)):
            window = cadence.Window(True, 20, source_order=True)
            window.add(1,100)
            window.add(1+gap,source)
            windows.append(window)
        result = cadence.aggregate(windows)
        self.assertEqual(result["elapsed_and_source_order_counts"],
                         {e: dict.fromkeys(cadence.DIRECTIONS,1)
                          for e in cadence.ELAPSED_CLASSES})
        self.assertEqual(result["adjacent_elapsed_gaps"]["count"], 6)
        self.assertEqual(result["adjacent_elapsed_gaps"]["sum_ns"], 30)

    def test_within_epoch_elapsed_regression_and_outside_boundary_refused(self):
        window = cadence.Window(True, 10, source_order=True)
        window.add(5, 100)
        initial = window.report()
        for elapsed, source in ((4,100),(11,100),(True,100),(6,None),(6,True),(6,0)):
            with self.subTest(elapsed=elapsed,source=source), self.assertRaises(ValueError):
                window.add(elapsed,source)
            self.assertEqual(window.report(),initial)

    def test_global_series_never_compares_cross_symbol_source_time(self):
        window = cadence.Window(True, 10)
        with self.assertRaisesRegex(ValueError,"cross-symbol"):
            window.add(1,100)
        window.add(1)
        window.add(3)
        self.assertNotIn("elapsed_and_source_order_counts",window.report())

    def test_admitted_duration_partition_reconciles_independent_oracle(self):
        values = (0, 3, 3, 20, 49, 50)
        window = cadence.Window(True, 55)
        for value in values:
            window.add(value)
        result = window.report()
        expected = [b-a for a,b in zip(values,values[1:])]
        self.assertEqual(result["adjacent_elapsed_gaps"]["sum_ns"],sum(expected))
        self.assertEqual(result["before_first_row_ns"]+sum(expected)+
                         result["after_last_row_ns"],55)

    def test_tampered_joint_counts_refused(self):
        for mutation in (
            lambda w: w.joint.update({("regressed","advanced"):0}),
            lambda w: w.joint.update({("equal","advanced"):1}),
            lambda w: (w.joint.clear(),w.joint.update({("equal","advanced"):1})),
        ):
            window = cadence.Window(True, 100, source_order=True)
            window.add(5,1)
            window.add(7,2)
            mutation(window)
            with self.assertRaises(ValueError):
                window.report()

    def test_aggregate_excludes_boundaries_and_tracks_empty_duration(self):
        empty = cadence.Window(True,100)
        refused = cadence.Window(False,0)
        first, second = cadence.Window(True,100),cadence.Window(True,50)
        for v in (10,20):
            first.add(v)
        second.add(30)
        result = cadence.aggregate([empty,refused,first,second])
        self.assertEqual(result["epoch_support_counts"],dict.fromkeys(cadence.SUPPORT,1))
        self.assertEqual(result["sum_observation_duration_ns"],250)
        self.assertEqual(result["sum_admitted_empty_window_ns"],100)
        self.assertEqual(result["sum_before_first_row_ns"],40)
        self.assertEqual(result["sum_after_last_row_ns"],100)
        self.assertEqual(result["adjacent_elapsed_gaps"]["sum_ns"],10)
        self.assertEqual(result["adjacent_elapsed_gaps"]["count"],1)


class EpochTests(unittest.TestCase):
    def test_interleaved_symbols_and_same_symbol_gaps(self):
        result = summarize(record())
        epoch = result["epochs_by_selection"][0]
        self.assertEqual(epoch["adjacent_recorded_symbol_pairs"],
                         {"AAPL":{"AAPL":1,"IBM":1},"IBM":{"AAPL":1,"IBM":0}})
        all_rows = epoch["all_rows"]
        self.assertEqual(all_rows["adjacent_elapsed_gaps"]["sum_ns"],300)
        self.assertEqual(all_rows["adjacent_elapsed_gaps"]["maximum_ns"],100)
        a = epoch["per_symbol"]["AAPL"]
        self.assertEqual(a["adjacent_elapsed_gaps"]["count"],2)
        self.assertEqual(a["adjacent_elapsed_gaps"]["maximum_ns"],200)
        self.assertEqual(a["elapsed_and_source_order_counts"]["advanced"],
                         {"regressed":1,"equal":1,"advanced":0})
        b = epoch["per_symbol"]["IBM"]
        self.assertEqual(b["support"],"one_row")
        self.assertEqual(b["before_first_row_ns"],200)
        self.assertEqual(b["after_last_row_ns"],300)

    def test_equal_elapsed_does_not_hide_source_regression(self):
        report = reports.fixture()
        for row in report["trades"]:
            row["observed_elapsed_ns"] = 7
        result = summarize(record(report))
        self.assertEqual(gap_counts(result["all_rows"]["adjacent_elapsed_gaps"])["0"],3)
        self.assertEqual(result["per_symbol"]["AAPL"]["elapsed_and_source_order_counts"]["equal"],
                         {"regressed":1,"equal":1,"advanced":0})

    def test_refused_and_admitted_no_rows_separate(self):
        refused = record(reports.empty_report("admission_failure"),1)
        empty = record(reports.empty_report("duration_limit"),1)
        result = summarize(refused,empty)
        self.assertEqual(result["all_rows"]["epoch_support_counts"],
                         {"not_admitted":1,"no_rows":1,"one_row":0,"multiple_rows":0})
        self.assertEqual(result["all_rows"]["sum_admitted_empty_window_ns"],2*obs.NS)
        for symbol in cadence.SCOPE:
            self.assertEqual(result["per_symbol"][symbol]["sum_admitted_empty_window_ns"],2*obs.NS)

    def test_receipt_summary_reconciliation(self):
        for mutation in (
            lambda r,s: s.update(observation_elapsed_ns=499),
            lambda r,s: s.update(count=3),
            lambda r,s: s["scopes"]["AAPL"].update(first_observed_elapsed_ns=0),
            lambda r,s: s["scopes"]["AAPL"].update(last_observed_elapsed_ns=0),
            lambda r,s: s["scopes"]["AAPL"].update(source_time_regressions=0),
            lambda r,s: s["scopes"]["AAPL"].update(equal_source_time_transitions=0),
            lambda r,s: s["scopes"].pop("IBM"),
            lambda r,s: r["trades"][0].update(ordinal=2),
            lambda r,s: r["trades"][0]["trade"].update(symbol="OTHER"),
        ):
            report, summary, _ = record()
            mutation(report,summary)
            with self.subTest(mutation=mutation), self.assertRaises(ValueError):
                summarize((report,summary,None))

    def test_epoch_boundary_never_counted_even_if_same_symbol(self):
        result = summarize(record(),record())
        self.assertEqual(result["all_rows"]["adjacent_elapsed_gaps"]["count"],6)
        self.assertEqual(result["per_symbol"]["AAPL"]["adjacent_elapsed_gaps"]["count"],4)
        self.assertEqual(result["adjacent_recorded_symbol_pairs"]["AAPL"]["AAPL"],2)

    def test_collection_inventory_and_budget_refusal_is_nonmutating(self):
        for ordinal, mode, records in (
            (True,"single",[record()]),(2,"single",[record()]),
            (1,"bad",[record()]),(1,"single",[]),
            (1,"single",[record(),record()]),(1,"reconnect",[record()]*5),
        ):
            c = cadence.Coverage()
            with self.subTest(ordinal=ordinal,mode=mode),self.assertRaises(ValueError):
                c.add_collection(ordinal,mode,records)
            self.assertEqual(c.collections,0)
            self.assertEqual(c.epochs,[])
        c = cadence.Coverage()
        records = [record(),record()]
        with patch.object(obs,"MAX_TRADES",1):
            with self.assertRaisesRegex(ValueError,"budget"):
                c.add_collection(1,"reconnect",records)
        self.assertEqual(c.epochs,[])


class CampaignTests(unittest.TestCase):
    def setUp(self):
        self.builder = fixtures.CampaignTests()
        self.builder.setUp()
        self.addCleanup(self.builder.doCleanups)

    def test_selected_mixed_campaign_exact_reconciliation(self):
        result = self.builder.run_campaign()
        c = result["observation_cadence"]
        self.assertEqual(c["all_rows"]["epochs"],result["recorded_epoch_count"])
        self.assertEqual(c["all_rows"]["recorded_rows_including_repeats"],9)
        self.assertEqual(c["all_rows"]["adjacent_elapsed_gaps"]["count"],6)
        self.assertEqual([(r["collection"],r["epoch"]) for r in c["epochs_by_selection"]],
                         [(1,1),(2,1),(2,2)])
        for symbol in cadence.SCOPE:
            self.assertEqual(c["per_symbol"][symbol]["recorded_rows_including_repeats"],
                             result["cross_collection_id_accounting"][symbol]["recorded_rows"])
        self.assertTrue(c["adjacency_is_within_epoch_only"])
        self.assertTrue(c["repeated_rows_preserved"])
        for claim in cadence.CLAIMS:
            self.assertIs(c[claim],False)

    def test_diagnostic_does_not_emit_source_identity_or_absolute_time(self):
        c = self.builder.run_campaign()["observation_cadence"]
        encoded = json.dumps(c)
        for value in ("V:42","2026-12","trade_id","source_unix","binary_sha256"):
            self.assertNotIn(value,encoded)

    def test_campaign_refuses_tampered_cadence_totals(self):
        original = cadence.Coverage.summarize
        for field in ("epochs","recorded_rows_including_repeats"):
            def mutate(c):
                result = original(c)
                result["all_rows"][field] += 1
                return result
            with self.subTest(field=field),patch.object(cadence.Coverage,"summarize",mutate):
                with self.assertRaisesRegex(ValueError,"campaign cadence coverage mismatch"):
                    self.builder.run_campaign()

    def test_final_source_pin_survives_cadence_summary(self):
        digest = self.builder.write_selection()
        path = self.builder.directory(1)/"observation.json"
        original = cadence.Coverage.summarize
        def mutate(c):
            result = original(c)
            path.write_bytes(path.read_bytes()+b" ")
            return result
        with patch.object(cadence.Coverage,"summarize",mutate):
            with self.assertRaises(ValueError):
                campaign.selected(self.builder.root,digest)


if __name__ == "__main__":
    unittest.main()
