"""Deterministic retained depth book and paired closure regressions."""
from copy import deepcopy
from fractions import Fraction
import io
import json
import unittest
from unittest.mock import patch

import review_depth_book as book
import review_depth_journal as journal
import qualify_paired_depth as paired
import test_review_depth_journal as fixtures
from test_review_depth_journal import fixture, serialize


def row(price, quantity):
    return {"price": str(price), "quantity": str(quantity)}


def rational(n, d=1):
    return {"numerator": str(n), "denominator": str(d)}


def populate(market, rows, selection, bundle):
    events = [item["Depth"] for item in bundle["events"]]
    events[1].update(bids=[row(100, 2), row(99, 4)], asks=[row(101, 3), row(102, 4)])
    events[2].update(bids=[row(100, 0), row(99, 5), row(98, 0)], asks=[row(101, 3)])
    events[3].update(bids=[row("100.5", 6)], asks=[row(101, 0), row(102, 4)])
    events[6].update(bids=[row(90, 1)], asks=[row(110, 2)])
    events[7].update(bids=[row(90, 2)], asks=[row(109, 1)])


def populated(market="spot"):
    rows, selection, bundle = fixture(market)
    populate(market, rows, selection, bundle)
    return rows, selection, bundle


class SideTests(unittest.TestCase):
    def test_snapshot_delta_and_zero_delete(self):
        side = book.Side("bids")
        side.apply([row(100, 2), row(99, 1)], True)
        self.assertEqual(side.best(), (100, 2))
        side.apply([row(100, 0), row(99, 3), row(98, 0)], False)
        self.assertEqual(side.best(), (99, 3))
        side.apply([row(100, 4), row(99, 3)], False)
        self.assertEqual(side.best(), (100, 4))
        self.assertEqual(dict(side.changes), {"inserted": 3, "deleted": 1,
            "replaced": 1, "absent_delete": 1, "unchanged": 1})
        side.apply([row(70, 3)], True)
        self.assertEqual(side.values, {70: 3})
        side.clear()
        with self.assertRaises(ValueError):
            side.best()

    def test_heap_compaction_after_repeated_reinsert(self):
        side = book.Side("asks")
        side.apply([row(1, 1), row(2, 1)], True)
        for _ in range(300):
            side.apply([row(2, 0)], False)
            side.apply([row(2, 2)], False)
        self.assertLessEqual(len(side.heap), 2*len(side.values)+64)
        self.assertEqual(side.best(), (1, 1))
        side.apply([row(1, 0)], False)
        self.assertEqual(side.best(), (2, 2))

    def test_exact_numeric_and_order_contract(self):
        valid = [row("1.000", "0.000"), row("1.001", "0.00001")]
        self.assertEqual(list(book.levels(valid, "asks", False)),
                         [(Fraction(1), Fraction(0)), (Fraction(1001, 1000), Fraction(1, 100000))])
        for bad in ([row(0, 1)], [row(-1, 1)], [row(1, -1)],
                    [row(1, 1), row("1.00", 2)], [row(2, 1), row(1, 2)],
                    [{"price": True, "quantity": "1"}],
                    [row("NaN", 1)], [row("1e-5", 1)],
                    [row("79228162514264337593543950336", 1)],
                    [row(1, "0."+"1"*29)], [dict(row(1, 1), extra=1)],
                    [{"price": "1"}]):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                list(book.levels(bad, "asks", False))
        with self.assertRaises(ValueError):
            list(book.levels([row(1, 0)], "asks", True))

    def test_active_and_input_side_limits(self):
        side = book.Side("asks")
        with patch.object(book, "MAX_SNAPSHOT_LEVELS", 1), self.assertRaises(ValueError):
            side.apply([row(1, 1), row(2, 1)], True)
        side.apply([row(1, 1)], True)
        with patch.object(book, "MAX_BOOK_LEVELS", 1), self.assertRaises(ValueError):
            side.apply([row(2, 1)], False)
        with patch.object(book, "MAX_EVENT_LEVELS", 1), self.assertRaises(ValueError):
            list(book.levels([row(1, 1), row(2, 1)], "asks", False))


class ReconstructionTests(unittest.TestCase):
    def test_two_markets_and_exact_segment_statistics(self):
        for market in paired.MARKETS:
            rows, selection, bundle = populated(market)
            original = deepcopy(bundle)
            result = book.inspect(bundle, serialize(rows), selection)
            self.assertEqual(bundle, original)
            self.assertEqual(result["event_count"], 9)
            value = result["book"]
            self.assertEqual((value["snapshots"], value["increments"], value["invalidations"]), (2, 3, 4))
            self.assertEqual(value["normalized_level_rows"], 15)
            self.assertEqual(value["level_operations"]["bids"],
                             {"inserted": 4, "replaced": 2, "unchanged": 0, "deleted": 1, "absent_delete": 1})
            self.assertEqual(value["level_operations"]["asks"],
                             {"inserted": 4, "replaced": 0, "unchanged": 2, "deleted": 1, "absent_delete": 0})
            first, second = value["segments"]
            self.assertEqual(first["minimum_spread"], rational(1))
            self.assertEqual(first["maximum_spread"], rational(2))
            self.assertEqual(first["last_top"]["bids"], {"price": rational(201, 2), "quantity": rational(6)})
            self.assertEqual(first["best_price_changes"], {"bids": 2, "asks": 1})
            self.assertEqual(first["best_level_changes"], {"bids": 2, "asks": 1})
            self.assertEqual(first["minimum_levels"], {"bids": 1, "asks": 1})
            self.assertEqual(first["maximum_levels"], {"bids": 2, "asks": 2})
            self.assertEqual(first["recorded_observation_span_ns"], 2)
            self.assertEqual(first["largest_within_segment_observation_gap_ns"], 1)
            self.assertEqual(second["last_top"]["bids"]["price"], rational(90))
            self.assertEqual(second["best_price_changes"], {"bids": 0, "asks": 1})
            self.assertEqual(second["best_level_changes"], {"bids": 1, "asks": 1})
            self.assertEqual(second["minimum_spread"], rational(19))

    def test_empty_side_crossed_snapshot_and_crossed_delta(self):
        for index, side, levels in (
            (1, "bids", []), (1, "asks", [row(100, 1)]),
            (2, "bids", [row(101, 1)]),
            (2, "bids", [row(100, 0), row(99, 0)]),
            (2, "asks", [row(101, 0), row(102, 0)]),
        ):
            rows, selection, bundle = populated()
            bundle["events"][index]["Depth"][side] = levels
            journal.inspect(bundle, serialize(rows), selection)
            with self.subTest(index=index, side=side, levels=levels), self.assertRaises(ValueError):
                book.inspect(bundle, serialize(rows), selection)

    def test_duplicate_equivalent_prices_and_zero_snapshot(self):
        for index, levels in ((1, [row(100, 1), row("100.0", 2)]),
                              (1, [row(100, 0)]), (2, [row(99, 2), row(100, 1)])):
            rows, selection, bundle = populated()
            bundle["events"][index]["Depth"]["bids"] = levels
            with self.subTest(index=index, levels=levels), self.assertRaises(ValueError):
                book.inspect(bundle, serialize(rows), selection)

    def test_delta_only_change_is_absolute_not_additive(self):
        rows, selection, bundle = populated()
        bundle["events"][3]["Depth"]["bids"] = [row(99, 2)]
        result = book.inspect(bundle, serialize(rows), selection)
        self.assertEqual(result["book"]["segments"][0]["last_top"]["bids"]["quantity"], rational(2))

    def test_apply_both_sides_before_checking_cross(self):
        rows, selection, bundle = populated()
        bundle["events"][2]["Depth"].update(bids=[row(102, 1)],
                                              asks=[row(101, 0), row(102, 0), row(103, 1)])
        bundle["events"][3]["Depth"].update(bids=[], asks=[])
        result = book.inspect(bundle, serialize(rows), selection)
        self.assertEqual(result["book"]["segments"][0]["last_top"]["asks"]["price"], rational(103))

    def test_no_fabricated_intersegment_gap(self):
        rows, selection, bundle = populated()
        result = book.inspect(bundle, serialize(rows), selection)["book"]
        self.assertEqual([s["recorded_observation_span_ns"] for s in result["segments"]], [2, 1])
        self.assertEqual([s["largest_within_segment_observation_gap_ns"] for s in result["segments"]], [1, 1])

    def test_native_links_and_accounting_not_bypassed(self):
        rows, selection, bundle = populated()
        bundle["events"][2]["Depth"]["source_range"]["first"] = 13
        with self.assertRaises(ValueError):
            book.inspect(bundle, serialize(rows), selection)
        rows, selection, bundle = populated()
        rows[1]["invalidations"] = 0
        with self.assertRaises(ValueError):
            book.inspect(bundle, serialize(rows), selection)

    def test_bounded_total_work(self):
        _, selection, bundle = populated()
        for key, limit in (("MAX_EVENTS", 8), ("MAX_TOTAL_LEVELS", 14)):
            with self.subTest(key=key), patch.object(book, key, limit), self.assertRaises(ValueError):
                book.reconstruct(bundle["events"], selection)


class SelectedPairTests(unittest.TestCase):
    def setUp(self):
        # Reuse the original selected-pair builder without inheriting its tests.
        self.builder = fixtures.PairedTests()
        self.builder.setUp()
        self.addCleanup(self.builder.doCleanups)
        self.builder.build(populate)

    def verify(self):
        return book.verify(self.builder.root, self.builder.selected)

    def test_selected_pair_and_claim_ceiling(self):
        result = self.verify()
        self.assertEqual(result, self.verify())
        self.assertEqual(result["kind"], "paired_depth_book_reconstruction_review")
        self.assertEqual([m["market"] for m in result["markets"]], list(paired.MARKETS))
        for flag in ("selected_artifact_bytes_verified", "journal_accounting_verified",
                     "recorded_segmentation_verified", "normalized_book_contract_verified",
                     "retained_level_reconstruction_performed"):
            self.assertIs(result[flag], True)
        for flag in ("batch_payload_hashes_recomputed", "replay_executed",
                     "upstream_completeness_verified", "independently_attested", "deployment_authorized",
                     "original_exchange_frames_verified", "exchange_tick_and_lot_alignment_verified",
                     "execution_replay_equivalence_verified", "continuous_market_coverage_verified"):
            self.assertIs(result[flag], False)

    def test_rehashed_malformed_book_rejected(self):
        def mutate(market, rows, selection, bundle):
            populate(market, rows, selection, bundle)
            if market == "usd_m_perpetual":
                bundle["events"][2]["Depth"]["bids"] = [row(101, 1)]
        self.builder.build(mutate)
        journal.verify(self.builder.root, self.builder.selected)
        with self.assertRaises(ValueError):
            self.verify()

    def test_both_market_closures_pinned_through_reconstruction(self):
        actual = book.inspect
        def mutate(bundle, raw, selection):
            result = actual(bundle, raw, selection)
            if selection["market"] == "usd_m_perpetual":
                path = self.builder.root/"spot"/"qualified.json"
                alternate = self.builder.root/"replacement"
                alternate.write_bytes(path.read_bytes())
                alternate.replace(path)
            return result
        with patch.object(book, "inspect", side_effect=mutate), self.assertRaises(ValueError):
            self.verify()

    def test_cli_fail_closed_and_redacted(self):
        args = [str(self.builder.root), "--sha256", self.builder.selected]
        with patch("sys.stdout", new_callable=io.StringIO) as output:
            self.assertEqual(book.main(args), 0)
            self.assertEqual(json.loads(output.getvalue()), self.verify())
        args[-1] = "0"*64
        with patch("sys.stdout", new_callable=io.StringIO) as output, patch("sys.stderr", new_callable=io.StringIO) as errors:
            self.assertEqual(book.main(args), 1)
            self.assertEqual(output.getvalue(), "")
            self.assertNotIn(str(self.builder.root), errors.getvalue())


if __name__ == "__main__":
    unittest.main()
