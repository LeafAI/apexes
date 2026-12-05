"""Adversarial coverage for receipt-local outage observations and index binding."""
from copy import deepcopy
from itertools import product
import json
import unittest

import jetstream_outage_index_coverage as coverage
import jetstream_outage_observations as observations
import jetstream_outage_paths as paths
import review_jetstream_outage_campaign as campaign
import review_jetstream_qualification_index as index
import review_jetstream_baseline_closure as closure
from test_jetstream_outage_paths import receipt
import test_review_jetstream_outage_index as fixtures

NODES = coverage.NODES


def fixture():
    a, b, c = NODES
    return [
        receipt(1, (a, b, a), (a, b, c)),
        receipt(2, (b, b, c), (a, b, c)),
        receipt(3, (a, b, a), (c, b, a)),
        receipt(4, (c, a, b), (c, a, b)),
    ]


def summarize(rows):
    return coverage.summarize(campaign.summarize(rows))["receipt_local_coverage"]


class ObservationTests(unittest.TestCase):
    def setUp(self):
        self.rows = fixture()
        self.review = campaign.summarize(self.rows)

    def test_preserves_receipt_local_data(self):
        self.assertEqual(observations.collect(self.rows),
                         self.review["receipt_local_observations"])
        result = summarize(self.rows)
        self.assertEqual(result["observations_by_selection"],
                         self.review["receipt_local_observations"])
        for selected, raw in zip(result["observations_by_selection"], self.rows):
            self.assertEqual(selected["delivery_count"], raw["after"]["redelivered"]["deliveries"])
            self.assertEqual(selected["quiescent_ns"], raw["quiescent_ns"])
            self.assertEqual(selected["signal_dispatch_ns"], raw["outage"]["signal_dispatch_ns"])
        for key in ("selection_is_execution_order", "continuous_election_history_verified",
                    "delivery_causally_attributed_to_leadership"):
            self.assertIs(result[key], False)

    def test_joint_boundary_pairs(self):
        a, b, c = NODES
        result = summarize(self.rows)
        self.assertEqual(result["same_named_leader_counts"],
                         dict(zip(paths.STAGES, (2, 4, 3))))
        matrices = result["stream_consumer_named_leader_pairs"]
        self.assertEqual(matrices["before"][a][c], 1)
        self.assertEqual(matrices["recovered"][b][b], 3)
        self.assertEqual(matrices["final"][a][c], 1)
        for matrix in matrices.values():
            self.assertEqual(sum(sum(row.values()) for row in matrix.values()), 4)
        self.assertIn([a, b], result["unobserved_named_leader_pairs_by_boundary"]["final"])
        self.assertNotIn([a, c], result["unobserved_named_leader_pairs_by_boundary"]["final"])

    def test_joint_path_classes(self):
        counts = summarize(self.rows)["path_class_pairs"]
        self.assertEqual(counts["returned_to_initial"]["three_distinct"], 2)
        self.assertEqual(counts["final_change_only"]["three_distinct"], 1)
        self.assertEqual(counts["three_distinct"]["three_distinct"], 1)
        self.assertEqual(sum(sum(row.values()) for row in counts.values()), 4)

    def test_agreement_patterns(self):
        rows = summarize(self.rows)["agreement_patterns"]
        counts = {tuple(row["same_named_leader"][s] for s in paths.STAGES): row["count"]
                  for row in rows}
        self.assertEqual(counts, {(True, True, False): 1, (False, True, True): 2,
                                  (True, True, True): 1})

    def test_pairing_not_derivable_from_marginal_paths(self):
        alternate = deepcopy(self.rows)
        for state_a, state_b in zip(
            (alternate[0]["before"]["state"], alternate[0]["after"]["recovered"],
             alternate[0]["after"]["final"]),
            (alternate[3]["before"]["state"], alternate[3]["after"]["recovered"],
             alternate[3]["after"]["final"]),
        ):
            state_a["consumer"], state_b["consumer"] = state_b["consumer"], state_a["consumer"]
        self.assertEqual(paths.collect(self.rows, NODES), paths.collect(alternate, NODES))
        self.assertNotEqual(summarize(self.rows)["stream_consumer_named_leader_pairs"],
                            summarize(alternate)["stream_consumer_named_leader_pairs"])

    def test_selection_reordering_preserves_aggregate_pairing(self):
        before, after = summarize(self.rows), summarize(list(reversed(self.rows)))
        self.assertNotEqual(before.pop("observations_by_selection"),
                            after.pop("observations_by_selection"))
        self.assertEqual(before, after)

    def test_single_boundary_pair_exhaustive(self):
        for stream, consumer in product(NODES, repeat=2):
            matrix = observations.boundary_pairs([
                {"stream": (stream,), "consumer": (consumer,)}], NODES, 0)
            self.assertEqual(matrix[stream][consumer], 1)
            self.assertEqual(sum(sum(row.values()) for row in matrix.values()), 1)

    def test_reject_invalid_inventory(self):
        for value in (None, {}, [], self.review["receipt_local_observations"][:-1]):
            altered = deepcopy(self.review)
            altered["receipt_local_observations"] = value
            with self.subTest(value=value), self.assertRaises(ValueError):
                coverage.summarize(altered)

    def test_reject_invalid_selected_run(self):
        for invalid in (True, 0, 2, "1", 1.0):
            altered = deepcopy(self.review)
            altered["receipt_local_observations"][0]["run"] = invalid
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                coverage.summarize(altered)

    def test_refuse_malformed_observation_fields(self):
        for change in (lambda row: row.pop("delivery_count"),
                       lambda row: row.update(extra=True),
                       lambda row: row.update(stream=[]),
                       lambda row: row["consumer"].pop("final"),
                       lambda row: row["stream"].update(extra="node-0"),
                       lambda row: row["stream"].update(final=True),
                       lambda row: row["consumer"].update(before="unknown")):
            altered = deepcopy(self.review)
            change(altered["receipt_local_observations"][0])
            with self.subTest(change=change), self.assertRaises(ValueError):
                coverage.summarize(altered)

    def test_refuse_inconsistent_marginal(self):
        altered = deepcopy(self.review)
        altered["receipt_local_observations"][0]["stream"]["final"] = NODES[1]
        with self.assertRaisesRegex(ValueError, "path accounting"):
            coverage.summarize(altered)

    def test_refuse_invalid_measurements(self):
        for key, invalid in (("delivery_count", True), ("delivery_count", 1),
                             ("delivery_count", 21), ("quiescent_ns", 0),
                             ("quiescent_ns", coverage.campaign.outage.MAX_NS + 1),
                             ("signal_dispatch_ns", -1), ("signal_dispatch_ns", False)):
            altered = deepcopy(self.review)
            altered["receipt_local_observations"][0][key] = invalid
            with self.subTest(key=key, invalid=invalid), self.assertRaises(ValueError):
                coverage.summarize(altered)

    def test_refuse_inconsistent_delivery_order(self):
        altered = deepcopy(self.review)
        altered["receipt_local_observations"][0]["delivery_count"] = 3
        with self.assertRaisesRegex(ValueError, "delivery accounting"):
            coverage.summarize(altered)

    def test_refuse_inconsistent_extrema(self):
        for key, phrase in (("minimum_quiescent_ns", "minimum quiescence"),
                            ("maximum_signal_dispatch_ns", "maximum dispatch")):
            altered = deepcopy(self.review)
            altered[key] += 1
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, phrase):
                coverage.summarize(altered)

    def test_coverage_gap_inventory_includes_final_and_joint_pairs(self):
        result = coverage.summarize(self.review)
        for stage in paths.STAGES:
            self.assertIn(stage + "_stream_consumer_named_pairs_missing",
                          result["selected_contract_coverage_gaps"])
        self.assertNotIn("consumer_final_named_labels_missing", result["selected_contract_coverage_gaps"])
        a, b, c = NODES
        limited = campaign.summarize([receipt(1, (a, b, a), (b, c, c)),
                                      receipt(2, (b, c, a), (c, b, c))])
        gaps = coverage.summarize(limited)["selected_contract_coverage_gaps"]
        self.assertIn("consumer_final_named_labels_missing", gaps)
        self.assertIn("stream_final_named_labels_missing", gaps)


class IntegrationTests(unittest.TestCase):
    def test_index_preserves_receipt_binding_and_redacted_summary(self):
        builder = fixtures.V2Tests()
        builder.setUp()
        self.addCleanup(builder.doCleanups)
        rows = fixture()
        expected = fixtures.enable_v2(builder.root, rows)
        result = index.selected(builder.root, expected)
        actual = result["recorded_coverage"]["outage_campaign"]["receipt_local_coverage"]
        self.assertEqual(actual, summarize(rows))
        for selected, observation in zip(result["selected_outage_receipts"],
                                         actual["observations_by_selection"]):
            self.assertEqual(selected["run"], observation["run"])
        serialized = json.dumps(actual)
        self.assertNotIn("server_id", serialized)
        self.assertNotIn("broker_address", serialized)

    def test_closure_preserves_exact_index_observations(self):
        builder = fixtures.ClosureV2Tests()
        builder.setUp()
        self.addCleanup(builder.doCleanups)
        expected = builder.publish()
        result = closure.selected(builder.root, expected)
        nested = result["recovery"]["recorded_coverage"]["outage_campaign"]
        self.assertEqual(nested, index.selected(builder.root / "qualification",
                         builder.builder.manifest["qualification_sha256"])["recorded_coverage"]["outage_campaign"])


if __name__ == "__main__":
    unittest.main()
