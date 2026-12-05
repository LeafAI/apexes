"""Regression coverage for three-boundary named leadership observations."""
from copy import deepcopy
from itertools import product
import unittest

import jetstream_outage_paths as paths
import jetstream_outage_index_coverage as coverage
import review_jetstream_outage_campaign as campaign
from test_review_jetstream_outage_index import varied_receipt, change_leader

NODES = coverage.NODES


def receipt(index, stream, consumer):
    row = varied_receipt(index)
    for role, labels in (("stream", stream), ("consumer", consumer)):
        for state, label in zip((row["before"]["state"],
                                 row["after"]["recovered"],
                                 row["after"]["final"]), labels):
            change_leader(state, role, label)
    return row


class PathTests(unittest.TestCase):
    def setUp(self):
        a, b, c = NODES
        self.rows = [
            receipt(1, (a, b, a), (a, a, a)),
            receipt(2, (a, b, c), (a, a, b)),
            receipt(3, (b, c, c), (b, c, b)),
            receipt(4, (c, c, b), (b, c, b)),
        ]
        self.value = campaign.summarize(self.rows)

    def test_all_triples_classified(self):
        expected = dict.fromkeys(paths.CLASSES, 0)
        for triple in product(NODES, repeat=3):
            expected[paths.classify(*triple)] += 1
        self.assertEqual(expected, dict(zip(paths.CLASSES, (3, 6, 6, 6, 6))))

    def test_expected_classes(self):
        result = coverage.summarize(self.value)["leadership_paths"]
        self.assertEqual(result["stream"]["path_class_counts"],
                         dict(zip(paths.CLASSES, (0, 1, 1, 1, 1))))
        self.assertEqual(result["consumer"]["path_class_counts"],
                         dict(zip(paths.CLASSES, (1, 0, 1, 2, 0))))

    def test_exact_endpoint_counts(self):
        result = coverage.summarize(self.value)["leadership_paths"]["stream"]
        a, b, c = NODES
        self.assertEqual(result["final_named_leader_counts"], {a: 1, b: 1, c: 2})
        self.assertEqual(result["recovered_to_final_label_changes"], 3)
        self.assertEqual(result["before_to_final_label_changes"], 3)
        self.assertEqual(result["before_to_final_transitions"][a][a], 1)
        self.assertEqual(result["before_to_final_transitions"][a][c], 1)
        self.assertFalse(result["continuous_election_history_verified"])

    def test_repeated_paths_coalesced(self):
        result = coverage.summarize(self.value)["leadership_paths"]["consumer"]
        self.assertEqual(len(result["observed_paths"]), 3)
        self.assertEqual(result["observed_paths"][-1]["count"], 2)

    def test_permutation_independent_paths(self):
        self.assertEqual(paths.collect(self.rows, NODES),
                         paths.collect(list(reversed(self.rows)), NODES))

    def test_reject_malformed_paths(self):
        for mutate in (
            lambda rows: rows.clear(),
            lambda rows: rows.reverse(),
            lambda rows: rows.append(deepcopy(rows[0])),
            lambda rows: rows[0].update(count=True),
            lambda rows: rows[0].update(count=0),
            lambda rows: rows[0].update(count=5),
            lambda rows: rows[0].update(final="unknown"),
            lambda rows: rows[0].update(final=[]),
            lambda rows: rows[0].update(extra=1),
            lambda rows: rows[0].pop("final"),
            lambda rows: rows[0].update(before=NODES[-1]),
        ):
            value = deepcopy(self.value)
            mutate(value["leadership_paths"]["stream"])
            with self.subTest(mutate=mutate), self.assertRaises(ValueError):
                coverage.summarize(value)

    def test_reject_missing_role(self):
        value = deepcopy(self.value)
        del value["leadership_paths"]["consumer"]
        with self.assertRaises(ValueError):
            coverage.summarize(value)

    def test_reject_role_substitution(self):
        value = deepcopy(self.value)
        value["leadership_paths"]["stream"] = value["leadership_paths"]["consumer"]
        with self.assertRaises(ValueError):
            coverage.summarize(value)


if __name__ == "__main__":
    unittest.main()
