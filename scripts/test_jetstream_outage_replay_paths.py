"""Replay boundary comparisons, exact support and independent source joins."""
from copy import deepcopy
from itertools import product
import unittest

import jetstream_outage_replay_paths as paths
import jetstream_outage_index_coverage as coverage
import review_jetstream_outage_campaign as campaign
import review_jetstream_cluster_outage as receipt
import review_jetstream_qualification_index as index
import test_review_jetstream_outage_index as index_fixture
from test_jetstream_outage_campaign import distinct_receipt
from test_jetstream_outage_post_replay import cluster, v2
from test_jetstream_replay_admission import v3

NODES = paths.NODES
FIELD = "replay_path_coverage"
RELATIONS = paths.RELATIONS


def row_for(position, version=3, pre=(NODES[0], NODES[1]),
            post=(NODES[1], NODES[2], NODES[0]), initial=NODES[0],
            elapsed=100, delivery=2, dispatch=10):
    if version == 3:
        row = v3(position, initial, post[2], elapsed)
        boundary = row["after"]["post_replay"]["durable_and_stream"]
        boundary["stream"].update(cluster(post[0]))
        boundary["consumer"].update(cluster(post[1]))
    elif version == 2:
        row = v2(position, post)
    else:
        row = distinct_receipt(position)
    row["after"]["final"]["stream"].update(cluster(pre[0]))
    row["after"]["final"]["consumer"].update(cluster(pre[1]))
    row["after"]["redelivered"]["deliveries"] = delivery
    row["outage"]["signal_dispatch_ns"] = dispatch
    return row


def view(rows):
    result = campaign.summarize(rows)
    return result, result[FIELD]


def joined_cells(value):
    return [value["admission_to_post_relation_cohorts"][a][b][change]
            for a, b, change in product(RELATIONS, RELATIONS, ("unchanged", "changed"))]


def stats(values):
    return {"count": len(values), "sum": sum(values),
            "minimum": min(values, default=None), "maximum": max(values, default=None)}


class RelationTests(unittest.TestCase):
    def test_all_named_label_triples(self):
        expected = dict.fromkeys(RELATIONS, 0)
        for label, stream, durable in product(NODES, repeat=3):
            if label == stream and label == durable:
                name = "both"
            elif label == stream:
                name = "stream_only"
            elif label == durable:
                name = "durable_only"
            else:
                name = "neither"
            with self.subTest(label=label, stream=stream, durable=durable):
                self.assertEqual(paths.relation(label, stream, durable), name)
            expected[name] += 1
        self.assertEqual(expected, {"both": 3, "stream_only": 6,
                                    "durable_only": 6, "neither": 12})

    def test_all_pre_post_label_pairs_for_each_retained_role(self):
        for first, last in product(NODES, repeat=2):
            rows = [row_for(1, pre=(first, last), post=(last, first, first)),
                    row_for(2, pre=(first, last), post=(last, first, first))]
            _, result = view(rows)
            for role, a, b in (("stream", first, last),
                               ("durable_consumer", last, first)):
                with self.subTest(role=role, a=a, b=b):
                    m = result["pre_to_post_named_leader_transitions"][role]
                    self.assertEqual(m, {x: {y: 2 * int((x, y) == (a, b))
                                             for y in NODES} for x in NODES})

    def test_all_relation_and_endpoint_change_cells(self):
        # For a specified replay leader, choose retained role labels independently.
        def retained(replay, relation):
            other = next(n for n in NODES if n != replay)
            return {"both": (replay, replay), "stream_only": (replay, other),
                    "durable_only": (other, replay), "neither": (other, other)}[relation]

        for a, b, changed in product(RELATIONS, RELATIONS, (False, True)):
            initial = NODES[0]
            terminal = NODES[1] if changed else initial
            pre = retained(initial, a)
            post = (*retained(terminal, b), terminal)
            rows = [row_for(1, pre=pre, post=post, initial=initial, elapsed=0),
                    row_for(2, pre=pre, post=post, initial=initial, elapsed=17)]
            summary, result = view(rows)
            with self.subTest(a=a, b=b, changed=changed):
                change = "changed" if changed else "unchanged"
                joint = result["admission_to_post_relation_cohorts"]
                self.assertEqual(joint[a][b][change]["selected_count"], 2)
                self.assertEqual(joint[a][b][change]["creation_elapsed_ns"], stats([0, 17]))
                self.assertEqual(sum(c["selected_count"] for c in joined_cells(result)), 2)
                self.assertNotIn([a, b, change], result["unobserved_admission_to_post_cells"])
                self.assertEqual(len(result["unobserved_admission_to_post_cells"]), 31)
                self.assertEqual(coverage.summarize(summary)[FIELD], result)


class SupportTests(unittest.TestCase):
    def test_mixed_versions_keep_real_ordinals_and_denominators(self):
        rows = [row_for(1, 1), row_for(2, 3, elapsed=0),
                row_for(3, 2), row_for(4, 3, elapsed=receipt.MAX_NS)]
        summary, result = view(rows)
        self.assertEqual(result["receipt_versions_by_selection"], [1, 3, 2, 3])
        self.assertEqual([r["run"] for r in result["observations_by_selection"]], [1, 2, 3, 4])
        self.assertEqual(result["legacy_without_post_replay_count"], 1)
        self.assertEqual(result["legacy_without_admission_count"], 2)
        self.assertEqual(result["post_replay_supported_count"], 3)
        self.assertEqual(result["admission_supported_count"], 2)
        self.assertEqual(result["admission_total"]["creation_elapsed_ns"],
                         stats([0, receipt.MAX_NS]))
        for position, row in enumerate(result["observations_by_selection"], 1):
            self.assertEqual(row["post_replay"] is not None, position != 1)
            self.assertEqual(row["admission"] is not None, position in (2, 4))
        self.assertEqual(coverage.summarize(summary)[FIELD], result)

    def test_all_legacy_has_no_zero_timing_samples(self):
        summary, result = view([row_for(1, 1), row_for(2, 1)])
        self.assertEqual(result["post_replay_supported_count"], 0)
        self.assertEqual(result["admission_supported_count"], 0)
        self.assertEqual(result["admission_total"]["creation_elapsed_ns"], stats([]))
        self.assertEqual(result["post_replay_total"]["quiescent_ns"], stats([]))
        self.assertEqual(len(result["unobserved_admission_to_post_cells"]), 32)
        self.assertTrue(all(v is False for k, v in result.items() if k in paths.CLAIMS))
        self.assertEqual(coverage.summarize(summary)[FIELD], result)

    def test_v2_has_terminal_relations_but_no_admission_relations(self):
        _, result = view([row_for(1, 2), row_for(2, 2)])
        self.assertEqual(result["post_replay_total"]["selected_count"], 2)
        self.assertNotIn("creation_elapsed_ns", result["post_replay_total"])
        self.assertEqual(result["admission_total"]["selected_count"], 0)
        self.assertEqual(sum(c["selected_count"] for c in joined_cells(result)), 0)

    def test_cohort_counts_and_integer_timing_conservation(self):
        rows = [
            row_for(1, pre=(NODES[0], NODES[0]), initial=NODES[0], elapsed=0, delivery=2, dispatch=0),
            row_for(2, pre=(NODES[1], NODES[2]), initial=NODES[0], elapsed=7, delivery=20, dispatch=11),
            row_for(3, pre=(NODES[0], NODES[1]), initial=NODES[0], elapsed=17, delivery=5, dispatch=19),
            row_for(4, pre=(NODES[1], NODES[0]), initial=NODES[0], elapsed=receipt.MAX_NS,
                    delivery=2, dispatch=receipt.MAX_NS),
        ]
        _, result = view(rows)
        total = result["admission_total"]
        self.assertEqual(total["creation_elapsed_ns"], stats([0, 7, 17, receipt.MAX_NS]))
        self.assertEqual(total["signal_dispatch_ns"], stats([0, 11, 19, receipt.MAX_NS]))
        self.assertEqual(total["quiescent_ns"], stats([r["quiescent_ns"] for r in rows]))
        self.assertEqual(total["redelivery_attempt_counts"]["2"], 2)
        self.assertEqual(total["redelivery_attempt_counts"]["5"], 1)
        self.assertEqual(total["redelivery_attempt_counts"]["20"], 1)
        self.assertEqual(sum(total["redelivery_attempt_counts"].values()), 4)
        for cells in (joined_cells(result), list(result["admission_relation_cohorts"].values())):
            for key in ("quiescent_ns", "signal_dispatch_ns", "creation_elapsed_ns"):
                self.assertEqual(sum(c[key]["sum"] for c in cells), total[key]["sum"])
                self.assertEqual(sum(c[key]["count"] for c in cells), total[key]["count"])
                supported = [c[key] for c in cells if c[key]["count"]]
                self.assertEqual(min(c["minimum"] for c in supported), total[key]["minimum"])
                self.assertEqual(max(c["maximum"] for c in supported), total[key]["maximum"])
            for attempt, count in total["redelivery_attempt_counts"].items():
                self.assertEqual(sum(c["redelivery_attempt_counts"][attempt] for c in cells), count)

    def test_order_is_selection_not_execution(self):
        rows = [row_for(1, elapsed=7, delivery=20), row_for(2, elapsed=2, delivery=2)]
        _, forward = view(rows)
        _, reverse = view(rows[::-1])
        for key in forward:
            if key != "observations_by_selection":
                self.assertEqual(forward[key], reverse[key])
        self.assertEqual(reverse["observations_by_selection"][0]["delivery_count"], 2)
        self.assertFalse(reverse["continuous_election_history_verified"])


class ReconciliationTests(unittest.TestCase):
    def setUp(self):
        self.rows = [row_for(1, elapsed=0, delivery=2),
                     row_for(2, elapsed=1, delivery=3, initial=NODES[2])]
        self.summary, self.result = view(self.rows)

    def test_all_disclaimers_are_exact_false(self):
        for claim in paths.CLAIMS:
            for bad in (True, 0, None):
                tampered = deepcopy(self.summary)
                tampered[FIELD][claim] = bad
                with self.subTest(claim=claim, bad=bad), self.assertRaises(ValueError):
                    coverage.summarize(tampered)

    def test_aggregate_mutations_even_bool_aliases_refused(self):
        for mutate in (
            lambda x: x.update(admission_supported_count=True),
            lambda x: x.update(legacy_without_admission_count=False),
            lambda x: x.update(unknown=0),
            lambda x: x["post_replay_total"]["quiescent_ns"].update(count=True),
            lambda x: x["admission_total"]["creation_elapsed_ns"].update(minimum=False),
            lambda x: x["admission_total"]["redelivery_attempt_counts"].update({"2": True}),
            lambda x: x["pre_to_post_named_leader_transitions"]["stream"][NODES[0]].update({NODES[1]: False}),
            lambda x: x["unobserved_admission_to_post_cells"].pop(),
            lambda x: x["admission_relation_cohorts"]["neither"].update(selected_count=999),
            lambda x: x["observations_by_selection"][0].update(run=True),
            lambda x: x["observations_by_selection"].reverse(),
        ):
            tampered = deepcopy(self.summary)
            mutate(tampered[FIELD])
            with self.subTest(mutate=mutate), self.assertRaises(ValueError):
                coverage.summarize(tampered)

    def test_rebuilt_but_wrong_pre_label_refused_by_independent_join(self):
        for role in paths.ROLES:
            selected = deepcopy(self.result["observations_by_selection"])
            selected[0]["pre_replay"][role] = NODES[2]
            tampered = deepcopy(self.summary)
            tampered[FIELD] = paths.summarize([3, 3], selected)
            with self.subTest(role=role), self.assertRaisesRegex(ValueError, "replay path cohort mismatch"):
                coverage.summarize(tampered)

    def test_rebuilt_but_wrong_post_label_refused_by_independent_join(self):
        for role in (*paths.ROLES, "replay_consumer"):
            selected = deepcopy(self.result["observations_by_selection"])
            current = selected[0]["post_replay"][role]
            selected[0]["post_replay"][role] = next(n for n in NODES if n != current)
            tampered = deepcopy(self.summary)
            tampered[FIELD] = paths.summarize([3, 3], selected)
            with self.subTest(role=role), self.assertRaisesRegex(ValueError, "replay path cohort mismatch"):
                coverage.summarize(tampered)

    def test_rebuilt_wrong_admission_timing_and_delivery_refused(self):
        for key, value in (("creation_elapsed_ns", 99), ("leader", NODES[1])):
            selected = deepcopy(self.result["observations_by_selection"])
            selected[0]["admission"][key] = value
            tampered = deepcopy(self.summary)
            tampered[FIELD] = paths.summarize([3, 3], selected)
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "replay path cohort mismatch"):
                coverage.summarize(tampered)
        for key in ("delivery_count", "quiescent_ns", "signal_dispatch_ns"):
            selected = deepcopy(self.result["observations_by_selection"])
            selected[0][key] += 1
            tampered = deepcopy(self.summary)
            tampered[FIELD] = paths.summarize([3, 3], selected)
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "replay path cohort mismatch"):
                coverage.summarize(tampered)

    def test_bad_versions_and_row_inventories(self):
        selected = self.result["observations_by_selection"]
        for versions, rows in (([True, 3], selected), ([4, 3], selected),
                               ([1, 3], selected), ([2, 3], selected),
                               ([3, 3], selected[:1]), ([3, 3], selected[::-1])):
            with self.subTest(versions=versions), self.assertRaises(ValueError):
                paths.summarize(versions, rows)

    def test_missing_v3_admission_or_v2_post_is_not_empty_cohort(self):
        for key in ("admission", "post_replay"):
            rows = deepcopy(self.result["observations_by_selection"])
            rows[0][key] = None
            with self.subTest(key=key), self.assertRaises(ValueError):
                paths.summarize([3, 3], rows)

    def test_malformed_exact_labels_and_duration_bounds(self):
        for mutate in (
            lambda row: row["pre_replay"].update(stream="other"),
            lambda row: row["post_replay"].update(replay_consumer=True),
            lambda row: row["admission"].update(creation_elapsed_ns=-1),
            lambda row: row["admission"].update(creation_elapsed_ns=True),
            lambda row: row["admission"].update(creation_elapsed_ns=receipt.MAX_NS + 1),
            lambda row: row.update(delivery_count=21),
            lambda row: row.update(signal_dispatch_ns=True),
            lambda row: row.update(quiescent_ns=0),
        ):
            rows = deepcopy(self.result["observations_by_selection"])
            mutate(rows[0])
            with self.subTest(mutate=mutate), self.assertRaises(ValueError):
                paths.summarize([3, 3], rows)


class PinnedSelectionTests(unittest.TestCase):
    def test_selected_index_rebuilds_mixed_version_cohorts(self):
        fixture = index_fixture.V2Tests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.rows = [row_for(1, 3, elapsed=0), row_for(2, 2)]
        result = fixture.read()
        value = result["recorded_coverage"]["outage_campaign"][FIELD]
        self.assertEqual(value, paths.collect(fixture.rows))
        self.assertFalse(result["deployment_authorized"])
        expected = fixture.publish()
        path = fixture.directory / "run-1.json"
        path.write_bytes(path.read_bytes() + b" ")
        with self.assertRaises(ValueError):
            index.selected(fixture.root, expected)


if __name__ == "__main__":
    unittest.main()
