"""Synthetic cross-component shadow lifecycle regressions."""
import copy
import json
from pathlib import Path
import tempfile
import unittest

import canary_artifacts as artifacts
import canary_release as policy
import canary_routing as routing
import qualify_canary_lifecycle as lifecycle


class LifecycleTests(unittest.TestCase):
    def test_complete_lifecycle_uses_real_loopback_collector(self):
        result = lifecycle.qualify()
        steps = result["steps"]
        self.assertEqual([step["generation"] for step in steps], list(range(6)))
        self.assertEqual([step["step"] for step in steps],
                         ["genesis", "first-stage", "aborted", "second-stage", "promoted", "rolled-back"])
        self.assertEqual([step["candidate_count"] for step in steps], [0, 104, 0, 104, 0, 0])
        self.assertEqual(steps[1]["assignments_sha256"], steps[3]["assignments_sha256"])
        self.assertEqual(steps[0]["assignments_sha256"], steps[2]["assignments_sha256"])
        self.assertEqual(steps[0]["assignments_sha256"], steps[5]["assignments_sha256"])
        self.assertNotEqual(steps[0]["assignments_sha256"], steps[4]["assignments_sha256"])
        self.assertEqual(steps[4]["previous_release_id"], steps[0]["stable_release_id"])
        self.assertEqual(steps[4]["stable_release_id"], steps[1]["candidate_release_id"])
        self.assertEqual(steps[5]["stable_release_id"], steps[0]["stable_release_id"])
        self.assertEqual(len(set(step["policy_state_sha256"] for step in steps)), 6)
        self.assertEqual(len(set(step["manifest_sha256"] for step in steps)), 6)
        self.assertEqual([item["samples"] for item in result["health_windows"]], [121, 121])
        self.assertEqual([item["errors"] for item in result["health_windows"]], [1, 0])
        self.assertEqual(result["refusals"], [
            "stale-manifest", "artifact-mismatch", "unhealthy-promotion", "aborted-manifest",
            "prior-generation-health", "same-reviewer", "wrong-rollback-target",
            "stale-new-operation", "operation-identity-conflict",
        ])
        for key in ("historical_retry_preserved_rollback", "virtual_sampling_clock", "real_loopback_http"):
            self.assertIs(result[key], True)
        for key in ("runtime_deployment_qualified", "execution_authorized", "deployment_authorized"):
            self.assertIs(result[key], False)
        self.assertNotIn(lifecycle.TOKEN, json.dumps(result))


class SelectionTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.drill = lifecycle.Drill(Path(directory.name))
        self.drill.stage(0, lifecycle.START, "stage")
        self.state = self.drill.current()
        self.sha = lifecycle.state_digest(self.state)
        self.artifacts = artifacts.verify_snapshot(
            self.drill.database, self.drill.stable, self.drill.release_root, self.sha)
        self.manifest = {"schema_version": 1, "generation": 1, "policy_state_sha256": self.sha,
                         "workloads": list(lifecycle.WORKLOADS), "shadow_only": True}
        self.assignment = routing.assign(self.state, self.manifest)

    def verify(self, artifact_receipt=None, assignment=None):
        return lifecycle.verify_selection(
            self.state, self.artifacts if artifact_receipt is None else artifact_receipt,
            self.assignment if assignment is None else assignment)

    def test_selected_bytes_and_independent_cohort_reference(self):
        self.assertEqual(self.verify(), 104)

    def test_stale_policy_or_authority_escalation_refused(self):
        for key, value in (("generation", 2), ("policy_state_sha256", "0"*64),
                           ("deployment_authorized", True), ("artifact_bytes_verified", False)):
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.verify(artifact_receipt=dict(self.artifacts, **{key: value}))
        for key in ("execution_authorized", "deployment_authorized"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.verify(assignment=dict(self.assignment, **{key: True}))

    def test_wrong_artifact_role_and_hash_refused(self):
        for mutate in (
            lambda selections: selections.update(candidate=None),
            lambda selections: selections.update(previous=selections["stable"]),
            lambda selections: selections["stable"]["artifact"].update(sha256="0"*64),
            lambda selections: selections["candidate"].update(release_id="0"*64),
        ):
            changed = copy.deepcopy(self.artifacts)
            mutate(changed["selections"])
            with self.assertRaises((ValueError, TypeError)):
                self.verify(artifact_receipt=changed)

    def test_wrong_assignment_refused_even_after_recomputing_commitment(self):
        changed = copy.deepcopy(self.assignment)
        row = changed["assignments"][0]
        role = "candidate" if row["role"] == "stable" else "stable"
        row.update(role=role, release_id=policy.identity(self.state[role]))
        changed["assignments_sha256"] = lifecycle.state_digest(changed["assignments"])
        with self.assertRaisesRegex(ValueError, "incorrect workload assignment"):
            self.verify(assignment=changed)

    def test_missing_or_reordered_workloads_and_counts_refused(self):
        for change in (lambda rows: rows.pop(), lambda rows: rows.reverse(),
                       lambda rows: rows[0].update(workload_id=rows[1]["workload_id"])):
            changed = copy.deepcopy(self.assignment)
            change(changed["assignments"])
            changed["assignments_sha256"] = lifecycle.state_digest(changed["assignments"])
            with self.assertRaises(ValueError):
                self.verify(assignment=changed)
        with self.assertRaises(ValueError):
            self.verify(assignment=dict(self.assignment, candidate_count=105))

    def test_refusal_must_not_modify_journal_or_accept_unexpected_reason(self):
        with self.assertRaisesRegex(ValueError, "expected refusal"):
            self.drill.refuse("missing", lambda: None, "wrong")
        def unexpected():
            raise ValueError("different")
        with self.assertRaisesRegex(ValueError, "unexpected refusal reason"):
            self.drill.refuse("wrong", unexpected, "expected")
        self.assertEqual(self.drill.refusals, [])


class HealthFixtureTests(unittest.TestCase):
    def test_strict_fixture_request_contract(self):
        for path, auth, accept in (
            ("/wrong", "Bearer " + lifecycle.TOKEN, "application/json"),
            ("/canary/healthz", "wrong", "application/json"),
            ("/canary/healthz", "Bearer " + lifecycle.TOKEN, "text/plain"),
        ):
            fixture = lifecycle.Fixture(healthy=True)
            self.assertEqual(fixture.observe(path, auth, accept), (403, {}))
            with self.assertRaises(ValueError):
                fixture.finish(0)

    def test_virtual_clock_does_not_claim_real_elapsed_window(self):
        clock = lifecycle.VirtualClock(lifecycle.START)
        for _ in range(120):
            clock.sleep(0.25)
        self.assertEqual(clock.monotonic(), 30)
        self.assertEqual(clock.time(), lifecycle.START+30)
        with self.assertRaises(ValueError):
            clock.sleep(1)
        with self.assertRaises(ValueError):
            clock.sleep(-1)


if __name__ == "__main__":
    unittest.main()
