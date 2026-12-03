"""Fail-closed qualification checks without requiring a running database."""
import os
from pathlib import Path
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import qualify_strategy_timer_recovery as recovery


class QualificationTests(unittest.TestCase):
    def test_environment_replaces_database_selection_with_private_socket(self):
        with patch.dict(os.environ, {recovery.TEST_DATABASE: "postgres://unrelated"}):
            env = recovery.test_environment(Path("/tmp/apx-r-test/recovery-sock"))
        url = urlsplit(env[recovery.TEST_DATABASE])
        self.assertEqual(url.username, "qualification")
        self.assertEqual(url.path, "/postgres")
        self.assertEqual(parse_qs(url.query), {"host": ["/tmp/apx-r-test/recovery-sock"]})
        self.assertEqual(env["RUSTFLAGS"], "-D warnings")
        self.assertEqual(env[recovery.EMS_TEST_DATABASE], env[recovery.TEST_DATABASE])

    def test_transport_matrix_is_explicit_and_disjoint(self):
        self.assertEqual(len(recovery.TRANSPORT_TESTS), 4)
        self.assertEqual(len(set(recovery.TRANSPORT_TESTS)), 4)
        self.assertFalse(set(recovery.TESTS) & set(recovery.TRANSPORT_TESTS))
        self.assertTrue(all(name.startswith("strategy_recovery::coherent::") for name in recovery.TRANSPORT_TESTS))

    def test_all_suites_are_disjoint_and_selected_exactly(self):
        suites = (recovery.TESTS, recovery.TRANSPORT_TESTS,
                  recovery.SCHEMA_GUARD_TESTS, recovery.CANCELLATION_TESTS,
                  recovery.CONCURRENCY_TESTS, recovery.LIFECYCLE_TESTS, recovery.DISPATCH_TESTS)
        all_tests = sum(suites, ())
        self.assertEqual([len(s) for s in suites], [6, 4, 2, 4, 4, 10, 2])
        self.assertEqual(len(all_tests), len(set(all_tests)))
        for name, expected in zip(("timer", "transport", "schema-guard", "cancellation", "concurrency", "lifecycle", "dispatch", "all"),
                                  suites + (all_tests,)):
            with self.subTest(suite=name), patch("sys.argv", ["qualify", "--pg-bindir", "/tmp", "--suite", name]), patch.object(recovery, "qualify") as qualify:
                recovery.main()
                qualify.assert_called_once_with(Path("/tmp").resolve(), expected)

    def test_target_routes_only_known_exact_cases(self):
        for name in recovery.DISPATCH_TESTS:
            self.assertEqual(recovery.test_target(name), ("apexes-ems", "live_postgres"))
        for name in recovery.LIFECYCLE_TESTS:
            self.assertEqual(recovery.test_target(name), ("apexes-live-trading", "live_trading_integration"))
        with self.assertRaises(ValueError):
            recovery.test_target("unknown_test")

    def test_invalid_suite_refused_before_cluster_provisioning(self):
        known = recovery.DISPATCH_TESTS[0]
        for cases in ((), (known, known), (known, "unknown_test")):
            with self.subTest(cases=cases), patch.object(recovery.os, "geteuid", return_value=1000), patch.object(recovery, "Cluster") as cluster:
                with self.assertRaises(ValueError):
                    recovery.qualify(Path("/tmp"), cases)
                cluster.assert_not_called()

    def test_exact_pass_required_not_empty_success_or_wrong_test(self):
        name = recovery.TESTS[0]
        summary = "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured;\n"
        output = f"test {name} ... ok\n" + summary
        recovery.require_exact_pass(output, name, 0)
        for text, code in [
            (output, 1),
            (summary, 0),
            (f"test {recovery.TESTS[1]} ... ok\n" + summary, 0),
            (output.replace("1 passed", "0 passed"), 0),
            (output.replace("0 ignored", "1 ignored"), 0),
            (output.replace("... ok", "... FAILED"), 0),
            (output + summary, 0),
            (output + f"test {name} ... ok\n", 0),
            (output + "test extra ... FAILED\n", 0),
        ]:
            with self.subTest(text=text, code=code):
                with self.assertRaises(RuntimeError):
                    recovery.require_exact_pass(text, name, code)


if __name__ == "__main__":
    unittest.main()
