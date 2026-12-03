import json
import unittest
import probe_eastmoney_quotes as probe


def body(scope, stamp=1000, **overrides):
    data = {"f19": 1, "f20": 2, "f39": 3, "f40": 4, "f43": 102, "f44": 104, "f45": 99, "f46": 101, "f57": scope.split(".")[1], "f59": 2, "f60": 100, "f86": stamp, "f107": 0}
    data.update(overrides)
    return json.dumps({"rc": 0, "data": data}).encode()


class ProbeTests(unittest.TestCase):
    def test_scope_age_and_schema(self):
        scope = probe.SCOPES[0]
        self.assertEqual(probe.parse(body(scope), scope, 1001)["f19"], 1)
        for invalid in (body(scope, f57="000001"), body(scope, stamp=900), body(scope, stamp=1007), body(scope, f19=None), body(scope, f59=True), body(scope, f43=200), b'{"rc":0,"rc":0}', b'x' * (probe.MAX_BODY + 1)):
            with self.subTest(invalid=invalid[:100]), self.assertRaises(ValueError):
                probe.parse(invalid, scope, 1000)

    def test_two_scopes_cadence_and_evidence(self):
        calls, sleeps, records = [], [], []
        def fetch(scope):
            calls.append(scope)
            return body(scope, stamp=1000 + len(calls))
        self.assertTrue(probe.run(2, fetch, sleeps.append, lambda: 1010, lambda: 0, records.append))
        self.assertEqual(calls, [probe.SCOPES[0]] * 2 + [probe.SCOPES[1]] * 2)
        self.assertEqual(sleeps, [5, 5, 5])
        self.assertEqual(records[-1], {"both_scopes_observed": True, "market_event_qualified": False, "reconnect_qualified": False})

    def test_duplicate_or_failure_not_qualified(self):
        for fault in (False, True):
            records, calls = [], []
            def fetch(scope):
                calls.append(scope)
                if fault and scope == probe.SCOPES[0]:
                    raise OSError("unavailable")
                return body(scope)
            self.assertFalse(probe.run(2, fetch, lambda _: None, lambda: 1001, lambda: 0, records.append))
            self.assertIn(probe.SCOPES[1], calls)
            self.assertFalse(records[-1]["both_scopes_observed"])

    def test_nonfinite_receipt_time_and_untrusted_error_redaction(self):
        for clock in (float("nan"), float("inf"), float("-inf")):
            with self.assertRaises(ValueError):
                probe.parse(body(probe.SCOPES[0]), probe.SCOPES[0], clock)
        records = []
        def failed(_):
            raise OSError("untrusted upstream response detail")
        self.assertFalse(probe.run(2, failed, lambda _: None, lambda: 1001, lambda: 0, records.append))
        self.assertNotIn("untrusted upstream", json.dumps(records))
        self.assertEqual(sum(r.get("error") == "observation refused" for r in records), 2)

    def test_regression_and_same_timestamp_conflict(self):
        for later in (body(probe.SCOPES[0], stamp=999), body(probe.SCOPES[0], f19=9)):
            records = []
            responses = iter([body(probe.SCOPES[0]), later, body(probe.SCOPES[1]), body(probe.SCOPES[1], stamp=1001)])
            self.assertFalse(probe.run(2, lambda _: next(responses), lambda _: None, lambda: 1010, lambda: 0, records.append))
            self.assertTrue(any("conflicting" in r.get("error", "") for r in records))


if __name__ == "__main__":
    unittest.main()
