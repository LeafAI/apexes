"""Deterministic negative and positive candidate attempt evidence."""
import hashlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

import eastmoney_observation_receipt as evidence
import probe_eastmoney_quotes as probe
import review_eastmoney_attempts as attempts
from test_probe_eastmoney_quotes import body


def http(status):
    return HTTPError("https://example.invalid/private",status,
                     "untrusted upstream detail",{},io.BytesIO(b"error"))


def run(responses, samples=2):
    calls,sleeps = [],[]
    responses = iter(responses)
    clock = 0
    def fetch(scope):
        nonlocal clock
        calls.append(scope)
        clock += 1
        response = next(responses)
        if isinstance(response,Exception):
            raise response
        return response
    def sleep(seconds):
        nonlocal clock
        sleeps.append(seconds)
        clock += seconds
    value = attempts.collect(samples,fetcher=fetch,sleep=sleep,
                             wall=lambda:1000+clock,monotonic=lambda:clock)
    return value,calls,sleeps


def good():
    a,b = probe.SCOPES
    return [body(a,1001),body(a,1002),body(b,1003),body(b,1004)]


class CollectionTests(unittest.TestCase):
    def test_positive_contract_and_raw_candidates(self):
        value,calls,sleeps = run(good())
        result = attempts.review(value)
        self.assertEqual(calls,[probe.SCOPES[0]]*2+[probe.SCOPES[1]]*2)
        self.assertEqual(sleeps,[5,5,5])
        self.assertEqual(result["attempt_count"],4)
        self.assertTrue(result["both_scopes_observed"])
        self.assertEqual(result["outcome_counts"],{"first":2,"advanced":2})
        for scope in probe.SCOPES:
            self.assertEqual(result["scopes"][scope]["stop"],"sample_limit")
            self.assertEqual(result["scopes"][scope]["attempts"][0]["candidate_raw_integers"]["f19"],1)
        for claim in attempts.CLAIMS:
            self.assertIs(result[claim],False)

    def test_transient_http_ends_scope_but_never_retries(self):
        a,b = probe.SCOPES
        value,calls,sleeps = run([http(502),body(b,1003),body(b,1004)])
        result = attempts.review(value)
        self.assertEqual(calls,[a,b,b])
        self.assertEqual(sleeps,[5,5])
        self.assertFalse(result["both_scopes_observed"])
        self.assertFalse(result["global_stop_recorded"])
        self.assertEqual(result["scopes"][a]["stop"],"http_failure")
        self.assertEqual(result["scopes"][a]["attempts"][0]["http_status"],502)
        self.assertTrue(result["scopes"][b]["complete_and_advancing"])
        self.assertNotIn("untrusted",attempts.encode(value).decode())
        self.assertNotIn("example.invalid",attempts.encode(value).decode())

    def test_nontransient_http_halts_all_remaining_requests(self):
        for status in (301,401,403,418,429,451,404):
            with self.subTest(status=status):
                value,calls,sleeps = run([http(status)])
                result = attempts.review(value)
                self.assertEqual(calls,[probe.SCOPES[0]])
                self.assertEqual(sleeps,[])
                self.assertTrue(result["global_stop_recorded"])
                self.assertFalse(result["both_scopes_observed"])
                self.assertEqual(result["scopes"][probe.SCOPES[1]]["stop"],
                                 "not_attempted_after_global_stop")

    def test_unknown_request_failure_halts_campaign(self):
        for error in (OSError("private"),ValueError("untrusted"),TimeoutError()):
            value,calls,_ = run([error])
            self.assertEqual(len(calls),1)
            self.assertEqual(attempts.review(value)["outcome_counts"],{"request_failure":1})
            self.assertNotIn("private",attempts.encode(value).decode())
            self.assertNotIn("untrusted",attempts.encode(value).decode())

    def test_unretained_response_never_fabricates_digest(self):
        for raw in (b"",b"x"*(probe.MAX_BODY+1),None):
            value,calls,_ = run([raw])
            self.assertEqual(len(calls),1)
            self.assertNotIn("body_sha256",value["attempts"][0])
            self.assertEqual(attempts.review(value)["outcome_counts"],{"unretained_response":1})

    def test_invalid_original_response_is_retained(self):
        a,b = probe.SCOPES
        raw = b'{"rc":0,"rc":0}'
        value,calls,_ = run([raw,body(b,1003),body(b,1004)])
        self.assertEqual(calls,[a,b,b])
        self.assertEqual(evidence.decode_body(value["attempts"][0]),raw)
        self.assertEqual(attempts.review(value)["scopes"][a]["stop"],"invalid_body")

    def test_regressed_conflicting_and_duplicate_source_rows(self):
        a,b = probe.SCOPES
        for last,relation in ((body(a,1000),"regressed"),(body(a,1001,f19=9),"conflicting"),
                              (body(a,1001),"duplicate")):
            value,calls,_ = run([body(a,1001),last,body(b,1003),body(b,1004)])
            result = attempts.review(value)
            self.assertEqual(len(calls),4)
            self.assertEqual(result["scopes"][a]["attempts"][1]["relation"],relation)
            self.assertFalse(result["scopes"][a]["complete_and_advancing"])
            self.assertFalse(result["both_scopes_observed"])

    def test_failure_after_success_preserves_first_record(self):
        a,b = probe.SCOPES
        value,calls,_ = run([body(a,1001),http(429)])
        result = attempts.review(value)
        self.assertEqual(calls,[a,a])
        self.assertEqual(result["scopes"][a]["counts"],{"first":1,"http_failure":1})
        self.assertEqual(result["scopes"][b]["attempt_count"],0)

    def test_invalid_sample_count(self):
        for limit in (True,1,7,2.0):
            with self.assertRaises(ValueError):
                run([],limit)


class ContractTests(unittest.TestCase):
    def setUp(self):
        self.value = run(good())[0]

    def changed(self):
        return json.loads(attempts.encode(self.value))

    def test_unknown_policy_fields_or_claims_refused(self):
        for key,bad in (("schema_version",True),("endpoint","other"),("samples_per_scope",2.0),
                        ("market_event_qualified",True),("extra",False)):
            value = self.changed()
            value[key] = bad
            with self.subTest(key=key),self.assertRaises(ValueError):
                attempts.review(value)

    def test_wrong_row_order_types_and_cadence(self):
        for key,bad in (("scope",probe.SCOPES[1]),("sample",True),
                        ("started_monotonic_seconds",0),("ended_monotonic_seconds",-1),
                        ("received_unix_seconds",1),("body_sha256","0"*64),
                        ("outcome","unknown"),("extra","secret")):
            value = self.changed()
            value["attempts"][1][key] = bad
            with self.subTest(key=key),self.assertRaises(ValueError):
                attempts.review(value)

    def test_omitted_and_extra_attempts_refused(self):
        value = self.changed()
        value["attempts"].pop()
        with self.assertRaises(ValueError):
            attempts.review(value)
        value = run([http(429)])[0]
        value["attempts"].append(self.value["attempts"][2])
        with self.assertRaises(ValueError):
            attempts.review(value)

    def test_rehashed_bad_body_is_negative_not_positive(self):
        value = self.changed()
        row = value["attempts"][1]
        row.update(evidence.record(row["scope"],row["sample"],body(row["scope"],900),
                                   row["received_unix_seconds"],row["started_monotonic_seconds"],
                                   row["ended_monotonic_seconds"]))
        result = attempts.review(value)
        self.assertFalse(result["both_scopes_observed"])
        self.assertEqual(result["scopes"][probe.SCOPES[0]]["stop"],"invalid_body")

    def test_http_status_must_be_bounded_integer(self):
        for status in (True,99,600,"429"):
            value = run([http(429)])[0]
            value["attempts"][0]["http_status"] = status
            with self.assertRaises(ValueError):
                attempts.review(value)


class SelectedTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.path = self.root/"attempt.json"
        self.value = run([http(429)])[0]

    def write(self,raw):
        self.path.write_bytes(raw)
        return hashlib.sha256(raw).hexdigest()

    def test_negative_selection_no_network_or_false_assurance(self):
        digest = self.write(attempts.encode(self.value))
        with patch.object(probe,"fetch") as fetch:
            result = attempts.selected(self.path,digest)
            fetch.assert_not_called()
        self.assertTrue(result["selected_receipt_bytes_verified"])
        self.assertFalse(result["both_scopes_observed"])
        self.assertFalse(result["actual_execution_verified"])
        self.assertFalse(result["unretained_response_bytes_verified"])

    def test_digest_canonical_and_duplicate_key_refusal(self):
        raw = attempts.encode(self.value)
        digest = self.write(raw)
        with self.assertRaises(ValueError):
            attempts.selected(self.path,"0"*64)
        for bad in (raw+b" ",raw.replace(b'"schema_version":1',b'"schema_version":1,"schema_version":1'),
                    raw.replace(b'"schema_version":1',b'"schema_version":1.0'),b'\xff'):
            with self.subTest(bad=bad[:30]),self.assertRaises(ValueError):
                attempts.selected(self.path,self.write(bad))

    def test_symlink_hardlink_and_replacement_refusal(self):
        raw = attempts.encode(self.value)
        digest = self.write(raw)
        alias = self.root/"alias"
        os.link(self.path,alias)
        with self.assertRaises(ValueError):
            attempts.selected(self.path,digest)
        alias.unlink()
        alias.symlink_to(self.path)
        with self.assertRaises(OSError):
            attempts.selected(alias,digest)
        alias.unlink()
        original = attempts.review
        def replace(value):
            result = original(value)
            alias.write_bytes(raw)
            alias.replace(self.path)
            return result
        with patch.object(attempts,"review",side_effect=replace),self.assertRaises(ValueError):
            attempts.selected(self.path,digest)

    def test_cli_retains_complete_negative_receipt_and_returns_one(self):
        with patch.object(attempts,"collect",return_value=self.value),patch("sys.stdout",new_callable=io.StringIO) as out:
            self.assertEqual(attempts.main(["--receipt",str(self.path)]),1)
            result = json.loads(out.getvalue())
        self.assertFalse(result["both_scopes_observed"])
        self.assertEqual(self.path.read_bytes(),attempts.encode(self.value))
        self.assertEqual(self.path.stat().st_mode&0o777,0o600)
        with patch("sys.stdout",new_callable=io.StringIO) as out:
            self.assertEqual(attempts.main(["--read-receipt",str(self.path),"--sha256",
                                            result["receipt_sha256"]]),0)
            self.assertEqual(json.loads(out.getvalue()),result)

    def test_cli_existing_path_refuses_before_collect(self):
        self.write(attempts.encode(self.value))
        with patch.object(attempts,"collect") as collect,patch("sys.stderr",new_callable=io.StringIO):
            self.assertEqual(attempts.main(["--receipt",str(self.path)]),1)
        collect.assert_not_called()


if __name__=="__main__":
    unittest.main()
