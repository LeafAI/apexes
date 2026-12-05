"""Exercise collection and selection with private synthetic child processes."""
from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import qualify_alpaca_collection as collection
import test_review_alpaca_observation as fixtures
import test_review_alpaca_reconnect as campaigns

SCRIPT = Path(collection.__file__).resolve()
KEYS = dict(zip(collection.KEYS, ("fixture-key", "fixture-secret")))


class CollectionTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        self.root = self.base/"selected"
        self.binary = self.base/"collector"
        env = patch.dict(os.environ, {**KEYS, "UNRELATED_SECRET": "must-not-inherit"})
        env.start()
        self.addCleanup(env.stop)

    def program(self, raw, trace=b"", status=0, mode="single", count=4, seconds=2,
                maximum=3, extra=""):
        args = [str(seconds), str(count), collection.SPEC]
        args += ["--startup-trace"] if mode == "single" else ["--reconnect-epochs", str(maximum)]
        self.binary.write_text(
            f"#!{sys.executable}\nimport os,sys\n"
            f"assert sys.argv[1:] == {args!r}\n"
            f"assert all(os.environ[k] == v for k,v in {KEYS!r}.items())\n"
            "assert 'UNRELATED_SECRET' not in os.environ\n"
            "assert sys.stdin.read() == ''\n"
            + extra + "\n"
            f"sys.stdout.buffer.write({raw!r})\n"
            f"sys.stderr.buffer.write({trace!r})\n"
            f"sys.exit({status})\n"
        )
        self.binary.chmod(0o700)

    def single(self, report=None, trace=None, status=0, **kwargs):
        report = deepcopy(report if report is not None else fixtures.fixture())
        trace = trace if trace is not None else campaigns.trace()
        report["subscription_elapsed_ns"] = trace["elapsed_ns"]+100
        self.program(collection.encode(report), collection.encode(trace), status, **kwargs)

    def collect(self, mode="single", maximum=None, count=4, seconds=2):
        return collection.collect(self.root,self.binary,mode,seconds,count,maximum)

    def test_single_child_exact_bytes_and_selected_exit(self):
        self.single()
        result=self.collect()
        self.assertTrue(result["recorded_positive_collection"])
        self.assertEqual(result["selection"]["exit_status"],0)
        self.assertEqual(result["selection"]["binary_sha256"],
                         collection.digest(self.binary.read_bytes()))
        self.assertEqual(result["selection"]["receipt_sha256"],
                         collection.digest((self.root/"observation.json").read_bytes()))
        self.assertEqual(result["selection"]["startup_sha256"],
                         collection.digest((self.root/"startup.json").read_bytes()))
        self.assertEqual(set(p.name for p in self.root.iterdir()),
                         {"selection.json","observation.json","startup.json"})
        self.assertEqual(collection.selected(self.root,result["selection_sha256"]),result)
        for path in self.root.iterdir():
            self.assertEqual(path.stat().st_mode & 0o777,0o600)
            self.assertNotIn(b"fixture-secret",path.read_bytes())
        self.assertEqual(self.root.stat().st_mode & 0o777,0o700)
        self.assertFalse(result["binary_execution_authenticated"])
        self.assertFalse(result["exit_status_authenticated"])

    def test_valid_negative_single_admission_refusal_is_retained(self):
        self.single(fixtures.empty_report("admission_failure"),
                    campaigns.trace("entitlement"),status=1)
        result=self.collect()
        self.assertFalse(result["recorded_positive_collection"])
        self.assertEqual(result["startup_review"]["terminal_failure"],"entitlement")
        self.assertEqual(result["selection"]["exit_status"],1)

    def test_reconnect_collection_is_separate_and_pinned(self):
        self.program(collection.encode(campaigns.recovered()),mode="reconnect")
        result=self.collect("reconnect",3)
        self.assertTrue(result["recorded_positive_collection"])
        self.assertIsNone(result["startup_review"])
        self.assertIsNone(result["selection"]["startup_sha256"])
        self.assertEqual(set(p.name for p in self.root.iterdir()),
                         {"selection.json","reconnect.json"})
        self.assertEqual(result["observation_review"]["recorded_readmissions"],1)

    def test_valid_negative_reconnect_without_disconnect(self):
        value=campaigns.campaign([campaigns.epoch(fixtures.fixture())],"window_ended")
        self.program(collection.encode(value),status=1,mode="reconnect")
        result=self.collect("reconnect",3)
        self.assertFalse(result["recorded_positive_collection"])
        self.assertEqual(result["observation_review"]["recorded_readmissions"],0)

    def test_cli_collect_negative_and_offline_review_success(self):
        self.single(fixtures.empty_report("duration_limit"),status=1)
        cmd=[sys.executable,"-B",str(SCRIPT)]
        result=subprocess.run(cmd+["collect","--root",str(self.root),"--binary",str(self.binary),
            "--mode","single","--seconds","2","--max-trades","4"],capture_output=True)
        self.assertEqual(result.returncode,1)
        review=json.loads(result.stdout)
        done=subprocess.run(cmd+["review","--root",str(self.root),"--sha256",
            review["selection_sha256"]],capture_output=True,check=True,env={})
        self.assertEqual(json.loads(done.stdout),review)

    def test_invalid_or_secret_bearing_output_never_retained(self):
        for raw,trace,status in [(b"fixture-secret",b"",1),
             (collection.encode(fixtures.fixture()),b"fixture-secret",0),
             (b"",b"fixture-secret",1),(b"{}\n",b"{}\n",7)]:
            self.program(raw,trace,status)
            with self.assertRaises((ValueError,KeyError)):
                self.collect()
            self.assertEqual(list(self.root.iterdir()),[])
            self.root.rmdir()

    def test_receipt_and_startup_admission_must_agree(self):
        self.single(trace=campaigns.trace("busy",zero=True))
        with self.assertRaisesRegex(ValueError,"admission mismatch"):
            self.collect()
        self.assertEqual(list(self.root.iterdir()),[])

    def test_invocation_scope_and_limits_reconciled(self):
        report=fixtures.fixture()
        report["requested_seconds"]=3
        self.single(report)
        with self.assertRaisesRegex(ValueError,"invocation"):
            self.collect()
        self.root.rmdir()
        value=campaigns.recovered()
        value["max_epochs"]=4
        self.program(collection.encode(value),mode="reconnect")
        with self.assertRaisesRegex(ValueError,"epoch limit"):
            self.collect("reconnect",3)

    def test_extra_reconnect_stderr_is_not_a_receipt(self):
        self.program(collection.encode(campaigns.recovered()),b"private-diagnostic",
                     mode="reconnect")
        with self.assertRaisesRegex(ValueError,"diagnostics"):
            self.collect("reconnect",3)
        self.assertEqual(list(self.root.iterdir()),[])

    def test_output_cap_and_timeout_never_retain_receipts(self):
        self.program(b"",extra="sys.stdout.buffer.write(b'x' * (8*1024*1024+1))")
        with self.assertRaises(ValueError):
            self.collect()
        self.assertEqual(list(self.root.iterdir()),[])
        self.root.rmdir()
        self.single(extra="import time; time.sleep(1)")
        actual=subprocess.run
        def short(*args,**kwargs):
            kwargs["timeout"]=0.1
            return actual(*args,**kwargs)
        with patch.object(collection.subprocess,"run",short),self.assertRaises(subprocess.TimeoutExpired):
            self.collect()
        self.assertEqual(list(self.root.iterdir()),[])

    def test_binary_change_during_collection_refused(self):
        self.single(extra="with open(sys.argv[0], 'a') as f: f.write('# changed')\n")
        with self.assertRaisesRegex(ValueError,"collector changed"):
            self.collect()
        self.assertEqual(list(self.root.iterdir()),[])

    def test_missing_credentials_bad_config_and_existing_root_do_not_launch(self):
        self.single()
        with patch.object(collection.subprocess,"run") as run:
            with patch.dict(os.environ,{collection.KEYS[0]:""}),self.assertRaises(ValueError):
                self.collect()
            with self.assertRaises(ValueError):
                self.collect("reconnect",4,count=3000)
            self.root.mkdir()
            with self.assertRaises(FileExistsError):
                self.collect()
            run.assert_not_called()

    def test_unsafe_binary_leaf_refused(self):
        self.single()
        symlink=self.base/"link"
        symlink.symlink_to(self.binary)
        with self.assertRaises(OSError):
            collection.binary_digest(symlink)
        self.binary.chmod(0o600)
        with self.assertRaises(ValueError):
            collection.binary_digest(self.binary)

    def test_selection_mutations_refused_even_if_rehashed(self):
        self.single()
        result=self.collect()
        marker=result["selection"]
        for key,bad in (("exit_status",1),("requested_max_trades",5),("scope",{}),
                        ("startup_sha256",None),("schema_version",True),
                        ("binary_sha256","X"*64)):
            modified={**marker,key:bad}
            raw=collection.encode(modified)
            (self.root/"selection.json").write_bytes(raw)
            with self.subTest(key=key),self.assertRaises(ValueError):
                collection.selected(self.root,collection.digest(raw))

    def test_receipt_mutation_and_replacement_refused(self):
        self.single()
        result=self.collect()
        path=self.root/"observation.json"
        raw=path.read_bytes()
        path.write_bytes(raw+b" ")
        with self.assertRaises(ValueError):
            collection.selected(self.root,result["selection_sha256"])
        path.write_bytes(raw)
        original=collection.check_report
        def replace(*args):
            answer=original(*args)
            replacement=self.root/"replacement"
            replacement.write_bytes(raw)
            os.replace(replacement,path)
            return answer
        with patch.object(collection,"check_report",replace),self.assertRaises(ValueError):
            collection.selected(self.root,result["selection_sha256"])

    def test_cli_refusal_redacts_child_output_and_location(self):
        self.program(b"fixture-secret",b"fixture-key",1)
        result=subprocess.run([sys.executable,"-B",str(SCRIPT),"collect","--root",str(self.root),
            "--binary",str(self.binary),"--mode","single","--seconds","2","--max-trades","4"],
            capture_output=True)
        self.assertEqual(result.returncode,2)
        self.assertEqual(result.stdout,b"")
        self.assertEqual(result.stderr,b"Alpaca selected collection refused\n")
        self.assertEqual(list(self.root.iterdir()),[])


if __name__=="__main__":
    unittest.main()
