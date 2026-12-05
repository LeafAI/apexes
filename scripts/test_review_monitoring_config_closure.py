"""Synthetic configuration closure: exact bytes, topology and pinning."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch
from contextlib import nullcontext

import qualify_monitoring_chain as chain
import qualify_monitoring_delivery as delivery
import qualify_alertmanager_routing as routing
import review_monitoring_config_closure as closure
from test_review_monitoring_chain_receipts import producer_fixture, RULES, INSTANCE

MANAGER = "127.0.0.1:23456"
SINK = "127.0.0.1:34567"
RULE_PATH = Path("/tmp/apexes-monitoring-chain-fixture/prometheus/alerts.yml")


def configs():
    return (chain.configuration(INSTANCE, RULE_PATH, RULE_PATH.with_name("viewer-token"), MANAGER),
            routing.configuration(SINK))


def selected(role, prom=None, manager=None, rules=RULES):
    default_prom, default_manager = configs()
    prom = closure.canonical(default_prom) if prom is None else prom
    manager = closure.canonical(default_manager) if manager is None else manager
    receipt = producer_fixture()[role]
    receipt.update(rules_sha256=closure.sha(rules),
                   prometheus_config_sha256=closure.sha(prom),
                   alertmanager_config_sha256=closure.sha(manager))
    return receipt, rules, prom, manager


def inspect(role="chain", **kwargs):
    value, rules, prom, manager = selected(role, **kwargs)
    raw = closure.receipt_bytes(value)
    return closure.inspect(role, raw, rules, prom, manager, closure.sha(raw))


class TopologyTests(unittest.TestCase):
    def test_both_drills_and_exact_config_contract(self):
        for role in closure.ROLES:
            result = inspect(role)
            topology = result["selected_topology"]
            self.assertEqual(topology["scrape_target"], INSTANCE)
            self.assertEqual(topology["alertmanager_target"], MANAGER)
            self.assertEqual(topology["webhook_target"], SINK)
            self.assertEqual(topology["receiver_names"], ["default","page","warn"])
            self.assertEqual(topology["inhibition_scope"], ["job","instance"])
            self.assertTrue(topology["resolved_delivery_configured"])
            self.assertFalse(topology["external_endpoints_configured"])
            for key in ("runtime_configuration_attested","independent_execution_verified",
                        "rule_semantics_independently_verified","credential_file_contents_verified",
                        "raw_scrape_samples_verified","raw_webhook_events_verified",
                        "production_stack_qualified","external_pager_qualified","deployment_authorized"):
                self.assertIs(result[key], False)

    def test_prometheus_reconstructed_whole_config_not_only_endpoint(self):
        for change in (
            lambda p: p["global"].update(scrape_interval="5s"),
            lambda p: p["global"].update(evaluation_interval="5s"),
            lambda p: p["scrape_configs"][0].update(metrics_path="/other"),
            lambda p: p["scrape_configs"][0]["authorization"].update(credentials="private"),
            lambda p: p["scrape_configs"][0]["authorization"].update(credentials_file="/etc/passwd"),
            lambda p: p["scrape_configs"][0]["static_configs"][0]["targets"].append(INSTANCE),
            lambda p: p["alerting"]["alertmanagers"][0].update(timeout="10s"),
            lambda p: p.update(remote_write=[]),
            lambda p: p["rule_files"].append(str(RULE_PATH)),
        ):
            p,_ = configs()
            change(p)
            with self.subTest(p=p), self.assertRaises(ValueError):
                inspect(prom=closure.canonical(p))

    def test_alertmanager_reconstructed_whole_policy(self):
        for change in (
            lambda m: m["route"].update(group_wait="5s"),
            lambda m: m["route"].update(group_by=["job"]),
            lambda m: m["route"]["routes"].reverse(),
            lambda m: m["receivers"][1]["webhook_configs"][0].update(send_resolved=False),
            lambda m: m["receivers"][2]["webhook_configs"][0].update(url="https://external.invalid"),
            lambda m: m["inhibit_rules"][0].update(equal=["job"]),
            lambda m: m.update(global_config={}),
            lambda m: m["receivers"].append({"name":"unused"}),
        ):
            _,m = configs()
            change(m)
            with self.subTest(m=m), self.assertRaises(ValueError):
                inspect(manager=closure.canonical(m))

    def test_distinct_and_canonical_loopback_endpoints(self):
        for bad in (INSTANCE, "localhost:12345", "127.0.0.1:0001",
                    "127.0.0.1:65536", "127.0.0.2:12345", "external.invalid:80"):
            p,_ = configs()
            p["alerting"]["alertmanagers"][0]["static_configs"][0]["targets"] = [bad]
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                inspect(prom=closure.canonical(p))
        for bad in (INSTANCE, MANAGER):
            with self.assertRaises(ValueError):
                inspect(manager=closure.canonical(routing.configuration(bad)))

    def test_rule_path_is_not_read_and_requires_synthetic_shape(self):
        self.assertEqual(closure.rule_path(str(RULE_PATH)), RULE_PATH)
        for bad in ("/etc/passwd","relative/alerts.yml","/tmp/apexes-monitoring-chain-fixture/../prometheus/alerts.yml",
                    "/tmp/apexes-monitoring-chain-fixture//prometheus/alerts.yml",
                    "/tmp/apexes-monitoring-chain-fixture/prometheus/other.yml"):
            with self.subTest(bad=bad),self.assertRaises(ValueError):
                closure.rule_path(bad)
        with patch.object(Path,"read_bytes",side_effect=AssertionError("must not read config path")):
            # Fixture construction uses already retained RULES.
            inspect()

    def test_config_duplicate_keys_noncanonical_and_oversize(self):
        p,_ = configs()
        raw = closure.canonical(p)
        for bad in (raw+b" ",b'{"a":1,"a":1}',b'{"a":1.0}',b'{"a":NaN}',
                    b" "* (closure.MAX_CONFIG+1),b'\xff',b'[]'):
            with self.subTest(bad=bad[:50]),self.assertRaises(ValueError):
                inspect(prom=bad)

    def test_invalid_rules_and_receipt_binding_refused(self):
        for bad in (b"",b"abc\x00",b"\xff"):
            with self.assertRaises(ValueError):
                inspect(rules=bad)
        value,rules,prom,manager = selected("chain")
        for key in ("rules_sha256","prometheus_config_sha256","alertmanager_config_sha256"):
            changed = dict(value,**{key:"0"*64})
            raw = closure.receipt_bytes(changed)
            with self.subTest(key=key),self.assertRaises(ValueError):
                closure.inspect("chain",raw,rules,prom,manager,closure.sha(raw))

    def test_wrong_role_rejected(self):
        value,rules,prom,manager = selected("chain")
        raw = closure.receipt_bytes(value)
        with self.assertRaises(ValueError):
            closure.inspect("outages",raw,rules,prom,manager,closure.sha(raw))


class ClosureTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.parent = Path(tmp.name)
        self.root = self.parent/"selected"
        self.value,self.rules,self.prom,self.manager = selected("chain")
        self.digest = closure.retain(self.root,"chain",self.value,self.rules,self.prom,self.manager)

    def verify(self):
        return closure.verify(self.root,"chain",self.digest)

    def test_retention_is_exact_private_and_no_token(self):
        self.assertEqual(set(p.name for p in self.root.iterdir()),set(closure.FILES))
        self.assertEqual((self.root/"prometheus.json").read_bytes(),self.prom)
        self.assertEqual((self.root/"alertmanager.json").read_bytes(),self.manager)
        self.assertEqual((self.root/"alerts.yml").read_bytes(),self.rules)
        self.assertEqual((self.root/"receipt.json").read_bytes(),closure.receipt_bytes(self.value))
        self.assertEqual(self.root.stat().st_mode & 0o777,0o700)
        for path in self.root.iterdir():
            self.assertEqual(path.stat().st_mode & 0o777,0o600)
            self.assertNotIn(delivery.TOKEN.encode(),path.read_bytes())
        self.assertTrue(self.verify()["selected_closure_bytes_verified"])
        with self.assertRaises(FileExistsError):
            closure.retain(self.root,"chain",self.value,self.rules,self.prom,self.manager)

    def test_each_member_digest_bound(self):
        for name in closure.FILES:
            path = self.root/name
            raw = path.read_bytes()
            path.write_bytes(raw+b" ")
            with self.subTest(name=name),self.assertRaises(ValueError):
                self.verify()
            path.write_bytes(raw)
        with self.assertRaises(ValueError):
            closure.verify(self.root,"chain","0"*64)

    def test_symlink_and_hardlink_refused(self):
        path = self.root/"prometheus.json"
        raw = path.read_bytes()
        alias = self.parent/"alias"
        os.link(path,alias)
        with self.assertRaises(ValueError):
            self.verify()
        alias.unlink()
        path.unlink()
        alias.write_bytes(raw)
        path.symlink_to(alias)
        with self.assertRaises(OSError):
            self.verify()

    def test_closure_replacement_during_review_refused(self):
        original = closure.inspect
        path = self.root/"alertmanager.json"
        def swap(*args):
            result = original(*args)
            replacement = self.parent/"replacement"
            replacement.write_bytes(path.read_bytes())
            replacement.replace(path)
            return result
        with patch.object(closure,"inspect",side_effect=swap),self.assertRaises(ValueError):
            self.verify()

    def test_invalid_topology_refuses_before_publication(self):
        target = self.parent/"invalid"
        p,_ = configs()
        p["global"]["scrape_interval"]="10s"
        value,rules,prom,manager = selected("chain",prom=closure.canonical(p))
        with self.assertRaises(ValueError):
            closure.retain(target,"chain",value,rules,prom,manager)
        self.assertFalse(target.exists())

    def test_outage_closure_can_be_retained_and_reviewed(self):
        target = self.parent/"outage"
        digest = closure.retain(target,"outages",*selected("outages"))
        result = closure.verify(target,"outages",digest)
        self.assertEqual(result["recorded_drill_contract"]["required_hold_seconds"],60)

    def test_producer_retains_exact_generated_configs(self):
        target = self.parent/"producer"
        exporter = Mock()
        capture = Mock()
        child = Mock()
        def receipt(rules, prom, manager, instance, *_):
            value = producer_fixture()["chain"]
            value.update(rules_sha256=closure.sha(rules),
                         prometheus_config_sha256=closure.sha(prom),
                         alertmanager_config_sha256=closure.sha(manager))
            self.assertEqual(instance, INSTANCE)
            return value
        with patch.object(chain,"check_version",side_effect=lambda b,*_:b), \
                patch.object(delivery,"serve_fixture",return_value=nullcontext(INSTANCE)), \
                patch.object(routing,"webhook",return_value=nullcontext(SINK)), \
                patch.object(routing,"process",return_value=nullcontext((child,MANAGER))), \
                patch.object(delivery,"prometheus_process",return_value=nullcontext((child,"127.0.0.1:45678"))), \
                patch.object(chain,"wait_for"), \
                patch.object(chain,"exercise"):
            value = chain.qualify_chain("prom","am",exporter,Mock(return_value=capture),
                                        chain.exercise,receipt,evidence_dir=target)
        raw = closure.receipt_bytes(value)
        self.assertEqual((target/"receipt.json").read_bytes(),raw)
        result = closure.verify(target,"chain",closure.sha(raw))
        self.assertEqual(result["selected_topology"]["webhook_target"],SINK)

    def test_cli_deterministic_output_and_refused_digest(self):
        cmd = [sys.executable,"-B",str(Path(closure.__file__).resolve()),"--root",str(self.root),
               "--role","chain","--sha256"]
        good = subprocess.run(cmd+[self.digest],capture_output=True,check=True)
        self.assertEqual(json.loads(good.stdout),self.verify())
        bad = subprocess.run(cmd+["0"*64],capture_output=True)
        self.assertEqual(bad.returncode,1)
        self.assertEqual(bad.stdout,b"")
        self.assertNotIn(str(self.root).encode(),bad.stderr)


if __name__=="__main__":
    unittest.main()
