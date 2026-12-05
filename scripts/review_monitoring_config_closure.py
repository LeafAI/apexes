#!/usr/bin/env python3
"""Verify selected synthetic monitoring drill receipt and exact config bytes.

No configuration path is dereferenced and no endpoint is contacted.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import sys

from depth_evidence_pinning import pinned_directory
from production_release_gate import unique_pairs, refuse_noninteger
import qualify_monitoring_delivery as delivery
import qualify_alertmanager_routing as routing

MAX_CONFIG = 32 * 1024
MAX_RECEIPT = 32 * 1024
ROLES = ("chain", "outages")
FILES = ("receipt.json", "alerts.yml", "prometheus.json", "alertmanager.json")
require = delivery.require
PATH = re.compile(r"/[A-Za-z0-9._/-]{1,1023}/apexes-monitoring-chain-[A-Za-z0-9_-]+/prometheus/alerts\.yml")


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def canonical(value):
    return json.dumps(value, sort_keys=True, allow_nan=False).encode("utf-8")


def receipt_bytes(value):
    return (json.dumps(value, sort_keys=True, indent=2, allow_nan=False)+"\n").encode("utf-8")


def config(raw):
    require(type(raw) is bytes and 0 < len(raw) <= MAX_CONFIG, "invalid config size")
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                       parse_float=refuse_noninteger, parse_constant=refuse_noninteger)
    require(type(value) is dict and canonical(value) == raw, "noncanonical configuration")
    return value


def rule_path(value):
    require(type(value) is str and PATH.fullmatch(value) is not None,
            "unexpected synthetic rule path")
    path = PurePosixPath(value)
    require(str(path) == value and ".." not in path.parts,
            "noncanonical synthetic path")
    return path


def verify_config(prom_raw, manager_raw, instance):
    from review_monitoring_chain_receipts import instance as endpoint
    from qualify_monitoring_chain import configuration
    endpoint(instance)
    prom, manager = config(prom_raw), config(manager_raw)
    # Extract only scalar topology inputs. Reconstruct the complete known
    # synthetic policy and compare bytes to reject extra fields, type aliases,
    # duplicated targets, altered timing, routes or credential settings.
    require(type(prom["rule_files"]) is list and len(prom["rule_files"]) == 1,
            "invalid rule path count")
    rules = rule_path(prom["rule_files"][0])
    token = rules.with_name("viewer-token")
    manager_address = endpoint(prom["alerting"]["alertmanagers"][0]["static_configs"][0]["targets"][0])
    url = manager["receivers"][0]["webhook_configs"][0]["url"]
    require(type(url) is str and url.startswith("http://") and url.endswith("/default"),
            "invalid synthetic webhook URL")
    sink = endpoint(url[len("http://"):-len("/default")])
    require(len({instance, manager_address, sink}) == 3, "synthetic endpoint collision")
    require(canonical(configuration(instance, rules, token, manager_address)) == prom_raw,
            "unexpected Prometheus configuration")
    require(canonical(routing.configuration(sink)) == manager_raw,
            "unexpected Alertmanager configuration")
    return {
        "scrape_target":instance,
        "alertmanager_target":manager_address,
        "webhook_target":sink,
        "scrape_interval":"1s",
        "scrape_timeout":"500ms",
        "evaluation_interval":"1s",
        "alertmanager_timeout":"2s",
        "scrape_authorization_type":"Bearer",
        "synthetic_sibling_credentials_file_verified":True,
        "credential_file_contents_verified":False,
        "receiver_names":["default","page","warn"],
        "group_by":["job","instance"],
        "group_wait":"1s","group_interval":"1s","repeat_interval":"1h",
        "inhibition_scope":["job","instance"],
        "resolved_delivery_configured":True,
        "external_endpoints_configured":False,
    }


def inspect(role, raw_receipt, rules, prom, manager, selected):
    import review_monitoring_chain_receipts as existing
    require(role in ROLES, "invalid drill role")
    require(type(rules) is bytes and 0 < len(rules) <= delivery.MAX_BODY,
            "invalid retained rule size")
    rules.decode("utf-8")
    require(b"\x00" not in rules, "invalid rule bytes")
    report = existing.parse(raw_receipt, selected, role, sha(rules))
    require(report["prometheus_config_sha256"] == sha(prom)
            and report["alertmanager_config_sha256"] == sha(manager),
            "selected configuration digest mismatch")
    topology = verify_config(prom, manager, report["instance"])
    return {
        "schema_version":1,"kind":"offline_synthetic_monitoring_config_closure_review",
        "drill_role":role,"receipt_sha256":selected,"rules_sha256":sha(rules),
        "prometheus_config_sha256":sha(prom),"alertmanager_config_sha256":sha(manager),
        "recorded_drill_contract":report,"selected_topology":topology,
        "recorded_configuration_bytes_verified":True,
        "recorded_synthetic_topology_verified":True,
        "rule_semantics_independently_verified":False,
        "credential_file_contents_verified":False,
        "runtime_configuration_attested":False,"independent_execution_verified":False,
        "raw_scrape_samples_verified":False,"raw_webhook_events_verified":False,
        "production_stack_qualified":False,"external_pager_qualified":False,
        "deployment_authorized":False,
    }


def verify(root, role, selected):
    from review_monitoring_chain_receipts import digest
    digest(selected)
    require(role in ROLES, "invalid drill role")
    with pinned_directory(root) as directory:
        leaves = {name:directory.pin(name) for name in FILES}
        raw = leaves["receipt.json"].read(MAX_RECEIPT, selected)
        # Select subordinate digests from the independently selected receipt.
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                           parse_constant=refuse_noninteger)
        rules = leaves["alerts.yml"].read(delivery.MAX_BODY, digest(value["rules_sha256"]))
        prom = leaves["prometheus.json"].read(MAX_CONFIG, digest(value["prometheus_config_sha256"]))
        manager = leaves["alertmanager.json"].read(MAX_CONFIG, digest(value["alertmanager_config_sha256"]))
        result = inspect(role, raw, rules, prom, manager, selected)
    return {**result,"selected_closure_bytes_verified":True}


def retain(root, role, value, rules, prom, manager):
    """Publish only the synthetic configuration bytes, never token contents."""
    raw = receipt_bytes(value)
    selected = sha(raw)
    inspect(role, raw, rules, prom, manager, selected)
    root = Path(root)
    root.mkdir(mode=0o700, exist_ok=False)
    # Caller supplies a trusted private parent. Exclusive creation means a
    # failed publication is never silently overwritten or resumed.
    for name,data in zip(FILES,(raw,rules,prom,manager)):
        fd = os.open(root/name, os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600)
        with os.fdopen(fd,"wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
    for path in (root,root.parent):
        fd = os.open(path,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    verify(root,role,selected)
    return selected


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root",type=Path,required=True)
    parser.add_argument("--role",choices=ROLES,required=True)
    parser.add_argument("--sha256",required=True)
    args = parser.parse_args(argv)
    try:
        result = verify(args.root,args.role,args.sha256)
    except (OSError,ValueError,RuntimeError,TypeError,KeyError,IndexError,AttributeError,
            RecursionError,OverflowError):
        print("Selected synthetic monitoring configuration closure refused",file=sys.stderr)
        return 1
    print(json.dumps(result,sort_keys=True,indent=2))
    return 0


if __name__=="__main__":
    sys.exit(main())
