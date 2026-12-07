#!/usr/bin/env python3
"""Publish/review private offline inbox audit bundles; never contact a broker."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import stat
import sys

import review_jetstream_inbox_audit as audit
from jetstream_campaign_publication import publication
from production_release_gate import open_directory

require = audit.require
common = audit.common
VERSION = "apexes-inbox-audit-bundle-v1"
MANIFEST = "manifest.json"
REPORT = "review.json"
NAMES = {role: role + ".json" for role in audit.ROLES}
INVENTORY = frozenset((*NAMES.values(), MANIFEST, REPORT))
MAX_MANIFEST = 8192
MAX_REPORT = audit.MAX_RECEIPT
STATUS_ROLES = ("local", "ack", "retained")


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False,
                      separators=(",", ":"), allow_nan=False).encode("utf-8") + b"\n"


def role_limit(role):
    return audit.MAX_SNAPSHOT if role == "snapshot" else audit.MAX_RECEIPT


def checked_record(value, limit):
    audit.exact(value, {"bytes", "sha256"})
    audit.integer(value["bytes"], 1, limit)
    audit.digest(value["sha256"])
    return value


def record(raw):
    return {"bytes": len(raw), "sha256": common.sha(raw)}


def manifest_bytes(raw, statuses, selected, policy, prior, report):
    value = {
        "version": VERSION,
        "identity": selected,
        "policy_sha256": policy,
        "checkpoint": prior,
        "process_exit_status": statuses,
        "inputs": {role: record(raw[role]) for role in audit.ROLES},
        "report": record(report),
    }
    encoded = canonical(value)
    require(len(encoded) <= MAX_MANIFEST, "manifest outside bounds")
    return encoded


def parse_manifest(raw, pin, selected, policy, prior):
    audit.identity(selected)
    audit.digest(policy)
    audit.checkpoint(prior)
    value = audit.selected_bytes(raw, pin, MAX_MANIFEST)
    audit.exact(value, {"version", "identity", "policy_sha256", "checkpoint",
                        "process_exit_status", "inputs", "report"})
    require(value["version"] == VERSION, "unexpected bundle version")
    require(raw == canonical(value), "noncanonical manifest")
    audit.identity(value["identity"])
    audit.checkpoint(value["checkpoint"])
    require(value["identity"] == selected and value["policy_sha256"] == policy
            and value["checkpoint"] == prior, "original independent selection differs")
    audit.exact(value["process_exit_status"], STATUS_ROLES)
    for status in value["process_exit_status"].values():
        audit.integer(status, 0, 0)
    audit.exact(value["inputs"], audit.ROLES)
    for role, item in value["inputs"].items():
        checked_record(item, role_limit(role))
    checked_record(value["report"], MAX_REPORT)
    return value


def summary(pin, result):
    # Intentionally not a new qualification or a process attestation.
    return {
        "version": "apexes-inbox-audit-bundle-review-v1",
        "manifest_sha256": pin,
        "exact_bundle_inventory_verified": True,
        "recorded_review_recomputed": True,
        "private_file_modes_verified": True,
        "review": result,
        "source_custody_independently_verified": False,
        "power_loss_durability_verified": False,
        "transfer_provenance_verified": False,
        "physical_multi_host_qualified": False,
        "deployment_authorized": False,
        "resume_authorized": False,
        "cleanup_authorized": False,
    }


def selected_leaves(stack, selections):
    audit.exact(selections, audit.ROLES)
    leaves = {role: common.Leaf(stack, *selections[role], max_bytes=role_limit(role))
              for role in audit.ROLES}
    require(len({leaf.before[:2] for leaf in leaves.values()}) == len(leaves),
            "duplicate input file identity")
    return leaves


def verify_leaves(leaves):
    for leaf in leaves.values():
        leaf.verify()
    for leaf in leaves.values():
        leaf.recheck()


def private_mode(info, directory=False):
    mode = stat.S_IMODE(info.st_mode)
    # Reject group/other access and special bits, not just writable modes.
    require(mode == (0o700 if directory else 0o600), "unexpected private evidence mode")


class Bundle:
    """Pin exact directory and file identities throughout review."""
    def __init__(self, stack, directory):
        self.path = Path(directory).absolute()
        self.fd = open_directory(self.path)
        stack.callback(os.close, self.fd)
        info = os.fstat(self.fd)
        self.before = common.identity(info)
        private_mode(info, directory=True)
        self.leaves = {}
        self.check()

    def check(self):
        info = os.fstat(self.fd)
        private_mode(info, directory=True)
        require(self.before == common.identity(info) == common.identity(self.path.lstat()),
                "bundle directory changed")
        # Bounded enumeration: refuse on the first unexpected entry and
        # never construct a potentially unbounded directory inventory.
        seen = set()
        with os.scandir(self.fd) as entries:
            for entry in entries:
                require(entry.name in INVENTORY and entry.name not in seen,
                        "unexpected bundle inventory")
                seen.add(entry.name)
        require(seen == INVENTORY, "incomplete bundle inventory")

    def leaf(self, stack, name, pin, limit):
        require(name in INVENTORY and name not in self.leaves, "invalid bundle member")
        leaf = common.Leaf(stack, self.path / name, pin, max_bytes=limit)
        require(leaf.parent_before == self.before, "bundle member directory differs")
        private_mode(os.fstat(leaf.fd))
        require(leaf.before[:2] not in {item.before[:2] for item in self.leaves.values()},
                "duplicate bundle member identity")
        self.leaves[name] = leaf
        self.check()
        return leaf

    def finish(self):
        require(set(self.leaves) == INVENTORY, "unreviewed bundle member")
        self.check()
        verify_leaves(self.leaves)
        for leaf in self.leaves.values():
            private_mode(os.fstat(leaf.fd))
        self.check()


def review_bundle_in_stack(stack, directory, manifest_pin, selected, policy, prior):
    """Review while retaining evidence custody in the caller-owned stack."""
    bundle = Bundle(stack, directory)
    leaf = bundle.leaf(stack, MANIFEST, manifest_pin, MAX_MANIFEST)
    manifest = parse_manifest(leaf.bytes(), manifest_pin, selected, policy, prior)
    raw = {}
    pins = {}
    for role in audit.ROLES:
        entry = manifest["inputs"][role]
        pins[role] = entry["sha256"]
        raw[role] = bundle.leaf(stack, NAMES[role], pins[role], role_limit(role)).bytes()
        require(record(raw[role]) == entry, "bundle input metadata differs")
    result = audit.review_bytes(raw, pins, manifest["process_exit_status"],
                                selected, policy, prior)
    entry = manifest["report"]
    report = bundle.leaf(stack, REPORT, entry["sha256"], MAX_REPORT).bytes()
    require(record(report) == entry and report == canonical(result),
            "recorded review differs from recomputation")
    bundle.finish()
    return summary(manifest_pin, result), bundle


def review_bundle(directory, manifest_pin, selected, policy, prior):
    """Manifest pin and original scope/checkpoint come from independent custody."""
    with ExitStack() as stack:
        result, _ = review_bundle_in_stack(stack, directory, manifest_pin, selected, policy, prior)
        return result

def publish_bundle(destination, selections, statuses, selected, policy, prior):
    """Copy only exact selected bytes; never mutate source or replace destination."""
    with ExitStack() as stack:
        leaves = selected_leaves(stack, selections)
        raw = {role: leaf.bytes() for role, leaf in leaves.items()}
        pins = {role: leaf.selected for role, leaf in leaves.items()}
        result = audit.review_bytes(raw, pins, statuses, selected, policy, prior)
        report = canonical(result)
        require(len(report) <= MAX_REPORT, "review outside bounds")
        manifest = manifest_bytes(raw, statuses, selected, policy, prior, report)
        pin = common.sha(manifest)
        # The publication parent must be distinct from every source parent:
        # staging changes its directory metadata and would invalidate custody.
        destination = Path(destination).absolute()
        parent_fd = open_directory(destination.parent)
        stack.callback(os.close, parent_fd)
        parent_id = common.identity(os.fstat(parent_fd))[:2]
        require(all(leaf.parent_before[:2] != parent_id for leaf in leaves.values()),
                "use a separate private publication parent")
        verify_leaves(leaves)
        with publication(destination) as transaction:
            require(transaction.parent_id == parent_id, "publication parent changed")
            for role in audit.ROLES:
                transaction.write(NAMES[role], raw[role])
            transaction.write(REPORT, report)
            transaction.write(MANIFEST, manifest)
            # Re-read the staged evidence, not just the in-memory bytes.
            receipt = review_bundle(transaction.path, pin, selected, policy, prior)
            require(receipt == summary(pin, result), "staged bundle review differs")
            verify_leaves(leaves)
            transaction.publish()
        # A failure after exclusive rename leaves evidence available for
        # separate inspection; never silently delete published data.
        return review_bundle(destination, pin, selected, policy, prior)


def add_selection(parser):
    for key in sorted(audit.IDENTITY):
        parser.add_argument("--" + key, required=True)
    parser.add_argument("--policy-sha256", required=True)
    parser.add_argument("--checkpoint-count", type=int, required=True)
    parser.add_argument("--checkpoint-sha256", required=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("publish", help="retain exact selected evidence privately")
    create.add_argument("--destination", required=True)
    for role in audit.ROLES:
        create.add_argument("--" + role, nargs=2, metavar=("PATH", "SHA256"), required=True)
    for role in STATUS_ROLES:
        create.add_argument("--" + role + "-exit", type=int, required=True)
    verify = commands.add_parser("review", help="independently re-review a selected bundle")
    verify.add_argument("--bundle", required=True)
    verify.add_argument("--manifest-sha256", required=True)
    for command in (create, verify):
        add_selection(command)
    args = parser.parse_args(argv)
    selected = {key: getattr(args, key) for key in audit.IDENTITY}
    prior = {"count": args.checkpoint_count, "sha256": args.checkpoint_sha256}
    try:
        if args.command == "publish":
            result = publish_bundle(args.destination,
                                    {role: getattr(args, role) for role in audit.ROLES},
                                    {role: getattr(args, role + "_exit") for role in STATUS_ROLES},
                                    selected, args.policy_sha256, prior)
        else:
            result = review_bundle(args.bundle, args.manifest_sha256, selected,
                                   args.policy_sha256, prior)
        print(canonical(result).decode("utf-8"), end="")
    except (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError, OverflowError):
        print("inbox audit bundle refused", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
