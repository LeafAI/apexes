#!/usr/bin/env python3
"""Review selected isolated JetStream partition/reconnect drill receipts offline.

These are synthetic, single-host observations, not physical host attestation.
"""
import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys

from production_release_gate import identity, open_directory, read_regular, unique_pairs

MAX_RECEIPT = 16 * 1024
MAX_COUNT = 2**64-1
SERVER = "nats-server: v2.15.3"
CLIENTS = {"partition": "nats-py 2.17.0", "python_tls": "nats-py 2.17.0",
           "rust_tls": "async-nats 0.53.0"}
NODES = ("node-0", "node-1", "node-2")
COMMON = {"isolated_leader", "healed_replicas_current", "replayed_sequences",
          "physical_multi_host_qualified", "server", "client"}
PARTITION = COMMON | {"namespace_nodes", "dropped_packets",
                      "minority_publish_not_acknowledged",
                      "majority_publish_dedup_redelivery", "post_heal_replay_retries"}
REMOTE = COMMON | {"broker_namespaces", "route_drops", "client_drops",
                   "original_clients_reconnected", "rust_adapter",
                   "cross_account_denied_after_reconnect", "heal_convergence_ms",
                   "heal_convergence_budget_ms", "tls", "scoped_acl"}
HEAL_BUDGET_MS = 60_000
# One replay consumer creation and three pulls, each at most seven retries.
MAX_REPLAY_RETRIES = 28
HEX = re.compile(r"[0-9a-f]{64}")


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def digest(value):
    return type(value) is str and HEX.fullmatch(value) is not None


def reject_number(_):
    raise ValueError("unexpected numeric representation")


def integer(value, minimum, maximum):
    require(type(value) is int and minimum <= value <= maximum,
            "integer outside selected bounds")
    return value


def exact(value, fields, expected):
    for field in fields:
        require(value[field] is expected, "unexpected drill assertion")


def parse(raw, selected, kind):
    require(kind in CLIENTS, "unknown selected drill kind")
    require(type(raw) is bytes and 0 < len(raw) <= MAX_RECEIPT, "receipt size outside bounds")
    require(digest(selected) and sha(raw) == selected, "selected receipt digest mismatch")
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                       parse_float=reject_number, parse_constant=reject_number)
    require(type(value) is dict and set(value) == (PARTITION if kind == "partition" else REMOTE),
            "unexpected drill receipt fields")
    require(value["server"] == SERVER and value["client"] == CLIENTS[kind],
            "unexpected pinned component version")
    require(type(value["isolated_leader"]) is str and value["isolated_leader"] in NODES,
            "unexpected isolated broker")
    exact(value, ("healed_replicas_current",), True)
    exact(value, ("physical_multi_host_qualified",), False)
    seq = value["replayed_sequences"]
    require(type(seq) is list and len(seq) == 3 and
            all(type(n) is int and n == i for i, n in enumerate(seq, 1)),
            "unexpected replay sequence")
    if kind == "partition":
        integer(value["namespace_nodes"], 3, 3)
        integer(value["dropped_packets"], 1, MAX_COUNT)
        integer(value["post_heal_replay_retries"], 0, MAX_REPLAY_RETRIES)
        exact(value, ("minority_publish_not_acknowledged",
                      "majority_publish_dedup_redelivery"), True)
    else:
        integer(value["broker_namespaces"], 3, 3)
        integer(value["route_drops"], 1, MAX_COUNT)
        integer(value["client_drops"], 1, MAX_COUNT)
        integer(value["heal_convergence_budget_ms"], HEAL_BUDGET_MS, HEAL_BUDGET_MS)
        integer(value["heal_convergence_ms"], 0, HEAL_BUDGET_MS)
        exact(value, ("original_clients_reconnected", "cross_account_denied_after_reconnect",
                      "tls", "scoped_acl"), True)
        exact(value, ("rust_adapter",), kind == "rust_tls")
    return {"receipt_sha256": selected, **value}


class Leaf:
    """A singly linked selected receipt and its containing directory."""

    def __init__(self, stack, path, selected, *, max_bytes=MAX_RECEIPT):
        require(digest(selected), "invalid selected digest")
        self.path = Path(path).absolute()
        self.selected = selected
        self.max_bytes = max_bytes
        self.parent = open_directory(self.path.parent)
        stack.callback(os.close, self.parent)
        self.parent_before = identity(os.fstat(self.parent))
        self.fd = os.open(self.path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                          dir_fd=self.parent)
        stack.callback(os.close, self.fd)
        info = os.fstat(self.fd)
        require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1,
                "expected singly linked regular receipt")
        require(0 < info.st_size <= self.max_bytes, "receipt size outside bounds")
        self.before = identity(info)
        self.recheck()

    def recheck(self):
        require(self.before == identity(os.fstat(self.fd)) ==
                identity(os.stat(self.path.name, dir_fd=self.parent, follow_symlinks=False)),
                "selected receipt changed")
        require(self.parent_before == identity(os.fstat(self.parent)) ==
                identity(self.path.parent.lstat()), "selected receipt directory changed")

    def read(self, consume):
        self.recheck()
        os.lseek(self.fd, 0, os.SEEK_SET)
        read_regular(self.fd, self.max_bytes, consume)
        self.recheck()

    def bytes(self):
        raw = bytearray()
        self.read(raw.extend)
        return bytes(raw)

    def verify(self):
        h = hashlib.sha256()
        self.read(h.update)
        require(h.hexdigest() == self.selected, "selected receipt digest changed")


def report(observations):
    expected = ("partition", "python_tls", "rust_tls") if "rust_tls" in observations else (
        "partition", "python_tls")
    require(tuple(observations) == expected, "incomplete selected suite")
    return {
        "schema_version": 1,
        "kind": "offline_isolated_jetstream_drill_review",
        "drills": observations,
        "drill_count": len(observations),
        "selected_receipt_bytes_verified": True,
        "recorded_drill_contracts_verified": True,
        "rust_adapter_receipt_selected": "rust_tls" in observations,
        "independent_execution_verified": False,
        "physical_multi_host_qualified": False,
        "production_transport_qualified": False,
        "deployment_authorized": False,
    }


def review(partition, python_tls, rust_tls=None):
    selections = {"partition": partition, "python_tls": python_tls}
    if rust_tls is not None:
        selections["rust_tls"] = rust_tls
    with ExitStack() as stack:
        # Retain all descriptors across parsing and the final digest pass.
        leaves = {kind: Leaf(stack, path, selected)
                  for kind, (path, selected) in selections.items()}
        require(len({leaf.before[:2] for leaf in leaves.values()}) == len(leaves),
                "duplicate selected receipt identity")
        require(len({leaf.selected for leaf in leaves.values()}) == len(leaves),
                "duplicate selected digest")
        observations = {kind: parse(leaf.bytes(), leaf.selected, kind)
                        for kind, leaf in leaves.items()}
        result = report(observations)
        for leaf in leaves.values():
            leaf.verify()
        for leaf in leaves.values():
            leaf.recheck()
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--partition", nargs=2, metavar=("FILE", "SHA256"), required=True)
    parser.add_argument("--python-tls", nargs=2, metavar=("FILE", "SHA256"), required=True)
    parser.add_argument("--rust-tls", nargs=2, metavar=("FILE", "SHA256"))
    args = parser.parse_args()
    try:
        result = review(args.partition, args.python_tls, args.rust_tls)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError, OverflowError):
        print("JetStream drill receipt review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
