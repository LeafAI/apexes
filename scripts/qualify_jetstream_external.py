#!/usr/bin/env python3
"""Operator-driven synthetic broker-loss qualification; never controls remote hosts."""
import argparse
import asyncio
import importlib.metadata
import json
import os
import pathlib
import ssl
import subprocess
import sys
import time

import nats
from nats.js.errors import NotFoundError

from jetstream_external_bundle import NODES, private_write
from jetstream_external_node import load_bundle, private_file
from qualify_jetstream_remote import provision, provision_replay, rust_payloads, verify_replay, wait_worker
from qualify_jetstream_replicas import current_cluster, wait_for
from qualify_jetstream_scopes import example


class Observer:
    def __init__(self, root):
        self.root = root
        self.manifest, self.credentials = load_bundle(root)
        self.nodes = self.manifest["nodes"]
        self.cluster = "apexes-qual-" + self.manifest["run"]
        self.trust = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        self.trust.load_verify_locations(cadata=private_file(root / "ca.pem"))
        self.clients = []

    async def connect(self, node, account):
        role = f"{account}_admin"
        # Explicit single endpoint and generated trust root; no discovery or
        # fallback is allowed for administrative observations.
        async def quiet(_):
            pass
        nc = await nats.connect(
            f"tls://{self.nodes[node]}:4222", tls=self.trust, user=role,
            password=self.credentials[f"APEXES_{role.upper()}_PASSWORD"],
            inbox_prefix=f"_INBOX.apexes.{role}", allow_reconnect=False,
            connect_timeout=2, max_reconnect_attempts=1, error_cb=quiet,
            ping_interval=2,
        )
        self.clients.append(nc)
        # Pinned nats-py exposes initial INFO here; never log the whole INFO.
        info = nc._server_info
        if (info.get("server_name") != node or info.get("cluster") != self.cluster
                or info.get("version") != "2.15.3" or not info.get("server_id")
                or nc.discovered_servers or nc.connected_url.hostname != self.nodes[node]):
            raise RuntimeError("broker identity, cluster, version or advertised pool mismatch")
        return nc, info["server_id"]

    async def preflight(self):
        ids = {}
        for node in NODES:
            for account in ("testnet", "mainnet"):
                nc, identity = await self.connect(node, account)
                if node in ids and ids[node] != identity:
                    raise RuntimeError("broker identity changed during preflight")
                ids[node] = identity
                js = nc.jetstream(timeout=5)
                info = await wait_for(js.account_info, lambda _: True, "empty account metadata")
                if info.streams != 0 or info.consumers != 0 or info.storage != 0 or info.memory != 0:
                    raise RuntimeError("qualification requires empty synthetic accounts")
        if len(set(ids.values())) != 3:
            raise RuntimeError("brokers must have distinct server identities")
        return ids

    async def unavailable(self, node):
        # A successful TCP connect is not proof of an outage, even if TLS
        # authentication fails. Observe two consecutive unavailable sockets.
        consecutive = 0
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            try:
                _, writer = await asyncio.wait_for(
                    asyncio.open_connection(self.nodes[node], 4222), timeout=1)
            except (OSError, asyncio.TimeoutError):
                consecutive += 1
                if consecutive >= 2:
                    return
            else:
                consecutive = 0
                writer.close()
                try:
                    await asyncio.wait_for(writer.wait_closed(), timeout=1)
                except (OSError, asyncio.TimeoutError):
                    pass
            await asyncio.sleep(0.5)
        raise RuntimeError("elected broker did not become unavailable")

    async def restarted(self, node, old_id):
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            try:
                nc, identity = await self.connect(node, "testnet")
            except (nats.errors.Error, OSError, asyncio.TimeoutError):
                await asyncio.sleep(0.5)
                continue
            if identity == old_id:
                raise RuntimeError("broker returned without a new process identity")
            return nc, identity
        raise RuntimeError("broker restart was not observed")

    async def close(self):
        results = await asyncio.gather(
            *(asyncio.wait_for(nc.close(), timeout=5) for nc in self.clients),
            return_exceptions=True)
        if any(isinstance(result, BaseException) for result in results):
            print("one or more observer connections did not close cleanly", file=sys.stderr)


def start_worker(observer, worker, leader, pool, log):
    # No admin, exchange or inherited deployment secrets are sent to the Rust worker.
    env = {"PATH": os.defpath, "LANG": "C",
           "APEXES_REMOTE_TEST_DIR": str(observer.root),
           "APEXES_REMOTE_ENDPOINTS": ",".join(f"tls://{observer.nodes[node]}:4222" for node in pool),
           "APEXES_REMOTE_LEADER": leader,
           "APEXES_REMOTE_CAPTURE_PASSWORD": observer.credentials["APEXES_TESTNET_CAPTURE_PASSWORD"],
           "APEXES_REMOTE_INBOX_PASSWORD": observer.credentials["APEXES_TESTNET_INBOX_PASSWORD"]}
    return subprocess.Popen(
        [worker, "--ignored", "--exact", "remote_tls_partition_worker", "--nocapture"],
        env=env, stdout=log, stderr=log)


async def recover(observer, worker_path, identities):
    members = set(NODES)
    test, main = example("testnet"), example("mainnet")
    name, durable = test[0]["name"], test[1]["name"]
    admin, _ = await observer.connect("node-0", "testnet")
    main_admin, _ = await observer.connect("node-0", "mainnet")
    js = admin.jetstream(timeout=5)
    await provision(js, test, members)
    await provision(main_admin.jetstream(timeout=5), main, members)
    await provision_replay(js, test, members)
    leader = (await js.stream_info(name)).cluster.leader
    majority = sorted(members - {leader})
    surviving, _ = await observer.connect(majority[0], "testnet")
    survivor = surviving.jetstream(timeout=5)
    log_fd = os.open(observer.root / "rust-worker.log", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(log_fd, "wb") as log:
        worker = start_worker(observer, worker_path, leader, [leader, *majority], log)
        try:
            await wait_worker(worker, observer.root / "rust-ready", 40)
            await wait_for(lambda: survivor.consumer_info(name, durable),
                           lambda v: v.ack_floor.stream_seq == 1 and v.num_ack_pending == 1,
                           "external committed first event and pending second")
            print(f"STOP ONLY the dedicated qualification broker {leader} now.", flush=True)
            await observer.unavailable(leader)
            await wait_for(lambda: survivor.stream_info(name),
                           lambda v: v.cluster and v.cluster.leader in majority and v.state.messages == 2,
                           "external surviving stream quorum")
            await wait_for(lambda: survivor.consumer_info(name, durable),
                           lambda v: v.cluster and v.cluster.leader in majority
                           and v.ack_floor.stream_seq == 1 and v.num_ack_pending == 1,
                           "external surviving consumer quorum")
            private_write(observer.root / "rust-continue", "continue")
            await wait_worker(worker, None, 75)
            # It must remain unavailable until the original clients have
            # recovered and the worker has committed all three events.
            await observer.unavailable(leader)
            print(f"RESTART ONLY {leader} with its existing qualification store now.", flush=True)
            _, new_id = await observer.restarted(leader, identities[leader])
        finally:
            if worker.poll() is None:
                worker.terminate()
                try:
                    worker.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    worker.kill()
                    worker.wait(timeout=5)
    await wait_for(lambda: survivor.stream_info(name),
                   lambda v: current_cluster(v, members) and v.state.messages == 3,
                   "restarted stream replicas")
    await wait_for(lambda: survivor.consumer_info(name, durable),
                   lambda v: current_cluster(v, members) and v.ack_floor.stream_seq == 3
                   and v.num_pending == v.num_ack_pending == 0, "restarted consumer replicas")
    replay = await verify_replay(survivor, test, rust_payloads(test), members)
    try:
        await survivor.stream_info(main[0]["name"])
    except NotFoundError:
        pass
    else:
        raise RuntimeError("foreign account stream is visible")
    other, _ = await observer.connect(majority[0], "mainnet")
    await wait_for(lambda: other.jetstream(timeout=5).stream_info(main[0]["name"]),
                   lambda v: current_cluster(v, members) and v.state.messages == 0,
                   "empty foreign scope after restart")
    return {"run": observer.manifest["run"], "broker_addresses": observer.nodes,
            "broker_ids_before": identities, "restarted_node": leader,
            "restarted_server_id": new_id, "replayed_sequences": replay,
            "rust_worker_passed": True, "healed_replicas_current": True,
            "foreign_scope_empty": True, "physical_multi_host_qualified": False,
            "operator_host_independence_attestation_required": True}


async def run(root, worker, preflight_only):
    observer = Observer(root)
    try:
        ids = await observer.preflight()
        if preflight_only:
            return {"run": observer.manifest["run"], "broker_ids": ids,
                    "empty_accounts": True, "physical_multi_host_qualified": False}
        # Single-use local admission: even a failed run cannot be retried
        # against an ambiguous partially provisioned cluster.
        private_write(root / "qualification-started", observer.manifest["run"])
        evidence = await recover(observer, worker, ids)
        private_write(root / "qualification-evidence.json", json.dumps(evidence, indent=2))
        return evidence
    finally:
        await observer.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=pathlib.Path, required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--preflight", action="store_true")
    mode.add_argument("--rust-test", type=pathlib.Path)
    args = parser.parse_args()
    if importlib.metadata.version("nats-py") != "2.17.0":
        raise ValueError("qualification requires pinned nats-py 2.17.0")
    if sys.flags.optimize:
        raise ValueError("qualification requires Python assertions enabled")
    root = args.directory.absolute()
    worker = str(args.rust_test.resolve(strict=True)) if args.rust_test else None
    evidence = asyncio.run(asyncio.wait_for(run(root, worker, args.preflight), timeout=300))
    print(json.dumps(evidence))


if __name__ == "__main__":
    main()
