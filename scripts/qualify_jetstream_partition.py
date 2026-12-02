#!/usr/bin/env python3
"""Qualify three routed broker namespaces under a bidirectional partition."""
import argparse
import asyncio
import importlib.metadata
import json
import pathlib
import secrets
import subprocess
import sys
import tempfile

import nats
from nats.js.api import ConsumerConfig, AckPolicy, DeliverPolicy
from nats.js.errors import APIError

from jetstream_namespace import Topology
from jetstream_replay_readiness import REPLAY_DURABLE, retry_unavailable
from qualify_jetstream import connect, next_message, stop_server
from qualify_jetstream_replicas import (
    STREAM, SUBJECT, DURABLE, configure, current_cluster, wait_for,
)


async def publish(js, sequence):
    payload = f"market-{sequence}".encode()
    return await js.publish(SUBJECT, payload, headers={
        "Nats-Msg-Id": f"market-{sequence}", "Nats-Expected-Stream": STREAM,
    }, timeout=4)


async def exercise(t, processes, urls):
    members = set(processes)
    clients = []

    async def client(name):
        nc = await connect(processes[name], urls[name])
        clients.append(nc)
        return nc.jetstream(timeout=5)

    try:
        js = await client("node-0")
        await configure(js)
        await wait_for(lambda: js.stream_info(STREAM),
                       lambda v: current_cluster(v, members), "current stream replicas")
        await wait_for(lambda: js.consumer_info(STREAM, DURABLE),
                       lambda v: current_cluster(v, members), "current consumer replicas")
        assert (await publish(js, 1)).seq == 1
        assert (await publish(js, 2)).seq == 2
        sub = await js.pull_subscribe_bind(consumer=DURABLE, stream=STREAM)
        first = await next_message(sub)
        assert first.data == b"market-1"
        await first.ack_sync(timeout=5)
        pending = await next_message(sub)
        assert pending.data == b"market-2"
        await wait_for(lambda: js.consumer_info(STREAM, DURABLE),
                       lambda v: v.ack_floor.stream_seq == 1 and v.num_ack_pending == 1,
                       "first ack, second pending")
        info = await js.stream_info(STREAM)
        isolated = info.cluster.leader
        majority = members - {isolated}
        t.partition(isolated)
        survivor = sorted(majority)[0]
        majority_js = await client(survivor)
        await wait_for(lambda: majority_js.stream_info(STREAM),
                       lambda v: v.cluster is not None and v.cluster.leader in majority
                       and v.state.messages == 2, "majority election")
        await wait_for(lambda: majority_js.consumer_info(STREAM, DURABLE),
                       lambda v: v.cluster is not None and v.cluster.leader in majority
                       and v.ack_floor.stream_seq == 1, "majority consumer election")
        minority_js = await client(isolated)
        # The client remains connected to the minority. A failed/ambiguous
        # publish is not proof of absence until exact replay after healing.
        try:
            await publish(minority_js, 99)
        except (APIError, nats.errors.Error):
            pass
        else:
            raise AssertionError("minority acknowledged publish without quorum")
        sub = await majority_js.pull_subscribe_bind(consumer=DURABLE, stream=STREAM)
        retry = (await sub.fetch(1, timeout=8))[0]
        assert retry.data == b"market-2" and retry.metadata.sequence.stream == 2
        assert retry.metadata.num_delivered >= 2
        await retry.ack_sync(timeout=5)
        duplicate = await publish(majority_js, 1)
        assert duplicate.duplicate and duplicate.seq == 1
        assert (await publish(majority_js, 3)).seq == 3
        third = await next_message(sub)
        assert third.data == b"market-3"
        await third.ack_sync(timeout=5)
        dropped = t.dropped_packets()
        assert dropped > 0
        assert all(p.poll() is None for p in processes.values())
        t.heal()
        await wait_for(lambda: majority_js.stream_info(STREAM),
                       lambda v: current_cluster(v, members) and v.state.messages == 3,
                       "healed stream replicas")
        await wait_for(lambda: majority_js.consumer_info(STREAM, DURABLE),
                       lambda v: current_cluster(v, members)
                       and v.ack_floor.stream_seq == 3 and v.num_ack_pending == 0,
                       "healed consumer replicas")
        replay_retries = 0

        def count_retry():
            nonlocal replay_retries
            replay_retries += 1

        await retry_unavailable(lambda: majority_js.add_consumer(STREAM, config=ConsumerConfig(
            durable_name=REPLAY_DURABLE, ack_policy=AckPolicy.EXPLICIT,
            deliver_policy=DeliverPolicy.ALL, max_ack_pending=1, num_replicas=3,
        )), on_retry=count_retry)
        replay_info = await wait_for(
            lambda: majority_js.consumer_info(STREAM, REPLAY_DURABLE),
            lambda v: current_cluster(v, members), "current replay consumer replicas")
        assert replay_info.config.durable_name == REPLAY_DURABLE
        assert replay_info.config.ack_policy == AckPolicy.EXPLICIT
        assert replay_info.config.deliver_policy == DeliverPolicy.ALL
        assert replay_info.config.max_ack_pending == 1
        assert replay_info.config.num_replicas == 3
        assert replay_info.ack_floor.stream_seq == 0 and replay_info.num_ack_pending == 0
        replay = await majority_js.pull_subscribe_bind(consumer=REPLAY_DURABLE, stream=STREAM)
        observed = []
        for _ in range(3):
            msg = await retry_unavailable(lambda: next_message(replay), on_retry=count_retry,
                                          pull_status=True)
            observed.append((msg.metadata.sequence.stream, msg.data.decode()))
            await msg.ack_sync(timeout=5)
        assert observed == [(1, "market-1"), (2, "market-2"), (3, "market-3")]
        return {"isolated_leader": isolated, "namespace_nodes": 3, "dropped_packets": dropped,
                "minority_publish_not_acknowledged": True, "majority_publish_dedup_redelivery": True,
                "healed_replicas_current": True, "replayed_sequences": [1, 2, 3],
                "post_heal_replay_retries": replay_retries,
                "physical_multi_host_qualified": False}
    finally:
        for nc in clients:
            await nc.close()


async def run(binary):
    with tempfile.TemporaryDirectory(prefix="apexes-partition-") as directory, Topology() as t:
        root = pathlib.Path(directory)
        namespaces = {pathlib.Path(f"/proc/{holder.pid}/ns/net").stat().st_ino
                      for holder in t.holders.values()}
        assert len(namespaces) == 3 and t.parent not in namespaces
        token = secrets.token_hex(32)
        processes, logs, urls = {}, {}, {}
        try:
            for name, address in t.addresses.items():
                routes = ", ".join(f'"nats-route://{peer}:6222"'
                                   for other, peer in t.addresses.items() if other != name)
                config = root / f"{name}.conf"
                config.write_text(
                    f'server_name: "{name}"\nhost: "{address}"\nport: 4222\n'
                    f'authorization {{ token: "{token}" }}\n'
                    f'jetstream {{ store_dir: "{root / name}"; max_mem_store: 16MB; max_file_store: 64MB }}\n'
                    f'cluster {{ name: "apexes-qual"; host: "{address}"; port: 6222; routes: [{routes}] }}\n'
                )
                config.chmod(0o600)
                logs[name] = (root / f"{name}.log").open("wb")
                processes[name] = subprocess.Popen(t.argv(name, binary, "-c", str(config)),
                                                   stdout=logs[name], stderr=logs[name])
                urls[name] = f"nats://{token}@{address}:4222"
            return await exercise(t, processes, urls)
        finally:
            errors = []
            for process in processes.values():
                try:
                    stop_server(process)
                except (OSError, RuntimeError, subprocess.TimeoutExpired) as error:
                    errors.append(error)
                    if process.poll() is None:
                        process.kill()
                        process.wait(timeout=5)
            for log in logs.values():
                log.close()
            if errors:
                raise RuntimeError("broker cleanup failed") from errors[0]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nats-server", required=True)
    parser.add_argument("--isolated-parent", type=int, help=argparse.SUPPRESS)
    args = parser.parse_args()
    binary = str(pathlib.Path(args.nats_server).resolve(strict=True))
    namespace = pathlib.Path("/proc/self/ns/net").stat().st_ino
    if args.isolated_parent is None:
        # All network and firewall operations occur after unshare. Failure
        # to isolate is fatal; never fall back to the host namespace.
        subprocess.run(["unshare", "--net", "--mount", "--", sys.executable, "-B",
                        str(pathlib.Path(__file__).resolve()), "--nats-server", binary,
                        "--isolated-parent", str(namespace)], check=True)
        return
    if namespace == args.isolated_parent or namespace == pathlib.Path("/proc/1/ns/net").stat().st_ino:
        raise RuntimeError("network namespace isolation failed")
    assert importlib.metadata.version("nats-py") == "2.17.0"
    version = subprocess.check_output([binary, "--version"], text=True, timeout=5).strip()
    assert version == "nats-server: v2.15.3", version
    result = asyncio.run(asyncio.wait_for(run(binary), timeout=150))
    result.update({"server": version, "client": "nats-py 2.17.0"})
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
