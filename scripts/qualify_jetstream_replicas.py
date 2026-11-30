#!/usr/bin/env python3
"""Real, isolated three-process JetStream failover qualification."""
import argparse
import asyncio
import importlib.metadata
import json
import pathlib
import secrets
import socket
import subprocess
import tempfile
import time

import nats
from nats.js.api import (
    AckPolicy, ConsumerConfig, DeliverPolicy, DiscardPolicy,
    RetentionPolicy, StorageType, StreamConfig,
)
from nats.js.errors import APIError, FetchTimeoutError

from qualify_jetstream import connect, next_message, start_server, stop_server

STREAM = "APEXES_REPLICA_QUAL"
SUBJECT = "apexes.replica.market"
DURABLE = "replica-worker"


def ports():
    sockets = [socket.socket() for _ in range(6)]
    try:
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


async def wait_for(operation, predicate, label):
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        try:
            value = await operation()
            if predicate(value):
                return value
        except (APIError, nats.errors.Error, OSError):
            pass
        await asyncio.sleep(0.2)
    raise RuntimeError(f"timed out waiting for {label}")


def current_cluster(info, members):
    cluster = info.cluster
    if not cluster or cluster.leader not in members:
        return False
    replicas = cluster.replicas or []
    return (len(replicas) == len(members) - 1
            and {r.name for r in replicas} == members - {cluster.leader}
            and all(r.current and not r.offline for r in replicas))


async def configure(js):
    await wait_for(
        js.account_info, lambda info: True, "JetStream metadata leader",
    )
    config = StreamConfig(
        name=STREAM, subjects=[SUBJECT], storage=StorageType.FILE,
        retention=RetentionPolicy.LIMITS, discard=DiscardPolicy.NEW,
        max_msgs=16, max_bytes=1024 * 1024, max_msg_size=1024,
        max_age=3600, num_replicas=3, duplicate_window=120,
    )
    # Retry only a definitive placement rejection while peers discover
    # each other. Timeouts and other errors are ambiguous, not retried.
    deadline = time.monotonic() + 25
    while True:
        try:
            await js.add_stream(config=config)
            break
        except APIError as error:
            if error.err_code != 10005 or time.monotonic() >= deadline:
                raise
            await asyncio.sleep(0.5)
    await js.add_consumer(STREAM, config=ConsumerConfig(
        durable_name=DURABLE, filter_subject=SUBJECT,
        ack_policy=AckPolicy.EXPLICIT, deliver_policy=DeliverPolicy.ALL,
        ack_wait=2, max_ack_pending=1, max_deliver=20, num_replicas=3,
    ))


async def publish(js, value):
    return await js.publish(
        SUBJECT, value.encode(), headers={"Nats-Msg-Id": value}, timeout=5,
    )


async def failover(binary, configs, urls, logs, processes):
    members = set(configs)
    nc = await connect(processes["node-0"], urls["node-0"])
    try:
        js = nc.jetstream(timeout=5)
        await configure(js)
        info = await wait_for(
            lambda: js.stream_info(STREAM),
            lambda info: current_cluster(info, members), "three current stream replicas",
        )
        await wait_for(
            lambda: js.consumer_info(STREAM, DURABLE),
            lambda info: current_cluster(info, members), "three current consumer replicas",
        )
        first = await publish(js, "market-1")
        second = await publish(js, "market-2")
        assert (first.seq, second.seq) == (1, 2)
        sub = await js.pull_subscribe_bind(consumer=DURABLE, stream=STREAM)
        msg = await next_message(sub)
        assert msg.data == b"market-1" and msg.metadata.sequence.stream == 1
        await msg.ack_sync(timeout=5)
        outstanding = await next_message(sub)
        assert outstanding.data == b"market-2" and outstanding.metadata.sequence.stream == 2
        await wait_for(
            lambda: js.consumer_info(STREAM, DURABLE),
            lambda info: info.ack_floor.stream_seq == 1 and info.num_ack_pending == 1,
            "first acknowledgment and second pending",
        )
        info = await wait_for(
            lambda: js.stream_info(STREAM),
            lambda info: current_cluster(info, members), "stream leader before failure",
        )
        failed = info.cluster.leader
    finally:
        await nc.close()

    # Kill only the elected child; no graceful server shutdown here.
    processes[failed].kill()
    processes[failed].wait(timeout=5)
    survivor = sorted(members - {failed})[0]
    nc = await connect(processes[survivor], urls[survivor])
    try:
        js = nc.jetstream(timeout=5)
        info = await wait_for(
            lambda: js.stream_info(STREAM),
            lambda info: info.cluster is not None
            and info.cluster.leader in members - {failed}
            and info.state.messages == 2,
            "new stream leader with retained messages",
        )
        elected = info.cluster.leader
        await wait_for(
            lambda: js.consumer_info(STREAM, DURABLE),
            lambda info: info.cluster is not None
            and info.cluster.leader in members - {failed}
            and info.ack_floor.stream_seq == 1,
            "surviving consumer acknowledgment",
        )
        sub = await js.pull_subscribe_bind(consumer=DURABLE, stream=STREAM)
        msg = await next_message(sub)
        assert msg.data == b"market-2" and msg.metadata.sequence.stream == 2
        assert msg.metadata.num_delivered >= 2
        await msg.ack_sync(timeout=5)
        duplicate = await publish(js, "market-1")
        assert duplicate.duplicate and duplicate.seq == 1
        fresh = await publish(js, "market-3")
        assert fresh.seq == 3
        msg = await next_message(sub)
        assert msg.data == b"market-3" and msg.metadata.sequence.stream == 3
        await msg.ack_sync(timeout=5)
        processes[failed] = start_server(binary, configs[failed], logs[failed])
        await wait_for(
            lambda: js.stream_info(STREAM),
            lambda info: current_cluster(info, members) and info.state.messages == 3,
            "restarted stream replica catch-up",
        )
        await wait_for(
            lambda: js.consumer_info(STREAM, DURABLE),
            lambda info: current_cluster(info, members)
            and info.ack_floor.stream_seq == 3 and info.num_ack_pending == 0,
            "restarted consumer replica catch-up",
        )
        try:
            await sub.fetch(1, timeout=0.5)
            raise AssertionError("acknowledged message was redelivered")
        except (FetchTimeoutError, nats.errors.TimeoutError):
            pass
        await js.add_consumer(STREAM, config=ConsumerConfig(
            durable_name="replica-replay", ack_policy=AckPolicy.EXPLICIT,
            deliver_policy=DeliverPolicy.ALL, max_ack_pending=1, num_replicas=3,
        ))
        replay = await js.pull_subscribe_bind(consumer="replica-replay", stream=STREAM)
        observed = []
        for _ in range(3):
            msg = await next_message(replay)
            observed.append((msg.metadata.sequence.stream, msg.data.decode()))
            await msg.ack_sync(timeout=5)
        assert observed == [(1, "market-1"), (2, "market-2"), (3, "market-3")]
        return {
            "failed_stream_leader": failed, "elected_stream_leader": elected,
            "surviving_quorum_publish_dedup_redelivery": True,
            "three_stream_and_consumer_replicas_current": True,
            "replayed_sequences": [seq for seq, _ in observed],
        }
    finally:
        await nc.close()


async def run(binary):
    with tempfile.TemporaryDirectory(prefix="apexes-jetstream-replicas-") as directory:
        root = pathlib.Path(directory)
        # Allocate all six ports together (no duplicate within this experiment).
        allocated = ports()
        client_ports, route_ports = allocated[:3], allocated[3:]
        token = secrets.token_hex(32)
        configs, urls, logs, processes = {}, {}, {}, {}
        try:
            for i in range(3):
                name = f"node-{i}"
                config = root / f"{name}.conf"
                routes = ", ".join(
                    f'"nats-route://127.0.0.1:{port}"'
                    for j, port in enumerate(route_ports) if j != i
                )
                config.write_text(
                    f'server_name: "{name}"\nhost: "127.0.0.1"\nport: {client_ports[i]}\n'
                    f'authorization {{ token: "{token}" }}\n'
                    f'jetstream {{ store_dir: "{root / name}"; max_mem_store: 16MB; max_file_store: 64MB }}\n'
                    f'cluster {{ name: "apexes-qual"; host: "127.0.0.1"; port: {route_ports[i]}; routes: [{routes}] }}\n'
                )
                config.chmod(0o600)
                configs[name] = config
                urls[name] = f"nats://{token}@127.0.0.1:{client_ports[i]}"
                logs[name] = (root / f"{name}.log").open("wb")
            for name, config in configs.items():
                processes[name] = start_server(binary, config, logs[name])
            return await failover(binary, configs, urls, logs, processes)
        finally:
            cleanup_errors = []
            for process in processes.values():
                try:
                    stop_server(process)
                except (OSError, RuntimeError, subprocess.TimeoutExpired) as error:
                    cleanup_errors.append(error)
                    try:
                        if process.poll() is None:
                            process.kill()
                            process.wait(timeout=5)
                    except (OSError, subprocess.TimeoutExpired) as error:
                        cleanup_errors.append(error)
            for log in logs.values():
                log.close()
            if cleanup_errors:
                raise RuntimeError("isolated cluster cleanup failed") from cleanup_errors[0]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nats-server", required=True)
    args = parser.parse_args()
    binary = str(pathlib.Path(args.nats_server).resolve(strict=True))
    assert importlib.metadata.version("nats-py") == "2.17.0"
    version = subprocess.check_output([binary, "--version"], text=True, timeout=5).strip()
    assert version == "nats-server: v2.15.3", version
    result = asyncio.run(asyncio.wait_for(run(binary), timeout=150))
    result.update({"server": version, "client": "nats-py 2.17.0"})
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
