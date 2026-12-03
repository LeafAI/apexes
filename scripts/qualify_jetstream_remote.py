#!/usr/bin/env python3
"""Qualify scoped TLS clients across a real routed cluster partition."""
import argparse
import asyncio
import importlib.metadata
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import time

import nats
from nats.js.api import ConsumerConfig, StreamConfig
from nats.js.errors import APIError, NotFoundError

from jetstream_namespace import Topology
from jetstream_tls_cluster import TlsCluster
from qualify_jetstream import MARKET_PAYLOAD, next_message
from qualify_jetstream_replicas import current_cluster, wait_for
from qualify_jetstream_scopes import example, publish


async def client(cluster, name, nodes, clients, errors, reconnect=False):
    async def error_cb(error):
        errors.append(str(error))
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if any(p.poll() is not None for p in cluster.processes.values()):
            raise RuntimeError("isolated TLS broker exited")
        try:
            nc = await nats.connect(
                [cluster.urls[node] for node in nodes], tls=cluster.trust(),
                user=name, password=cluster.passwords[name],
                inbox_prefix=f"_INBOX.apexes.{name}", dont_randomize=True,
                allow_reconnect=reconnect, max_reconnect_attempts=3 if reconnect else 0,
                reconnect_time_wait=0.2, connect_timeout=1,
                ping_interval=1, max_outstanding_pings=2, error_cb=error_cb,
            )
            clients.append(nc)
            return nc
        except (OSError, nats.errors.Error):
            await asyncio.sleep(0.1)
    raise RuntimeError("TLS broker connection failed")


async def provision(js, scope, members):
    stream, consumer, _ = scope
    await wait_for(js.account_info, lambda _: True, "account metadata leader")
    deadline = time.monotonic() + 25
    while True:
        try:
            await js.add_stream(config=StreamConfig.from_response({**stream, "num_replicas": 3}))
            break
        except APIError as error:
            if error.err_code != 10005 or time.monotonic() >= deadline:
                raise
            await asyncio.sleep(0.5)
    await js.add_consumer(stream["name"], config=ConsumerConfig.from_response(
        {**consumer, "num_replicas": 3}))
    await wait_for(lambda: js.stream_info(stream["name"]),
                   lambda info: current_cluster(info, members), "current stream replicas")
    await wait_for(lambda: js.consumer_info(stream["name"], consumer["name"]),
                   lambda info: current_cluster(info, members), "current consumer replicas")


HEAL_CONVERGENCE_SECONDS = 60
REMOTE_DRILL_SECONDS = 210


def replica_diagnostics(info, members):
    # Fixed synthetic node identities only; never dump server responses,
    # credentials, account names, subjects or arbitrary exception messages.
    cluster = info.cluster
    if cluster is None:
        return {"leader": None, "replicas": []}
    replicas = cluster.replicas or []
    return {"leader": cluster.leader if cluster.leader in members else None,
            "replicas": sorted([{"node": replica.name,
                                 "current": bool(replica.current),
                                 "offline": bool(replica.offline)}
                                for replica in replicas if replica.name in members],
                               key=lambda value: value["node"]),
            "unexpected_replica_count": sum(replica.name not in members for replica in replicas)}


async def wait_healed(operation, predicate, label, members, deadline):
    """Read-only convergence polls under a shared monotonic healing deadline."""
    last = None
    polls = errors = 0
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            polls += 1
            value = await asyncio.wait_for(operation(), timeout=min(5, remaining))
            last = replica_diagnostics(value, members)
            if predicate(value):
                if time.monotonic() < deadline:
                    return value
                break
        except (APIError, nats.errors.Error, OSError, asyncio.TimeoutError):
            errors += 1
        remaining = deadline - time.monotonic()
        if remaining > 0:
            await asyncio.sleep(min(0.2, remaining))
    print(f"{label}: {polls} polls, {errors} read errors; last observed replica state {json.dumps(last, sort_keys=True)}",
          file=sys.stderr, flush=True)
    raise RuntimeError(f"timed out waiting for {label}")


REPLAY_DURABLE = "remote-replay"


async def provision_replay(js, scope, members):
    stream, consumer, _ = scope
    # Create the verifier before fault injection. Stream/consumer convergence
    # does not necessarily mean the metadata leader is ready for mutations.
    await js.add_consumer(stream["name"], config=ConsumerConfig.from_response(
        {**consumer, "name": REPLAY_DURABLE, "durable_name": REPLAY_DURABLE, "num_replicas": 3}))
    await wait_for(lambda: js.consumer_info(stream["name"], REPLAY_DURABLE),
                   lambda v: current_cluster(v, members) and v.ack_floor.stream_seq == 0
                   and v.num_pending == 0, "initial replay durable replicas")


async def fetch_replay(subscription, expected):
    # Replicas can report current before the elected consumer can serve a
    # pull. Only a timeout with no returned delivery is retryable. Each
    # pull expires on the broker; never retry a publish or an ambiguous ACK.
    for attempt in range(1, 5):
        try:
            messages = await subscription.fetch(1, timeout=8)
            assert len(messages) == 1, "replay pull did not return exactly one delivery"
            return messages[0]
        except nats.errors.TimeoutError as error:
            if attempt == 4:
                raise RuntimeError(f"replay sequence {expected} unavailable after four pulls") from error
            print(f"replay sequence {expected}: empty pull {attempt}; awaiting consumer leadership",
                  file=sys.stderr, flush=True)


async def verify_replay(js, scope, payloads, members):
    stream, _, producer = scope
    await wait_for(lambda: js.consumer_info(stream["name"], REPLAY_DURABLE),
                   lambda v: current_cluster(v, members) and v.ack_floor.stream_seq == 0
                   and v.num_ack_pending == 0 and v.num_pending == len(payloads),
                   "healed replay durable with complete retained prefix")
    replay = await js.pull_subscribe_bind(stream=stream["name"], consumer=REPLAY_DURABLE)
    observed = []
    for expected in range(1, len(payloads) + 1):
        msg = await fetch_replay(replay, expected)
        assert msg.data == payloads[expected - 1]
        event = json.loads(msg.data)
        assert event["producer"] == producer and event["sequence"] == expected
        assert msg.metadata.sequence.stream == expected
        observed.append(expected)
        await msg.ack_sync(timeout=5)
    await wait_for(lambda: js.consumer_info(stream["name"], REPLAY_DURABLE),
                   lambda v: current_cluster(v, members)
                   and v.ack_floor.stream_seq == len(payloads)
                   and v.num_pending == 0 and v.num_ack_pending == 0,
                   "verified replay durable acknowledgments")
    return observed


async def wait_worker(worker, ready, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        status = worker.poll()
        if status is not None:
            if ready is None and status == 0:
                return
            raise RuntimeError(f"Rust qualification worker exited: {status}")
        if ready is not None and ready.is_file():
            return
        await asyncio.sleep(0.1)
    raise RuntimeError("Rust qualification worker deadline elapsed")


def rust_payloads(scope):
    _, _, producer = scope
    payloads = []
    for sequence in range(1, 4):
        value = json.loads(MARKET_PAYLOAD)
        value["producer"] = producer
        value["sequence"] = sequence
        payloads.append(json.dumps(value, separators=(",", ":")).encode())
    return payloads


async def exercise(cluster, topology, rust_test):
    clients, errors = [], []
    members = set(cluster.urls)
    test, main = example("testnet"), example("mainnet")
    stream, consumer, _ = test
    name, durable = stream["name"], consumer["name"]
    worker, worker_log = None, None
    try:
        admin = await client(cluster, "testnet_admin", ["node-0"], clients, errors)
        main_admin = await client(cluster, "mainnet_admin", ["node-0"], clients, errors)
        js = admin.jetstream(timeout=5)
        main_js = main_admin.jetstream(timeout=5)
        await provision(js, test, members)
        await provision(main_js, main, members)
        await provision_replay(js, test, members)
        print("both scoped streams provisioned", file=sys.stderr, flush=True)
        info = await js.stream_info(name)
        isolated = info.cluster.leader
        majority = members - {isolated}
        pool = [isolated, *sorted(majority)]
        majority_admin = await client(cluster, "testnet_admin", [pool[1]], clients, errors)
        survivor = majority_admin.jetstream(timeout=5)
        if rust_test is not None:
            # The same original Rust clients and durable handles survive the
            # outage. The child gets only restricted runtime credentials.
            env = os.environ.copy()
            env.update({
                "APEXES_REMOTE_TEST_DIR": str(cluster.root),
                "APEXES_REMOTE_ENDPOINTS": ",".join(cluster.urls[node] for node in pool),
                "APEXES_REMOTE_LEADER": isolated,
                "APEXES_REMOTE_CAPTURE_PASSWORD": cluster.passwords["testnet_capture"],
                "APEXES_REMOTE_INBOX_PASSWORD": cluster.passwords["testnet_inbox"],
            })
            worker_log = (cluster.root / "rust-worker.log").open("wb")
            worker = subprocess.Popen(
                [rust_test, "--ignored", "--exact", "remote_tls_partition_worker", "--nocapture"],
                env=env, stdout=worker_log, stderr=worker_log,
            )
            await wait_worker(worker, cluster.root / "rust-ready", 40)
        else:
            capture = await client(cluster, "testnet_capture", pool, clients, errors, reconnect=True)
            inbox = await client(cluster, "testnet_inbox", pool, clients, errors, reconnect=True)
            assert capture.connected_url.hostname == inbox.connected_url.hostname == topology.addresses[isolated]
            assert not capture.discovered_servers and not inbox.discovered_servers
            cap_js, in_js = capture.jetstream(timeout=5), inbox.jetstream(timeout=5)
            assert (await cap_js.stream_info(name)).config.subjects == stream["subjects"]
            assert (await in_js.consumer_info(name, durable)).name == durable
            first, _ = await publish(cap_js, test, 1)
            second, _ = await publish(cap_js, test, 2)
            sub = await in_js.pull_subscribe_bind(stream=name, consumer=durable)
            msg = await next_message(sub)
            assert msg.data == first
            await msg.ack_sync(timeout=5)
            pending = await next_message(sub)
            assert pending.data == second
        await wait_for(lambda: survivor.consumer_info(name, durable),
                       lambda v: v.ack_floor.stream_seq == 1 and v.num_ack_pending == 1,
                       "first committed ack and pending second")
        print(f"isolating {isolated}", file=sys.stderr, flush=True)
        topology.partition_client(isolated)
        await wait_for(lambda: survivor.stream_info(name),
                       lambda v: v.cluster and v.cluster.leader in majority and v.state.messages == 2,
                       "surviving stream quorum")
        await wait_for(lambda: survivor.consumer_info(name, durable),
                       lambda v: v.cluster and v.cluster.leader in majority and v.ack_floor.stream_seq == 1,
                       "surviving consumer quorum")
        if worker is not None:
            (cluster.root / "rust-continue").write_text("continue")
            await wait_worker(worker, None, 75)
            # A test filter matching zero tests cannot reach rust-ready.
            payloads = rust_payloads(test)
        else:
            # Keep the original clients and pull subscription: require both
            # transports to reconnect to a different explicitly trusted endpoint.
            addresses = {topology.addresses[node] for node in majority}
            # nats-py awaits asyncio's TLS close_notify on the blackholed
            # connection before dialing another endpoint. Its default SSL
            # shutdown deadline is 30 seconds, separate from connect_timeout.
            # Allow that bounded shutdown plus ping detection and pool dialing;
            # do not change the actual Rust runtime's connection policy.
            deadline = time.monotonic() + 50
            while time.monotonic() < deadline:
                if all(nc.is_connected and nc.connected_url.hostname in addresses
                       and not nc.discovered_servers and nc.stats["reconnects"] >= 1
                       for nc in (capture, inbox)):
                    break
                await asyncio.sleep(0.2)
            else:
                states = [(nc.is_connected, nc.is_reconnecting, nc.is_closed,
                           nc.connected_url.hostname if nc.connected_url else None,
                           nc.stats["reconnects"]) for nc in (capture, inbox)]
                raise RuntimeError(f"scoped TLS client reconnect deadline: {states}")
            print("both original clients reconnected to majority", file=sys.stderr, flush=True)
            retry = (await sub.fetch(1, timeout=8))[0]
            assert retry.data == second and retry.metadata.num_delivered >= 2
            await retry.ack_sync(timeout=5)
            _, duplicate = await publish(cap_js, test, 1)
            assert duplicate.duplicate
            third, fresh = await publish(cap_js, test, 3)
            assert not fresh.duplicate
            msg = await next_message(sub)
            assert msg.data == third and msg.metadata.sequence.stream == 3
            await msg.ack_sync(timeout=5)
            # Permission enforcement must survive transport reconnect.
            before = len(errors)
            forbidden = main[0]["subjects"][0]
            await capture.publish(forbidden, b"forbidden")
            await capture.flush(timeout=2)
            async def permission_error():
                return any("permissions violation" in e.lower() and forbidden in e.lower()
                           for e in errors[before:])
            await wait_for(permission_error, bool, "cross-account publish denial after reconnect")
            payloads = [first, second, third]
        try:
            await survivor.stream_info(main[0]["name"])
        except NotFoundError:
            pass
        else:
            raise AssertionError("foreign account stream visible")
        route_drops = topology.dropped_packets()
        client_drops = topology.dropped_packets("input") + topology.dropped_packets("output")
        assert route_drops > 0 and client_drops > 0
        assert all(p.poll() is None for p in cluster.processes.values())
        print("majority ACK, dedup, ACL checks passed; healing", file=sys.stderr, flush=True)
        topology.heal()
        heal_started = time.monotonic()
        heal_deadline = heal_started + HEAL_CONVERGENCE_SECONDS
        await wait_healed(lambda: survivor.stream_info(name),
                          lambda v: current_cluster(v, members) and v.state.messages == 3,
                          "healed stream replicas", members, heal_deadline)
        await wait_healed(lambda: survivor.consumer_info(name, durable),
                          lambda v: current_cluster(v, members)
                          and v.ack_floor.stream_seq == 3 and v.num_ack_pending == 0,
                          "healed consumer replicas", members, heal_deadline)
        heal_elapsed_ms = int((time.monotonic() - heal_started) * 1000)
        print(f"stream and consumer converged in {heal_elapsed_ms / 1000:.3f}s",
              file=sys.stderr, flush=True)
        replay = await verify_replay(survivor, test, payloads, members)
        await wait_for(lambda: survivor.stream_info(name),
                       lambda v: current_cluster(v, members) and v.state.messages == 3,
                       "post-replay stream replicas")
        await wait_for(lambda: survivor.consumer_info(name, durable),
                       lambda v: current_cluster(v, members)
                       and v.ack_floor.stream_seq == 3 and v.num_ack_pending == 0
                       and v.num_pending == 0, "post-replay runtime acknowledgments")
        main_survivor = await client(cluster, "mainnet_admin", [pool[1]], clients, errors)
        main_observer = main_survivor.jetstream(timeout=5)
        await wait_for(lambda: main_observer.stream_info(main[0]["name"]),
                       lambda v: current_cluster(v, members) and v.state.messages == 0,
                       "healed empty foreign-account stream")
        return {"isolated_leader": isolated, "broker_namespaces": 3,
                "route_drops": route_drops, "client_drops": client_drops,
                "original_clients_reconnected": True, "rust_adapter": rust_test is not None, "cross_account_denied_after_reconnect": True,
                "healed_replicas_current": True, "heal_convergence_ms": heal_elapsed_ms,
                "heal_convergence_budget_ms": HEAL_CONVERGENCE_SECONDS * 1000, "replayed_sequences": replay,
                "physical_multi_host_qualified": False}
    finally:
        # Preserve the original failure when cleanup itself fails. Healing the
        # private topology first allows TLS close_notify even after a failed
        # reconnect assertion, without touching any host firewall.
        failed = sys.exc_info()[0] is not None
        topology.heal()
        if worker is not None and worker.poll() is None:
            worker.terminate()
            try:
                worker.wait(timeout=3)
            except subprocess.TimeoutExpired:
                worker.kill()
                worker.wait(timeout=5)
        if worker_log is not None:
            worker_log.close()
        closed = await asyncio.gather(
            *(asyncio.wait_for(nc.close(), timeout=8) for nc in clients),
            return_exceptions=True,
        )
        cleanup_errors = [type(result).__name__ for result in closed
                          if isinstance(result, BaseException)]
        if cleanup_errors:
            message = f"isolated TLS client cleanup errors: {cleanup_errors}"
            if failed:
                print(message, file=sys.stderr, flush=True)
            else:
                raise RuntimeError(message)


async def run(binary, rust_test):
    with tempfile.TemporaryDirectory(prefix="apexes-remote-") as directory, Topology() as topology:
        root = pathlib.Path(directory)
        with TlsCluster(root, topology, binary) as cluster:
            try:
                return await exercise(cluster, topology, rust_test)
            except Exception:
                # Only isolated server diagnostics; never print credentials/configs.
                for name in cluster.processes:
                    log = (root / f"{name}.log").read_text(errors="replace")
                    print(f"{name}: {log[-3000:]}", file=sys.stderr)
                worker_log = root / "rust-worker.log"
                if worker_log.is_file():
                    print(worker_log.read_text(errors="replace")[-5000:], file=sys.stderr)
                raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nats-server", required=True)
    parser.add_argument("--rust-test", help="absolute path to compiled Rust integration test executable")
    parser.add_argument("--isolated-parent", type=int, help=argparse.SUPPRESS)
    args = parser.parse_args()
    binary = str(pathlib.Path(args.nats_server).resolve(strict=True))
    namespace = pathlib.Path("/proc/self/ns/net").stat().st_ino
    if args.isolated_parent is None:
        command = ["unshare", "--net", "--mount", "--", sys.executable, "-B",
                   str(pathlib.Path(__file__).resolve()), "--nats-server", binary,
                   "--isolated-parent", str(namespace)]
        if args.rust_test is not None:
            command += ["--rust-test", str(pathlib.Path(args.rust_test).resolve(strict=True))]
        subprocess.run(command, check=True)
        return
    if namespace == args.isolated_parent or namespace == pathlib.Path("/proc/1/ns/net").stat().st_ino:
        raise RuntimeError("network namespace isolation failed")
    assert importlib.metadata.version("nats-py") == "2.17.0"
    version = subprocess.check_output([binary, "--version"], text=True, timeout=5).strip()
    assert version == "nats-server: v2.15.3", version
    result = asyncio.run(asyncio.wait_for(run(binary, args.rust_test), timeout=REMOTE_DRILL_SECONDS))
    result.update({"server": version, "client": "async-nats 0.53.0" if args.rust_test else "nats-py 2.17.0",
                   "tls": True, "scoped_acl": True})
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
