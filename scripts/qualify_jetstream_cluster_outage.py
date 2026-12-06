#!/usr/bin/env python3
"""Qualify complete same-host three-replica process outage and restart.

All children, client ports, stores and authentication are disposable.
No host power-loss, multi-host, zero-delay durability or production claim.
"""
import argparse
import asyncio
import hashlib
import importlib.metadata
import json
from pathlib import Path
import secrets
import signal
import subprocess
import sys
import tempfile
import time

import nats
from nats.js.api import (AckPolicy, ConsumerConfig, DeliverPolicy, DiscardPolicy,
                         RetentionPolicy, StorageType, StreamConfig)
from nats.js.errors import FetchTimeoutError, NotFoundError

import qualify_jetstream as baseline
import qualify_jetstream_replicas as replicas

NODES = ("node-0", "node-1", "node-2")
STREAM = "APEXES_CLUSTER_OUTAGE"
SUBJECT = "apexes.outage.market"
DURABLE = "outage-worker"
REPLAY = "outage-replay"
ACK_WAIT = 5
REPLAY_CREATE_TIMEOUT_MS = 15_000
REPLAY_ABSENCE_ATTEMPTS = 3
REPLAY_ABSENCE_TIMEOUT = 5
REPLAY_ABSENCE_DELAY = 0.2
CONSUMER_NOT_FOUND = 10014
QUIESCENCE_MS = 1000
DEADLINE = 150
SERVER = "nats-server: v2.15.3"
CLIENT = "nats-py 2.17.0"
CLAIMS = ("power_loss_qualified", "physical_multi_host_qualified",
          "immediate_crash_qualified", "production_qualified", "deployment_authorized")


def require(condition, message):
    if not condition:
        raise ValueError(message)


class StageFailure(RuntimeError):
    """Bounded diagnostic with a fixed stage name, never broker URLs or tokens."""


async def stage(label, operation):
    try:
        return await operation
    except (asyncio.TimeoutError, nats.errors.Error) as error:
        raise StageFailure(f"{label}: {type(error).__name__}") from error


def body(sequence):
    return f"outage-market-{sequence}".encode("ascii")


def identity(sequence):
    return f"outage-id-{sequence}"


def digest(sequence):
    return hashlib.sha256(body(sequence)).hexdigest()


def stream_config():
    return StreamConfig(name=STREAM, subjects=[SUBJECT], storage=StorageType.FILE,
                        retention=RetentionPolicy.LIMITS, discard=DiscardPolicy.NEW,
                        num_replicas=3, max_msgs=16, max_bytes=1024*1024,
                        max_msg_size=1024, max_age=3600, duplicate_window=120)


def consumer_config(name):
    return ConsumerConfig(durable_name=name, filter_subject=SUBJECT,
                          ack_policy=AckPolicy.EXPLICIT, deliver_policy=DeliverPolicy.ALL,
                          num_replicas=3, ack_wait=ACK_WAIT, max_ack_pending=1,
                          max_deliver=20)


async def publish(js, sequence, duplicate=False):
    ack = await stage(f"publish sequence {sequence}", js.publish(SUBJECT, body(sequence), timeout=5,
                           headers={"Nats-Msg-Id": identity(sequence),
                                    "Nats-Expected-Stream": STREAM}))
    require(ack.stream == STREAM and ack.seq == sequence
            and (ack.duplicate is True) == duplicate, "unexpected publication")
    return {"sequence": sequence, "duplicate": duplicate}


async def fetch(sub, sequence, consumer, *, redelivered=False):
    rows = await stage(f"fetch {consumer} sequence {sequence}", sub.fetch(1, timeout=12))
    require(len(rows) == 1, "unexpected delivery count")
    msg = rows[0]
    meta = msg.metadata
    require(msg.subject == SUBJECT and msg.data == body(sequence) and
            msg.headers is not None and msg.headers.get("Nats-Msg-Id") == identity(sequence)
            and msg.headers.get("Nats-Expected-Stream") == STREAM
            and meta.stream == STREAM and meta.consumer == consumer
            and meta.sequence.stream == sequence and meta.sequence.consumer > 0,
            "unexpected message identity")
    require(2 <= meta.num_delivered <= 20 if redelivered else meta.num_delivered == 1,
            "unexpected delivery attempt")
    return msg, {"sequence": sequence, "message_id": identity(sequence),
                 "payload_sha256": digest(sequence), "deliveries": meta.num_delivered}


async def empty(sub):
    try:
        await sub.fetch(1, timeout=0.5)
    except (FetchTimeoutError, nats.errors.TimeoutError):
        return
    raise ValueError("unexpected delivery after acknowledged cursor")


def cluster_record(info):
    require(replicas.current_cluster(info, set(NODES)), "replicas are not all current")
    return {"leader": info.cluster.leader,
            "followers": sorted(r.name for r in info.cluster.replicas)}


def stream_matches(info, count):
    c, s = info.config, info.state
    expected = stream_config()
    return (all(getattr(c, key) == getattr(expected, key) for key in (
        "name", "subjects", "storage", "retention", "discard", "num_replicas",
        "max_msgs", "max_bytes", "max_msg_size", "max_age", "duplicate_window"))
        and (s.messages, s.first_seq, s.last_seq) == (count, 1, count)
        and replicas.current_cluster(info, set(NODES)))


def consumer_config_matches(info, name):
    c = info.config
    expected = consumer_config(name)
    return (info.name == name and info.stream_name == STREAM
            and all(getattr(c, key) == getattr(expected, key) for key in (
                "durable_name", "filter_subject", "ack_policy", "deliver_policy",
                "num_replicas", "ack_wait", "max_ack_pending", "max_deliver")))


def consumer_matches(info, name, floor, pending, unconsumed):
    return (consumer_config_matches(info, name)
            and (info.ack_floor.stream_seq, info.num_ack_pending, info.num_pending)
            == (floor, pending, unconsumed)
            and replicas.current_cluster(info, set(NODES)))


async def observe(label, operation, predicate):
    # Read-only observation may be repeated by the existing bounded poller.
    # Do not repeat mutating publish, acknowledgement, or provision operations.
    try:
        return await replicas.wait_for(operation, predicate, label)
    except RuntimeError as error:
        raise StageFailure(f"{label}: {type(error).__name__}") from error


def consumer_record(info):
    return {**cluster_record(info), "ack_floor": info.ack_floor.stream_seq,
            "ack_pending": info.num_ack_pending, "unconsumed": info.num_pending}


async def snapshot(js, count, floor, pending, unconsumed):
    stream = await observe(f"retained stream count {count}", lambda: js.stream_info(STREAM),
                           lambda i: stream_matches(i, count))
    consumer = await observe(f"retained consumer floor {floor}", lambda: js.consumer_info(STREAM, DURABLE),
                             lambda i: consumer_matches(i, DURABLE, floor, pending, unconsumed))
    return {"messages": count, "first_sequence": stream.state.first_seq,
            "last_sequence": stream.state.last_seq, "stream": cluster_record(stream),
            "consumer": consumer_record(consumer)}


async def provision(js):
    await observe("metadata leader", js.account_info, lambda _: True)
    # Reuse the existing placement retry policy: only retry an explicit
    # placement refusal, never an ambiguous timeout or a different error.
    from nats.js.errors import APIError
    deadline = time.monotonic() + 25
    while True:
        try:
            await js.add_stream(config=stream_config())
            break
        except APIError as exc:
            if exc.err_code != 10005 or time.monotonic() >= deadline:
                raise
            await asyncio.sleep(0.5)
    await stage("provision durable consumer", js.add_consumer(STREAM, config=consumer_config(DURABLE)))


async def before_outage(js):
    await provision(js)
    published = [await publish(js, i) for i in (1, 2, 3)]
    sub = await stage("bind durable consumer", js.pull_subscribe_bind(stream=STREAM, consumer=DURABLE))
    first, first_record = await fetch(sub, 1, DURABLE)
    await stage("ack durable sequence 1", first.ack_sync(timeout=5))
    second, second_record = await fetch(sub, 2, DURABLE)
    await stage("ack durable sequence 2", second.ack_sync(timeout=5))
    _, pending = await fetch(sub, 3, DURABLE)
    state = await snapshot(js, 3, 2, 1, 0)
    return {"publications": published, "acked": [first_record, second_record],
            "pending": pending, "state": state}


def kill_all(processes):
    require(set(processes) == set(NODES) and all(p.poll() is None for p in processes.values()),
            "incomplete running cluster")
    started = time.monotonic_ns()
    # Send every signal before waiting for any child. No graceful shutdown.
    for name in NODES:
        processes[name].kill()
    sent = time.monotonic_ns() - started
    killed = []
    for name in NODES:
        code = processes[name].wait(timeout=5)
        require(code == -signal.SIGKILL, "process did not exit by SIGKILL")
        killed.append({"node": name, "signal": "SIGKILL"})
    return {"signal_dispatch_ns": sent, "terminated": killed}


def untouched_replay(info):
    return (consumer_matches(info, REPLAY, 0, 0, 4)
            and info.ack_floor.consumer_seq == 0
            and info.delivered.consumer_seq == 0
            and info.delivered.stream_seq == 0
            and info.num_redelivered == 0)


async def require_replay_absent(js):
    """Repeat only timed-out read-only probes, never infer absence from silence."""
    for attempt in range(REPLAY_ABSENCE_ATTEMPTS):
        try:
            await asyncio.wait_for(
                js.consumer_info(STREAM, REPLAY, timeout=REPLAY_ABSENCE_TIMEOUT),
                timeout=REPLAY_ABSENCE_TIMEOUT)
        except NotFoundError as exc:
            if exc.code != 404 or exc.err_code != CONSUMER_NOT_FOUND:
                raise StageFailure("replay absence: unexpected not-found code") from exc
            return
        except asyncio.TimeoutError as exc:
            if attempt + 1 == REPLAY_ABSENCE_ATTEMPTS:
                raise StageFailure(f"replay absence: {type(exc).__name__}") from exc
            await asyncio.sleep(REPLAY_ABSENCE_DELAY)
        except nats.errors.Error as exc:
            raise StageFailure(f"replay absence: {type(exc).__name__}") from exc
        else:
            raise StageFailure("replay absence: consumer already exists")


async def admit_replay(js):
    """Exactly one creation request, after explicit consumer absence.

    A read-only probe timeout is not evidence of absence. A creation
    timeout is ambiguous and never retried. Never adopt a pre-existing
    consumer. Only a successful response followed by a fully current
    untouched cursor admits pulls.
    """
    await require_replay_absent(js)
    started = time.monotonic_ns()
    created = await stage("provision replay consumer", js.add_consumer(
        STREAM, config=consumer_config(REPLAY), timeout=REPLAY_CREATE_TIMEOUT_MS / 1000))
    elapsed = time.monotonic_ns() - started
    require(0 <= elapsed <= DEADLINE * 1_000_000_000, "invalid replay creation elapsed")
    require(consumer_config_matches(created, REPLAY), "unexpected replay creation response")
    initial = await observe("fully replicated untouched replay cursor",
                            lambda: js.consumer_info(STREAM, REPLAY), untouched_replay)
    # Recheck the returned observation instead of manufacturing cursor data.
    require(untouched_replay(initial), "replay consumer is not untouched")
    return {
        "absence_error_code": CONSUMER_NOT_FOUND,
        "creation_acknowledged": True,
        "creation_requests": 1,
        "creation_timeout_ms": REPLAY_CREATE_TIMEOUT_MS,
        "creation_elapsed_ns": elapsed,
        "initial_consumer": {
            **consumer_record(initial),
            "ack_floor_consumer_sequence": initial.ack_floor.consumer_seq,
            "delivered_consumer_sequence": initial.delivered.consumer_seq,
            "delivered_stream_sequence": initial.delivered.stream_seq,
            "redelivered": initial.num_redelivered,
        },
    }


async def after_outage(js):
    # No provisioning or replacement consumer is allowed before observing
    # the original recovered stream and durable consumer on all replicas.
    recovered = await snapshot(js, 3, 2, 1, 0)
    duplicate = [await publish(js, i, duplicate=True) for i in (1, 3)]
    sub = await stage("bind durable consumer", js.pull_subscribe_bind(stream=STREAM, consumer=DURABLE))
    message, redelivered = await fetch(sub, 3, DURABLE, redelivered=True)
    await stage("ack redelivered sequence 3", message.ack_sync(timeout=5))
    fresh = await publish(js, 4)
    message, last = await fetch(sub, 4, DURABLE)
    await stage("ack durable sequence 4", message.ack_sync(timeout=5))
    final = await snapshot(js, 4, 4, 0, 0)
    await empty(sub)
    admission = await admit_replay(js)
    replay = await stage("bind replay consumer", js.pull_subscribe_bind(stream=STREAM, consumer=REPLAY))
    observed = []
    for i in (1, 2, 3, 4):
        message, record = await fetch(replay, i, REPLAY)
        await stage(f"ack replay sequence {i}", message.ack_sync(timeout=5))
        observed.append(record)
    await empty(replay)
    replay_info = await observe("fully replicated replay cursor",
                                lambda: js.consumer_info(STREAM, REPLAY),
                                lambda i: consumer_matches(i, REPLAY, 4, 0, 0))
    # Re-observe the original consumer and stream after replay. Its
    # pre-replay cursor alone cannot establish this retained boundary.
    post_replay = await snapshot(js, 4, 4, 0, 0)
    # Require both consumers still empty after the independent replay.
    await empty(sub)
    return_post_replay = {
        "durable_consumer_empty_fetch": True,
        "replay_consumer_empty_fetch": True,
        "replay_consumer": consumer_record(replay_info),
        "durable_and_stream": post_replay,
    }
    return {"recovered": recovered, "duplicates": duplicate, "fresh": fresh,
            "redelivered": redelivered, "last": last, "final": final, "replayed": observed,
            "post_replay": return_post_replay, "replay_admission": admission}


def cluster_files(root, logs):
    allocated = replicas.ports()
    client_ports, route_ports = allocated[:3], allocated[3:]
    token = secrets.token_hex(32)
    configs, urls = {}, {}
    for i, name in enumerate(NODES):
        routes = ", ".join(f'"nats-route://127.0.0.1:{port}"'
                           for j, port in enumerate(route_ports) if j != i)
        config = root / f"{name}.conf"
        config.write_text(f'server_name: "{name}"\nhost: "127.0.0.1"\nport: {client_ports[i]}\n'
                          f'authorization {{ token: "{token}" }}\n'
                          f'jetstream {{ store_dir: "{root / name}"; max_mem_store: 16MB; max_file_store: 64MB }}\n'
                          f'cluster {{ name: "apexes-outage"; host: "127.0.0.1"; port: {route_ports[i]}; routes: [{routes}] }}\n')
        config.chmod(0o600)
        configs[name] = config
        urls[name] = f"nats://{token}@127.0.0.1:{client_ports[i]}"
        logs[name] = (root / f"{name}.log").open("wb")
    return configs, urls


async def run(binary):
    with tempfile.TemporaryDirectory(prefix="apexes-jetstream-cluster-outage-") as directory:
        root = Path(directory)
        logs, processes = {}, {}
        try:
            configs, urls = cluster_files(root, logs)
            for name in NODES:
                processes[name] = baseline.start_server(binary, configs[name], logs[name])
            nc = await stage("connect isolated cluster", baseline.connect(processes[NODES[0]], urls[NODES[0]]))
            try:
                before = await before_outage(nc.jetstream(timeout=5))
                started = time.monotonic_ns()
                await asyncio.sleep(QUIESCENCE_MS / 1000)
                waited = time.monotonic_ns() - started
                require(waited >= QUIESCENCE_MS * 1_000_000, "short quiescence")
                outage = kill_all(processes)
            finally:
                await nc.close()
            require(all(p.poll() == -signal.SIGKILL for p in processes.values()),
                    "not all original processes terminated")
            # Reopen the same per-node files/stores, never reset or recreate them.
            for name in NODES:
                processes[name] = baseline.start_server(binary, configs[name], logs[name])
            nc = await stage("connect isolated cluster", baseline.connect(processes[NODES[0]], urls[NODES[0]]))
            try:
                after = await after_outage(nc.jetstream(timeout=5))
            finally:
                await nc.close()
            return {"schema_version": 3, "kind": "synthetic_jetstream_cluster_outage",
                    "server": SERVER, "client": CLIENT, "nodes": list(NODES),
                    "required_quiescence_ms": QUIESCENCE_MS, "quiescent_ns": waited,
                    "outage": outage, "before": before, "after": after,
                    **{claim: False for claim in CLAIMS}}
        finally:
            errors = []
            for process in processes.values():
                try:
                    baseline.stop_server(process)
                except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                    errors.append(exc)
                    if process.poll() is None:
                        try:
                            process.kill()
                            process.wait(timeout=5)
                        except (OSError, subprocess.TimeoutExpired) as error:
                            errors.append(error)
            for log in logs.values():
                log.close()
            if errors:
                raise RuntimeError("isolated cluster cleanup failed") from errors[0]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nats-server", required=True)
    args = parser.parse_args()
    try:
        binary = str(Path(args.nats_server).resolve(strict=True))
        require(importlib.metadata.version("nats-py") == "2.17.0", "wrong client version")
        require(subprocess.check_output([binary, "--version"], text=True, timeout=5).strip()
                == SERVER, "wrong broker version")
        result = asyncio.run(asyncio.wait_for(run(binary), timeout=DEADLINE))
    except StageFailure as error:
        print("JetStream cluster outage qualification refused: " + str(error), file=sys.stderr)
        return 1
    except (ValueError, OSError, RuntimeError, AssertionError, asyncio.TimeoutError,
            nats.errors.Error, subprocess.SubprocessError) as error:
        print("JetStream cluster outage qualification refused: " + type(error).__name__, file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
