#!/usr/bin/env python3
"""Abrupt process-crash recovery on a private, single-node JetStream store.

Not a power-loss, multi-host, disk-failure or production durability test.
"""
import argparse
import asyncio
from contextlib import asynccontextmanager
import hashlib
import importlib.metadata
import json
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import time

import nats
from nats.js.api import (AckPolicy, ConsumerConfig, DeliverPolicy, DiscardPolicy,
                         RetentionPolicy, StorageType, StreamConfig)
from nats.js.errors import APIError, FetchTimeoutError

import qualify_jetstream as baseline

STREAM = "APEXES_CRASH"
MARKET = baseline.MARKET
AUDIT = baseline.AUDIT
SUBJECTS = (MARKET, AUDIT)
DURABLES = {MARKET: "market-worker", AUDIT: "audit-worker"}
MAX_MESSAGES = 5
ACK_WAIT = 2
QUIESCENCE_MS = 500
DEADLINE = 65
SERVER = "nats-server: v2.15.3"
CLIENT = "nats-py 2.17.0"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def payloads():
    result = {}
    for stream_seq, producer_seq in ((1, 1), (3, 2), (5, 3)):
        event = json.loads(baseline.MARKET_PAYLOAD)
        event["sequence"] = producer_seq
        event["event"]["Trade"]["trade_id"] = f"trade-{producer_seq}"
        data = json.dumps(event, separators=(",", ":")).encode()
        result[stream_seq] = (MARKET, f"v1:feed-1:{producer_seq}", data)
    for stream_seq, producer_seq in ((2, 1), (4, 2)):
        result[stream_seq] = (AUDIT, f"audit-{producer_seq}", f"audit-{producer_seq}".encode())
    return result


PAYLOADS = payloads()


def message_record(message, seq, *, minimum_deliveries=1):
    subject, identity, data = PAYLOADS[seq]
    metadata = message.metadata
    require(message.subject == subject and message.data == data and
            message.headers is not None and
            message.headers.get("Nats-Msg-Id") == identity and
            message.headers.get("Nats-Expected-Stream") == STREAM and
            metadata.stream == STREAM and metadata.sequence.stream == seq and
            metadata.sequence.consumer > 0 and metadata.num_delivered >= minimum_deliveries,
            "unexpected retained delivery")
    return {"sequence": seq, "subject": subject, "message_id": identity,
            "payload_sha256": sha(data), "deliveries": metadata.num_delivered}


async def publish(js, seq, duplicate=False):
    subject, identity, data = PAYLOADS[seq]
    ack = await js.publish(subject, data, headers={"Nats-Msg-Id": identity,
                           "Nats-Expected-Stream": STREAM})
    require(ack.stream == STREAM and ack.seq == seq and (ack.duplicate is True) == duplicate,
            "unexpected publish acknowledgement")
    return {"sequence": ack.seq, "duplicate": duplicate}


async def fetch(sub, seq, minimum_deliveries=1):
    rows = await sub.fetch(1, timeout=6)
    require(len(rows) == 1, "expected one delivery")
    return rows[0], message_record(rows[0], seq, minimum_deliveries=minimum_deliveries)


async def empty(sub):
    try:
        await sub.fetch(1, timeout=0.25)
    except (FetchTimeoutError, nats.errors.TimeoutError):
        return
    raise ValueError("unexpected delivery on exhausted or blocked consumer")


async def bind(js, subject):
    return await js.pull_subscribe_bind(stream=STREAM, consumer=DURABLES[subject])


async def provision(js):
    await js.add_stream(config=StreamConfig(
        name=STREAM, subjects=list(SUBJECTS), storage=StorageType.FILE,
        retention=RetentionPolicy.LIMITS, discard=DiscardPolicy.NEW,
        max_msgs=MAX_MESSAGES, max_bytes=1024 * 1024, max_msg_size=1024,
        max_age=3600, num_replicas=1, duplicate_window=120,
    ))
    for subject, durable in DURABLES.items():
        await js.add_consumer(STREAM, config=ConsumerConfig(
            durable_name=durable, filter_subject=subject, ack_policy=AckPolicy.EXPLICIT,
            deliver_policy=DeliverPolicy.ALL, ack_wait=ACK_WAIT, max_ack_pending=1,
            max_deliver=-1,
        ))


async def snapshot(js, count, floors, pending, unconsumed):
    info = await js.stream_info(STREAM)
    c, s = info.config, info.state
    require(c.name == STREAM and set(c.subjects) == set(SUBJECTS) and
            c.storage == StorageType.FILE and c.retention == RetentionPolicy.LIMITS and
            c.discard == DiscardPolicy.NEW and c.max_msgs == MAX_MESSAGES and
            c.num_replicas == 1 and c.duplicate_window == 120 and
            s.messages == count and s.first_seq == 1 and s.last_seq == count,
            "retained stream or configuration mismatch")
    consumers = {}
    for subject, durable in DURABLES.items():
        i = await js.consumer_info(STREAM, durable)
        c = i.config
        require(i.name == durable and i.stream_name == STREAM and
                c.durable_name == durable and c.filter_subject == subject and
                c.ack_policy == AckPolicy.EXPLICIT and c.deliver_policy == DeliverPolicy.ALL and
                c.max_ack_pending == 1 and c.max_deliver == -1 and c.ack_wait == ACK_WAIT,
                "retained consumer configuration mismatch")
        require(i.ack_floor.stream_seq == floors[subject] and
                i.num_ack_pending == pending[subject] and i.num_pending == unconsumed[subject],
                "retained consumer cursor mismatch")
        consumers[durable] = {"ack_floor": i.ack_floor.stream_seq,
                              "ack_pending": i.num_ack_pending, "unconsumed": i.num_pending}
    return {"messages": count, "first_sequence": s.first_seq, "last_sequence": s.last_seq,
            "consumers": consumers}


def pair(market, audit):
    return {MARKET: market, AUDIT: audit}


async def phase_one(js):
    await provision(js)
    publishes = [await publish(js, seq) for seq in (1, 2, 3)]
    market, audit = await bind(js, MARKET), await bind(js, AUDIT)
    first, first_record = await fetch(market, 1)
    await first.ack_sync(timeout=3)
    second, second_record = await fetch(audit, 2)
    await second.ack_sync(timeout=3)
    third, third_record = await fetch(market, 3)
    # Keep the socket/client open. Do not drain, acknowledge or close before
    # the process kill; only the acknowledged cursor and pending message
    # recorded by the server define the selected crash boundary.
    require(third.metadata.num_delivered == 1, "unexpected initial redelivery")
    before = await snapshot(js, 3, pair(1, 2), pair(1, 0), pair(0, 0))
    return {"publishes": publishes, "acked": [first_record, second_record],
            "unacked": third_record, "state": before}


async def phase_two(js):
    recovered = await snapshot(js, 3, pair(1, 2), pair(1, 0), pair(0, 0))
    duplicates = [await publish(js, seq, duplicate=True) for seq in (1, 3)]
    market, audit = await bind(js, MARKET), await bind(js, AUDIT)
    await empty(audit)
    fourth = await publish(js, 4)
    fifth = await publish(js, 5)
    msg, redelivered = await fetch(market, 3, minimum_deliveries=2)
    # Another topic continues while the market message remains pending.
    other, other_record = await fetch(audit, 4)
    await other.ack_sync(timeout=3)
    await empty(market)
    await msg.ack_sync(timeout=3)
    last, last_record = await fetch(market, 5)
    await last.ack_sync(timeout=3)
    state = await snapshot(js, 5, pair(5, 4), pair(0, 0), pair(0, 0))
    try:
        await js.publish(AUDIT, b"overflow", headers={"Nats-Msg-Id": "overflow",
                         "Nats-Expected-Stream": STREAM})
    except APIError as exc:
        require(exc.err_code == 10077, "unexpected capacity error")
    else:
        raise ValueError("full stream accepted another message")
    return {"recovered": recovered, "duplicates": duplicates, "publishes": [fourth, fifth],
            "acked": [other_record, redelivered, last_record], "state": state,
            "capacity_refused": True}


async def phase_three(js):
    recovered = await snapshot(js, 5, pair(5, 4), pair(0, 0), pair(0, 0))
    for subject in SUBJECTS:
        await empty(await bind(js, subject))
    duplicates = [await publish(js, seq, duplicate=True) for seq in (2, 5)]
    await js.add_consumer(STREAM, config=ConsumerConfig(
        durable_name="replay", ack_policy=AckPolicy.EXPLICIT,
        deliver_policy=DeliverPolicy.ALL, max_ack_pending=1,
    ))
    replay = await js.pull_subscribe_bind(stream=STREAM, consumer="replay")
    records = []
    for seq in range(1, MAX_MESSAGES+1):
        message, record = await fetch(replay, seq)
        require(record["deliveries"] == 1, "unexpected replay retry")
        await message.ack_sync(timeout=3)
        records.append(record)
    await empty(replay)
    state = await snapshot(js, 5, pair(5, 4), pair(0, 0), pair(0, 0))
    return {"recovered": recovered, "duplicates": duplicates, "replayed": records, "state": state}


def crash(process):
    require(process.poll() is None, "broker already exited before selected crash")
    process.kill()
    code = process.wait(timeout=5)
    require(code == -signal.SIGKILL, "selected broker was not killed")
    return "SIGKILL"


@asynccontextmanager
async def broker(binary, config, log, url, *, crash_records=None):
    process = baseline.start_server(binary, config, log)
    nc = None
    try:
        nc = await baseline.connect(process, url)
        yield nc.jetstream(timeout=3)
        if crash_records is not None:
            # Deliberately allow asynchronous broker state persistence. This
            # is NOT a flush, a durability barrier, or a zero-delay test.
            start = time.monotonic_ns()
            await asyncio.sleep(QUIESCENCE_MS / 1000)
            waited = time.monotonic_ns() - start
            require(waited >= QUIESCENCE_MS * 1_000_000, "short quiescent interval")
            crash_records.append({"signal": crash(process), "quiescent_ns": waited})
    finally:
        try:
            if nc is not None:
                await nc.close()
        finally:
            baseline.stop_server(process)


async def run(binary):
    with tempfile.TemporaryDirectory(prefix="apexes-jetstream-crash-") as directory:
        root = Path(directory)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        token = secrets.token_hex(32)
        config = root / "nats.conf"
        config.write_text(f'host: "127.0.0.1"\nport: {port}\nauthorization {{ token: "{token}" }}\n'
                          f'jetstream {{ store_dir: "{root / "store"}"; max_mem_store: 16MB; max_file_store: 64MB }}\n')
        config.chmod(0o600)
        url = f"nats://{token}@127.0.0.1:{port}"
        phases = []
        crashes = []
        for index, exercise in enumerate((phase_one, phase_two, phase_three)):
            with (root / f"server-{index}.log").open("wb") as log:
                async with broker(binary, config, log, url, crash_records=crashes if index < 2 else None) as js:
                    phases.append(await exercise(js))
        return {"schema_version": 1, "kind": "synthetic_jetstream_process_crash",
                "server": SERVER, "client": CLIENT, "crashes": crashes,
                "required_quiescence_ms": QUIESCENCE_MS, "immediate_crash_qualified": False,
                "first": phases[0], "second": phases[1], "third": phases[2],
                "power_loss_qualified": False, "multi_host_qualified": False,
                "production_qualified": False, "deployment_authorized": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nats-server", required=True)
    args = parser.parse_args()
    try:
        binary = str(Path(args.nats_server).resolve(strict=True))
        require(importlib.metadata.version("nats-py") == "2.17.0", "wrong client version")
        require(subprocess.check_output([binary, "--version"], text=True, timeout=5).strip() == SERVER,
                "wrong broker version")
        result = asyncio.run(asyncio.wait_for(run(binary), timeout=DEADLINE))
    except (ValueError, OSError, RuntimeError, AssertionError, asyncio.TimeoutError,
            nats.errors.Error, subprocess.SubprocessError):
        print("JetStream process-crash drill refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
