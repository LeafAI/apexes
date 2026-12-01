#!/usr/bin/env python3
"""Isolated real-server JetStream qualification; never connects to an existing bus."""
import argparse
import asyncio
import json
import importlib.metadata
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

STREAM = "APEXES_QUALIFICATION"
MARKET = "apexes.market.v1.feed-1"
MARKET_PAYLOAD = (pathlib.Path(__file__).resolve().parents[1] / "crates/apexes-message-bus/tests/fixtures/durable-trade-v1.json").read_bytes()
MARKET_ID = "v1:feed-1:1"
AUDIT = "apexes.qual.audit"


def start_server(binary, config, log):
    return subprocess.Popen([binary, "-c", str(config)], stdout=log, stderr=log)


async def connect(process, url):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError("isolated NATS server exited")
        try:
            return await nats.connect(url, connect_timeout=0.5, max_reconnect_attempts=0,
                                      allow_reconnect=False, error_cb=ignore_error)
        except (OSError, nats.errors.Error):
            await asyncio.sleep(0.1)
    raise RuntimeError("isolated NATS server did not become ready")


async def ignore_error(_error):
    pass


def stop_server(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
            raise RuntimeError("isolated NATS shutdown timed out")


async def next_message(sub):
    messages = await sub.fetch(1, timeout=3)
    assert len(messages) == 1
    return messages[0]


async def run(binary):
    with tempfile.TemporaryDirectory(prefix="apexes-jetstream-") as directory:
        root = pathlib.Path(directory)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        token = secrets.token_hex(32)
        config = root / "nats.conf"
        config.write_text(
            f'host: "127.0.0.1"\nport: {port}\nauthorization {{ token: "{token}" }}\n'
            f'jetstream {{ store_dir: "{root / "store"}"; max_mem_store: 16MB; max_file_store: 64MB }}\n'
        )
        config.chmod(0o600)
        url = f"nats://{token}@127.0.0.1:{port}"
        evidence = {}
        with (root / "server.log").open("wb") as log:
            process = start_server(binary, config, log)
            nc = None
            try:
                nc = await connect(process, url)
                js = nc.jetstream(timeout=3)
                await js.add_stream(config=StreamConfig(
                    name=STREAM, subjects=[MARKET, AUDIT], storage=StorageType.FILE,
                    retention=RetentionPolicy.LIMITS, discard=DiscardPolicy.NEW,
                    max_msgs=3, max_bytes=1024 * 1024, max_msg_size=1024,
                    max_age=3600, num_replicas=1, duplicate_window=60,
                ))
                for subject, durable in [(MARKET, "market-worker"), (AUDIT, "audit-worker")]:
                    await js.add_consumer(STREAM, config=ConsumerConfig(
                        durable_name=durable, filter_subject=subject,
                        ack_policy=AckPolicy.EXPLICIT, deliver_policy=DeliverPolicy.ALL,
                        ack_wait=1, max_ack_pending=1, max_deliver=5,
                    ))
                try:
                    await js.publish(MARKET, MARKET_PAYLOAD, headers={"Nats-Msg-Id": MARKET_ID, "Nats-Expected-Stream": "WRONG_STREAM"})
                    raise AssertionError("stream accepted mismatched expected stream")
                except APIError:
                    pass
                headers = {"Nats-Msg-Id": MARKET_ID, "Nats-Expected-Stream": STREAM}
                first = await js.publish(MARKET, MARKET_PAYLOAD, headers=headers)
                repeated = await js.publish(MARKET, MARKET_PAYLOAD, headers=headers)
                assert first.stream == repeated.stream == STREAM and first.seq == repeated.seq and repeated.duplicate
                second = await js.publish(AUDIT, b"audit-1", headers={"Nats-Msg-Id": "audit-1"})
                third = await js.publish(MARKET, b"market-2", headers={"Nats-Msg-Id": "market-2"})
                assert (first.seq, second.seq, third.seq) == (1, 2, 3)
                try:
                    await js.publish(AUDIT, b"overflow", headers={"Nats-Msg-Id": "overflow"})
                    raise AssertionError("stream accepted overflow")
                except APIError as error:
                    assert error.err_code == 10077, error
                evidence["publish_dedup_and_capacity_refusal"] = True
                market = await js.pull_subscribe_bind(consumer="market-worker", stream=STREAM)
                audit = await js.pull_subscribe_bind(consumer="audit-worker", stream=STREAM)
                msg = await next_message(market)
                assert msg.subject == MARKET and msg.data == MARKET_PAYLOAD
                assert msg.headers["Nats-Msg-Id"] == MARKET_ID
                assert msg.headers["Nats-Expected-Stream"] == STREAM
                evidence["versioned_market_fixture_and_headers"] = True
                try:
                    await market.fetch(1, timeout=0.2)
                    raise AssertionError("unacknowledged delivery bypassed max_ack_pending")
                except (FetchTimeoutError, nats.errors.TimeoutError):
                    pass
                independent = await next_message(audit)
                assert independent.subject == AUDIT and independent.data == b"audit-1"
                await independent.ack_sync(timeout=3)
                retry = await next_message(market)
                assert retry.data == msg.data
                assert retry.metadata.sequence.stream == msg.metadata.sequence.stream
                assert retry.metadata.num_delivered >= 2
                await retry.ack_sync(timeout=3)
                unacked = await next_message(market)
                assert unacked.data == b"market-2"
                evidence["topic_isolation_backpressure_redelivery"] = True
                await nc.close()
                nc = None
                stop_server(process)
                process = start_server(binary, config, log)
                nc = await connect(process, url)
                js = nc.jetstream(timeout=3)
                stream = await js.stream_info(STREAM)
                assert stream.state.messages == 3
                market = await js.pull_subscribe_bind(consumer="market-worker", stream=STREAM)
                retry = await next_message(market)
                assert retry.data == b"market-2" and retry.metadata.num_delivered >= 2
                await retry.ack_sync(timeout=3)
                audit = await js.pull_subscribe_bind(consumer="audit-worker", stream=STREAM)
                try:
                    await audit.fetch(1, timeout=0.25)
                    raise AssertionError("acked audit message was redelivered")
                except (FetchTimeoutError, nats.errors.TimeoutError):
                    pass
                await js.add_consumer(STREAM, config=ConsumerConfig(
                    durable_name="replay", deliver_policy=DeliverPolicy.ALL,
                    ack_policy=AckPolicy.EXPLICIT, max_ack_pending=1,
                ))
                replay = await js.pull_subscribe_bind(consumer="replay", stream=STREAM)
                replayed = []
                for _ in range(3):
                    msg = await next_message(replay)
                    replayed.append((msg.metadata.sequence.stream, msg.subject, msg.data.decode()))
                    await msg.ack_sync(timeout=3)
                assert replayed == [(1, MARKET, MARKET_PAYLOAD.decode()), (2, AUDIT, "audit-1"), (3, MARKET, "market-2")]
                evidence["restart_retained_ack_and_replay"] = True
                evidence["replayed_sequences"] = [item[0] for item in replayed]
            finally:
                if nc is not None:
                    await nc.close()
                stop_server(process)
        return evidence


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nats-server", required=True, help="explicit local server executable")
    args = parser.parse_args()
    binary = str(pathlib.Path(args.nats_server).resolve(strict=True))
    assert importlib.metadata.version("nats-py") == "2.17.0"
    version = subprocess.check_output([binary, "--version"], text=True, timeout=5).strip()
    assert version == "nats-server: v2.15.3", version
    result = asyncio.run(run(binary))
    result.update({"server": version, "client": "nats-py 2.17.0"})
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
