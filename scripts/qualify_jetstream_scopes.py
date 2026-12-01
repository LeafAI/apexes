#!/usr/bin/env python3
"""Qualify the checked-in deployment examples on a fresh isolated broker."""
import argparse
import asyncio
import importlib.metadata
import json
import pathlib
import secrets
import socket
import subprocess
import tempfile

from nats.js.api import ConsumerConfig, StreamConfig
from nats.js.errors import APIError, FetchTimeoutError
import nats

from qualify_jetstream import MARKET_PAYLOAD, connect, next_message, start_server, stop_server

ROOT = pathlib.Path(__file__).resolve().parents[1] / "deploy/jetstream"


def example(network):
    def load(kind):
        return json.loads((ROOT / f"{network}-{kind}.json").read_text())

    capture, inbox, stream, consumer = (load(k) for k in ("capture", "inbox", "stream", "consumer"))
    producer = capture["producer"]
    subject = f"apexes.market.v1.{producer}"
    assert capture["network"] == inbox["network"] == network
    assert producer.startswith(f"binance-{network}-")
    assert inbox["producer"] == producer
    assert capture["stream"] == inbox["stream"] == stream["name"]
    assert stream["name"].startswith(f"binance-{network}-")
    assert capture["symbol"] == inbox["symbol"] == "BTCUSDT"
    assert stream["subjects"] == [subject] and consumer["filter_subject"] == subject
    assert consumer["durable_name"] == consumer["name"] == inbox["durable"]
    assert capture["outbox_dir"] != inbox["inbox_dir"]
    assert 1 <= capture["max_events"] == inbox["prefix_count"] <= 1024
    assert stream["max_msgs"] == 1024 and stream["max_msg_size"] >= 256 * 1024
    assert stream["max_bytes"] > 0 and stream["max_age"] > 0 and stream["duplicate_window"] > 0
    assert (stream["storage"], stream["retention"], stream["discard"], stream["no_ack"]) == (
        "file", "limits", "new", False,
    )
    assert (consumer["ack_policy"], consumer["deliver_policy"], consumer["max_ack_pending"],
            consumer["max_deliver"]) == ("explicit", "all", 1, -1)
    return stream, consumer, producer


async def publish(js, scope, sequence, expected=None):
    stream, _, producer = scope
    event = json.loads(MARKET_PAYLOAD)
    event["producer"] = producer
    event["sequence"] = sequence
    event["event"]["Trade"]["trade_id"] = f"trade-{sequence}"
    payload = json.dumps(event, separators=(",", ":")).encode()
    ack = await js.publish(stream["subjects"][0], payload, headers={
        "Nats-Msg-Id": f"v1:{producer}:{sequence}",
        "Nats-Expected-Stream": expected or stream["name"],
    })
    assert ack.stream == stream["name"] and ack.seq == sequence
    return payload, ack


async def bind(js, scope):
    stream, consumer, _ = scope
    return await js.pull_subscribe_bind(stream=stream["name"], consumer=consumer["name"])


async def check_empty(sub):
    try:
        await sub.fetch(1, timeout=0.25)
    except (FetchTimeoutError, nats.errors.TimeoutError):
        return
    raise AssertionError("unexpected delivery")


async def qualify(js, scopes):
    test, main = scopes
    for stream, consumer, _ in scopes:
        info = await js.add_stream(config=StreamConfig.from_response(stream))
        assert info.config.subjects == stream["subjects"]
        assert info.config.max_msgs == stream["max_msgs"]
        result = await js.add_consumer(stream["name"], config=ConsumerConfig.from_response(consumer))
        assert result.config.filter_subject == consumer["filter_subject"]
        assert result.config.max_ack_pending == 1 and result.config.max_deliver == -1
    try:
        await publish(js, test, 1, expected=main[0]["name"])
    except APIError:
        pass
    else:
        raise AssertionError("cross-scope expected stream accepted")
    test_payload, _ = await publish(js, test, 1)
    main_payload, _ = await publish(js, main, 1)
    repeated, receipt = await publish(js, test, 1)
    assert repeated == test_payload and receipt.duplicate
    test_sub, main_sub = await bind(js, test), await bind(js, main)
    blocked = await next_message(test_sub)
    assert blocked.data == test_payload and blocked.subject == test[0]["subjects"][0]
    observed = await next_message(main_sub)
    assert observed.data == main_payload and observed.subject == main[0]["subjects"][0]
    await observed.ack_sync(timeout=3)
    await publish(js, test, 2)
    await check_empty(test_sub)
    for sequence in range(3, test[0]["max_msgs"] + 1):
        await publish(js, test, sequence)
    # Even with a full testnet stream and pending ack, mainnet stays independent.
    try:
        await publish(js, test, test[0]["max_msgs"] + 1)
    except APIError as error:
        assert error.err_code == 10077, error
    else:
        raise AssertionError("capacity limit was bypassed")
    main_second, _ = await publish(js, main, 2)
    observed = await next_message(main_sub)
    assert observed.data == main_second and observed.metadata.sequence.stream == 2
    await observed.ack_sync(timeout=3)
    return test_payload


async def verify_restart(js, scopes, test_payload):
    test, main = scopes
    for scope, count in ((test, test[0]["max_msgs"]), (main, 2)):
        assert (await js.stream_info(scope[0]["name"])).state.messages == count
    await check_empty(await bind(js, main))
    test_sub = await bind(js, test)
    # The broker may retain the previous ack deadline across restart.
    retry = (await test_sub.fetch(1, timeout=8))[0]
    assert retry.data == test_payload and retry.metadata.sequence.stream == 1
    assert retry.metadata.num_delivered >= 2
    await retry.ack_sync(timeout=3)
    following = await next_message(test_sub)
    assert following.metadata.sequence.stream == 2
    assert following.subject == test[0]["subjects"][0]
    await following.ack_sync(timeout=3)
    for scope in scopes:
        info = await js.consumer_info(scope[0]["name"], scope[1]["name"])
        assert info.ack_floor.stream_seq == 2 and info.num_ack_pending == 0


async def run(binary):
    scopes = [example(network) for network in ("testnet", "mainnet")]
    assert scopes[0][0]["name"] != scopes[1][0]["name"]
    assert scopes[0][2] != scopes[1][2]
    with tempfile.TemporaryDirectory(prefix="apexes-jetstream-scopes-") as directory:
        root = pathlib.Path(directory)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        token = secrets.token_hex(32)
        config = root / "nats.conf"
        config.write_text(
            f'host: "127.0.0.1"\nport: {port}\nauthorization {{ token: "{token}" }}\n'
            f'jetstream {{ store_dir: "{root / "store"}"; max_mem_store: 16MB; max_file_store: 128MB }}\n'
        )
        config.chmod(0o600)
        url = f"nats://{token}@127.0.0.1:{port}"
        with (root / "server.log").open("wb") as log:
            process = start_server(binary, config, log)
            nc = None
            try:
                nc = await connect(process, url)
                test_payload = await qualify(nc.jetstream(timeout=3), scopes)
                await nc.close()
                nc = None
                stop_server(process)
                process = start_server(binary, config, log)
                nc = await connect(process, url)
                await verify_restart(nc.jetstream(timeout=3), scopes, test_payload)
            finally:
                if nc is not None:
                    await nc.close()
                stop_server(process)
    return {"network_scoped_streams": 2, "capacity_isolation": True,
            "expected_stream_refusal": True, "deduplication": True,
            "independent_ack_floors_after_restart": True,
            "synthetic_events_only": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nats-server", required=True)
    args = parser.parse_args()
    binary = str(pathlib.Path(args.nats_server).resolve(strict=True))
    assert importlib.metadata.version("nats-py") == "2.17.0"
    version = subprocess.check_output([binary, "--version"], text=True, timeout=5).strip()
    assert version == "nats-server: v2.15.3", version
    result = asyncio.run(asyncio.wait_for(run(binary), timeout=60))
    result.update({"server": version, "client": "nats-py 2.17.0"})
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
