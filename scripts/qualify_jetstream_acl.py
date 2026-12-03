#!/usr/bin/env python3
"""Verify the deployment account/role ACLs on an isolated real broker."""
import argparse
import asyncio
import importlib.metadata
import json
import os
import pathlib
import secrets
import socket
import subprocess
import tempfile
import time

import nats
from nats.js.api import ConsumerConfig, StreamConfig

from qualify_jetstream import next_message, stop_server
from qualify_jetstream_scopes import publish
from jetstream_example_contract import load_examples


ROOT = pathlib.Path(__file__).resolve().parents[1] / "deploy/jetstream"


async def run(binary):
    examples = load_examples()
    with tempfile.TemporaryDirectory(prefix="apexes-jetstream-acl-") as directory:
        root = pathlib.Path(directory)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        env = os.environ.copy()
        for network in ("TESTNET", "MAINNET"):
            for role in ("ADMIN", "CAPTURE", "INBOX"):
                env[f"APEXES_{network}_{role}_PASSWORD"] = secrets.token_hex(32)
        (root / "accounts.conf").write_bytes(examples.accounts)
        config = root / "nats.conf"
        config.write_text(f'host: "127.0.0.1"\nport: {port}\n'
                          f'jetstream {{ store_dir: "{root / "store"}"; max_mem_store: 16MB; max_file_store: 128MB }}\n'
                          'include accounts.conf\n')
        config.chmod(0o600)
        clients = []
        violations = {}
        with (root / "server.log").open("wb") as log:
            process = subprocess.Popen([binary, "-c", str(config)], env=env,
                                       stdout=log, stderr=log)
            try:
                async def connect(network, role):
                    name = f"{network}_{role}"
                    violations[name] = []
                    async def error_cb(error):
                        violations[name].append(str(error))
                    deadline = time.monotonic() + 10
                    while time.monotonic() < deadline:
                        if process.poll() is not None:
                            raise RuntimeError("isolated broker exited")
                        try:
                            client = await nats.connect(
                                f"nats://127.0.0.1:{port}", user=name,
                                password=env[f"APEXES_{network.upper()}_{role.upper()}_PASSWORD"],
                                inbox_prefix=f"_INBOX.apexes.{name}", connect_timeout=0.5,
                                allow_reconnect=False, max_reconnect_attempts=0,
                                error_cb=error_cb,
                            )
                            clients.append(client)
                            return client
                        except (OSError, nats.errors.Error):
                            await asyncio.sleep(0.1)
                    raise RuntimeError("isolated broker not ready")

                async def denied(client, name, subject, subscribe=False):
                    # Core NATS publish/subscribe can return locally before
                    # the server rejects it. Require an actual permission error.
                    before = len(violations[name])
                    if subscribe:
                        sub = await client.subscribe(subject)
                    else:
                        await client.publish(subject, b"forbidden")
                    await client.flush(timeout=2)
                    deadline = time.monotonic() + 2
                    while len(violations[name]) == before and time.monotonic() < deadline:
                        await asyncio.sleep(0.02)
                    assert any("permissions violation" in error.lower()
                               and subject.lower() in error.lower() for error in violations[name][before:]), (
                                   name, subject, violations[name][before:])
                    if subscribe:
                        await sub.unsubscribe()

                scopes = examples.scopes
                admins = {}
                for network, scope in scopes.items():
                    admin = await connect(network, "admin")
                    admins[network] = admin.jetstream(timeout=3)
                    stream, consumer, _ = scope
                    await admins[network].add_stream(config=StreamConfig.from_response(stream))
                    await admins[network].add_consumer(stream["name"],
                                                       config=ConsumerConfig.from_response(consumer))
                for network, scope in scopes.items():
                    other = "mainnet" if network == "testnet" else "testnet"
                    stream, consumer, _ = scope
                    stream_name, subject, durable = stream["name"], stream["subjects"][0], consumer["name"]
                    capture = await connect(network, "capture")
                    inbox = await connect(network, "inbox")
                    capture_js, inbox_js = capture.jetstream(timeout=3), inbox.jetstream(timeout=3)
                    assert (await capture_js.stream_info(stream_name)).config.subjects == [subject]
                    payload, ack = await publish(capture_js, scope, 1)
                    assert not ack.duplicate
                    assert (await inbox_js.stream_info(stream_name)).config.subjects == [subject]
                    assert (await inbox_js.consumer_info(stream_name, durable)).name == durable
                    sub = await inbox_js.pull_subscribe_bind(stream=stream_name, consumer=durable)
                    # nats-py generates its pull subscription via new_inbox.
                    message = await next_message(sub)
                    assert message.data == payload and message.metadata.sequence.stream == 1
                    await message.ack_sync(timeout=3)
                    assert (await admins[network].consumer_info(stream_name, durable)).ack_floor.stream_seq == 1
                    capture_name, inbox_name = f"{network}_capture", f"{network}_inbox"
                    await denied(capture, capture_name, f"$JS.API.CONSUMER.MSG.NEXT.{stream_name}.{durable}")
                    await denied(capture, capture_name, f"$JS.API.STREAM.DELETE.{stream_name}")
                    await denied(capture, capture_name, f"$JS.API.STREAM.PURGE.{stream_name}")
                    await denied(capture, capture_name, f"$JS.API.STREAM.INFO.{scopes[other][0]['name']}")
                    await denied(capture, capture_name, scopes[other][0]["subjects"][0])
                    await denied(capture, capture_name, f"_INBOX.apexes.{inbox_name}.>", subscribe=True)
                    await denied(inbox, inbox_name, subject)
                    await denied(inbox, inbox_name, f"$JS.API.CONSUMER.DELETE.{stream_name}.{durable}")
                    await denied(inbox, inbox_name, f"$JS.API.CONSUMER.MSG.NEXT.{stream_name}.other")
                    await denied(inbox, inbox_name, f"$JS.API.STREAM.INFO.{scopes[other][0]['name']}")
                    await denied(inbox, inbox_name, f"_INBOX.apexes.{capture_name}.>", subscribe=True)
                    assert (await admins[network].stream_info(stream_name)).state.messages == 1

                # An account admin has broad rights only in its own account:
                # even the other stream name must be invisible to it.
                from nats.js.errors import NotFoundError
                for network, admin in admins.items():
                    other = "mainnet" if network == "testnet" else "testnet"
                    try:
                        await admin.stream_info(scopes[other][0]["name"])
                    except NotFoundError:
                        pass
                    else:
                        raise AssertionError("cross-account stream visible")
                return {"accounts": 2, "runtime_roles": 4, "confirmed_denials": 22,
                        "exact_delivery_and_confirmed_ack": True, "cross_account_admin_isolation": True, "example_sha256": examples.sha256}
            finally:
                for client in clients:
                    await client.close()
                stop_server(process)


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
