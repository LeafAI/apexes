"""Real isolated configuration/identity checks; no physical-host claim."""
import argparse
import asyncio
import json
import os
import pathlib
import secrets
import subprocess
import sys
import tempfile

from jetstream_external_bundle import NODES, generate
from jetstream_external_node import launch, validate_node
from jetstream_namespace import Topology, command
from qualify_jetstream import stop_server
from qualify_jetstream_external import Observer


async def check(root):
    observer = Observer(root / "verifier")
    try:
        preflight = await observer.preflight()
        ids = preflight["broker_ids"]
        assert len(set(ids.values())) == 3
        # A run mismatch must be rejected before any administrative writes.
        cluster = observer.cluster
        observer.cluster = "apexes-qual-" + "0" * 32
        try:
            await observer.connect("node-0", "testnet")
        except RuntimeError as error:
            assert "identity" in str(error)
        else:
            raise AssertionError("wrong cluster accepted")
        observer.cluster = cluster
        # Even a real generated cluster with prior data is inadmissible.
        nc, _ = await observer.connect("node-0", "testnet")
        js = nc.jetstream(timeout=5)
        await js.add_stream(name="preflight-sentinel", subjects=["apexes.qual.sentinel"])
        try:
            await observer.preflight()
        except RuntimeError as error:
            assert "empty synthetic accounts" in str(error)
        else:
            raise AssertionError("nonempty account accepted")
        print(json.dumps({"distinct_brokers": len(ids), "wrong_cluster_refused": True,
                          "nonempty_account_refused": True, "physical_multi_host_qualified": False}))
    finally:
        await observer.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nats-server", required=True, type=pathlib.Path)
    parser.add_argument("--isolated", action="store_true")
    args = parser.parse_args()
    binary = str(args.nats_server.resolve(strict=True))
    if not args.isolated:
        subprocess.run(["unshare", "--net", "--mount", "--", sys.executable, "-B",
                        __file__, "--nats-server", binary, "--isolated"], check=True)
        return
    with tempfile.TemporaryDirectory(prefix="apexes-external-preflight-") as directory, Topology() as topology:
        root = pathlib.Path(directory) / "bundle"
        nodes = {name: f"10.33.1.{4*i+2}" for i, name in enumerate(NODES)}
        generate(root, {"version": 1, "run": secrets.token_hex(16), "nodes": nodes})
        processes = []
        logs = []
        try:
            for i, name in enumerate(NODES):
                command("ip", "addr", "add", f"10.33.1.{4*i+1}/30", "dev", topology.interfaces[name])
                topology.node_command(name, "ip", "addr", "add", nodes[name] + "/30", "dev", f"peer{i}")
                target = root / name
                launch(target, name, binary, False, True)
                _, credentials = validate_node(target, name)
                log = (target / "test.log").open("wb")
                logs.append(log)
                processes.append(subprocess.Popen(
                    topology.argv(name, binary, "-c", "nats.conf"),
                    cwd=target, env={"PATH": os.defpath, "LANG": "C", **credentials},
                    stdout=log, stderr=log))
            async def startup():
                # Initial TLS connection attempts are bounded; brokers are
                # disposable and may still be coming up.
                await asyncio.sleep(1)
                await check(root)
            asyncio.run(asyncio.wait_for(startup(), timeout=80))
        except Exception:
            for name in NODES:
                log = root / name / "test.log"
                if log.exists():
                    print(log.read_text(errors="replace")[-2000:], file=sys.stderr)
            raise
        finally:
            for process in processes:
                stop_server(process)
            for log in logs:
                log.close()


if __name__ == "__main__":
    main()
