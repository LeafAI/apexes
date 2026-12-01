#!/usr/bin/env python3
"""Generate a one-use, synthetic-only three-host JetStream qualification bundle."""
import argparse
import ipaddress
import json
import os
import pathlib
import re
import secrets
import tempfile

from jetstream_tls_cluster import ACCOUNTS, openssl

NODES = ("node-0", "node-1", "node-2")
ROLES = tuple(f"APEXES_{network}_{role}_PASSWORD"
              for network in ("TESTNET", "MAINNET")
              for role in ("ADMIN", "CAPTURE", "INBOX"))
NETWORKS = tuple(ipaddress.ip_network(net) for net in
                 ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"))


def validate_manifest(value):
    if not isinstance(value, dict) or set(value) != {"version", "run", "nodes"}:
        raise ValueError("invalid qualification manifest fields")
    if type(value["version"]) is not int or value["version"] != 1:
        raise ValueError("unsupported qualification manifest")
    if not isinstance(value["run"], str) or not re.fullmatch("[0-9a-f]{32}", value["run"]):
        raise ValueError("invalid run identifier")
    nodes = value["nodes"]
    if not isinstance(nodes, dict) or set(nodes) != set(NODES):
        raise ValueError("exactly three named brokers required")
    addresses = []
    for name in NODES:
        raw = nodes[name]
        if not isinstance(raw, str):
            raise ValueError("broker address must be a private IPv4 literal")
        address = ipaddress.IPv4Address(raw)
        if str(address) != raw or not any(address in net for net in NETWORKS):
            raise ValueError("broker must use an explicit RFC1918 IPv4 address")
        addresses.append(address)
    if len(set(addresses)) != 3:
        raise ValueError("duplicate broker address")
    return value


def private_write(path, data):
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600),
                   "w", encoding="utf-8") as output:
        output.write(data)


def node_config(manifest, name):
    address = manifest["nodes"][name]
    routes = ", ".join(f'"nats-route://{manifest["nodes"][peer]}:6222"'
                       for peer in NODES if peer != name)
    tls = 'cert_file: "node.pem"; key_file: "node.key"; timeout: 3'
    return (f'server_name: "{name}"\nhost: "{address}"\nport: 4222\n'
            f'tls {{ {tls} }}\ninclude accounts.conf\n'
            'jetstream { store_dir: "store"; max_mem_store: 16MB; max_file_store: 128MB }\n'
            f'cluster {{ name: "apexes-qual-{manifest["run"]}"; host: "{address}"; port: 6222; '
            f'no_advertise: true; routes: [{routes}]; '
            f'tls {{ {tls}; ca_file: "ca.pem"; verify: true }} }}\n')


def generate(root, manifest):
    validate_manifest(manifest)
    root.mkdir(mode=0o700)
    credentials = {name: secrets.token_hex(32) for name in ROLES}
    with tempfile.TemporaryDirectory(prefix="apexes-qual-sign-") as directory:
        ca = pathlib.Path(directory)
        openssl(ca, "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
                "-subj", f'/CN=Apexes qualification {manifest["run"]}',
                "-keyout", "ca.key", "-out", "ca.pem",
                "-addext", "basicConstraints=critical,CA:TRUE",
                "-addext", "keyUsage=critical,keyCertSign,cRLSign")
        for name in NODES:
            target = root / name
            target.mkdir(mode=0o700)
            openssl(target, "req", "-new", "-newkey", "rsa:2048", "-nodes",
                    "-subj", f"/CN={name}", "-keyout", "node.key", "-out", "node.csr")
            target.joinpath("node.key").chmod(0o600)
            private_write(target / "node.ext", "basicConstraints=critical,CA:FALSE\n"
                          "keyUsage=critical,digitalSignature,keyEncipherment\n"
                          "extendedKeyUsage=serverAuth,clientAuth\n"
                          f'subjectAltName=IP:{manifest["nodes"][name]}\n')
            openssl(target, "x509", "-req", "-in", "node.csr", "-CA", str(ca / "ca.pem"),
                    "-CAkey", str(ca / "ca.key"), "-CAcreateserial", "-days", "2",
                    "-extfile", "node.ext", "-out", "node.pem")
            for file in ("node.csr", "node.ext"):
                (target / file).unlink()
            private_write(target / "ca.pem", (ca / "ca.pem").read_text())
            private_write(target / "accounts.conf", ACCOUNTS.read_text())
            private_write(target / "nats.conf", node_config(manifest, name))
            private_write(target / "credentials.json", json.dumps(credentials))
            private_write(target / "manifest.json", json.dumps(manifest))
        verifier = root / "verifier"
        verifier.mkdir(mode=0o700)
        private_write(verifier / "ca.pem", (ca / "ca.pem").read_text())
        private_write(verifier / "credentials.json", json.dumps(credentials))
        private_write(verifier / "manifest.json", json.dumps(manifest))
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=pathlib.Path)
    parser.add_argument("addresses", nargs=3)
    args = parser.parse_args()
    manifest = {"version": 1, "run": secrets.token_hex(16),
                "nodes": dict(zip(NODES, args.addresses))}
    generate(args.output.resolve(), manifest)
    print(json.dumps(manifest))


if __name__ == "__main__":
    main()
