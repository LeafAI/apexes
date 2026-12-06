#!/usr/bin/env python3
"""Generate a one-use, synthetic-only three-host JetStream qualification bundle."""
import argparse
import json
import os
import pathlib
import secrets
import tempfile

from jetstream_tls_cluster import ACCOUNTS, openssl

from jetstream_external_manifest import NODES, validate_manifest
from jetstream_external_publication import publication

ROLES = tuple(f"APEXES_{network}_{role}_PASSWORD"
              for network in ("TESTNET", "MAINNET")
              for role in ("ADMIN", "CAPTURE", "INBOX"))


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


def generate_private(root, manifest):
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
            (target / "node.pem").chmod(0o600)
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


def generate(root, manifest):
    validate_manifest(manifest)
    # A private scratch tree avoids exposing incomplete credential material at
    # the requested destination, even while OpenSSL is generating the PKI.
    with publication(root) as tx:
        with tempfile.TemporaryDirectory(prefix="apexes-external-private-") as directory:
            source = pathlib.Path(directory) / "bundle"
            generate_private(source, manifest)
            # Local import avoids the existing node-to-bundle import cycle.
            from jetstream_external_node import load_bundle, validate_node, private_file
            expected, credentials = load_bundle(source / "verifier")
            if expected != manifest:
                raise ValueError("generated verifier manifest mismatch")
            ca = private_file(source / "verifier" / "ca.pem")
            for name in NODES:
                observed, roles = validate_node(source / name, name)
                if observed != manifest or roles != credentials or private_file(source / name / "ca.pem") != ca:
                    raise ValueError("generated broker bundle mismatch")
            tx.copy(source)
            tx.publish()
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=pathlib.Path)
    parser.add_argument("addresses", nargs=3)
    args = parser.parse_args()
    manifest = {"version": 1, "run": secrets.token_hex(16),
                "nodes": dict(zip(NODES, args.addresses))}
    generate(args.output.absolute(), manifest)
    print(json.dumps(manifest))


if __name__ == "__main__":
    main()
