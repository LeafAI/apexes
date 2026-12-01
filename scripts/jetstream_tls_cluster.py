"""Disposable TLS/account cluster in a private routed network namespace."""
import os
import pathlib
import secrets
import ssl
import subprocess
from contextlib import ExitStack

from qualify_jetstream import stop_server

ACCOUNTS = pathlib.Path(__file__).resolve().parents[1] / "deploy/jetstream/accounts.conf"


def openssl(root, *args):
    subprocess.run(["openssl", *args], cwd=root, check=True, timeout=10,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


class TlsCluster:
    def __init__(self, root, topology, binary):
        self.root = root
        self.topology = topology
        self.binary = binary
        self.processes = {}
        self.logs = ExitStack()
        self.passwords = {f"{network}_{role}": secrets.token_hex(32)
                          for network in ("testnet", "mainnet")
                          for role in ("admin", "capture", "inbox")}
        self.env = os.environ.copy()
        self.env.update({f"APEXES_{name.upper()}_PASSWORD": value
                         for name, value in self.passwords.items()})
        self.urls = {name: f"tls://{address}:4222"
                     for name, address in topology.addresses.items()}

    def __enter__(self):
        root = self.root
        try:
            (root / "accounts.conf").write_bytes(ACCOUNTS.read_bytes())
            openssl(root, "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                    "-days", "1", "-subj", "/CN=Apexes isolated cluster CA",
                    "-keyout", "ca.key", "-out", "ca.pem",
                    "-addext", "basicConstraints=critical,CA:TRUE",
                    "-addext", "keyUsage=critical,keyCertSign,cRLSign")
            for name, address in self.topology.addresses.items():
                openssl(root, "req", "-new", "-newkey", "rsa:2048", "-nodes",
                        "-subj", f"/CN={name}", "-keyout", f"{name}.key",
                        "-out", f"{name}.csr")
                extensions = root / f"{name}.ext"
                extensions.write_text("basicConstraints=critical,CA:FALSE\n"
                                      "keyUsage=critical,digitalSignature,keyEncipherment\n"
                                      "extendedKeyUsage=serverAuth,clientAuth\n"
                                      f"subjectAltName=IP:{address}\n")
                openssl(root, "x509", "-req", "-in", f"{name}.csr", "-CA", "ca.pem",
                        "-CAkey", "ca.key", "-CAcreateserial", "-days", "1",
                        "-extfile", str(extensions), "-out", f"{name}.pem")
                tls = (f'cert_file: "{root / (name + ".pem")}"; '
                       f'key_file: "{root / (name + ".key")}"; timeout: 3')
                routes = ", ".join(f'"nats-route://{peer}:6222"'
                                   for other, peer in self.topology.addresses.items() if other != name)
                config = root / f"{name}.conf"
                config.write_text(
                    f'server_name: "{name}"\nhost: "{address}"\nport: 4222\n'
                    f'tls {{ {tls} }}\ninclude accounts.conf\n'
                    f'jetstream {{ store_dir: "{root / name}"; max_mem_store: 16MB; max_file_store: 128MB }}\n'
                    f'cluster {{ name: "apexes-tls-qual"; host: "{address}"; port: 6222; '
                    f'no_advertise: true; routes: [{routes}]; '
                    f'tls {{ {tls}; ca_file: "{root / "ca.pem"}"; verify: true }} }}\n'
                )
                config.chmod(0o600)
                log = self.logs.enter_context((root / f"{name}.log").open("wb"))
                self.processes[name] = subprocess.Popen(
                    self.topology.argv(name, self.binary, "-c", str(config)),
                    env=self.env, stdout=log, stderr=log,
                )
            return self
        except BaseException:
            self.__exit__(None, None, None)
            raise

    def trust(self):
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.load_verify_locations(cafile=str(self.root / "ca.pem"))
        return context

    def __exit__(self, *_):
        errors = []
        for process in self.processes.values():
            try:
                stop_server(process)
            except (OSError, RuntimeError, subprocess.TimeoutExpired) as error:
                errors.append(error)
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)
        self.logs.close()
        if errors:
            raise RuntimeError("TLS broker cleanup failed") from errors[0]
