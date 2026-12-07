"""Ephemeral synthetic certificate authority; never use these keys in production."""
import os
import subprocess
from pathlib import Path


def openssl(root, *args):
    result = subprocess.run(["openssl", *args], cwd=root, capture_output=True,
                            timeout=15, check=False)
    if result.returncode:
        raise RuntimeError("synthetic certificate command failed")
    return result.stdout


def create_fixture(root, loopback_san=False):
    root = Path(root)
    root.mkdir(mode=0o700)
    previous = os.umask(0o077)
    try:
        for ca in ("server-ca", "client-ca", "foreign-ca"):
            openssl(root, "req", "-x509", "-newkey", "ec",
                    "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
                    "-keyout", f"{ca}.key", "-out", f"{ca}.crt",
                    "-subj", f"/CN={ca}", "-days", "2",
                    "-addext", "basicConstraints=critical,CA:TRUE,pathlen:0",
                    "-addext", "keyUsage=critical,keyCertSign,cRLSign")
        (root / "index").touch()
        (root / "serial").write_text("1000\n")
        (root / "crlnumber").write_text("1000\n")
        (root / "ca.cnf").write_text("""[ca]
default_ca = local
[local]
database = index
new_certs_dir = .
certificate = client-ca.crt
private_key = client-ca.key
serial = serial
crlnumber = crlnumber
default_md = sha256
default_days = 1
default_crl_days = 1
policy = policy
unique_subject = no
[policy]
commonName = supplied
[client]
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature
extendedKeyUsage = clientAuth
""")
        for name, ca, usage in (
            ("server", "server-ca", "serverAuth"),
            ("valid", "client-ca", "clientAuth"),
            ("revoked", "client-ca", "clientAuth"),
            ("expired", "client-ca", "clientAuth"),
            ("foreign", "foreign-ca", "clientAuth"),
            ("wrong-purpose", "client-ca", "serverAuth"),
        ):
            openssl(root, "req", "-new", "-newkey", "ec",
                    "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
                    "-keyout", f"{name}.key", "-out", f"{name}.csr",
                    "-subj", f"/CN={name}")
            if name in ("valid", "revoked", "expired"):
                dates = (["-startdate", "20000101000000Z",
                          "-enddate", "20000102000000Z"] if name == "expired" else [])
                openssl(root, "ca", "-batch", "-config", "ca.cnf",
                        "-extensions", "client", "-in", f"{name}.csr",
                        "-out", f"{name}.crt", "-notext", *dates)
            else:
                ext = ("basicConstraints=critical,CA:FALSE\n"
                       "keyUsage=critical,digitalSignature\n"
                       f"extendedKeyUsage={usage}\n")
                if name == "server":
                    ext += "subjectAltName=DNS:apexes-control.local"
                    if loopback_san:
                        ext += ",IP:127.0.0.1"
                    ext += "\n"
                (root / "ext.cnf").write_text(ext)
                openssl(root, "x509", "-req", "-in", f"{name}.csr",
                        "-CA", f"{ca}.crt", "-CAkey", f"{ca}.key",
                        "-CAcreateserial", "-days", "1",
                        "-extfile", "ext.cnf", "-out", f"{name}.crt")
        openssl(root, "ca", "-batch", "-config", "ca.cnf",
                "-revoke", "revoked.crt")
        openssl(root, "ca", "-batch", "-config", "ca.cnf",
                "-gencrl", "-out", "client-ca.crl")
    finally:
        os.umask(previous)
