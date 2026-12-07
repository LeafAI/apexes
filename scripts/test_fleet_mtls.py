"""Real TLS transport tests; ephemeral credentials, no deployed engine access."""
import copy
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import ssl
import subprocess
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock

import canary_audit as audit
import collect_fleet_observations as fleet
import fleet_mtls as mtls
from test_collect_fleet_observations import selection, view


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


class MutualTLS(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temporary = tempfile.TemporaryDirectory(prefix="apx-fleet-tls-test-")
        cls.addClassCleanup(temporary.cleanup)
        cls.root = Path(temporary.name)
        cls.openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
                    "-subj", "/CN=fleet-test-ca", "-keyout", "ca.key", "-out", "ca.pem",
                    "-addext", "basicConstraints=critical,CA:TRUE",
                    "-addext", "keyUsage=critical,keyCertSign,cRLSign")
        cls.openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
                    "-subj", "/CN=untrusted-ca", "-keyout", "wrong-ca.key",
                    "-out", "wrong-ca.pem", "-addext", "basicConstraints=critical,CA:TRUE")
        for name, usage, extra in (
            ("server", "serverAuth", "subjectAltName=IP:127.0.0.1\n"),
            ("client", "clientAuth", ""),
            ("other-client", "clientAuth", ""),
            ("wrong-host", "serverAuth", "subjectAltName=DNS:wrong.example\n"),
        ):
            cls.openssl("req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN="+name,
                        "-keyout", name+".key", "-out", name+".csr")
            (cls.root/(name+".ext")).write_text(
                "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n"
                + "extendedKeyUsage="+usage+"\n"+extra)
            ca = "wrong-ca" if name == "other-client" else "ca"
            cls.openssl("x509", "-req", "-in", name+".csr", "-CA", ca+".pem",
                        "-CAkey", ca+".key", "-set_serial", str(100+len(name)),
                        "-days", "2", "-extfile", name+".ext", "-out", name+".pem")
        for name in ("server", "client", "other-client", "wrong-host"):
            (cls.root/(name+".key")).chmod(0o600)

    @classmethod
    def openssl(cls, *args):
        subprocess.run(["openssl", *args], cwd=cls.root, check=True,
                       capture_output=True, timeout=10)

    def bundle(self, ca="ca", client="client", key=None):
        ca_path = self.root/(ca+".pem")
        client_path = self.root/(client+".pem")
        return {
            "server_ca": {"path":str(ca_path), "sha256":digest(ca_path)},
            "client_cert":{"path":str(client_path), "sha256":digest(client_path)},
            "client_key":str(self.root/((key or client)+".key")),
        }

    def listener(self, cert="server", redirect=False):
        calls = []

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                calls.append((self.path, self.headers.get("Authorization"),
                              self.connection.getpeercert()))
                if redirect:
                    self.send_response(302)
                    self.send_header("Location","https://127.0.0.1:1/session/observation")
                    self.end_headers()
                    return
                now = dt.datetime.now(dt.timezone.utc).isoformat()
                selected = selection(port=self.server.server_port)
                raw = audit.canonical(view(selected, observed_at=now, snapshot_at=now))
                self.send_response(200)
                self.send_header("Content-Type","application/json")
                self.send_header("Cache-Control","no-store")
                self.end_headers()
                self.wfile.write(raw)

            def log_message(self, *_):
                pass

        server = ThreadingHTTPServer(("127.0.0.1",0), Handler)
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ctx.load_cert_chain(self.root/(cert+".pem"),self.root/(cert+".key"))
        ctx.load_verify_locations(self.root/"ca.pem")
        ctx.verify_mode = ssl.CERT_REQUIRED
        server.socket = ctx.wrap_socket(server.socket,server_side=True)
        thread = threading.Thread(target=server.serve_forever,daemon=True)
        thread.start()

        def close():
            server.shutdown()
            server.server_close()
            thread.join(3)
        self.addCleanup(close)
        row = selection(port=server.server_port)
        row["endpoint"] = row["endpoint"].replace("http:", "https:")
        row["tls"] = self.bundle()
        return row,calls

    def test_real_mtls_with_pinned_ca_and_client_identity(self):
        row,calls = self.listener()
        with mock.patch.dict(os.environ, {"SSLKEYLOGFILE":str(self.root/"forbidden-keylog"),
                                           "HTTPS_PROXY":"http://127.0.0.1:1"}):
            ctx = mtls.context(row["tls"])
            self.assertTrue(ctx.check_hostname)
            self.assertEqual(ctx.verify_mode,ssl.CERT_REQUIRED)
            self.assertIsNone(ctx.keylog_filename)
            result = fleet.fetch(row,"fleet-viewer-secret-1234",ctx)
        self.assertEqual(result["session_id"],"alpha")
        self.assertEqual(len(calls),1)
        self.assertEqual(calls[0][:2],("/session/observation","Bearer fleet-viewer-secret-1234"))
        self.assertEqual(calls[0][2]["subject"],((("commonName","client"),),))
        self.assertFalse((self.root/"forbidden-keylog").exists())

    def test_wrong_ca_and_untrusted_client_never_reach_http(self):
        row,calls = self.listener()
        for bundle in (self.bundle(ca="wrong-ca"), self.bundle(client="other-client")):
            with self.subTest(bundle=bundle["client_cert"]["sha256"]):
                ctx = mtls.context(bundle)
                self.assertIsNone(fleet.collect_one(row,"fleet-viewer-secret-1234",
                    lambda r,t:fleet.fetch(r,t,ctx)))
        self.assertEqual(calls,[])

    def test_wrong_server_hostname_and_absent_client_certificate(self):
        row,calls = self.listener(cert="wrong-host")
        ctx = mtls.context(row["tls"])
        self.assertIsNone(fleet.collect_one(row,"fleet-viewer-secret-1234",
            lambda r,t:fleet.fetch(r,t,ctx)))
        row2,calls2 = self.listener()
        no_client = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        no_client.load_verify_locations(self.root/"ca.pem")
        self.assertIsNone(fleet.collect_one(row2,"fleet-viewer-secret-1234",
            lambda r,t:fleet.fetch(r,t,no_client)))
        self.assertEqual(calls,[])
        self.assertEqual(calls2,[])

    def test_tls_redirect_refused_and_no_fallback(self):
        row,calls = self.listener(redirect=True)
        ctx = mtls.context(row["tls"])
        self.assertIsNone(fleet.collect_one(row,"fleet-viewer-secret-1234",
            lambda r,t:fleet.fetch(r,t,ctx)))
        self.assertEqual(len(calls),1)
        with self.assertRaises(ValueError):
            fleet.fetch(row,"fleet-viewer-secret-1234")
        self.assertEqual(len(calls),1)

    def test_bad_bundle_refused_before_requests(self):
        row,calls = self.listener()
        for edit in (
            lambda b:b["server_ca"].update(sha256="0"*64),
            lambda b:b["client_cert"].update(sha256="0"*64),
            lambda b:b.update(client_key=str(self.root/"other-client.key")),
            lambda b:b.update(client_key="relative.pem"),
            lambda b:b.update(extra="bad"),
        ):
            bundle = self.bundle()
            edit(bundle)
            with self.assertRaises((ValueError,OSError)):
                mtls.context(bundle)
        self.assertEqual(calls,[])

    def test_symlink_hardlink_permissions_and_private_parent(self):
        original = self.root/"client.key"
        alias = self.root/"alias-key"
        alias.symlink_to(original)
        try:
            with self.assertRaises((ValueError,OSError)):
                mtls.context(dict(self.bundle(),client_key=str(alias)))
        finally:
            alias.unlink()
        os.link(original,alias)
        try:
            with self.assertRaises(ValueError):
                mtls.context(self.bundle())
        finally:
            alias.unlink()
        original.chmod(0o644)
        try:
            with self.assertRaises(ValueError):
                mtls.context(self.bundle())
        finally:
            original.chmod(0o600)
        self.root.chmod(0o755)
        try:
            with self.assertRaises(ValueError):
                mtls.context(self.bundle())
        finally:
            self.root.chmod(0o700)

    def test_encrypted_key_refused_without_prompt(self):
        output = self.root/"encrypted.key"
        self.openssl("pkey","-in","client.key","-aes-256-cbc",
                     "-passout","pass:disposable","-out",output.name)
        output.chmod(0o600)
        with self.assertRaises(OSError):
            mtls.context(dict(self.bundle(),client_key=str(output)))

    def test_configuration_schema_and_no_http_downgrade(self):
        row,_ = self.listener()
        def encode(version,rows):
            return audit.canonical({"schema_version":version,"sessions":rows})
        local=selection("beta",port=9999)
        local["tls"]=None
        self.assertEqual(fleet.config(encode(2,[local,row])),[row,local])
        for version,invalid in (
            (1,row),(2,dict(row,tls=None)),(2,dict(local,tls=self.bundle())),
            (2,selection()),(True,row),
        ):
            with self.assertRaises(ValueError):
                fleet.config(encode(version,[invalid]))

    def test_real_cli_rollup_and_refusal_before_other_sessions_contacted(self):
        row,calls = self.listener()
        local,calls2 = self.listener()
        local["session_id"]="beta"
        local["token_env"]="APEXES_FLEET_TOKEN_BETA"
        with tempfile.TemporaryDirectory() as directory:
            config = Path(directory)/"fleet.json"
            env = dict(os.environ, APEXES_FLEET_TOKEN_ALPHA="fleet-viewer-secret-1234",
                       APEXES_FLEET_TOKEN_BETA="fleet-viewer-secret-5678")
            def cli(rows):
                raw = audit.canonical({"schema_version":2,"sessions":rows})
                config.write_bytes(raw)
                return subprocess.run(["python3","-B",str(Path(fleet.__file__)),
                    "--config",str(config),"--config-sha256",digest(config)],
                    env=env,capture_output=True,timeout=10)
            result = cli([row])
            self.assertEqual(result.returncode,0,result.stderr)
            receipt = json.loads(result.stdout)
            self.assertEqual(receipt["schema_version"],2)
            self.assertEqual(receipt["sessions"][0]["selected_transport"],"mutual_tls")
            self.assertEqual(receipt["sessions"][0]["client_cert_sha256"],row["tls"]["client_cert"]["sha256"])
            self.assertNotIn(str(self.root).encode(),result.stdout)
            self.assertNotIn(b"fleet-viewer-secret",result.stdout)
            bad = copy.deepcopy(local)
            bad["tls"]["server_ca"]["sha256"]="0"*64
            result = cli([row,bad])
            self.assertEqual(result.returncode,1,result.stderr)
            self.assertEqual(result.stdout,b"")
            self.assertEqual(result.stderr,b"Fleet observation refused\n")
            self.assertEqual(len(calls),1)
            self.assertEqual(calls2,[])


if __name__ == "__main__":
    unittest.main()
