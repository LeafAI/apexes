import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from mtls_fixture import create_fixture, openssl
from mtls_preflight import preflight, sha


class PreflightTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / 'tls'
        create_fixture(self.root)
        self.server = sha((self.root / 'server-ca.crt').read_bytes())
        self.client = sha((self.root / 'client-ca.crt').read_bytes())

    def check(self, **kwargs):
        return preflight(self.root, self.root / 'server-ca.crt', self.server, self.client, **kwargs)

    def test_valid_receipt_and_expiry_margin(self):
        result = self.check()
        self.assertFalse(result['deployment_authorized'])
        self.assertEqual(result['sha256']['client-ca.crt'], self.client)
        self.assertNotIn('server.key', result['sha256'])
        self.assertEqual(result, self.check())
        with self.assertRaises(ValueError):
            self.check(margin=86400)

    def test_wrong_key_and_wide_permissions(self):
        key = self.root / 'server.key'
        key.chmod(0o644)
        with self.assertRaises(ValueError):
            self.check()
        key.chmod(0o600)
        key.write_bytes((self.root / 'valid.key').read_bytes())
        with self.assertRaises(ValueError):
            self.check()

    def test_wrong_trust_and_server_purpose(self):
        original = self.server
        self.server = '0' * 64
        with self.assertRaises(ValueError):
            self.check()
        self.server = original
        (self.root / 'server.crt').write_bytes((self.root / 'wrong-purpose.crt').read_bytes())
        with self.assertRaises(ValueError):
            self.check()

    def test_crl_wrong_issuer_and_stale(self):
        crl = self.root / 'client-ca.crl'
        original = crl.read_bytes()
        openssl(self.root, 'crl', '-in', 'client-ca.crl', '-badsig', '-out', 'bad.crl')
        crl.write_bytes((self.root / 'bad.crl').read_bytes())
        with self.assertRaises(ValueError):
            self.check()
        crl.write_bytes(original)
        openssl(self.root, 'ca', '-batch', '-config', 'ca.cnf', '-gencrl',
                '-crl_lastupdate', '20000101000000Z', '-crl_nextupdate', '20000102000000Z',
                '-out', 'client-ca.crl')
        with self.assertRaises(ValueError):
            self.check()

    def replace_client_root(self, subject, usage):
        openssl(self.root, 'req', '-x509', '-new', '-key', 'client-ca.key',
                '-subj', subject, '-days', '2', '-out', 'client-ca.crt',
                '-addext', 'basicConstraints=critical,CA:TRUE,pathlen:0',
                '-addext', 'keyUsage=' + usage)
        self.client = sha((self.root / 'client-ca.crt').read_bytes())

    def test_client_root_requires_explicit_critical_crl_usage(self):
        self.replace_client_root('/CN=client-ca', 'critical,keyCertSign')
        with self.assertRaises(ValueError):
            self.check()
        self.replace_client_root('/CN=client-ca', 'keyCertSign,cRLSign')
        with self.assertRaises(ValueError):
            self.check()

    def test_same_key_different_issuer_refused(self):
        self.replace_client_root('/CN=other-client-ca', 'critical,keyCertSign,cRLSign')
        with self.assertRaises(ValueError):
            self.check()

    def test_partitioned_crl_refused(self):
        config = self.root / 'ca.cnf'
        config.write_text(config.read_text().replace('default_crl_days = 1',
            'default_crl_days = 1\ncrl_extensions = restricted') +
            '\n[restricted]\nissuingDistributionPoint=critical,@scope\n[scope]\nonlyuser=TRUE\n')
        openssl(self.root, 'ca', '-batch', '-config', 'ca.cnf', '-gencrl', '-out', 'client-ca.crl')
        with self.assertRaises(ValueError):
            self.check()

    def test_symlink_and_multiple_certificate_refused(self):
        cert = self.root / 'server.crt'
        original = cert.read_bytes()
        cert.write_bytes(original + original)
        with self.assertRaises(ValueError):
            self.check()
        cert.unlink()
        cert.symlink_to(self.root / 'valid.crt')
        with self.assertRaises(OSError):
            self.check()

    def test_cli_receipt_and_sanitized_refusal(self):
        command = [sys.executable, str(Path(__file__).with_name('mtls_preflight.py')),
                   '--bundle', str(self.root), '--server-ca', str(self.root / 'server-ca.crt'),
                   '--server-ca-sha256', self.server, '--client-ca-sha256', self.client]
        result = subprocess.run(command, capture_output=True, check=True, timeout=15)
        self.assertFalse(json.loads(result.stdout)['deployment_authorized'])
        (self.root / 'server.key').write_bytes(b'private invalid test data')
        result = subprocess.run(command, capture_output=True, timeout=15)
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, b'')
        self.assertNotIn(str(self.root).encode(), result.stderr)
        self.assertNotIn(b'private invalid', result.stderr)


if __name__ == '__main__':
    unittest.main()
