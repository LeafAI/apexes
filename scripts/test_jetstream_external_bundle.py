import copy
import os
import pathlib
import tempfile
import unittest

from jetstream_external_bundle import NODES, generate, node_config, private_write, validate_manifest
from jetstream_external_node import private_file, load_bundle, validate_node


class ManifestTest(unittest.TestCase):
    def setUp(self):
        self.valid = {"version": 1, "run": "a" * 32,
                      "nodes": dict(zip(NODES, ("10.2.0.1", "10.2.0.2", "10.2.0.3")))}

    def test_exact_private_topology(self):
        self.assertEqual(validate_manifest(self.valid), self.valid)
        for node in NODES:
            config = node_config(self.valid, node)
            self.assertIn('no_advertise: true', config)
            self.assertIn('verify: true', config)
            self.assertIn('store_dir: "store"', config)
            for other in NODES:
                self.assertEqual(other != node,
                                 f'nats-route://{self.valid["nodes"][other]}:6222' in config)

    def test_invalid_addresses(self):
        for address in ("127.0.0.1", "8.8.8.8", "localhost", "169.254.1.1",
                        "10.2.0.2", "10.2.0.1:4222", '10.2.0.1"\n', "::1"):
            with self.subTest(address=address):
                value = copy.deepcopy(self.valid)
                value["nodes"]["node-0"] = address
                with self.assertRaises(ValueError):
                    validate_manifest(value)

    def test_invalid_manifest(self):
        for field, bad in (("version", True), ("run", "bad"), ("nodes", {})):
            value = {**self.valid, field: bad}
            with self.assertRaises(ValueError):
                validate_manifest(value)


    def test_private_file_no_overwrite_or_symlink(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            path = root / "secret"
            private_write(path, "test")
            self.assertEqual(private_file(path), "test")
            with self.assertRaises(FileExistsError):
                private_write(path, "overwritten")
            self.assertEqual(private_file(path), "test")
            link = root / "link"
            link.symlink_to(path)
            with self.assertRaises(ValueError):
                private_file(link)
            path.chmod(0o644)
            with self.assertRaises(ValueError):
                private_file(path)


    def test_unsafe_private_file_and_duplicate_fields(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            path = root / "secret"
            private_write(path, "test")
            alias = root / "alias"
            os.link(path, alias)
            with self.assertRaises(ValueError):
                private_file(path)
            alias.unlink()
            os.mkfifo(alias, 0o600)
            with self.assertRaises(ValueError):
                private_file(alias)
            with self.assertRaises(ValueError):
                private_file(path, limit=3)
            private_write(root / "manifest.json", '{"version":1,"version":1}')
            with self.assertRaisesRegex(ValueError, "duplicate"):
                load_bundle(root)

    def test_generated_pki_and_wrong_node_certificate(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory) / "bundle"
            generate(root, self.valid)
            for name in NODES:
                self.assertEqual(validate_node(root / name, name)[0], self.valid)
            first, second = root / "node-0", root / "node-1"
            (first / "node.pem").write_bytes((second / "node.pem").read_bytes())
            (first / "node.key").write_bytes((second / "node.key").read_bytes())
            with self.assertRaises(ValueError):
                validate_node(first, "node-0")

    def test_mismatched_key_and_untrusted_ca(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory) / "bundle"
            generate(root, self.valid)
            first, second = root / "node-0", root / "node-1"
            key = first / "node.key"
            original = key.read_bytes()
            key.write_bytes((second / "node.key").read_bytes())
            with self.assertRaises(ValueError):
                validate_node(first, "node-0")
            key.write_bytes(original)
            ca = first / "ca.pem"
            ca.write_bytes((second / "node.pem").read_bytes())
            with self.assertRaises(ValueError):
                validate_node(first, "node-0")


if __name__ == "__main__":
    unittest.main()
