import copy
import unittest

from jetstream_external_bundle import NODES, node_config, validate_manifest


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


if __name__ == "__main__":
    unittest.main()
