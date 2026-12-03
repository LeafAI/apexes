"""Regression tests for example preflight and broker configuration checks."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import AsyncMock, Mock, patch

import jetstream_example_contract as contract
from jetstream_acl_matrix import Denial, confirms_denial, denial_matrix


class ExampleTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.parent = Path(temp.name)
        self.root = self.parent / 'examples'
        shutil.copytree(contract.ROOT, self.root)

    def test_exact_repository_contract_and_digest_binding(self):
        examples = contract.load_examples(self.root)
        self.assertEqual(tuple(examples.scopes), contract.NETWORKS)
        self.assertEqual(len(examples.sha256), 9)
        for name, digest in examples.sha256.items():
            self.assertEqual(digest, hashlib.sha256((self.root / name).read_bytes()).hexdigest())
        self.assertEqual(examples.accounts, (self.root / 'accounts.conf').read_bytes())
        for network, scope in examples.scopes.items():
            self.assertEqual(scope, contract.example(network, self.root))
        self.assertNotEqual(examples.scopes['testnet'][2], examples.scopes['mainnet'][2])
        self.assertEqual(examples.scopes['testnet'][1]['name'], examples.scopes['mainnet'][1]['name'])

    def test_every_declared_field_is_required_and_type_checked(self):
        for network in contract.NETWORKS:
            for kind, expected in contract.expected_scope(network).items():
                for field, value in expected.items():
                    path = self.root / f'{network}-{kind}.json'
                    original = path.read_bytes()
                    with self.subTest(network=network, kind=kind, field=field):
                        try:
                            missing = dict(expected)
                            del missing[field]
                            path.write_text(json.dumps(missing))
                            with self.assertRaises(ValueError):
                                contract.load_examples(self.root)
                            invalid = (not value if type(value) is bool else True if type(value) is int
                                       else [] if type(value) is list else 'unrelated')
                            path.write_text(json.dumps(dict(expected, **{field: invalid})))
                            with self.assertRaises(ValueError):
                                contract.load_examples(self.root)
                        finally:
                            path.write_bytes(original)

    def test_unknown_fields_and_cross_scope_reuse(self):
        for kind in contract.KINDS:
            path = self.root / f'testnet-{kind}.json'
            original = path.read_bytes()
            try:
                value = json.loads(original)
                value['unexpected'] = True
                path.write_text(json.dumps(value))
                with self.assertRaises(ValueError):
                    contract.load_examples(self.root)
                path.write_bytes((self.root / f'mainnet-{kind}.json').read_bytes())
                with self.assertRaises(ValueError):
                    contract.load_examples(self.root)
            finally:
                path.write_bytes(original)
        with self.assertRaises(ValueError):
            contract.example('other', self.root)

    def test_strict_json_and_bounds(self):
        path = self.root / 'testnet-stream.json'
        original = path.read_bytes()
        for raw in (b'', b'\xff', b'[]', b'{"x":1,"x":2}', b'{"x":1.0}', b'{"x":NaN}',
                    b' '*(contract.MAX_JSON+1), original.replace(b'1024', b'1024.0')):
            with self.subTest(raw=raw[:24]):
                path.write_bytes(raw)
                with self.assertRaises(ValueError):
                    contract.load_examples(self.root)
        path.write_bytes(original)
        accounts = self.root / 'accounts.conf'
        for raw in (b'', b'\xff', b'\x00', b'x'*(contract.MAX_ACCOUNTS+1)):
            accounts.write_bytes(raw)
            with self.assertRaises(ValueError):
                contract.load_examples(self.root)

    def test_symlink_hardlink_fifo_and_root_alias(self):
        path = self.root / 'testnet-capture.json'
        saved = path.with_name('saved')
        os.link(path, saved)
        with self.assertRaises(ValueError):
            contract.load_examples(self.root)
        saved.unlink()
        path.rename(saved)
        path.symlink_to(saved)
        with self.assertRaises(OSError):
            contract.load_examples(self.root)
        path.unlink()
        os.mkfifo(path)
        with self.assertRaises(ValueError):
            contract.load_examples(self.root)
        path.unlink()
        saved.rename(path)
        alias = self.parent / 'alias'
        alias.symlink_to(self.root, target_is_directory=True)
        with self.assertRaises(OSError):
            contract.load_examples(alias)

    def test_late_same_byte_leaf_replacement(self):
        target = self.root / 'testnet-capture.json'
        original = contract.read_leaf
        def replaced(directory, name, limit):
            result = original(directory, name, limit)
            if name == 'accounts.conf':
                raw = target.read_bytes()
                target.rename(self.root / 'old')
                target.write_bytes(raw)
            return result
        with patch.object(contract, 'read_leaf', side_effect=replaced), self.assertRaises(ValueError):
            contract.load_examples(self.root)

    def test_denial_matrix_is_distinct_and_scoped(self):
        examples = contract.load_examples(self.root)
        for network in contract.NETWORKS:
            foreign = next(n for n in contract.NETWORKS if n != network)
            scope = examples.scopes[network]
            cases = denial_matrix(network, scope, examples.scopes[foreign])
            self.assertEqual(len(cases), 50)
            self.assertEqual(len(set(cases)), 50)
            self.assertNotIn(Denial('capture', 'publish', scope[0]['subjects'][0]), cases)
            self.assertTrue(all(case.role in ('capture', 'inbox') for case in cases))

    def test_denial_observation_exact_subject_and_operation(self):
        case = Denial('capture', 'publish', 'Fixture.Subject')
        message = 'permissions violation for publish to "fixture.subject"'
        self.assertTrue(confirms_denial(message, case))
        for invalid in (message.replace('publish', 'subscription'),
                        message.replace('subject', 'subject.extra'),
                        message.replace('fixture', 'Fixture'), 'fixture.subject'):
            self.assertFalse(confirms_denial(invalid, case))

    def test_late_root_replacement(self):
        original = contract.read_leaf
        def replaced(directory, name, limit):
            result = original(directory, name, limit)
            if name == 'accounts.conf':
                self.root.rename(self.parent / 'old-root')
                shutil.copytree(self.parent / 'old-root', self.root)
            return result
        with patch.object(contract, 'read_leaf', side_effect=replaced), self.assertRaises(ValueError):
            contract.load_examples(self.root)


class EffectiveTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.scope = contract.load_examples().scopes['testnet']

    def config(self, values):
        return Mock(as_dict=Mock(return_value=values))

    def test_effective_fields_all_checked_with_server_defaults_allowed(self):
        for expected in self.scope[:2]:
            contract.verify_effective(self.config(dict(expected, server_default=True)), expected)
            for field, value in expected.items():
                actual = dict(expected)
                del actual[field]
                with self.subTest(field=field), self.assertRaises(ValueError):
                    contract.verify_effective(self.config(actual), expected)
                actual[field] = not value if type(value) is bool else True if type(value) is int else 'wrong'
                with self.subTest(field=field), self.assertRaises(ValueError):
                    contract.verify_effective(self.config(actual), expected)

    async def test_inspect_reads_both_selected_identities(self):
        stream, consumer, _ = self.scope
        js = Mock(stream_info=AsyncMock(return_value=Mock(config=self.config(stream))),
                  consumer_info=AsyncMock(return_value=Mock(config=self.config(consumer))))
        await contract.inspect_effective(js, self.scope)
        js.stream_info.assert_awaited_once_with(stream['name'])
        js.consumer_info.assert_awaited_once_with(stream['name'], consumer['name'])
        js.consumer_info.return_value.config = self.config(dict(consumer, max_ack_pending=2))
        with self.assertRaises(ValueError):
            await contract.inspect_effective(js, self.scope)

    async def test_provision_refuses_changed_create_response_before_consumer(self):
        stream, _, _ = self.scope
        js = Mock(add_stream=AsyncMock(return_value=Mock(config=self.config(dict(stream, max_msgs=1)))),
                  add_consumer=AsyncMock())
        with self.assertRaises(ValueError):
            await contract.provision(js, self.scope)
        js.add_consumer.assert_not_awaited()


if __name__ == '__main__':
    unittest.main()
