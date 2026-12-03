#!/usr/bin/env python3
"""Deterministic qualification fixtures, without network or Cargo execution."""
import hashlib
import http.client
import json
from pathlib import Path
import tempfile
import threading
import unittest
import urllib.error
from unittest.mock import MagicMock, patch

import dex_rpc_trace as contract
import dex_rpc_trace_receipt as evidence
import qualify_dex_rpc_reconnect as qualification


def rpc(method, params):
    return {'jsonrpc': '2.0', 'id': 1, 'method': method, 'params': params}


def reply(value):
    return json.dumps({'jsonrpc': '2.0', 'id': 1, 'result': value}).encode()


def poll(fixture, anchor, block, logs, *, fault=False):
    """Independent request sequence matching the Rust finalized poller."""
    pool = fixture['log']['address']
    token0, token1 = fixture['token0'], fixture['token1']
    yield rpc('eth_chainId', []), 200, reply('0x1')
    yield rpc('eth_getBlockByNumber', ['finalized', False]), 200, reply(fixture['finalized_tip'])
    yield rpc('eth_getBlockByNumber', [anchor['number'], False]), 200, reply(anchor)
    yield rpc('eth_getBlockByNumber', [block['number'], False]), 200, reply(block)
    yield rpc('eth_getLogs', [{'blockHash': block['hash'], 'address': pool,
                              'topics': fixture['log']['topics'][:1]}]), 200, reply(logs)
    if logs:
        for index, (address, selector, value) in enumerate((
                (pool, '0x0dfe1681', '0x' + token0['address'][2:].rjust(64, '0')),
                (pool, '0xd21220a7', '0x' + token1['address'][2:].rjust(64, '0')),
                (token1['address'], '0x313ce567', f"0x{token1['decimals']:064x}"),
                (token0['address'], '0x313ce567', f"0x{token0['decimals']:064x}"))):
            request = rpc('eth_call', [{'to': address, 'data': selector},
                                      {'blockHash': block['hash'], 'requireCanonical': True}])
            yield (request, 503, b'{}') if fault and index == 3 else (request, 200, reply(value))


def sequence(fixture, successor_logs):
    first = fixture['block']
    successor = {'number': hex(int(first['number'], 16) + 1), 'hash': '0x' + 'b'*64,
                 'parentHash': first['hash'], 'timestamp': hex(int(first['timestamp'], 16) + 12)}
    return [*poll(fixture, fixture['parent'], first, [fixture['log']], fault=True),
            *poll(fixture, fixture['parent'], first, [fixture['log']]),
            *poll(fixture, first, successor, successor_logs)]


def output(protocol):
    return (f'running 1 test\ntest public_{protocol}_reconnect_and_restart ... ok\n\n'
            'test result: ok. 1 passed; 0 failed; 0 ignored; 1 filtered out; finished in 1.00s\n')


class QualificationTest(unittest.TestCase):
    def setUp(self):
        self.raw = qualification.PROTOCOLS['v2'].read_bytes()
        self.fixture = contract.parse(self.raw)

    def test_complete_sequences_and_exact_injected_failure(self):
        for protocol, path in qualification.PROTOCOLS.items():
            fixture = contract.parse(path.read_bytes())
            for logs in ([], [fixture['log']]):
                with self.subTest(protocol=protocol, logs=len(logs)), qualification.Proxy('http://127.0.0.1:1', fixture) as proxy:
                    upstream = MagicMock()
                    proxy.opener.open = MagicMock(return_value=upstream)
                    steps = sequence(fixture, logs)
                    for request, status, raw in steps:
                        upstream.__enter__.return_value.status = status
                        upstream.__enter__.return_value.read.return_value = raw
                        self.assertEqual(proxy.process(request), (status, raw))
                    self.assertEqual(proxy.opener.open.call_count, len(steps)-1)
                    result = proxy.verify()
                    self.assertEqual(result['rpc_requests'], 27 if logs else 23)
                    self.assertEqual(result['injected_503'], 1)
                    self.assertEqual(result['log_block_hashes'][:2], [fixture['block']['hash']]*2)
                    self.assertNotIn('http://127.0.0.1:1', json.dumps(proxy.trace.records))
                    with self.assertRaises(ValueError):
                        proxy.process(steps[0][0])
                    with self.assertRaises(ValueError):
                        proxy.verify()

    def test_wrong_request_is_refused_before_upstream_and_latched(self):
        for request in (rpc('eth_chainId', [1]), rpc('eth_getLogs', []),
                        dict(rpc('eth_chainId', []), id=True), dict(rpc('eth_chainId', []), extra=1)):
            with self.subTest(request=request), qualification.Proxy('http://127.0.0.1:1', self.fixture) as proxy:
                proxy.opener.open = MagicMock()
                with self.assertRaises(ValueError):
                    proxy.process(request)
                proxy.opener.open.assert_not_called()
                with self.assertRaises(ValueError):
                    proxy.process(rpc('eth_chainId', []))

    def test_response_envelope_and_body_bounds(self):
        for raw in (b'', b'\xff', b'{"jsonrpc":"2.0","id":1,"id":1,"result":"0x1"}',
                    b'{"jsonrpc":"2.0","id":true,"result":"0x1"}',
                    b'{"jsonrpc":"2.0","id":2,"result":"0x1"}',
                    b'{"jsonrpc":"2.0","id":1,"error":{},"result":"0x1"}',
                    b'x'*(contract.MAX_BODY+1), reply('0x2')):
            with self.subTest(raw=raw[:40]), qualification.Proxy('http://127.0.0.1:1', self.fixture) as proxy:
                upstream = MagicMock()
                upstream.__enter__.return_value.status = 200
                upstream.__enter__.return_value.read.return_value = raw
                proxy.opener.open = MagicMock(return_value=upstream)
                with self.assertRaises(ValueError):
                    proxy.process(rpc('eth_chainId', []))
                with self.assertRaises(ValueError):
                    proxy.verify()

    def test_upstream_diagnostic_is_fixed_and_latched(self):
        for error, code in ((urllib.error.HTTPError('https://secret.invalid', 429, 'secret', {}, None),
                             'upstream_http_error'), (OSError('secret upstream text'), 'upstream_io_error')):
            with qualification.Proxy('http://127.0.0.1:1', self.fixture) as proxy:
                proxy.opener.open = MagicMock(side_effect=error)
                with self.assertRaises(OSError):
                    proxy.process(rpc('eth_chainId', []))
                self.assertEqual(proxy.failure_code, code)
                with self.assertRaises(ValueError):
                    proxy.process(rpc('eth_chainId', []))
                self.assertEqual(proxy.failure_code, code)

    def test_missing_step_wrong_anchor_and_metadata_refused(self):
        steps = sequence(self.fixture, [])
        for index, raw in ((1, reply(self.fixture['parent'])), (2, reply(self.fixture['block'])),
                           (3, reply(dict(self.fixture['block'], parentHash='0x'+'a'*64))),
                           (4, reply([])), (5, reply('0x'+'0'*64))):
            trace = contract.Trace(self.fixture)
            for request, status, body in steps[:index]:
                trace.observe(request, status, body)
            with self.subTest(index=index), self.assertRaises(ValueError):
                trace.observe(steps[index][0], 200, raw)
        trace = contract.Trace(self.fixture)
        for step in steps[:-1]:
            trace.observe(*step)
        with self.assertRaises(ValueError):
            trace.verify()

    def test_loopback_handler_refuses_ambiguous_json_and_latches(self):
        with qualification.Proxy('http://127.0.0.1:1', self.fixture) as proxy:
            proxy.opener.open = MagicMock()
            worker = threading.Thread(target=proxy.serve_forever, daemon=True)
            worker.start()
            connection = http.client.HTTPConnection('127.0.0.1', proxy.server_port, timeout=3)
            try:
                connection.request('POST', '/', body=b'{"id":1,"id":1}',
                                   headers={'Content-Type': 'application/json'})
                response = connection.getresponse()
                self.assertEqual(response.status, 502)
                self.assertEqual(response.read(), b'{}')
                connection.request('POST', '/', body=json.dumps(rpc('eth_chainId', [])))
                response = connection.getresponse()
                self.assertEqual(response.status, 502)
                response.read()
                proxy.opener.open.assert_not_called()
            finally:
                connection.close()
                proxy.shutdown()
                worker.join(timeout=3)

    def test_offline_cli_needs_no_rpc_environment_or_build(self):
        trace = contract.Trace(self.fixture)
        for step in sequence(self.fixture, []):
            trace.observe(*step)
        raw = evidence.encode('v2', self.raw, trace.records, output('v2'))
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'receipt.json'
            selected = evidence.retain(path, raw)
            args = ['qualify', '--read-receipt', str(path), '--sha256', selected]
            with patch('sys.argv', args), patch.dict('os.environ', {}, clear=True), \
                 patch.object(qualification, 'run') as run, patch('builtins.print') as print_result:
                qualification.main()
                run.assert_not_called()
                self.assertTrue(json.loads(print_result.call_args.args[0])['recorded_trace_contract_verified'])

    def test_trace_receipt_offline_contract_and_wrong_selection(self):
        trace = contract.Trace(self.fixture)
        for step in sequence(self.fixture, []):
            trace.observe(*step)
        raw = evidence.encode('v2', self.raw, trace.records, output('v2'))
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'trace.json'
            digest = evidence.retain(path, raw)
            with patch.object(qualification, 'run') as run:
                review = evidence.verify(path, digest, 'v2', self.raw)
                run.assert_not_called()
            self.assertTrue(review['recorded_trace_contract_verified'])
            for key in ('original_response_bytes_verified', 'rust_output_verified', 'live_source_authenticated', 'deployment_authorized'):
                self.assertIs(review[key], False)
            with self.assertRaises(ValueError):
                evidence.verify(path, '0'*64, 'v2', self.raw)
            with self.assertRaises(ValueError):
                evidence.verify(path, digest, 'v3', self.raw)
            with self.assertRaises(ValueError):
                evidence.verify(path, digest, 'v2', self.raw+b' ')
            with self.assertRaises(FileExistsError):
                evidence.retain(path, raw)
            changed = raw+b' '
            path.write_bytes(changed)
            with self.assertRaises(ValueError):
                evidence.verify(path, hashlib.sha256(changed).hexdigest(), 'v2', self.raw)

    def test_reselected_trace_refuses_ambiguous_failure_and_incomplete_sequence(self):
        trace = contract.Trace(self.fixture)
        for step in sequence(self.fixture, []):
            trace.observe(*step)
        raw = evidence.encode('v2', self.raw, trace.records, output('v2'))
        receipt = json.loads(raw)
        for records in (receipt['records'][:-1], receipt['records'][::-1],
                        [dict(receipt['records'][0], status=True), *receipt['records'][1:]],
                        [*receipt['records'][:8], dict(receipt['records'][8], status=200), *receipt['records'][9:]]):
            with self.assertRaises(ValueError):
                evidence.validate(dict(receipt, records=records), 'v2', self.raw)
        for changed in ('running 0 tests\ntest result: ok. 0 passed; 0 failed; 0 ignored;', output('v3')):
            with self.assertRaises(RuntimeError):
                evidence.encode('v2', self.raw, trace.records, changed)


if __name__ == '__main__':
    unittest.main()
