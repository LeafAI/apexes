"""Exact, finite trace contract for the two finalized single-pool drills."""
import hashlib
import json
import re

from production_release_gate import unique_pairs

MAX_BODY = 2 * 1024 * 1024
MAX_REQUESTS = 40
HASH = re.compile(r'0x[0-9a-f]{64}')
QUANTITY = re.compile(r'0x(?:0|[1-9a-f][0-9a-f]{0,15})')
SHA = re.compile(r'[0-9a-f]{64}')
HEADER = ('number', 'hash', 'parentHash', 'timestamp')
RECORD = {'method', 'params', 'status', 'response_sha256', 'response_bytes', 'summary'}


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def reject_number(_):
    raise ValueError('unexpected RPC number')


def parse(raw):
    require(type(raw) is bytes and 0 < len(raw) <= MAX_BODY, 'invalid RPC body size')
    return json.loads(raw.decode('utf-8'), object_pairs_hook=unique_pairs,
                      parse_float=reject_number, parse_constant=reject_number)


def quantity(value):
    require(type(value) is str and QUANTITY.fullmatch(value), 'invalid header quantity')
    return int(value, 16)


def header(value):
    require(type(value) is dict and all(key in value for key in HEADER), 'invalid header')
    result = {key: value[key] for key in HEADER}
    quantity(result['number'])
    quantity(result['timestamp'])
    for key in ('hash', 'parentHash'):
        require(type(result[key]) is str and HASH.fullmatch(result[key]), 'invalid header hash')
    return result


def envelope(raw):
    result = parse(raw)
    require(type(result) is dict and result.get('jsonrpc') == '2.0'
            and type(result.get('id')) is int and result['id'] == 1
            and 'result' in result and 'error' not in result, 'invalid RPC response envelope')
    return result['result']


class Trace:
    """Three exact polls: failed first, complete retry, and successor.

    The successor may have no logs, in which case the Rust poller does not
    query metadata. The final Rust test still owns the semantic assertions.
    """
    def __init__(self, fixture):
        self.fixture = fixture
        self.first = header(fixture['block'])
        self.parent = header(fixture['parent'])
        self.pool = fixture['log']['address']
        self.topic = fixture['log']['topics'][0]
        self.records = []
        self.poll = 0
        self.step = 0
        self.tip = None
        self.current = None
        self.hashes = []
        self.complete = False
        self.faults = 0

    def anchor(self):
        return self.parent if self.poll < 2 else self.first

    def expected(self):
        require(not self.complete and len(self.records) < MAX_REQUESTS, 'trace already complete or over budget')
        if self.step == 0:
            return 'eth_chainId', []
        if self.step == 1:
            return 'eth_getBlockByNumber', ['finalized', False]
        if self.step == 2:
            return 'eth_getBlockByNumber', [self.anchor()['number'], False]
        if self.step == 3:
            return 'eth_getBlockByNumber', [hex(quantity(self.anchor()['number']) + 1), False]
        if self.step == 4:
            return 'eth_getLogs', [{'blockHash': self.current['hash'], 'address': self.pool,
                                    'topics': [self.topic]}]
        token0, token1 = self.fixture['token0'], self.fixture['token1']
        to, data = ((self.pool, '0x0dfe1681'), (self.pool, '0xd21220a7'),
                    (token1['address'], '0x313ce567'), (token0['address'], '0x313ce567'))[self.step - 5]
        return 'eth_call', [{'to': to, 'data': data}, {'blockHash': self.current['hash'], 'requireCanonical': True}]

    def check_request(self, request):
        require(type(request) is dict and set(request) == {'jsonrpc', 'id', 'method', 'params'}
                and request['jsonrpc'] == '2.0' and type(request['id']) is int and request['id'] == 1,
                'invalid request envelope')
        method, params = self.expected()
        # JSON encoding distinguishes bool from integer in nested parameters.
        require(request['method'] == method and json.dumps(request['params'], sort_keys=True) ==
                json.dumps(params, sort_keys=True), 'unexpected selected poll request')

    def inject(self):
        return self.poll == 0 and self.step == 8

    def summarize(self, raw):
        result = envelope(raw)
        if self.step == 0:
            return result
        if 1 <= self.step <= 3:
            return header(result)
        if self.step == 4:
            require(type(result) is list, 'invalid log response')
            return len(result)
        require(type(result) is str and re.fullmatch(r'0x[0-9a-fA-F]{64}', result), 'invalid metadata word')
        return result.lower()

    def finish_poll(self):
        self.poll += 1
        self.step = 0
        self.tip = self.current = None
        self.complete = self.poll == 3

    def accept(self, record):
        require(type(record) is dict and set(record) == RECORD, 'unexpected trace record fields')
        method, params = self.expected()
        require(record['method'] == method and json.dumps(record['params'], sort_keys=True) ==
                json.dumps(params, sort_keys=True), 'unexpected trace record request')
        status, summary = record['status'], record['summary']
        size, digest = record['response_bytes'], record['response_sha256']
        require(type(size) is int and 0 < size <= MAX_BODY and type(digest) is str and SHA.fullmatch(digest),
                'invalid response commitment')
        require(type(status) is int, 'invalid response status')
        if self.inject():
            require(status == 503 and summary is None and size == 2 and digest == hashlib.sha256(b'{}').hexdigest(),
                    'missing exact injected refusal')
            self.faults += 1
            self.records.append(record)
            self.finish_poll()
            return
        require(status == 200, 'unexpected upstream response status')
        if self.step == 0:
            require(summary == '0x1', 'unexpected chain identity')
        elif self.step in (1, 2, 3):
            value = header(summary)
            require(value == summary, 'unexpected header summary fields')
            if self.step == 1:
                require(quantity(value['number']) >= quantity(self.anchor()['number']) + 1, 'finalized tip too early')
                self.tip = value
            elif self.step == 2:
                require(value == self.anchor(), 'selected anchor mismatch')
            else:
                require(quantity(value['number']) == quantity(self.anchor()['number']) + 1
                        and value['parentHash'] == self.anchor()['hash']
                        and value['hash'] != self.anchor()['hash']
                        and quantity(value['timestamp']) >= quantity(self.anchor()['timestamp']), 'noncontiguous header')
                if self.poll < 2:
                    require(value == self.first, 'selected fixture header mismatch')
                if value['number'] == self.tip['number']:
                    require(value == self.tip, 'finalized tip header mismatch')
                self.current = value
        elif self.step == 4:
            require(type(summary) is int and 0 <= summary <= 100000, 'invalid log count')
            require(self.poll == 2 or summary > 0, 'selected fixture logs missing')
            self.hashes.append(self.current['hash'])
            if summary == 0:
                self.records.append(record)
                self.finish_poll()
                return
        else:
            token0, token1 = self.fixture['token0'], self.fixture['token1']
            expected = ('0x' + token0['address'][2:].rjust(64, '0'),
                        '0x' + token1['address'][2:].rjust(64, '0'),
                        f"0x{token1['decimals']:064x}", f"0x{token0['decimals']:064x}")[self.step - 5]
            require(summary == expected, 'metadata identity mismatch')
        self.records.append(record)
        if self.step == 8:
            self.finish_poll()
        else:
            self.step += 1

    def observe(self, request, status, raw):
        self.check_request(request)
        summary = None if self.inject() else self.summarize(raw)
        record = {'method': request['method'], 'params': request['params'], 'status': status,
                  'response_sha256': hashlib.sha256(raw).hexdigest(), 'response_bytes': len(raw), 'summary': summary}
        self.accept(record)

    def verify(self):
        require(self.complete and self.faults == 1 and len(self.hashes) == 3
                and self.hashes[:2] == [self.first['hash']] * 2 and self.hashes[2] != self.first['hash'],
                'incomplete selected retry trace')
        return {'injected_503': self.faults, 'rpc_requests': len(self.records), 'log_block_hashes': self.hashes}
