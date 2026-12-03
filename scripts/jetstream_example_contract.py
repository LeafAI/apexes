"""Strict preflight for the checked-in, single-replica JetStream examples.

This is an example-specific contract, not a generic NATS configuration
validator or a production provisioning tool.
"""
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path

from production_release_gate import identity, open_directory, read_regular, unique_pairs

ROOT = Path(__file__).resolve().parents[1] / 'deploy/jetstream'
NETWORKS = ('testnet', 'mainnet')
KINDS = ('capture', 'inbox', 'stream', 'consumer')
MAX_JSON = 16 * 1024
MAX_ACCOUNTS = 64 * 1024


def require(ok, message):
    if not ok:
        raise ValueError(message)


def reject_number(_):
    raise ValueError('example numbers must be integers')


def parse(raw):
    value = json.loads(raw.decode('utf-8'), object_pairs_hook=unique_pairs,
                       parse_float=reject_number, parse_constant=reject_number)
    require(type(value) is dict, 'expected example object')
    return value


def exact(actual, expected, kind):
    # Dict equality alone equates bool with int. Compare every field's type.
    require(type(actual) is dict and set(actual) == set(expected),
            f'unexpected {kind} fields')
    for field, value in expected.items():
        observed = actual[field]
        require(type(observed) is type(value) and observed == value,
                f'unexpected {kind} field {field}')


def expected_scope(network):
    require(network in NETWORKS, 'unsupported example network')
    producer = f'binance-{network}-btc-01'
    subject = f'apexes.market.v1.{producer}'
    directory = f'/var/lib/apexes/{producer}'
    durable = 'paper-01'
    return {
        'capture': {'network': network, 'symbol': 'BTCUSDT', 'stream': producer,
                    'producer': producer, 'outbox_dir': directory + '/outbox',
                    'max_events': 16, 'idle_seconds': 30, 'publish_timeout_seconds': 5},
        'inbox': {'network': network, 'symbol': 'BTCUSDT', 'stream': producer,
                  'producer': producer, 'durable': durable, 'inbox_dir': directory + '/inbox',
                  'prefix_count': 16},
        'stream': {'name': producer, 'subjects': [subject], 'retention': 'limits',
                   'storage': 'file', 'discard': 'new', 'max_msgs': 1024,
                   'max_bytes': 32 * 1024 * 1024, 'max_msg_size': 256 * 1024,
                   'max_age': 24 * 60 * 60 * 10**9, 'duplicate_window': 120 * 10**9,
                   'num_replicas': 1, 'no_ack': False},
        'consumer': {'name': durable, 'durable_name': durable, 'filter_subject': subject,
                     'ack_policy': 'explicit', 'deliver_policy': 'all', 'max_ack_pending': 1,
                     'max_deliver': -1, 'ack_wait': 5 * 10**9},
    }


def validate_scope(network, values):
    expected = expected_scope(network)
    require(type(values) is dict and set(values) == set(expected), 'incomplete example scope')
    for kind in KINDS:
        exact(values[kind], expected[kind], kind)
    return values['stream'], values['consumer'], values['capture']['producer']


def read_leaf(directory, name, limit):
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    try:
        before = identity(os.fstat(fd))
        raw = bytearray()
        read_regular(fd, limit, raw.extend)
        require(before == identity(os.fstat(fd)) ==
                identity(os.stat(name, dir_fd=directory, follow_symlinks=False)),
                'example leaf changed')
        return bytes(raw), before
    finally:
        os.close(fd)


@dataclass(frozen=True)
class Examples:
    scopes: dict
    accounts: bytes
    sha256: dict


def load_examples(root=ROOT):
    root = Path(root).absolute()
    fd = open_directory(root)
    try:
        root_before = identity(os.fstat(fd))
        records, digests, scopes = {}, {}, {}
        def read(name, limit):
            raw, records[name] = read_leaf(fd, name, limit)
            digests[name] = hashlib.sha256(raw).hexdigest()
            return raw
        for network in NETWORKS:
            values = {kind: parse(read(f'{network}-{kind}.json', MAX_JSON)) for kind in KINDS}
            scopes[network] = validate_scope(network, values)
        accounts = read('accounts.conf', MAX_ACCOUNTS)
        # The NATS parser and real broker ACL tests establish semantics;
        # do not attempt a permissive independent parser of NATS syntax.
        accounts.decode('utf-8')
        require(b'\x00' not in accounts, 'invalid account include')
        for name, before in records.items():
            require(identity(os.stat(name, dir_fd=fd, follow_symlinks=False)) == before,
                    'previously reviewed example changed')
        require(root_before == identity(os.fstat(fd)) == identity(root.lstat()),
                'example root changed')
        return Examples(scopes, accounts, digests)
    finally:
        os.close(fd)


def example(network, root=ROOT):
    require(network in NETWORKS, 'unsupported example network')
    return load_examples(root).scopes[network]


def verify_effective(config, expected):
    # nats-py encodes durations back to API nanoseconds. The broker can
    # supply other defaults; compare all fields actually declared by the
    # example rather than assuming the request was accepted verbatim.
    actual = config.as_dict()
    for field, value in expected.items():
        observed = actual.get(field)
        if isinstance(value, str):
            require(isinstance(observed, str) and observed == value,
                    f'effective broker field mismatch: {field}')
        else:
            require(type(observed) is type(value) and observed == value,
                    f'effective broker field mismatch: {field}')


async def provision(js, scope):
    from nats.js.api import ConsumerConfig, StreamConfig
    stream, consumer, _ = scope
    created = await js.add_stream(config=StreamConfig.from_response(dict(stream)))
    verify_effective(created.config, stream)
    created = await js.add_consumer(stream['name'], config=ConsumerConfig.from_response(dict(consumer)))
    verify_effective(created.config, consumer)
    await inspect_effective(js, scope)


async def inspect_effective(js, scope):
    stream, consumer, _ = scope
    info = await js.stream_info(stream['name'])
    verify_effective(info.config, stream)
    result = await js.consumer_info(stream['name'], consumer['name'])
    verify_effective(result.config, consumer)
    return info, result
