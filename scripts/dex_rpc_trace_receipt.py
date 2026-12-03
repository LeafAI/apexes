"""Independently selected trace review; does not contact a provider or run Rust."""
import hashlib
import json

from dex_rpc_trace import Trace, MAX_REQUESTS, SHA, parse, require
from qualify_paired_recovery_evidence import pinned_receipt
from strategy_recovery_receipt import MAX_RECEIPT, retain
from strategy_recovery_process import MAX_OUTPUT
from qualify_strategy_timer_recovery import require_exact_pass

FIELDS = {'schema_version', 'kind', 'protocol', 'fixture_sha256', 'records',
          'rust_test', 'rust_stdout_sha256', 'rust_stdout_bytes', 'exact_pass_observed',
          'deployment_authorized'}


def digest(data):
    return hashlib.sha256(data).hexdigest()


def validate(receipt, protocol, fixture_raw):
    require(protocol in ('v2', 'v3'), 'invalid selected protocol')
    require(type(receipt) is dict and set(receipt) == FIELDS, 'unexpected trace receipt fields')
    require(type(receipt['schema_version']) is int and receipt['schema_version'] == 1
            and receipt['kind'] == 'historical_dex_retry_trace' and receipt['protocol'] == protocol,
            'unexpected trace receipt scope')
    require(receipt['fixture_sha256'] == digest(fixture_raw), 'selected fixture mismatch')
    require(receipt['rust_test'] == f'public_{protocol}_reconnect_and_restart'
            and receipt['exact_pass_observed'] is True and receipt['deployment_authorized'] is False,
            'unexpected qualification assertion')
    require(type(receipt['rust_stdout_bytes']) is int and 0 < receipt['rust_stdout_bytes'] <= MAX_OUTPUT
            and type(receipt['rust_stdout_sha256']) is str and SHA.fullmatch(receipt['rust_stdout_sha256']),
            'invalid test output commitment')
    records = receipt['records']
    require(type(records) is list and 0 < len(records) <= MAX_REQUESTS, 'invalid trace capacity')
    trace = Trace(parse(fixture_raw))
    for record in records:
        trace.accept(record)
    return trace.verify()


def encode(protocol, fixture_raw, records, output):
    name = f'public_{protocol}_reconnect_and_restart'
    require_exact_pass(output, name, 0)
    raw = output.encode('utf-8')
    receipt = {'schema_version': 1, 'kind': 'historical_dex_retry_trace',
               'protocol': protocol, 'fixture_sha256': digest(fixture_raw), 'records': records,
               'rust_test': name, 'rust_stdout_sha256': digest(raw), 'rust_stdout_bytes': len(raw),
               'exact_pass_observed': True, 'deployment_authorized': False}
    validate(receipt, protocol, fixture_raw)
    data = json.dumps(receipt, sort_keys=True, separators=(',', ':'), allow_nan=False).encode('ascii') + b'\n'
    require(len(data) <= MAX_RECEIPT, 'trace receipt exceeds capacity')
    return data


def verify(path, expected_digest, protocol, fixture_raw):
    require(type(expected_digest) is str and SHA.fullmatch(expected_digest), 'invalid selected digest')
    with pinned_receipt(path) as (receipt, observed):
        require(observed == expected_digest, 'trace receipt digest mismatch')
        summary = validate(receipt, protocol, fixture_raw)
        canonical = json.dumps(receipt, sort_keys=True, separators=(',', ':'), allow_nan=False).encode('ascii') + b'\n'
        require(digest(canonical) == observed, 'noncanonical trace receipt')
        return {'schema_version': 1, 'kind': 'offline_historical_dex_retry_trace_review',
                'protocol': protocol, 'receipt_sha256': observed, 'fixture_sha256': receipt['fixture_sha256'],
                **summary, 'recorded_trace_contract_verified': True, 'original_response_bytes_verified': False,
                'rust_output_verified': False, 'live_source_authenticated': False, 'deployment_authorized': False}
