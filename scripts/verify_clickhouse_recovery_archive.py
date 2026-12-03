#!/usr/bin/env python3
"""Review a selected native synthetic receipt and archive without Docker."""
import argparse
import json
from pathlib import Path
import re
import sys

from clickhouse_recovery_archive import pinned_archive
from qualify_paired_recovery_evidence import pinned_receipt, validate_clickhouse


def verify(receipt_path, archive_path, selected_digest):
    if type(selected_digest) is not str or not re.fullmatch(r'[0-9a-f]{64}', selected_digest):
        raise ValueError('invalid selected receipt digest')
    if Path(receipt_path).absolute() == Path(archive_path).absolute():
        raise ValueError('receipt and archive must be distinct')
    with pinned_receipt(receipt_path) as (receipt, observed), pinned_archive(archive_path) as archive:
        if observed != selected_digest:
            raise ValueError('selected receipt digest mismatch')
        validate_clickhouse(receipt)
        size, digest = archive.digest()
        if (size, digest) != (receipt['archive_bytes'], receipt['archive_sha256']):
            raise ValueError('selected archive bytes mismatch')
        return {'schema_version': 1, 'kind': 'offline_synthetic_clickhouse_archive_review',
                'receipt_sha256': selected_digest, 'archive_bytes': size, 'archive_sha256': digest,
                'ddl_sha256': receipt['ddl_sha256'], 'receipt_schema_validated': True,
                'archive_bytes_verified': True, 'archive_contents_validated': False,
                'restore_executed': False, 'deployment_recovery_qualified': False,
                'retention_authorized': False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--receipt', type=Path, required=True)
    parser.add_argument('--archive', type=Path, required=True)
    parser.add_argument('--sha256', required=True)
    args = parser.parse_args()
    try:
        result = verify(args.receipt, args.archive, args.sha256)
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, RecursionError, OverflowError):
        print('Synthetic ClickHouse archive review refused', file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == '__main__':
    sys.exit(main())
