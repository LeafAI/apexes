#!/usr/bin/env python3
"""Reproduce signed Spot trade-review evidence using a pinned native exporter.

Only retained local journal evidence is replayed against a restricted database.
The selected venue captures are replayed offline, not independently authenticated.
"""
from contextlib import ExitStack
import os
from pathlib import Path
import subprocess
import sys

import attest_execution_export as attest
import attest_spot_trade_review as signed
import canary_audit as audit
import replay_execution_export as replay
import review_spot_trade_identities as identity

require = audit.require


def verify_evidence(selection, report, retained, reproduced, expected_code, code):
    """The whole trade projection, not just aggregate totals, must match."""
    statement = attest.validate_export(selection, report)
    require(code == expected_code == statement["reported_exit_code"],
            "native trade replay status differs")
    before = audit.parse(retained, identity.MAX_EVIDENCE)
    after = audit.parse(reproduced, identity.MAX_EVIDENCE)
    require(audit.canonical(before) == audit.canonical(after),
            "native trade evidence differs from signed evidence")
    require(audit.canonical(after["report"]) ==
            audit.canonical(audit.parse(report, attest.MAX_REPORT)),
            "native trade report differs from selected report")
    return {
        "replayed_trade_evidence_sha256": attest.sha(reproduced),
        "replayed_trade_evidence_bytes": len(reproduced),
        "exact_trade_evidence_bytes_matched": retained == reproduced,
        "typed_trade_evidence_matched": True,
        "embedded_window_report_matched": True,
    }


def run(args, environment=None):
    env = replay.child_environment(os.environ if environment is None else environment)
    pins = {name: audit.sha(getattr(args, name + "_sha256")) for name in
            ("database_identity", "journal", "account_scope", "signer_key", "exporter")}
    with ExitStack() as stack:
        inputs = signed.read_inputs(stack, args)
        selection, report, retained, _, _, _ = inputs
        value = signed.statement(*inputs)
        for name in ("database_identity", "journal", "account_scope"):
            require(value[name + "_sha256"] == pins[name], "independent scope pin differs")
        public, _ = stack.enter_context(audit.pinned_regular(args.public_key, audit.MAX_PUBLIC_KEY))
        signature, _ = stack.enter_context(audit.pinned_regular(args.signature, audit.SIGNATURE_BYTES))
        message = signed.message(value)
        proof = audit.verify_signature(message, public, signature, pins["signer_key"])
        require(not args.output.exists() and not args.output.is_symlink(), "receipt destination already exists")

        # Only the separately authorized URL reaches the sealed trusted native
        # executable, and only after all retained captures and signatures pass.
        fd = stack.enter_context(replay.pinned_exporter(args.exporter, pins["exporter"]))
        code, raw = replay.bounded_export(
            fd, selection, env, mode="--trade-evidence", maximum=identity.MAX_EVIDENCE)
        details = verify_evidence(selection, report, retained, raw, value["oms_reported_exit_code"], code)
        # The independently reconstructed signed review used the retained
        # typed projection. Equality above binds that projection to the
        # native replay; preserve the original signed byte digests.
        receipt = {
            "schema_version": 1,
            "kind": "selected_signed_spot_trade_review_native_replay",
            "statement": value,
            "message_sha256": attest.sha(message),
            "signer_key_sha256": proof["reviewer_key_sha256"],
            "signature_sha256": proof["reviewer_signature_sha256"],
            "exporter_sha256": pins["exporter"],
            "signature_verified": True,
            "database_replayed": True,
            "selected_exporter_replay_matched": True,
            **details,
            "selected_trade_identity_match": value["selected_trade_identity_match"],
            "oms_reported_exit_code": code,
            "account_scope_independently_verified": False,
            "venue_source_authenticity_verified": False,
            "venue_coverage_verified": False,
            "external_exchange_reconciled": False,
            "external_custody_verified": False,
            "exporter_build_provenance_verified": False,
            "regulatory_certification": False,
        }
    audit.write_exclusive(args.output, audit.canonical(receipt))
    return receipt


def parser():
    # Keep the same signature admission parameters, without exposing a
    # producer-selected connection or arbitrary native command arguments.
    import argparse
    root = argparse.ArgumentParser(description=__doc__)
    for name in ("selection", "report", "trade-evidence", "manifest", "review", "exporter"):
        root.add_argument("--" + name, type=Path, required=True)
        root.add_argument("--" + name + "-sha256", required=True)
    for name in ("database-identity", "journal", "account-scope", "signer-key"):
        root.add_argument("--" + name + "-sha256", required=True)
    for name in ("capture-dir", "public-key", "signature", "output"):
        root.add_argument("--" + name, type=Path, required=True)
    return root


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        receipt = run(args)
    except (OSError, ValueError, TypeError, KeyError, OverflowError, RecursionError,
            subprocess.SubprocessError):
        print("signed Spot trade native replay refused", file=sys.stderr)
        return 1
    sys.stdout.buffer.write(audit.canonical(receipt))
    return 0 if receipt["selected_trade_identity_match"] and receipt["oms_reported_exit_code"] == 0 else 2


if __name__ == "__main__":
    sys.exit(main())
