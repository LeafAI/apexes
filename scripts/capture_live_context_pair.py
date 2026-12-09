#!/usr/bin/env python3
"""Operator-only capture of both current F04.03 read-only qualification receipts.

This orchestrates a separately selected native executable, never builds or
downloads it, and never creates or authorizes an exchange credential.
It does not independently authenticate the host, key permissions, exchange
origin, executable build provenance, or historical source.
"""
import argparse
from contextlib import ExitStack
from datetime import datetime, timezone
import getpass
import os
from pathlib import Path
import resource
import signal
import stat
import subprocess
import sys
import tempfile
import warnings
from urllib.parse import quote

import canary_audit as audit
from attest_historical_rule_source import snapshot_verifier
from qualify_postgres_backup import Cluster
import review_context_qualification as review

MAX_RULE_BYTES = 8 * 1024 * 1024
MAX_RUNTIME = 90
PRODUCTS = (("spot", "Spot"), ("usdm", "Perpetual"))
RULE_FIELDS = {"source", "symbol", "asset_class", "base_currency", "quote_currency",
               "requested_at", "received_at", "payload_sha256", "price_tick",
               "quantity_step", "min_quantity", "max_quantity"}
RULE_SOURCES = {
    "Spot": "https://api.binance.com/api/v3/exchangeInfo",
    "Perpetual": "https://fapi.binance.com/fapi/v1/exchangeInfo",
}
LIMITS = {
    "actual_production_session_qualified": False,
    "historical_archive_authenticated": False,
    "exchange_origin_independently_authenticated": False,
    "api_key_permissions_independently_verified": False,
    "operator_eligibility_independently_verified": False,
    "binary_build_provenance_independently_verified": False,
    "source_arithmetic_independently_replayed": False,
    "trading_authorization": False,
}
require = audit.require


def now():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def private_destination(path):
    """Create an exclusive mode-0700 leaf, never reuse prior evidence."""
    path = Path(path).absolute()
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        before = audit.directory_identity(os.fstat(parent))
        os.mkdir(path.name, mode=0o700, dir_fd=parent)
        info = os.stat(path.name, dir_fd=parent, follow_symlinks=False)
        require(stat.S_ISDIR(info.st_mode) and stat.S_IMODE(info.st_mode) == 0o700
                and info.st_uid == os.geteuid(), "invalid evidence directory")
        require(before == audit.directory_identity(os.fstat(parent))
                == audit.directory_identity(path.parent.lstat()), "output parent changed")
        os.fsync(parent)
    finally:
        os.close(parent)
    return path


def selected_inputs(args):
    """Validate both independently pinned selections before any credential prompt."""
    result = {}
    with ExitStack() as stack:
        for prefix, product in PRODUCTS:
            raw, _ = stack.enter_context(audit.pinned_regular(
                getattr(args, prefix + "_selection"), review.MAX_SELECTION,
                getattr(args, prefix + "_selection_sha256")))
            symbol = review.selection(raw, product)
            result[prefix] = (raw, symbol)
    require(review.digest(result["spot"][0]) != review.digest(result["usdm"][0]),
            "product selections must differ")
    return result


def credentials(prefix):
    """Prompt only from a real terminal, without echo or environment fallback."""
    if not sys.stdin.isatty():
        raise ValueError("interactive terminal required for read-only credentials")
    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)
        key = getpass.getpass(f"{prefix.upper()} dedicated read-only API key: ")
        secret = getpass.getpass(f"{prefix.upper()} dedicated read-only API secret: ")
    # Never interpolate the secret into a command line, path, receipt or error.
    for value in (key, secret):
        require(type(value) is str and 0 < len(value) <= 512
                and all(33 <= ord(c) <= 126 for c in value), "invalid credential input")
    return key, secret


def child_environment(socket, credential):
    key, secret = credential
    # Deliberately discard ambient credentials, proxy and PG settings, loader
    # overrides, tracing settings, alternate paths and all other variables.
    return {
        "PATH": os.defpath,
        "LC_ALL": "en_US.UTF-8" if sys.platform == "darwin" else "C",
        "TZ": "UTC",
        "APEXES_CONTEXT_QUALIFICATION_POSTGRES_URL":
            "postgres://qualification@localhost:5432/postgres?host="
            + quote(str(socket), safe=""),
        "APEXES_CONTEXT_QUALIFICATION_API_KEY": key,
        "APEXES_CONTEXT_QUALIFICATION_API_SECRET": secret,
    }


def file_limit():
    # The executable is independently selected and trusted. Also cap any
    # output file it writes, including the raw public response. A signal or
    # interrupted write is not a complete receipt.
    _, hard = resource.getrlimit(resource.RLIMIT_FSIZE)
    cap = MAX_RULE_BYTES + 1
    if hard != resource.RLIM_INFINITY:
        cap = min(cap, hard)
    resource.setrlimit(resource.RLIMIT_FSIZE, (cap, hard))


def execute(binary, selection, pin, raw_path, stdout_path, socket, credential, cwd):
    env = child_environment(socket, credential)
    with stdout_path.open("xb") as stream:
        with subprocess.Popen(
            [str(binary), "--mainnet-read-only", "--selection", str(selection),
             "--selection-sha256", pin, "--current-rule-response", str(raw_path)],
            cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=stream,
            stderr=subprocess.DEVNULL, start_new_session=True,
            preexec_fn=file_limit,
        ) as proc:
            try:
                return proc.wait(timeout=MAX_RUNTIME)
            except BaseException as error:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                proc.wait()
                if isinstance(error, subprocess.TimeoutExpired):
                    return None
                raise


def inspect_capture(product, selection_raw, receipt_raw, rule_raw, exit_code):
    """Check retained redacted shape, source identity and exact byte binding.

    The separate paired reviewer is still required to recompute modeled
    exchange rules and establish the claim's internal consistency.
    """
    envelope = audit.parse(receipt_raw, review.MAX_RECEIPT)
    review.fields(envelope, {"kind", "network", "selection_sha256", "receipt", "current_rules"})
    evidence = review.fields(envelope["current_rules"], RULE_FIELDS)
    selected = audit.parse(selection_raw, review.MAX_SELECTION)["instrument"]
    require(evidence["source"] == RULE_SOURCES[product]
            and evidence["symbol"] == selected["symbol"]
            and evidence["asset_class"] == product
            and evidence["base_currency"] == selected["base_currency"]
            and evidence["quote_currency"] == selected["quote_currency"]
            and evidence["payload_sha256"] == review.digest(rule_raw),
            "public rule response does not bind the selected receipt")
    require(0 < len(rule_raw) <= MAX_RULE_BYTES, "invalid public response size")
    for field in ("price_tick", "quantity_step", "min_quantity", "max_quantity"):
        review.decimal(evidence[field])
    report = envelope["receipt"]
    require(type(report) is dict, "invalid report")
    requested, received = (review.time_ns(evidence[k]) for k in ("requested_at", "received_at"))
    started, finished = (review.time_ns(report[k]) for k in ("started_at", "finished_at"))
    require(requested <= received <= started <= finished
            and received - requested <= 10 * review.SECOND
            and finished - requested <= 60 * review.SECOND,
            "current rule receipt outside capture interval")
    # Preserve compatibility with the prior offline reviewer for the callback
    # portion only. Never present this as full current-rule re-verification.
    callback_envelope = {k: v for k, v in envelope.items() if k != "current_rules"}
    checked = review.review_one(product, selection_raw, audit.canonical(callback_envelope), exit_code)
    return checked


def read_private(path, maximum):
    with audit.pinned_regular(path, maximum) as (raw, _):
        return raw


def attempt(binary, bindir, product, prefix, selection_raw, destination, credential):
    """One fresh cluster and process; retain only validated redacted files."""
    pin = review.digest(selection_raw)
    started = now()
    status = {
        "product": product,
        "selection_sha256": pin,
        "started_at": started,
        "finished_at": None,
        "native_exit_code": None,
        "outcome": "setup_refused",
        "receipt_sha256": None,
        "rule_response_sha256": None,
        "selected_source_claim_complete": False,
        "strategy_capital_view_claim_complete": False,
        "receipt_schema_version": None,
    }
    # /tmp short paths keep Unix sockets within OS limits. The selected
    # executable is copied once and is not inside the PostgreSQL data tree.
    try:
        with tempfile.TemporaryDirectory(prefix="apx-context-", dir="/tmp") as temporary:
            root = Path(temporary)
            selection = root / "selection.json"
            audit.write_exclusive(selection, selection_raw)
            raw_path, stdout_path = root / "exchange-info.json", root / "receipt.json"
            with Cluster(root, bindir, "context") as cluster:
                code = execute(binary, selection, pin, raw_path, stdout_path,
                               cluster.socket, credential, root)
            status["native_exit_code"] = code
            if code is None:
                status["outcome"] = "timeout"
            elif code not in (0, 2):
                status["outcome"] = "native_refused"
            else:
                status["outcome"] = "invalid_receipt"
                receipt = read_private(stdout_path, review.MAX_RECEIPT)
                rules = read_private(raw_path, MAX_RULE_BYTES)
                checked = inspect_capture(product, selection_raw, receipt, rules, code)
                complete = checked["selected_source_claim_complete"]
                envelope = audit.parse(receipt, review.MAX_RECEIPT)
                require(review.time_ns(started) <= review.time_ns(envelope["current_rules"]["requested_at"])
                        <= review.time_ns(envelope["receipt"]["finished_at"]) <= review.time_ns(now()),
                        "receipt outside operator capture interval")
                status["outcome"] = "retention_refused"
                # Only exact original validated bytes are retained. The private
                # scratch directory and discarded diagnostic output are removed.
                audit.write_exclusive(destination / f"{prefix}-current-exchange-info.json", rules)
                audit.write_exclusive(destination / f"{prefix}-receipt.json", receipt)
                status.update(outcome="complete_claim" if complete else "partial_claim",
                              receipt_sha256=review.digest(receipt),
                              rule_response_sha256=review.digest(rules),
                              selected_source_claim_complete=complete,
                              strategy_capital_view_claim_complete=checked["strategy_capital_view_claim_complete"],
                              receipt_schema_version=checked["receipt_schema_version"])
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, OverflowError,
            RecursionError, subprocess.SubprocessError):
        # Never disclose process stderr, payload or credential-bearing errors.
        # A partially written destination cannot be reused or treated as a pair.
        if status["outcome"] not in ("setup_refused", "invalid_receipt"):
            status["outcome"] = "retention_refused"
    status["finished_at"] = now()
    return status


def capture(args, credential_provider=credentials, *, allow_test_root=False):
    require(args.mainnet_read_only, "explicit read-only mainnet authorization required")
    require(allow_test_root or os.geteuid() != 0, "run as a dedicated unprivileged operator")
    selected_revision = review.revision(args.revision)
    binary_pin = audit.sha(args.binary_sha256)
    inputs = selected_inputs(args)
    bindir = args.pg_bindir.resolve(strict=True)
    for tool in ("initdb", "pg_ctl"):
        require((bindir / tool).is_file() and os.access(bindir / tool, os.X_OK),
                "PostgreSQL fixture tools unavailable")
    # Pin and privately copy executable before asking for any secrets.
    with tempfile.TemporaryDirectory(prefix="apexes-context-binary-") as temporary:
        binary = Path(temporary) / "selected-qualifier"
        snapshot_verifier(args.binary, binary_pin, binary)
        destination = private_destination(args.output)
        for prefix, _ in PRODUCTS:
            audit.write_exclusive(destination / f"{prefix}-selection.json", inputs[prefix][0])
        attempts = []
        for prefix, product in PRODUCTS:
            credential = credential_provider(prefix)
            try:
                result = attempt(binary, bindir, product, prefix, inputs[prefix][0],
                                 destination, credential)
            finally:
                del credential
            attempts.append(result)
        both_complete = all(a["selected_source_claim_complete"] for a in attempts)
        both_retained = all(a["outcome"] in ("complete_claim", "partial_claim") for a in attempts)
        manifest = {
            "schema_version": 1,
            "kind": "selected_live_context_pair_capture",
            "selected_revision": selected_revision,
            "selected_binary_sha256": binary_pin,
            "spot": attempts[0], "usdm": attempts[1],
            "both_receipts_retained": both_retained,
            "both_selected_source_claims_complete": both_complete,
            "both_strategy_capital_view_claims_complete": all(
                a["strategy_capital_view_claim_complete"] for a in attempts),
            "local_capital_reconciliation_verified": False,
            "independent_current_rule_review_completed": False,
            **LIMITS,
        }
        raw = audit.canonical(manifest)
        audit.write_exclusive(destination / "capture.json", raw)
    return (0 if both_complete else 2 if both_retained else 1), raw


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--mainnet-read-only", action="store_true", required=True)
    p.add_argument("--revision", required=True)
    p.add_argument("--binary", type=Path, required=True)
    p.add_argument("--binary-sha256", required=True)
    p.add_argument("--pg-bindir", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    for prefix, _ in PRODUCTS:
        p.add_argument(f"--{prefix}-selection", type=Path, required=True)
        p.add_argument(f"--{prefix}-selection-sha256", required=True)
    return p


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        code, raw = capture(args)
    except (ValueError, OSError, RuntimeError, EOFError, KeyboardInterrupt, getpass.GetPassWarning):
        print("Selected context capture refused; inspect the private destination before retrying",
              file=sys.stderr)
        return 1
    sys.stdout.buffer.write(raw)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
