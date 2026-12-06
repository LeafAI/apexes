#!/usr/bin/env python3
"""Collect or independently review a selected bounded Alpaca IEX receipt."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import resource
import stat
import subprocess
import sys
import tempfile

from depth_evidence_pinning import pinned_directory
import review_alpaca_epochs as epochs
import review_alpaca_observation as obs
import review_alpaca_reconnect as reconnect
from jetstream_campaign_publication import publication, ALPACA_STAGING_PREFIX

require = obs.require
SCOPE = {"AAPL": "Nasdaq", "IBM": "Nyse"}
SPEC = "NASDAQ:AAPL,NYSE:IBM"
KEYS = ("APEXES_ALPACA_KEY_ID", "APEXES_ALPACA_SECRET_KEY")
MAX_BINARY = 256*1024*1024
MAX_SELECTION = 4096
MAX_TRACE = 16384
FIELDS = ("schema_version", "kind", "mode", "requested_seconds",
          "requested_max_trades", "max_epochs", "scope", "binary_sha256",
          "receipt_sha256", "startup_sha256", "exit_status")


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def encode(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)+"\n").encode()


def config(mode, seconds, count, maximum):
    require(mode in ("single", "reconnect"), "unsupported collection mode")
    obs.integer(seconds, 1, obs.MAX_SECONDS)
    obs.integer(count, 1, obs.MAX_TRADES)
    if mode == "single":
        require(maximum is None, "single mode has epoch limit")
    else:
        obs.integer(maximum, 2, reconnect.MAX_EPOCHS)
        require(seconds*maximum <= obs.MAX_SECONDS and count*maximum <= obs.MAX_TRADES,
                "aggregate collection limits exceeded")
    return {"mode": mode, "requested_seconds": seconds,
            "requested_max_trades": count, "max_epochs": maximum, "scope": SCOPE.copy()}


def manifest(raw):
    require(len(raw) <= MAX_SELECTION, "selection too large")
    value = epochs.decode(raw)
    obs.exact(value, FIELDS)
    obs.integer(value["schema_version"], 1, 1)
    require(value["kind"] == "alpaca_iex_selected_collection", "wrong selection kind")
    selected = config(value["mode"], value["requested_seconds"],
                      value["requested_max_trades"], value["max_epochs"])
    require(value["scope"] == selected["scope"], "selected scope mismatch")
    obs.integer(value["exit_status"], 0, 1)
    for key in ("binary_sha256", "receipt_sha256"):
        require(type(value[key]) is str and obs.DIGEST.fullmatch(value[key]), "invalid digest")
    trace = value["startup_sha256"]
    if value["mode"] == "single":
        require(type(trace) is str and obs.DIGEST.fullmatch(trace), "invalid trace digest")
    else:
        require(trace is None, "unexpected separate trace digest")
    return value


def check_report(selection, raw, trace_raw=None):
    value = epochs.decode(raw)
    status = selection["exit_status"]
    if selection["mode"] == "single":
        summary = obs.review(value, status)
        trace = reconnect.startup(epochs.decode(trace_raw), summary["subscription_elapsed_ns"])
        admitted = value["observation_started_at"] is not None
        require(trace["admitted"] is admitted, "startup admission mismatch")
        require(trace["terminal_failure"] == (None if admitted else value["stop"]["failure"]),
                "startup failure mismatch")
        scope = epochs.scope_identity(value)
        seconds, count = summary["requested_seconds"], summary["requested_max_trades"]
        positive = summary["recorded_normal_limit_and_all_symbols"]
    else:
        require(trace_raw is None, "unexpected trace")
        summary = reconnect.review(value, status)
        trace = None
        scope = summary["selected_scope"]
        seconds, count = summary["requested_seconds_per_epoch"], summary["requested_max_trades_per_epoch"]
        require(summary["max_epochs"] == selection["max_epochs"], "epoch limit mismatch")
        positive = summary["recorded_reconnect_completion"]
    require(scope == selection["scope"] and seconds == selection["requested_seconds"]
            and count == selection["requested_max_trades"], "invocation and receipt differ")
    return {"selected_report_contract_verified": True, "recorded_positive_collection": positive,
            "observation_review": summary, "startup_review": trace}


def pin_selection(directory, expected):
    require(type(expected) is str and obs.DIGEST.fullmatch(expected), "invalid selected digest")
    marker = manifest(directory.read("selection.json", MAX_SELECTION, expected))
    name = "observation.json" if marker["mode"] == "single" else "reconnect.json"
    receipt = directory.pin(name)
    trace = directory.pin("startup.json") if marker["mode"] == "single" else None
    return marker, receipt, trace


def read_selection(marker, receipt, trace):
    raw = receipt.read(obs.MAX_BYTES, marker["receipt_sha256"])
    trace_raw = trace.read(MAX_TRACE, marker["startup_sha256"]) if trace is not None else None
    return raw, trace_raw


def selected(root, expected):
    with pinned_directory(root) as directory:
        marker, receipt, trace = pin_selection(directory, expected)
        raw, trace_raw = read_selection(marker, receipt, trace)
        result = check_report(marker, raw, trace_raw)
    return {**result, "schema_version": 1, "kind": "offline_alpaca_iex_collection_review",
            "selection_sha256": expected, "selection": marker,
            "selected_bytes_verified": True, "binary_execution_authenticated": False,
            "exit_status_authenticated": False, "independent_provenance_verified": False,
            "source_completeness_verified": False, "continuity_verified": False,
            "deployment_authorized": False}


def binary_digest(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        def identity(info):
            return (info.st_dev, info.st_ino, info.st_mode, info.st_size,
                    info.st_mtime_ns, info.st_ctime_ns)
        before = os.fstat(stream.fileno())
        require(stat.S_ISREG(before.st_mode) and 0 < before.st_size <= MAX_BINARY
                and before.st_mode & 0o111, "invalid selected collector")
        h = hashlib.sha256()
        count = 0
        while chunk := stream.read(1024*1024):
            count += len(chunk)
            require(count <= MAX_BINARY, "collector size exceeded")
            h.update(chunk)
        require(count == before.st_size and identity(before) == identity(os.fstat(stream.fileno()))
                == identity(path.stat(follow_symlinks=False)), "collector changed while hashing")
        return h.hexdigest(), identity(before)


def limit_output():
    # The parent is single-threaded, and this POSIX child hook only sets a
    # kernel file-size limit. Both redirected streams have bounded storage.
    resource.setrlimit(resource.RLIMIT_FSIZE, (obs.MAX_BYTES, obs.MAX_BYTES))


def read_output(file, limit):
    file.seek(0)
    raw = file.read(limit+1)
    require(0 < len(raw) <= limit, "missing or oversized collector output")
    return raw


def collect(root, binary, mode, seconds, count, maximum):
    invocation = config(mode, seconds, count, maximum)
    # Do not inherit arbitrary secret-bearing environment variables.
    env = {key: os.environ.get(key, "") for key in KEYS}
    require(all(env.values()), "explicit Alpaca credentials required")
    binary = binary.absolute()
    identity = binary_digest(binary)
    with publication(root, staging_prefix=ALPACA_STAGING_PREFIX) as transaction:
        args = [str(binary), str(seconds), str(count), SPEC]
        args += ["--startup-trace"] if mode == "single" else ["--reconnect-epochs", str(maximum)]
        # Three 8s handshakes + 2/4s delays per admission; 2s between epochs.
        n = maximum or 1
        timeout = (seconds+30)*n+2*(n-1)+15
        transaction.check_inventory()
        with tempfile.TemporaryFile(dir=transaction.path) as stdout, tempfile.TemporaryFile(dir=transaction.path) as stderr:
            result = subprocess.run(args, cwd=transaction.path, env=env, stdin=subprocess.DEVNULL,
                                    stdout=stdout, stderr=stderr, timeout=timeout,
                                    preexec_fn=limit_output, check=False)
            obs.integer(result.returncode, 0, 1)
            raw = read_output(stdout, obs.MAX_BYTES)
            trace = read_output(stderr, MAX_TRACE) if mode == "single" else None
            if mode == "reconnect":
                stderr.seek(0)
                require(not stderr.read(1), "unexpected collector diagnostics")
        # The child may not leave any named file in the staging directory.
        # Unknown files are never removed or included in selected evidence.
        transaction.check_inventory()
        require(binary_digest(binary) == identity, "collector changed during invocation")
        marker = {"schema_version": 1, "kind": "alpaca_iex_selected_collection", **invocation,
                  "binary_sha256": identity[0], "receipt_sha256": digest(raw),
                  "startup_sha256": digest(trace) if trace is not None else None,
                  "exit_status": result.returncode}
        marker_bytes = encode(marker)
        manifest(marker_bytes)
        # Never retain arbitrary stdout/stderr from an unsuccessful validation.
        check_report(marker, raw, trace)
        transaction.write("observation.json" if mode == "single" else "reconnect.json", raw)
        if trace is not None:
            transaction.write("startup.json", trace)
        transaction.write("selection.json", marker_bytes)
        expected = digest(marker_bytes)
        reviewed = selected(transaction.path, expected)
        transaction.publish()
        return reviewed


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    subs = parser.add_subparsers(dest="action", required=True)
    c = subs.add_parser("collect")
    c.add_argument("--root", type=Path, required=True)
    c.add_argument("--binary", type=Path, required=True)
    c.add_argument("--mode", choices=("single", "reconnect"), required=True)
    c.add_argument("--seconds", type=int, default=30)
    c.add_argument("--max-trades", type=int, default=1000)
    c.add_argument("--epochs", type=int)
    r = subs.add_parser("review")
    r.add_argument("--root", type=Path, required=True)
    r.add_argument("--sha256", required=True)
    args = parser.parse_args(argv)
    try:
        if args.action == "collect":
            result = collect(args.root.absolute(), args.binary, args.mode,
                             args.seconds, args.max_trades, args.epochs)
        else:
            result = selected(args.root, args.sha256)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError,
            ArithmeticError, subprocess.SubprocessError):
        print("Alpaca selected collection refused", file=sys.stderr)
        return 2
    print(json.dumps(result, sort_keys=True, indent=2, allow_nan=False))
    # Valid negative collections retain their complete evidence, but
    # must not pass the qualification gate. Offline review is separate.
    return int(args.action == "collect" and not result["recorded_positive_collection"])


if __name__ == "__main__":
    sys.exit(main())
