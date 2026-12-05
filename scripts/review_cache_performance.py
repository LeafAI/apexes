#!/usr/bin/env python3
"""Review selected bounded-cache qualification logs, not performance SLAs."""
import argparse
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import stat
import sys

MAX_BYTES = 4 * 1024 * 1024
MAX_U64 = (1 << 64) - 1
HEX_DIGEST = re.compile(r"[0-9a-f]{64}", re.ASCII)
UINT = re.compile(r"0|[1-9][0-9]{0,19}", re.ASCII)
RSS = re.compile(r"Some\((0|[1-9][0-9]{0,19})\)", re.ASCII)
SUMMARY = re.compile(
    r"test result: ok\. 1 passed; 0 failed; 0 ignored; 0 measured; "
    r"[0-9]+ filtered out; finished in [0-9]+(?:\.[0-9]+)?s",
    re.ASCII,
)
SYNTHETIC = "authenticated_network_churn_reconstructs_exact_books_and_counts_copies"
LIVE = "live_binance_depth_cache_reports_source_age_and_process_memory_under_subscriber_load"
COMMON_KEYS = (
    "process_peak_rss_before_bytes",
    "process_peak_rss_after_bytes",
)
SPECS = {
    "synthetic": {
        "test": SYNTHETIC,
        "prefix": "synthetic network churn: ",
        "keys": (
            "updates", "peer_deliveries", "rounds", "elapsed_ms",
            "batch_latency_us_p50", "batch_latency_us_p95", "batch_latency_us_p99",
        ) + COMMON_KEYS,
    },
    "live": {
        "test": LIVE,
        "prefix": "live Binance Spot cache: ",
        "keys": (
            "symbol", "subscribers", "depth_samples", "elapsed_ms",
            "source_age_ms_p50", "source_age_ms_p95", "source_age_ms_p99",
            "cache_levels_before", "cache_levels_after",
        ) + COMMON_KEYS,
    },
}


class ReviewError(ValueError):
    """Input does not match the selected qualification contract."""


def require(condition, message):
    if not condition:
        raise ReviewError(message)


def read_selected(path, digest):
    require(isinstance(digest, str) and HEX_DIGEST.fullmatch(digest),
            "expected lowercase SHA-256")
    # The exact bytes checked against the selected digest are the bytes parsed.
    # Nonblocking open avoids hanging on a FIFO; symlinks are not receipts.
    flags = os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW
    with os.fdopen(os.open(path, flags), "rb") as source:
        info = os.fstat(source.fileno())
        require(stat.S_ISREG(info.st_mode), "receipt must be a regular file")
        require(info.st_size <= MAX_BYTES, "receipt exceeds byte limit")
        raw = source.read(MAX_BYTES + 1)
    require(0 < len(raw) <= MAX_BYTES, "empty or oversized receipt")
    actual = hashlib.sha256(raw).hexdigest()
    require(hmac.compare_digest(actual, digest), "receipt SHA-256 mismatch")
    return raw


def unsigned(value, name):
    require(UINT.fullmatch(value), f"invalid unsigned value: {name}")
    number = int(value)
    require(number <= MAX_U64, f"integer overflow: {name}")
    return number


def peak_rss(value, name):
    matched = RSS.fullmatch(value)
    require(matched, f"missing or invalid RSS measurement: {name}")
    result = unsigned(matched.group(1), name)
    require(result > 0, f"nonpositive RSS measurement: {name}")
    return result


def extract_measurement(raw, kind):
    spec = SPECS[kind]
    require(0 < len(raw) <= MAX_BYTES, "empty or oversized receipt")
    require(raw.endswith(b"\n"), "receipt must end with a complete line")
    decoded = raw.decode("utf-8", errors="strict")
    require(all(c >= " " or c in "\n\t\r" for c in decoded),
            "receipt contains control characters")
    # Cargo/test-harness lines can use CRLF; a bare CR is not a line boundary.
    decoded = decoded.replace("\r\n", "\n")
    require("\r" not in decoded, "bare carriage return in receipt")
    lines = decoded.split("\n")
    summary_indices = [i for i, line in enumerate(lines) if line.startswith("test result:")]
    require(len(summary_indices) == 1, "expected exactly one test result")
    summary_index = summary_indices[0]
    require(SUMMARY.fullmatch(lines[summary_index]), "test did not complete successfully")
    require(sum(line == "running 1 test" for line in lines[:summary_index]) == 1,
            "expected exactly one running test")
    running_index = lines.index("running 1 test")
    require(sum(line.startswith("running ") for line in lines) == 1,
            "unexpected additional test run")
    test_start = f"test {spec['test']} ... "
    # libtest may print the measurement on the same line as its progress
    # prefix, or on a separate line when the streams are combined.
    starts = [i for i, line in enumerate(lines) if line.startswith("test ") and " ... " in line]
    require(len(starts) == 1 and lines[starts[0]].startswith(test_start),
            "expected exactly the selected test")
    start = starts[0]
    prefix = spec["prefix"]
    matches = [(i, line.removeprefix(test_start)) for i, line in enumerate(lines)
               if line.removeprefix(test_start).startswith(prefix)]
    require(len(matches) == 1, "expected exactly one selected measurement")
    measurement_index, measurement = matches[0]
    for other_kind, other in SPECS.items():
        if other_kind != kind:
            require(not any(line.removeprefix(test_start).startswith(other["prefix"])
                            for line in lines), "unexpected other qualification measurement")
    require(running_index < start < summary_index and
            running_index < measurement_index < summary_index,
            "measurement or test outside the selected run")
    tail = lines[start].removeprefix(test_start)
    if tail == "ok":
        # When the output is flushed independently, the measurement can
        # precede or follow the complete progress line, but not the summary.
        require(measurement_index != start, "missing measurement")
    elif tail == "" or tail.startswith(prefix):
        require(measurement_index >= start, "measurement precedes unfinished test")
        require(sum(line == "ok" for line in lines[start + 1:summary_index]) == 1,
                "missing or ambiguous successful test completion")
        completion = lines.index("ok", start + 1, summary_index)
        require(measurement_index < completion, "measurement follows test completion")
    else:
        raise ReviewError("selected test did not report success")
    # Reject a second completion in the first (inline ok) format too.
    if tail == "ok":
        require("ok" not in lines[running_index:summary_index],
                "unexpected additional test completion")
    return measurement.removeprefix(prefix)


def parse_fields(payload, kind):
    spec = SPECS[kind]
    fields = {}
    for part in payload.split(", "):
        key, sep, value = part.partition("=")
        require(sep and key in spec["keys"], "unknown or malformed measurement field")
        require(key not in fields, f"duplicate measurement field: {key}")
        fields[key] = value
    require(tuple(fields) == spec["keys"], "missing or out-of-order measurement fields")
    result = {}
    for key, value in fields.items():
        if key in COMMON_KEYS:
            result[key] = peak_rss(value, key)
        elif key == "symbol":
            require(value == "BTCUSDT", "unexpected live market symbol")
            result[key] = value
        else:
            result[key] = unsigned(value, key)
    return result


def validate(fields, kind):
    if kind == "synthetic":
        require((fields["updates"], fields["peer_deliveries"], fields["rounds"])
                == (256, 1024, 32), "unexpected synthetic workload")
        prefix = "batch_latency_us"
    else:
        require(fields["subscribers"] == 4 and fields["depth_samples"] == 400,
                "unexpected live sample workload")
        for key in ("cache_levels_before", "cache_levels_after"):
            require(1 <= fields[key] <= 20_000, f"out-of-bounds live cache: {key}")
        prefix = "source_age_ms"
    require(fields[prefix + "_p50"] <= fields[prefix + "_p95"]
            <= fields[prefix + "_p99"], "unordered latency/age percentiles")
    require(fields["process_peak_rss_before_bytes"] <=
            fields["process_peak_rss_after_bytes"], "process peak RSS regressed")


def review(path, digest, kind):
    require(kind in SPECS, "unknown qualification kind")
    raw = read_selected(path, digest)
    fields = parse_fields(extract_measurement(raw, kind), kind)
    validate(fields, kind)
    return {
        "schema_version": 1,
        "qualification": kind,
        "test": SPECS[kind]["test"],
        "selected_log": {"sha256": digest, "bytes": len(raw)},
        "measurements": fields,
        "interpretation": {
            "selected_test_reported_success": True,
            "rss_includes_test_harness": True,
            "production_sla_verified": False,
            "distributed_cache_coherence_verified": False,
            "external_attestation_verified": False,
            "latency_metric": ("loopback_batch_fanout" if kind == "synthetic"
                               else "nonnegative_exchange_source_age"),
        },
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kind", required=True, choices=tuple(SPECS))
    parser.add_argument("--log", required=True, type=Path)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args(argv)
    try:
        result = review(args.log, args.sha256, args.kind)
    except (ReviewError, OSError, UnicodeError) as exc:
        print(f"cache performance review rejected: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
