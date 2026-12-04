#!/usr/bin/env python3
"""Capture bounded Eastmoney candidate-field evidence, not executable quotes.

Only the already observed quote fields are interpreted. Candidate book fields
are retained verbatim; this is not a proof of their mapping or size units.
"""
import argparse
import datetime
import hashlib
import json
import math
from pathlib import Path
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ENDPOINT = "https://push2.eastmoney.com/api/qt/stock/get"
SCOPES = ("1.600000", "0.000001")
BASE_FIELDS = "f43,f44,f45,f46,f57,f59,f60,f86"
FIELDS = "f19,f20,f39,f40,f43,f44,f45,f46,f57,f59,f60,f86,f107"
CANDIDATES = ("f19", "f20", "f39", "f40", "f107")
MAX_BODY = 64 * 1024
INTERVAL = 5
MAX_AGE = 60


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def unique_object(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError("duplicate JSON key")
        obj[key] = value
    return obj


def invalid_constant(_):
    raise ValueError("nonfinite JSON constant")


def integer(data, key):
    value = data.get(key)
    if type(value) is not int or not -(2**63) <= value < 2**63:
        raise ValueError(f"invalid integer {key}")
    return value


def parse(body, scope, received, *, candidate_fields=True):
    if scope not in SCOPES or not 0 < len(body) <= MAX_BODY or not math.isfinite(received):
        raise ValueError("invalid scope or oversized response")
    response = json.loads(body.decode("utf-8"), object_pairs_hook=unique_object, parse_constant=invalid_constant)
    if not isinstance(response, dict) or integer(response, "rc") != 0:
        raise ValueError("nonzero source rc or invalid response")
    data = response.get("data")
    if not isinstance(data, dict) or data.get("f57") != scope.split(".")[1]:
        raise ValueError("missing data or code mismatch")
    stamp, scale = integer(data, "f86"), integer(data, "f59")
    if not 0 <= scale <= 28 or stamp <= 0 or not -5 <= received - stamp <= MAX_AGE:
        raise ValueError("invalid scale or source age")
    last, high, low, opened, prev = (integer(data, k) for k in ("f43", "f44", "f45", "f46", "f60"))
    if min(last, high, low, opened, prev) <= 0 or not low <= last <= high or not low <= opened <= high:
        raise ValueError("invalid OHLC values")
    # Candidate fields must be present and integral to support later research;
    # their exchange semantics, price scales and size units are NOT asserted.
    if candidate_fields:
        for key in CANDIDATES:
            integer(data, key)
    fields = FIELDS if candidate_fields else BASE_FIELDS
    return {key: data[key] for key in fields.split(",")}


def fetch(scope, *, candidate_fields=True):
    if scope not in SCOPES:
        raise ValueError("unsupported scope")
    fields = FIELDS if candidate_fields else BASE_FIELDS
    url = ENDPOINT + "?" + urllib.parse.urlencode({"secid": scope, "fields": fields})
    request = urllib.request.Request(url, headers={"User-Agent": "Apexes/0.1.0", "Referer": "https://quote.eastmoney.com/"})
    with urllib.request.build_opener(NoRedirect()).open(request, timeout=10) as response:
        if response.status != 200:
            raise ValueError(f"unexpected HTTP {response.status}")
        body = response.read(MAX_BODY + 1)
    if len(body) > MAX_BODY:
        raise ValueError("oversized response")
    return body


def emit(record):
    print(json.dumps(record, sort_keys=True, allow_nan=False), flush=True)


def run(samples, fetcher=fetch, sleep=time.sleep, wall=time.time, monotonic=time.monotonic, output=emit, *, observation=None):
    if type(samples) is not int or not 2 <= samples <= 6:
        raise ValueError("samples must be 2..6")
    output({"endpoint": ENDPOINT, "requested_fields": FIELDS, "samples_per_scope": samples, "min_interval_seconds": INTERVAL, "max_source_age_seconds": MAX_AGE})
    all_ok = True
    for scope in SCOPES:
        previous = None
        advanced = False
        complete = True
        for sample in range(samples):
            if sample or scope != SCOPES[0]:
                sleep(INTERVAL)
            start = monotonic()
            try:
                body = fetcher(scope)
                received = wall()
                data = parse(body, scope, received)
                ended = monotonic()
                output({"scope": scope, "sample": sample, "received_utc": datetime.datetime.fromtimestamp(received, datetime.timezone.utc).isoformat(), "elapsed_seconds": ended - start, "sha256": hashlib.sha256(body).hexdigest(), "fields": data, "source_age_seconds": received - data["f86"]})
                if previous is not None:
                    if data["f86"] < previous["f86"] or (data["f86"] == previous["f86"] and data != previous):
                        raise ValueError("regressed or conflicting source observation")
                    advanced |= data["f86"] > previous["f86"]
                previous = data
                if observation is not None:
                    observation(scope, sample, body, received, start, ended)
            except (OSError, ValueError, RecursionError, OverflowError) as error:
                # Keep validation diagnostics fixed; urllib errors can carry
                # arbitrary upstream-controlled reason text.
                reason = (f"HTTP {error.code}" if isinstance(error, urllib.error.HTTPError)
                          else str(error) if type(error) is ValueError and str(error) == "regressed or conflicting source observation"
                          else "observation refused")
                output({"scope": scope, "sample": sample, "error": reason})
                complete = False
                break
        ok = complete and advanced
        output({"scope": scope, "candidate_fields_observed_with_advancing_timestamp": ok})
        all_ok &= ok
    output({"both_scopes_observed": all_ok, "market_event_qualified": False, "reconnect_qualified": False})
    return all_ok


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=int, choices=range(2, 7), default=3)
    parser.add_argument("--receipt", type=Path, help="new private raw observation receipt")
    parser.add_argument("--read-receipt", type=Path, help="offline review only")
    parser.add_argument("--sha256", help="independently retained receipt digest")
    args = parser.parse_args()
    import eastmoney_observation_receipt as evidence
    try:
        if args.read_receipt is not None:
            if args.receipt is not None or args.sha256 is None:
                parser.error("offline review requires --read-receipt and --sha256")
            emit(evidence.verify(args.read_receipt, args.sha256, args.samples))
            return
        if args.sha256 is not None:
            parser.error("--sha256 is offline only")
        records = []
        observe = (lambda *values: records.append(evidence.record(*values))) if args.receipt else None
        if not run(args.samples, observation=observe):
            raise SystemExit(1)
        if args.receipt:
            digest = evidence.retain(args.receipt, evidence.encode(args.samples, records))
            emit({"receipt_sha256": digest, "sample_count": len(records)})
    except (OSError, ValueError, TypeError, KeyError, OverflowError, RecursionError):
        print("Eastmoney observation receipt refused", file=sys.stderr)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
