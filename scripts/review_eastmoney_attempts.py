#!/usr/bin/env python3
"""Collect/review bounded candidate attempts, including negative evidence.

No retries, inferred candidate semantics, market events, or trading authority.
"""
import argparse
from collections import Counter
import json
from pathlib import Path
import sys
import time
from urllib.error import HTTPError

from depth_evidence_pinning import pinned_directory
from production_release_gate import unique_pairs
import eastmoney_observation_receipt as evidence
import probe_eastmoney_quotes as probe

require = evidence.require
CONTINUE_HTTP = frozenset({408, 500, 502, 503, 504})
BASE = {"scope","sample","started_monotonic_seconds","ended_monotonic_seconds",
        "received_unix_seconds","outcome"}
BODY = {"body_base64","body_sha256"}
CLAIMS = ("market_event_qualified","reconnect_qualified","live_source_authenticated",
          "candidate_semantics_verified","deployment_authorized")


def envelope(samples, rows):
    return {"schema_version":1,"kind":"eastmoney_candidate_attempt_receipt",
            "endpoint":probe.ENDPOINT,"requested_fields":probe.FIELDS,
            "samples_per_scope":samples,"min_interval_seconds":probe.INTERVAL,
            "max_source_age_seconds":probe.MAX_AGE,"attempts":rows,
            **{claim:False for claim in CLAIMS}}


def encode(value):
    raw = (json.dumps(value,sort_keys=True,separators=(",",":"),ensure_ascii=True,
                      allow_nan=False)+"\n").encode("ascii")
    require(0 < len(raw) <= evidence.MAX_RECEIPT,"attempt receipt size exceeded")
    return raw


def source_relation(previous, data):
    if previous is None:
        return "first"
    if data["f86"] > previous["f86"]:
        return "advanced"
    if data["f86"] < previous["f86"]:
        return "regressed"
    return "duplicate" if data == previous else "conflicting"


def classify_body(raw, scope, received, previous):
    try:
        data = probe.parse(raw,scope,received)
    except (ValueError,TypeError,KeyError,OverflowError,RecursionError):
        return "invalid_body",None
    return source_relation(previous,data),data


def common(scope,sample,start,end,received,outcome):
    return {"scope":scope,"sample":sample,
            "started_monotonic_seconds":evidence.clock(start),
            "ended_monotonic_seconds":evidence.clock(end),
            "received_unix_seconds":evidence.clock(received),"outcome":outcome}


def collect(samples, fetcher=probe.fetch, sleep=time.sleep, wall=time.time,
            monotonic=time.monotonic):
    require(type(samples) is int and 2 <= samples <= 6,"invalid sample limit")
    rows = []
    halt = False
    for scope in probe.SCOPES:
        previous = None
        if halt:
            break
        for sample in range(samples):
            if rows:
                sleep(probe.INTERVAL)
            start = monotonic()
            raw = None
            status = None
            try:
                raw = fetcher(scope)
                outcome = "body" if type(raw) is bytes and 0 < len(raw) <= probe.MAX_BODY else "unretained_response"
            except HTTPError as error:
                status = error.code
                error.close()
                require(type(status) is int and 100 <= status <= 599,
                        "invalid HTTP status")
                outcome = "http_failure"
            except (OSError,ValueError,OverflowError,RecursionError):
                outcome = "request_failure"
            received,end = wall(),monotonic()
            row = common(scope,sample,start,end,received,outcome)
            if outcome == "body":
                row.update(evidence.record(scope,sample,raw,received,start,end))
                relation,data = classify_body(raw,scope,received,previous)
                rows.append(row)
                if relation in ("invalid_body","regressed","conflicting"):
                    break
                previous = data
                continue
            if outcome == "http_failure":
                row["http_status"] = status
                halt = status not in CONTINUE_HTTP
            elif outcome == "unretained_response":
                halt = True
            else:
                # Unknown request errors may include protocol/access failures;
                # do not proceed to another scope or attempt a retry.
                halt = True
            rows.append(row)
            break
    value = envelope(samples,rows)
    review(value)
    return value


def review(value):
    require(type(value) is dict,"invalid attempt envelope")
    samples = value.get("samples_per_scope")
    require(type(samples) is int and 2 <= samples <= 6,"invalid sample limit")
    expected = envelope(samples,[])
    require(set(value)==set(expected),"unexpected attempt envelope fields")
    for key, item in expected.items():
        if key!="attempts":
            require(type(value[key]) is type(item) and value[key]==item,"attempt policy mismatch")
    rows = value["attempts"]
    require(type(rows) is list and 1 <= len(rows) <= samples*len(probe.SCOPES),
            "attempt count outside bounds")
    offset = 0
    halt = False
    last_end = last_received = None
    scopes = {}
    outcomes = Counter()
    for scope in probe.SCOPES:
        counts = Counter()
        previous = None
        detail = []
        stop = "not_attempted_after_global_stop" if halt else "sample_limit"
        if not halt:
            for sample in range(samples):
                require(offset < len(rows),"missing required attempt")
                row = rows[offset]
                offset += 1
                require(type(row) is dict,"invalid attempt record")
                kind = row.get("outcome")
                require(kind in ("body","http_failure","request_failure","unretained_response"),
                        "unknown attempt outcome")
                fields = BASE | (BODY if kind=="body" else
                                 {"http_status"} if kind=="http_failure" else set())
                require(set(row)==fields,"unexpected attempt fields")
                require(row["scope"]==scope and type(row["sample"]) is int
                        and row["sample"]==sample,"attempt order mismatch")
                start = evidence.clock(row["started_monotonic_seconds"])
                end = evidence.clock(row["ended_monotonic_seconds"])
                received = evidence.clock(row["received_unix_seconds"])
                require(start <= end,"attempt monotonic regression")
                if last_end is not None:
                    require(start-last_end >= probe.INTERVAL and received >= last_received,
                            "attempt cadence or wall order mismatch")
                last_end,last_received = end,received
                entry = {"sample":sample,"outcome":kind}
                if kind=="body":
                    raw = evidence.decode_body(row)
                    relation,data = classify_body(raw,scope,received,previous)
                    entry.update(relation=relation,body_sha256=row["body_sha256"])
                    if data is not None:
                        entry["source_timestamp"] = data["f86"]
                        entry["candidate_raw_integers"] = {key:data[key] for key in probe.CANDIDATES}
                    counts[relation] += 1
                    outcomes[relation] += 1
                    detail.append(entry)
                    if relation in ("invalid_body","regressed","conflicting"):
                        stop = relation
                        break
                    previous = data
                    continue
                if kind=="http_failure":
                    status = row["http_status"]
                    require(type(status) is int and 100 <= status <= 599,"invalid HTTP status")
                    entry["http_status"] = status
                    halt = status not in CONTINUE_HTTP
                else:
                    halt = True
                counts[kind] += 1
                outcomes[kind] += 1
                detail.append(entry)
                stop = kind
                break
        require(sum(counts.values())==len(detail),"scope count mismatch")
        complete = stop=="sample_limit" and len(detail)==samples and counts["advanced"]>0
        scopes[scope] = {"attempt_count":len(detail),"stop":stop,
                         "complete_and_advancing":complete,
                         "counts":dict(sorted(counts.items())),"attempts":detail}
    require(offset==len(rows)==sum(outcomes.values()),"extra attempts after stop")
    return {"schema_version":1,"kind":"offline_eastmoney_candidate_attempt_review",
            "attempt_count":offset,"samples_per_scope":samples,"scopes":scopes,
            "outcome_counts":dict(sorted(outcomes.items())),
            "both_scopes_observed":all(v["complete_and_advancing"] for v in scopes.values()),
            "global_stop_recorded":halt,"recorded_attempt_contract_verified":True,
            "retained_body_bytes_verified":True,"actual_execution_verified":False,
            "unretained_response_bytes_verified":False,"continuous_coverage_verified":False,
            **{claim:False for claim in CLAIMS}}


def selected(path,digest):
    require(evidence.digest(digest),"invalid selected digest")
    path = Path(path).absolute()
    with pinned_directory(path.parent) as directory:
        raw = directory.read(path.name,evidence.MAX_RECEIPT,digest)
        value = json.loads(raw.decode("utf-8"),object_pairs_hook=unique_pairs,
                           parse_constant=probe.invalid_constant)
        result = review(value)
        require(encode(value)==raw,"noncanonical attempt receipt")
    return {**result,"receipt_sha256":digest,"selected_receipt_bytes_verified":True}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples",type=int,choices=range(2,7),default=3)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--receipt",type=Path)
    modes.add_argument("--read-receipt",type=Path)
    parser.add_argument("--sha256")
    args = parser.parse_args(argv)
    if (args.read_receipt is not None) != (args.sha256 is not None):
        parser.error("selected offline review requires --sha256")
    try:
        if args.read_receipt is not None:
            result = selected(args.read_receipt,args.sha256)
        else:
            # Publication is exclusive. Refuse an existing path before network use.
            require(not args.receipt.exists() and not args.receipt.is_symlink(),
                    "receipt already exists")
            value = collect(args.samples)
            digest = evidence.retain(args.receipt,encode(value))
            result = selected(args.receipt,digest)
        print(json.dumps(result,sort_keys=True,indent=2,allow_nan=False))
        return 0 if args.read_receipt is not None or result["both_scopes_observed"] else 1
    except (OSError,ValueError,TypeError,KeyError,RecursionError,OverflowError):
        print("Eastmoney candidate attempt receipt refused",file=sys.stderr)
        return 1


if __name__=="__main__":
    sys.exit(main())
