#!/usr/bin/env python3
"""Describe recorded clock order and session lifecycle in selected audit streams.

No inferred causality, request correlation, clock synchronization or attestation.
"""
import argparse
from collections import Counter
import datetime
import json
from pathlib import Path
import sys

import review_audit_evidence_set as evidence
import review_engine_audit as engine
import review_gateway_audit as common
import review_gateway_audit_policy as gateway

require = common.require
NS = 1_000_000_000
EPOCH = datetime.date(1970, 1, 1)
ENGINE_ACTIONS = ("unauthorized_request", "ws_connect", "command",
                  "command_denied", "canary_health_read")
GATEWAY_ACTIONS = ("gateway_access", "gateway_session_open", "gateway_session_close")
ACTORS = ("anonymous", "market-shared")
ORDERS = ("advanced", "equal", "regressed")


def timestamp_ns(value):
    """Exact offset-normalized integer nanoseconds, without float or rounding."""
    require(type(value) is str and common.TIMESTAMP.fullmatch(value), "invalid timestamp")
    day = datetime.date.fromisoformat(value[:10])
    hours, minutes, seconds = map(int, value[11:19].split(":"))
    rest = value[19:]
    if rest.startswith("."):
        zone_start = next(i for i, char in enumerate(rest) if char in "Z+-")
        fraction, zone = rest[1:zone_start], rest[zone_start:]
    else:
        fraction, zone = "", rest
    offset = 0
    if zone != "Z":
        offset = (int(zone[1:3])*60+int(zone[4:6]))*60
        if zone[0] == "-":
            offset = -offset
    whole = (day-EPOCH).days*86400+hours*3600+minutes*60+seconds-offset
    return whole*NS+int(fraction.ljust(9,"0"))


class Distribution:
    def __init__(self):
        self.count = 0
        self.minimum = self.maximum = None
        self.total = 0

    def add(self, value):
        require(type(value) is int, "noninteger clock value")
        self.count += 1
        self.minimum = value if self.minimum is None else min(value,self.minimum)
        self.maximum = value if self.maximum is None else max(value,self.maximum)
        self.total += value

    def merge(self, other):
        if other.count:
            self.count += other.count
            self.total += other.total
            self.minimum = other.minimum if self.minimum is None else min(self.minimum,other.minimum)
            self.maximum = other.maximum if self.maximum is None else max(self.maximum,other.maximum)

    def signature(self):
        return self.count,self.minimum,self.maximum,self.total

    def report(self):
        return {"count": self.count, "minimum_ns": self.minimum,
                "maximum_ns": self.maximum, "sum_ns": self.total}


def order(delta):
    return "advanced" if delta > 0 else "regressed" if delta < 0 else "equal"


class ClockSeries:
    """Clock values in original selected file order, not timestamp-sorted."""
    def __init__(self):
        self.stamps = Distribution()
        self.deltas = Distribution()
        self.orders = Counter()
        self.first = self.last = None
        self.largest_backward_step = None

    def add(self, stamp):
        if self.last is not None:
            delta = stamp-self.last
            self.deltas.add(delta)
            self.orders[order(delta)] += 1
            if delta < 0:
                self.largest_backward_step = max(self.largest_backward_step or 0,-delta)
        else:
            self.first = stamp
        self.stamps.add(stamp)
        self.last = stamp

    def report(self):
        require(self.deltas.count == max(0,self.stamps.count-1)
                and sum(self.orders.values()) == self.deltas.count, "clock order count mismatch")
        if self.stamps.count:
            require(self.deltas.total == self.last-self.first, "clock delta accounting mismatch")
        return {"records": self.stamps.count,
                "first_recorded_unix_ns": self.first, "last_recorded_unix_ns": self.last,
                "minimum_recorded_unix_ns": self.stamps.minimum,
                "maximum_recorded_unix_ns": self.stamps.maximum,
                "recorded_timestamp_span_ns": (self.stamps.maximum-self.stamps.minimum
                                               if self.stamps.count else None),
                "adjacent_recorded_clock_deltas": self.deltas.report(),
                "adjacent_timestamp_order_counts": {key: self.orders[key] for key in ORDERS},
                "largest_backward_step_ns": self.largest_backward_step}


class Timelines:
    def __init__(self, actions):
        self.overall = ClockSeries()
        self.actions = {key: ClockSeries() for key in actions}

    def add(self, action, stamp):
        require(action in self.actions, "unexpected chronology action")
        self.overall.add(stamp)
        self.actions[action].add(stamp)

    def report(self, expected):
        require(self.overall.stamps.count == sum(expected.values()), "clock row count mismatch")
        require(all(series.stamps.count == expected[key] for key,series in self.actions.items()),
                "clock action count mismatch")
        combined = Distribution()
        for series in self.actions.values():
            combined.merge(series.stamps)
        require(combined.signature() == self.overall.stamps.signature(),
                "clock action extrema mismatch")
        return {"overall": self.overall.report(),
                "by_action": {key: value.report() for key,value in self.actions.items()}}


class Lifetimes:
    """Explicit UUID-paired close minus open wall timestamps only."""
    def __init__(self):
        self.opens = {}
        self.closed = Distribution()
        self.reasons = {reason: Distribution() for reason in common.REASONS}
        self.actors = {actor: Distribution() for actor in ACTORS}
        self.replay = {key: Distribution() for key in ("requested","not_requested")}
        self.order = Counter()
        self.missing = Counter()

    def add(self, record, stamp):
        action, actor, detail = record["action"],record["actor"],record["detail"]
        if action == "gateway_access":
            return
        identifier = detail["session_id"]
        if action == "gateway_session_open":
            require(identifier not in self.opens and len(self.opens)<common.MAX_SESSIONS,
                    "duplicate or oversized session chronology")
            self.opens[identifier] = (stamp,actor,detail["replay_requested"])
            self.missing[actor] += 1
        else:
            require(identifier in self.opens, "missing chronology open")
            start, previous_actor, replay = self.opens.pop(identifier)
            require((actor,detail["replay_requested"]) == (previous_actor,replay),
                    "session chronology identity mismatch")
            self.missing[actor] -= 1
            delta = stamp-start
            self.closed.add(delta)
            self.reasons[detail["reason"]].add(delta)
            self.actors[actor].add(delta)
            self.replay["requested" if replay else "not_requested"].add(delta)
            self.order[order(delta)] += 1

    def report(self, selected):
        require(self.closed.count == selected["closed"]
                and len(self.opens) == selected["without_recorded_close"]
                and self.closed.count+len(self.opens) == selected["opened"]
                and sum(self.order.values()) == self.closed.count,
                "session chronology accounting mismatch")
        for key in ACTORS:
            require(self.missing[key] == selected["by_actor"][key]["without_recorded_close"]
                    and self.actors[key].count+self.missing[key] ==
                    selected["by_actor"][key]["open_observations"], "session actor mismatch")
        for reason,dist in self.reasons.items():
            require(dist.count == selected["close_reasons"][reason], "session reason mismatch")
        for dimension in (self.reasons,self.actors,self.replay):
            combined = Distribution()
            for dist in dimension.values():
                combined.merge(dist)
            require(combined.signature() == self.closed.signature(), "session distribution mismatch")
        return {"paired_close_minus_open_recorded_wall_ns": self.closed.report(),
                "paired_timestamp_order_counts": {key:self.order[key] for key in ORDERS},
                "by_close_reason": {key:dist.report() for key,dist in self.reasons.items()},
                "by_recorded_actor_category": {key:dist.report() for key,dist in self.actors.items()},
                "by_replay_requested": {key:dist.report() for key,dist in self.replay.items()},
                "without_recorded_close": len(self.opens),
                "elapsed_session_duration_verified": False}


class EngineChronology(engine.Accumulator):
    def __init__(self, actors, digest):
        super().__init__(actors,digest)
        self.times = Timelines(ENGINE_ACTIONS)
        self.role_times = {role: ClockSeries() for role in (*engine.BUCKETS,"anonymous_request")}

    def add(self, record):
        super().add(record)
        stamp = timestamp_ns(record["ts"])
        self.times.add(record["action"],stamp)
        role = ("anonymous_request" if record["action"]=="unauthorized_request"
                else self.actors.get(record["actor"],"unlisted"))
        self.role_times[role].add(stamp)

    def report(self,digest):
        original = super().report(digest)
        expected = {"anonymous_request":original["actions"]["unauthorized_request"]}
        for role,values in original["by_expected_role"].items():
            expected[role] = (sum(values["connection_observations_by_recorded_role"].values())+
                              sum(values["pre_effect_commands"].values())+
                              sum(values["role_denied_commands"].values())+
                              values["managed_resume_denials"]+sum(values["canary_health_reads"].values()))
        require(sum(expected.values()) == original["record_count"],"role chronology total mismatch")
        require(all(series.stamps.count==expected[role] for role,series in self.role_times.items()),
                "role chronology count mismatch")
        return {**original,"recorded_chronology":{
            **self.times.report(original["actions"]),
            "by_expected_role":{key:series.report() for key,series in self.role_times.items()}}}


class GatewayChronology(gateway.Accumulator):
    def __init__(self,modes,digest):
        super().__init__(modes,digest)
        self.times = Timelines(GATEWAY_ACTIONS)
        self.route_times = {route:ClockSeries() for route in common.ROUTES}
        self.lifetimes = Lifetimes()

    def add(self,record):
        super().add(record)
        stamp = timestamp_ns(record["ts"])
        self.times.add(record["action"],stamp)
        self.route_times[record["detail"]["route"]].add(stamp)
        self.lifetimes.add(record,stamp)

    def report(self,digest):
        original = super().report(digest)
        sessions = original["sessions"]
        expected = {"gateway_access":sum(r["access_records"]
                                       for r in original["expected_route_observations"].values()),
                    "gateway_session_open":sessions["opened"],
                    "gateway_session_close":sessions["closed"]}
        require(sum(expected.values()) == original["record_count"],"gateway chronology total mismatch")
        for route,series in self.route_times.items():
            count = original["expected_route_observations"][route]["access_records"]
            if route=="market":
                count += sessions["opened"]+sessions["closed"]
            require(series.stamps.count==count,"route chronology count mismatch")
        return {**original,"recorded_chronology":{
            **self.times.report(expected),
            "by_route":{key:series.report() for key,series in self.route_times.items()},
            "session_recorded_wall_differences":self.lifetimes.report(sessions)}}


def engine_review(audit,policy):
    raw = bytearray()
    policy.read(raw.extend)
    actors = engine.parse_policy(bytes(raw),policy.expected)
    stream = common.Stream(EngineChronology(actors,policy.expected),engine.parse_record)
    audit.read(stream.consume)
    return stream.finish(audit.expected)


def gateway_review(audit,policy):
    raw = bytearray()
    policy.read(raw.extend)
    modes = gateway.parse_policy(bytes(raw),policy.expected)
    stream = common.Stream(GatewayChronology(modes,policy.expected))
    audit.read(stream.consume)
    return stream.finish(audit.expected)


def verify(root,selected):
    result = evidence.verify(root,selected,engine_review=engine_review,gateway_review=gateway_review)
    # Do not compute a cross-service offset, overlap, ordering or latency:
    # these recorded clock ranges need not refer to synchronized clocks.
    return {**result,"kind":"selected_engine_gateway_audit_chronology_review",
            "recorded_chronology_diagnostics_performed":True,
            "wall_clock_synchronization_verified":False,
            "causal_order_verified":False,
            "session_elapsed_duration_verified":False}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root",type=Path)
    parser.add_argument("--sha256",required=True)
    args = parser.parse_args(argv)
    try:
        result = verify(args.root,args.sha256)
    except (OSError,ValueError,TypeError,KeyError,AttributeError,RecursionError,OverflowError):
        print("Selected audit chronology review refused",file=sys.stderr)
        return 1
    print(json.dumps(result,sort_keys=True,indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
