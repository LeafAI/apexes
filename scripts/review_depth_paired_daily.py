#!/usr/bin/env python3
"""Compare retained spot and perpetual daily support without inferring availability."""
import argparse
from collections import Counter
from datetime import timedelta
import json
from pathlib import Path
import sys

import acquire_depth_evidence as acquisition
import review_depth_availability as availability
import review_depth_daily as daily
import review_depth_journal as journal
import review_depth_payload as payload

require = journal.require
DAY = daily.DAY_NS
MARKETS = ("spot", "usd_m_perpetual")
CLASSES = ("both", "spot_only", "perpetual_only", "neither")


def intervals_by_day(intervals, start, count):
    """Allocate half-open intervals without rounding, including midnight edges."""
    require(type(count) is int and 0 < count <= payload.MAX_PARTITIONS,
            "invalid paired calendar budget")
    result = [[] for _ in range(count)]
    previous = start
    end = start + count*DAY
    for left,right in intervals:
        require(type(left) is int and type(right) is int
                and previous <= left < right <= end,"invalid selected support interval")
        first,last = (left-start)//DAY,(right-1-start)//DAY
        for index in range(first,last+1):
            boundary = start+index*DAY
            result[index].append((max(left,boundary),min(right,boundary+DAY)))
        previous = right
    require(sum(b-a for rows in result for a,b in rows)
            == sum(b-a for a,b in intervals),"daily interval conservation mismatch")
    return result


def partition(start, end, left, right):
    """Linear merge of endpoint streams. Adjacent equal states coalesce."""
    require(type(start) is int and type(end) is int and start < end,
            "invalid paired time bounds")
    endpoints = []
    for intervals in (left,right):
        prior = start
        stream = []
        for a,b in intervals:
            require(type(a) is int and type(b) is int and prior <= a < b <= end,
                    "invalid paired partition interval")
            stream.extend(((a,1),(b,-1)))
            prior = b
        endpoints.append(stream)
    pos = [0,0]
    active = [0,0]
    cursor = start
    pieces = []
    while cursor < end:
        for i,stream in enumerate(endpoints):
            while pos[i] < len(stream) and stream[pos[i]][0] == cursor:
                active[i] += stream[pos[i]][1]
                pos[i] += 1
            require(active[i] in (0,1),"invalid paired active state")
        next_stamp = min([end]+[stream[pos[i]][0] for i,stream in enumerate(endpoints)
                                if pos[i] < len(stream)])
        require(cursor < next_stamp <= end,"nonprogressing paired partition")
        key = ("both" if active[0] and active[1] else "spot_only" if active[0]
               else "perpetual_only" if active[1] else "neither")
        if pieces and pieces[-1][0] == key:
            pieces[-1] = (key,pieces[-1][1],next_stamp)
        else:
            pieces.append((key,cursor,next_stamp))
        cursor = next_stamp
    require(sum(b-a for _,a,b in pieces)==end-start,"paired partition duration mismatch")
    return pieces


def state_summary(pieces):
    counts, spans, longest = Counter(),Counter(),Counter()
    for kind,a,b in pieces:
        require(kind in CLASSES and a < b,"invalid paired state piece")
        counts[kind] += 1
        spans[kind] += b-a
        longest[kind] = max(longest[kind],b-a)
    return {key:{"duration_ns":spans[key],"pieces":counts[key],
                 "longest_piece_ns":longest[key]} for key in CLASSES}


def calendar(markets):
    require([m["market"] for m in markets]==list(MARKETS),"invalid paired market order")
    cover = [m["daily_partition_coverage"] for m in markets]
    support = [m["observation_support"] for m in markets]
    rows = [item["days"] for item in cover]
    require(all(type(r) is list and 0 < len(r) <= payload.MAX_PARTITIONS for r in rows),
            "invalid selected daily rows")
    dates = [[payload.iso_day(r["day"]) for r in group] for group in rows]
    require(all(all(b-a==timedelta(days=1) for a,b in zip(group,group[1:]))
                for group in dates),"noncontiguous selected calendar")
    first,last = min(d[0] for d in dates),max(d[-1] for d in dates)
    count = (last-first).days+1
    require(count <= payload.MAX_PARTITIONS,"union calendar budget exceeded")
    start = daily.day_start(first)
    ranges = [availability.intervals(s["segments"]) for s in support]
    by_day = [intervals_by_day(r,start,count) for r in ranges]
    indexes = [dict(zip(d,r)) for d,r in zip(dates,rows)]
    day_rows = []
    total = Counter()
    day_classes = Counter()
    for i in range(count):
        date = first+timedelta(days=i)
        a = start+i*DAY
        selected = [index.get(date) for index in indexes]
        intervals = [group[i] for group in by_day]
        durations = [sum(y-x for x,y in group) for group in intervals]
        for row,duration in zip(selected,durations):
            require(duration == (row["bridged_support_ns"] if row else 0),
                    "paired daily support mismatch")
        pieces = partition(a,a+DAY,*intervals)
        summary = state_summary(pieces)
        spans = {key:value["duration_ns"] for key,value in summary.items()}
        require(spans["both"]+spans["spot_only"]==durations[0]
                and spans["both"]+spans["perpetual_only"]==durations[1],
                "paired daily marginal mismatch")
        union = DAY-spans["neither"]
        total.update(spans)
        scope = ("both" if all(r is not None for r in selected) else
                 "spot_only" if selected[0] is not None else
                 "perpetual_only" if selected[1] is not None else "neither")
        day_classes[scope] += 1
        day_rows.append({"day":date.isoformat(),"selected_calendar_scope":scope,
                         "retained_events":{m:r["events"] if r else None
                                            for m,r in zip(MARKETS,selected)},
                         "support_states":summary,
                         "intersection_share_of_union":availability.ratio(spans["both"],union)})
    pair = availability.pair_support(markets)
    require(total["both"]==pair["bridged_span_intersection_ns"]
            and total["both"]+total["spot_only"]+total["perpetual_only"]
            ==pair["bridged_span_union_ns"]
            and sum(total.values())==count*DAY,"paired calendar conservation mismatch")
    return {"calendar_days":count,"calendar_scope_counts":dict(day_classes),
            "support_duration_ns":{key:total[key] for key in CLASSES},
            "intersection_share_of_union":availability.ratio(total["both"],
                count*DAY-total["neither"]),
            "days":day_rows,
            "unselected_calendar_is_missing_data":False,
            "neither_support_is_exchange_downtime":False,
            "overlapping_support_is_simultaneous_availability":False}


def verify(root, selected):
    result = daily.verify(root,selected)
    return {**result,"kind":"paired_depth_daily_support_review",
            "paired_daily_support":calendar(result["markets"]),
            "paired_daily_support_conservation_verified":True}


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root",type=Path)
    parser.add_argument("--sha256",required=True)
    args=parser.parse_args(argv)
    try:
        result=verify(args.root,args.sha256)
    except (acquisition.AcquisitionError,OSError,ValueError,TypeError,KeyError,
            AttributeError,ArithmeticError,RecursionError):
        print("Paired depth daily support review refused",file=sys.stderr)
        return 1
    print(json.dumps(result,sort_keys=True,indent=2))
    return 0


if __name__=="__main__":
    sys.exit(main())
