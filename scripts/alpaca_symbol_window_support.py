"""Receipt-local endpoint hulls; never interpolate activity or market coverage.

All times use the same recorded monotonic origin within one admitted epoch.
An observed singleton has a zero-length hull; absent rows have no hull.
"""
from collections import Counter
from itertools import product

import review_alpaca_observation as obs
import alpaca_campaign_admission as admission
import alpaca_campaign_budget as budget
import review_alpaca_epochs as epochs

require=obs.require
A,B=admission.SCOPE
RELATIONS=("not_admitted","no_rows","a_only","b_only","a_before_b",
           "b_before_a","zero_length_intersection","overlapping","identical")
ORDERS=("a_before_b","equal","b_before_a","not_recorded")
PARTS=("a_only_ns","b_only_ns","both_ns","neither_ns")
CLAIMS=("endpoint_hulls_are_continuous_activity","overlap_proves_simultaneous_trades",
        "missing_hull_proves_exchange_inactivity","cross_epoch_clock_comparable",
        "representative_market_coverage_verified","unused_budget_proves_source_loss")


def order(a,b):
    return "not_recorded" if a is None or b is None else (
        "a_before_b" if a<b else "b_before_a" if a>b else "equal")


def length(h):
    return h[1]-h[0] if h is not None else 0


def partition(admitted,duration,a,b):
    require(type(admitted) is bool,"invalid window admission")
    obs.integer(duration,0,obs.MAX_U64)
    for h in (a,b):
        if h is not None:
            require(type(h) is tuple and len(h)==2,"invalid symbol hull")
            obs.integer(h[0],0,duration)
            obs.integer(h[1],h[0],duration)
    if not admitted:
        require(duration==0 and a is b is None,"refused symbol window has observations")
        return "not_admitted",None,None
    shared=0
    gap=None
    if a is None or b is None:
        relation="no_rows" if a is b is None else "a_only" if b is None else "b_only"
    else:
        shared=max(0,min(a[1],b[1])-max(a[0],b[0]))
        gap=max(0,max(a[0],b[0])-min(a[1],b[1]))
        relation=("identical" if a==b else "a_before_b" if a[1]<b[0]
                  else "b_before_a" if b[1]<a[0] else "zero_length_intersection" if shared==0
                  else "overlapping")
    x,y=length(a)-shared,length(b)-shared
    neither=duration-x-y-shared
    require(min(x,y,shared,neither)>=0,"symbol hull partition mismatch")
    return relation,dict(zip(PARTS,(x,y,shared,neither))),gap


def normalized(collection,epoch,mode,report,summary,startup):
    duration=obs.integer(report["observation_elapsed_ns"],0,obs.MAX_U64)
    admitted=report["observation_started_at"] is not None
    require(startup["admitted"] is admitted and summary["observation_elapsed_ns"]==duration
            and summary["stop"]==report["stop"],"symbol window boundary mismatch")
    endpoints=dict.fromkeys(admission.SCOPE)
    counts=Counter()
    last=0
    for ordinal,row in enumerate(report["trades"],1):
        obs.integer(row["ordinal"],ordinal,ordinal)
        t=obs.integer(row["observed_elapsed_ns"],last,duration)
        s=row["trade"]["symbol"]
        require(admitted and s in endpoints,"invalid symbol window row")
        endpoints[s]=(t if endpoints[s] is None else endpoints[s][0],t)
        counts[s]+=1
        last=t
    require(sum(counts.values())==report["count"]==summary["count"],
            "symbol window row count mismatch")
    for s,h in endpoints.items():
        scope=summary["scopes"][s]
        require(scope["count"]==counts[s]
                and scope["first_observed_elapsed_ns"]==(h[0] if h else None)
                and scope["last_observed_elapsed_ns"]==(h[1] if h else None),
                "symbol window independent endpoint mismatch")
    a,b=endpoints[A],endpoints[B]
    relation,parts,gap=partition(admitted,duration,a,b)
    firsts=[h[0] for h in endpoints.values() if h is not None]
    lasts=[h[1] for h in endpoints.values() if h is not None]
    first=min(firsts,default=None)
    final=max(lasts,default=None)
    return {"collection":collection,"epoch":epoch,"mode":mode,"admitted":admitted,
            "stop":dict(report["stop"]),"duration_ns":duration,
            "recorded_symbol_counts":{s:counts[s] for s in admission.SCOPE},
            "symbol_hulls":{s:None if h is None else {"first_elapsed_ns":h[0],
                           "last_elapsed_ns":h[1],"endpoint_span_ns":length(h)}
                            for s,h in endpoints.items()},
            "first_elapsed_ns":first,"last_elapsed_ns":final,
            "relation":relation,"partition_ns":parts,"between_hulls_gap_ns":gap,
            "first_order":order(a[0] if a else None,b[0] if b else None),
            "last_order":order(a[1] if a else None,b[1] if b else None),
            "first_endpoint_distance_ns":abs(a[0]-b[0]) if a and b else None,
            "last_endpoint_distance_ns":abs(a[1]-b[1]) if a and b else None}


def moments(rows,field):
    return budget.moments([r[field] for r in rows if r[field] is not None])


def support(rows):
    admitted=[r for r in rows if r["admitted"]]
    both=[r for r in rows if all(r["symbol_hulls"].values())]
    parts={k:budget.moments([r["partition_ns"][k] for r in admitted]) for k in PARTS}
    spans={s:budget.moments([r["symbol_hulls"][s]["endpoint_span_ns"] for r in rows
                             if r["symbol_hulls"][s] is not None]) for s in admission.SCOPE}
    duration=budget.moments([r["duration_ns"] for r in admitted])
    require(sum(x["sum"] for x in parts.values())==duration["sum"]
            and parts["a_only_ns"]["sum"]+parts["both_ns"]["sum"]==spans[A]["sum"]
            and parts["b_only_ns"]["sum"]+parts["both_ns"]["sum"]==spans[B]["sum"],
            "symbol window aggregate partition mismatch")
    order_counts={a:{b:sum((r["first_order"],r["last_order"])==(a,b) for r in rows)
                     for b in ORDERS} for a in ORDERS}
    require(sum(order_counts[a][b] for a,b in product(ORDERS,repeat=2))==len(rows)
            and order_counts["not_recorded"]["not_recorded"]==len(rows)-len(both),
            "symbol window endpoint order inventory mismatch")
    return {"recorded_epochs":len(rows),"admitted_epochs":len(admitted),
            "both_symbol_epochs":len(both),"observation_duration_ns":duration,
            "relation_counts":{k:sum(r["relation"]==k for r in rows) for k in RELATIONS},
            "joint_endpoint_order_counts":order_counts,"partition_ns":parts,
            "symbol_endpoint_span_ns":spans,
            "recorded_symbol_counts":{s:sum(r["recorded_symbol_counts"][s] for r in rows)
                                      for s in admission.SCOPE},
            **{k:moments(rows,k) for k in ("between_hulls_gap_ns",
                "first_endpoint_distance_ns","last_endpoint_distance_ns")}}


class Coverage:
    def __init__(self):
        self.rows=[]
        self.collections=0

    def add_collection(self,ordinal,mode,reports):
        require(type(ordinal) is int and ordinal==self.collections+1 and ordinal<=4,
                "invalid symbol window collection ordinal")
        require(mode in budget.MODES and 1<=len(reports)<=(1 if mode=="single" else epochs.MAX_EPOCHS),
                "invalid symbol window epoch inventory")
        rows=[normalized(ordinal,i,mode,*r) for i,r in enumerate(reports,1)]
        support(rows)
        self.rows.extend(rows)
        self.collections+=1

    def report(self,cadence_ref,budget_ref):
        crows=cadence_ref["epochs_by_selection"]
        brows=budget_ref["epochs_by_selection"]
        require(len(self.rows)==len(crows)==len(brows),"symbol window epoch inventory mismatch")
        for row,c,b in zip(self.rows,crows,brows):
            require(all(row[k]==c[k]==b[k] for k in ("collection","epoch","mode"))
                    and row["admitted"] is c["recorded_admitted"] is b["admitted"]
                    and row["duration_ns"]==c["observation_elapsed_ns"]==b["recorded_observation_ns"]
                    and row["stop"]==b["stop"],"symbol window ordinal boundary mismatch")
            for s in admission.SCOPE:
                h=row["symbol_hulls"][s]
                cr=c["per_symbol"][s]
                require(row["recorded_symbol_counts"][s]==cr["recorded_rows_including_repeats"]
                        ==b["recorded_symbol_counts"][s]
                        and (h["first_elapsed_ns"] if h else None)==cr["first_elapsed_ns"]
                        and (h["last_elapsed_ns"] if h else None)==cr["last_elapsed_ns"]
                        and (h["endpoint_span_ns"] if h else 0)==cr["adjacent_elapsed_gaps"]["sum_ns"],
                        "symbol window cadence endpoint mismatch")
            require(row["first_elapsed_ns"]==c["all_rows"]["first_elapsed_ns"]
                    and row["last_elapsed_ns"]==c["all_rows"]["last_elapsed_ns"],
                    "symbol window global endpoint mismatch")
        total=support(self.rows)
        require(total["observation_duration_ns"]==budget_ref["all_selected_collections"]
                ["recorded_epoch_support"]["recorded_observation_ns"]
                and total["observation_duration_ns"]["sum"]==cadence_ref["all_rows"]["sum_observation_duration_ns"],
                "symbol window duration reconciliation mismatch")
        for s in admission.SCOPE:
            ref=cadence_ref["per_symbol"][s]
            require(total["recorded_symbol_counts"][s]==ref["recorded_rows_including_repeats"]
                    and total["symbol_endpoint_span_ns"][s]["sum"]==ref["adjacent_elapsed_gaps"]["sum_ns"],
                    "symbol window aggregate cadence mismatch")
        return {"symbol_order":list(admission.SCOPE),"epochs_by_selection":self.rows,
                "all_selected_epochs":total,
                "by_mode":{m:support([r for r in self.rows if r["mode"]==m]) for m in budget.MODES},
                "by_stop_reason":{k:support([r for r in self.rows if r["stop"]["reason"]==k])
                                  for k in budget.STOPS},
                "by_hull_relation":{k:support([r for r in self.rows if r["relation"]==k])
                                    for k in RELATIONS},
                "by_collection":[{"collection":i,**support([r for r in self.rows if r["collection"]==i])}
                                  for i in range(1,self.collections+1)],
                **dict.fromkeys(CLAIMS,False)}
