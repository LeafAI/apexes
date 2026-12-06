"""Discrete quote endpoint comparisons across recorded reset boundaries.

These pairs span invalidation gaps and never enter the within-segment
transition report. No order flow, continuous quotes, outage or latency
is inferred from two retained endpoint observations.
"""
from collections import Counter
from itertools import product

import depth_quote_transitions as quotes
import depth_quote_gap_support as gaps
import depth_quote_imbalance_gap_support as imbalance
import depth_quote_quantity_gap_support as quantity
import depth_relative_spread_support as relative

require=quotes.require
DIRS=quotes.DIRECTIONS
SIDES=quotes.SIDES
PARTS=("last_valid_to_first_invalidation_ns","first_to_last_invalidation_ns",
       "last_invalidation_to_snapshot_ns")
COUNT_CLASSES=("one","multiple")
CLAIMS=("endpoint_differences_are_continuous_quote_movements",
        "gap_measures_exchange_outage","gap_measures_exchange_latency",
        "quantity_difference_is_order_flow","cross_market_endpoints_aggregated")


def count_class(n):
    require(type(n) is int and n>=1,"invalid reset invalidation count")
    return "one" if n==1 else "multiple"


def dense(counter,keys,n):
    keys=tuple(keys)
    require(set(counter)<=set(keys)
            and all(type(v) is int and v>=0 for v in counter.values())
            and sum(counter.values())==n,"reset quote counter mismatch")
    return {k:counter[k] for k in keys}


class Timing:
    def __init__(self):
        self.parts={k:relative.GapMoments() for k in PARTS}
        self.total=relative.GapMoments()
        self.invalid_to_snapshot=relative.GapMoments()
        self.cross=Counter()
        self.invalidations=0
        self.minimum_count=self.maximum_count=None

    def add(self,before,first,last,after,n):
        require(all(type(t) is int for t in (before,first,last,after))
                and before<=first<=last<=after,"invalid reset quote timestamps")
        count_class(n)
        require(n!=1 or first==last,"single invalidation has span")
        values=(first-before,last-first,after-last)
        gaps.bucket(after-before)
        for k,v in zip(PARTS,values):
            self.parts[k].add(v)
        for i,j in ((0,1),(0,2),(1,2)):
            self.cross[i,j]+=values[i]*values[j]
        self.total.add(after-before)
        self.invalid_to_snapshot.add(after-first)
        self.invalidations+=n
        self.minimum_count=n if self.minimum_count is None else min(self.minimum_count,n)
        self.maximum_count=n if self.maximum_count is None else max(self.maximum_count,n)

    def merge(self,other):
        for k in PARTS:
            self.parts[k].merge(other.parts[k])
        self.total.merge(other.total)
        self.invalid_to_snapshot.merge(other.invalid_to_snapshot)
        self.cross.update(other.cross)
        self.invalidations+=other.invalidations
        if other.total.count:
            self.minimum_count=other.minimum_count if self.minimum_count is None else min(self.minimum_count,other.minimum_count)
            self.maximum_count=other.maximum_count if self.maximum_count is None else max(self.maximum_count,other.maximum_count)

    def report(self,n):
        total=self.total.report(n)
        recovery=self.invalid_to_snapshot.report(n)
        parts={k:v.report(n) for k,v in self.parts.items()}
        p=list(parts.values())
        require(set(self.cross)<= {(0,1),(0,2),(1,2)}
                and all(type(v) is int and v>=0 for v in self.cross.values())
                and total["sum_ns"]==sum(v["sum_ns"] for v in p)
                and total["sum_squared_ns2"]==sum(v["sum_squared_ns2"] for v in p)+2*sum(self.cross.values())
                and recovery["sum_ns"]==p[1]["sum_ns"]+p[2]["sum_ns"]
                and recovery["sum_squared_ns2"]==p[1]["sum_squared_ns2"]+p[2]["sum_squared_ns2"]+2*self.cross[1,2],
                "reset quote duration partition mismatch")
        for (i,j),v in self.cross.items():
            require(v*v<=p[i]["sum_squared_ns2"]*p[j]["sum_squared_ns2"],
                    "reset quote cross moment mismatch")
        if n:
            require(type(self.minimum_count) is int and type(self.maximum_count) is int
                    and 1<=self.minimum_count<=self.maximum_count
                    and n*self.minimum_count<=self.invalidations<=n*self.maximum_count,
                    "reset quote invalidation inventory mismatch")
        else:
            require(self.invalidations==0 and self.minimum_count is self.maximum_count is None,
                    "invented empty reset invalidations")
        return {"endpoint_gap_ns":total,"first_invalidation_to_snapshot_ns":recovery,
                "duration_components":parts,
                "component_product_sums_ns2":{PARTS[i]+"__"+PARTS[j]:self.cross[i,j]
                                               for i,j in ((0,1),(0,2),(1,2))},
                "recorded_invalidations":self.invalidations,
                "minimum_invalidations_per_pair":self.minimum_count,
                "maximum_invalidations_per_pair":self.maximum_count}


class Group:
    def __init__(self):
        self.timing=Timing()
        self.price={k:quotes.Movement() for k in quotes.METRICS}
        self.classes=Counter()
        self.ratios=Counter()
        self.relative_bands=Counter()
        self.imbalance_bands=Counter()

    def add(self,old,new,before,first,last,after,n):
        a,b=quotes.prices(old),quotes.prices(new)
        cls=tuple(quantity.top_class(old[s],new[s]) for s in SIDES)
        rel=relative.shift(old,new)
        imb=imbalance.shift(old,new)
        rb=(relative.band(old),relative.band(new))
        ib=(imbalance.top_band(old),imbalance.top_band(new))
        self.timing.add(before,first,last,after,n)
        for k in quotes.METRICS:
            self.price[k].add(b[k]-a[k])
        self.classes[cls]+=1
        self.ratios[rel,imb]+=1
        self.relative_bands[rb[0],rb[1],rel]+=1
        self.imbalance_bands[ib[0],ib[1],imb]+=1

    def merge(self,other):
        self.timing.merge(other.timing)
        for k in quotes.METRICS:
            self.price[k].merge(other.price[k])
        for name in ("classes","ratios","relative_bands","imbalance_bands"):
            getattr(self,name).update(getattr(other,name))

    def report(self):
        n=self.timing.total.count
        timing=self.timing.report(n)
        moves={k:m.report(n,m.net) for k,m in self.price.items()}
        bid,ask,spread,mid=(self.price[k].net for k in quotes.METRICS)
        require(spread==ask-bid and mid==ask+bid,"reset quote price algebra mismatch")
        classes=quantity.CLASSES
        dense(self.classes,product(classes,repeat=2),n)
        for i,k in enumerate(("bid_price","ask_price")):
            for d in DIRS:
                require(sum(self.classes[a,b] for a,b in product(classes,repeat=2)
                            if quantity.price_direction((a,b)[i])==d)==moves[k]["direction_counts"][d],
                        "reset quote top-class projection mismatch")
        dense(self.ratios,product(DIRS,repeat=2),n)
        bands={}
        for name,keys,counter,axis in (
            ("relative_spread",relative.BOUNDS,self.relative_bands,0),
            ("imbalance",imbalance.BANDS,self.imbalance_bands,1)):
            dense(counter,product(keys,keys,DIRS),n)
            for a,b in product(keys,repeat=2):
                if a!=b:
                    d="up" if keys.index(a)<keys.index(b) else "down"
                    require(all(counter[a,b,k]==0 for k in DIRS if k!=d),
                            "reset quote band direction mismatch")
            for d in DIRS:
                require(sum(counter[a,b,d] for a,b in product(keys,repeat=2))==
                        sum(self.ratios[x,y] for x,y in product(DIRS,repeat=2) if (x,y)[axis]==d),
                        "reset quote ratio marginal mismatch")
            bands[name]={str(a):{str(b):{d:counter[a,b,d] for d in DIRS}
                                 for b in keys} for a in keys}
        return {"paired_resets":n,**timing,"price_endpoint_differences":moves,
                "bid_ask_top_class_pairs":{a:{b:self.classes[a,b] for b in classes} for a in classes},
                "relative_spread_imbalance_direction_pairs":{a:{b:self.ratios[a,b] for b in DIRS} for a in DIRS},
                "band_transitions":bands}


def best(states,tick,lot):
    require(set(states)==set(SIDES),"invalid reset quote sides")
    result={}
    for s in SIDES:
        values=states[s].levels
        require(bool(values),"empty reset quote side")
        price=(max if s=="bids" else min)(values)
        result[s]=(tick*price,lot*values[price])
    quotes.prices(result)
    return result


def reconcile_top(top,reference):
    expected={s:{"price":quotes.wire(top[s][0]),"quantity":quotes.wire(top[s][1])}
              for s in SIDES}
    require(expected==reference,"reset quote independent terminal endpoint mismatch")


class Support:
    def __init__(self):
        self.groups={}

    def add(self,old,new,before,first,last,after,n):
        key=(count_class(n),gaps.bucket(after-before))
        group=self.groups.get(key)
        if group is None:
            group=Group()
            group.add(old,new,before,first,last,after,n)
            self.groups[key]=group
        else:
            group.add(old,new,before,first,last,after,n)

    def report(self,paired,invalidations,intervals,recoveries):
        require(set(self.groups)<=set(product(COUNT_CLASSES,gaps.BOUNDS)),
                "reset quote group inventory mismatch")
        total=Group()
        cells=[]
        for cls,bound in product(COUNT_CLASSES,gaps.BOUNDS):
            g=self.groups.get((cls,bound))
            if g is None:
                continue
            r=g.report()
            require(r["paired_resets"]>0 and gaps.bucket(r["endpoint_gap_ns"]["minimum_ns"])==
                    gaps.bucket(r["endpoint_gap_ns"]["maximum_ns"])==bound,
                    "reset quote gap bucket mismatch")
            require(count_class(r["minimum_invalidations_per_pair"])==
                    count_class(r["maximum_invalidations_per_pair"])==cls,
                    "reset quote invalidation class mismatch")
            cells.append({"invalidation_count_class":cls,"gap_bucket_lower_bound_ns":bound,**r})
            total.merge(g)
        value=total.report()
        require(value["paired_resets"]==paired and value["recorded_invalidations"]==invalidations,
                "reset quote independent denominator mismatch")
        for k,ref in (("endpoint_gap_ns",intervals),("first_invalidation_to_snapshot_ns",recoveries)):
            r=value[k]
            require(all(r[a]==ref[b] for a,b in (("count","count"),("sum_ns","sum_ns"),
                ("zero_count","zero_count"),("minimum_ns","min_ns"),("maximum_ns","max_ns"))),
                "reset quote independent duration mismatch")
        return {"gap_bucket_lower_bounds_ns":list(gaps.BOUNDS),
                "invalidation_count_classes":list(COUNT_CLASSES),"all_paired_resets":value,
                "observed_joint_cells":cells,"unlisted_joint_cells_are_empty":True,
                **dict.fromkeys(CLAIMS,False)}
