"""Fixed relative-spread bands and endpoint comparisons for retained quotes.

Relative spread is 2*(ask-bid)/(ask+bid), in basis points. Never sum
arbitrary ratio denominators or infer liquidity between observations.
"""
from collections import Counter
from itertools import product

import depth_quote_gap_support as gaps
import depth_quote_imbalance_gap_support as imbalance
import depth_quote_transitions as quotes

require = quotes.require
DIRECTIONS = quotes.DIRECTIONS
BOUNDS = (0,1,5,10,25,100)
CLAIMS = ("time_weighted_relative_spread_estimated",
          "unobserved_quote_path_inferred",
          "relative_spread_predicts_execution_cost",
          "cross_market_relative_spread_aggregated")


def components(top):
    p = quotes.prices(top)
    return p["spread"]*20000,p["doubled_midpoint"]


def band(top):
    num,den = components(top)
    return max(b for b in BOUNDS if num>=b*den)


def shift(old,new):
    a,b = components(old)
    c,d = components(new)
    return quotes.direction(c*b-a*d)


def counts(counter,keys,n):
    return imbalance.dense(counter,tuple(keys),n)


class GapMoments:
    def __init__(self):
        self.count=self.total=self.squares=self.zeros=0
        self.minimum=self.maximum=None

    def add(self,gap):
        gaps.bucket(gap)
        self.count+=1
        self.total+=gap
        self.squares+=gap*gap
        self.zeros+=int(gap==0)
        self.minimum=gap if self.minimum is None else min(self.minimum,gap)
        self.maximum=gap if self.maximum is None else max(self.maximum,gap)

    def merge(self,other):
        self.count+=other.count
        self.total+=other.total
        self.squares+=other.squares
        self.zeros+=other.zeros
        if other.count:
            self.minimum=other.minimum if self.minimum is None else min(self.minimum,other.minimum)
            self.maximum=other.maximum if self.maximum is None else max(self.maximum,other.maximum)

    def report(self,n):
        require(all(type(v) is int and v>=0 for v in
                    (self.count,self.total,self.squares,self.zeros)) and self.count==n,
                "relative spread gap inventory mismatch")
        require(self.zeros<=n,"relative spread gap zero mismatch")
        if n:
            require(type(self.minimum) is int and type(self.maximum) is int
                    and 0<=self.minimum<=self.maximum<=gaps.MAX_GAP
                    and n*self.minimum<=self.total<=n*self.maximum
                    and n*self.minimum**2<=self.squares<=n*self.maximum**2
                    and self.total**2<=n*self.squares
                    and self.squares<=self.maximum*self.total
                    and (self.minimum==0)==(self.zeros>0)
                    and (self.maximum==0)==(self.zeros==n),
                    "relative spread gap moments mismatch")
        else:
            require(self.minimum is self.maximum is None and
                    self.total==self.squares==self.zeros==0,"invented empty relative spread gap")
        return {"count":n,"sum_ns":self.total,"sum_squared_ns2":self.squares,
                "zero_count":self.zeros,"minimum_ns":self.minimum,"maximum_ns":self.maximum}


class Inventory:
    def __init__(self):
        self.observed=Counter()
        self.first=self.last=None

    def add(self,top):
        b=band(top)
        self.observed[b]+=1
        if self.first is None:
            self.first=b
        self.last=b


class Endpoints:
    def __init__(self):
        self.observed,self.first,self.last=Counter(),Counter(),Counter()
        self.segments=0

    def add(self,segment,n,final_top):
        counts(segment.observed,BOUNDS,n)
        require(n>=2 and segment.first in BOUNDS and segment.last==band(final_top)
                and segment.observed[segment.first]>0 and segment.observed[segment.last]>0
                and (segment.first!=segment.last or segment.observed[segment.first]>=2),
                "relative spread endpoint mismatch")
        self.observed.update(segment.observed)
        self.first[segment.first]+=1
        self.last[segment.last]+=1
        self.segments+=1

    def report(self,total,first,segments,transitions):
        require(self.segments==segments,"relative spread segment count mismatch")
        observed=counts(self.observed,BOUNDS,segments+transitions)
        initial=counts(self.first,BOUNDS,segments)
        final=counts(self.last,BOUNDS,segments)
        for b in BOUNDS:
            key=str(b)
            require(total["before_band_counts"][key]+final[b]==observed[b]
                    and total["after_band_counts"][key]+initial[b]==observed[b]
                    and first["before_band_counts"][key]==initial[b],
                    "relative spread observation marginal mismatch")
        return {"segments":segments,"observations":segments+transitions,
                **{key:{str(b):v[b] for b in BOUNDS} for key,v in
                   (("observed_band_counts",observed),("snapshot_band_counts",initial),
                    ("terminal_band_counts",final))}}


class Group:
    def __init__(self):
        self.bands=Counter()
        self.joint=Counter()
        self.gaps={d:GapMoments() for d in DIRECTIONS}
        self.total=GapMoments()

    def add(self,gap,old,new):
        p,q=quotes.prices(old),quotes.prices(new)
        a,b=band(old),band(new)
        relative=shift(old,new)
        absolute=quotes.direction(q["spread"]-p["spread"])
        midpoint=quotes.direction(q["doubled_midpoint"]-p["doubled_midpoint"])
        im=imbalance.shift(old,new)
        self.bands[a,b,relative]+=1
        self.joint[absolute,midpoint,im,relative]+=1
        self.gaps[relative].add(gap)
        self.total.add(gap)

    def merge(self,other):
        self.bands.update(other.bands)
        self.joint.update(other.joint)
        for d in DIRECTIONS:
            self.gaps[d].merge(other.gaps[d])
        self.total.merge(other.total)

    def report(self,price_ref,imbalance_ref):
        n=price_ref["observation_gaps"]["count"]
        require(n==imbalance_ref["transitions"],"relative spread reference count mismatch")
        counts(self.bands,product(BOUNDS,BOUNDS,DIRECTIONS),n)
        counts(self.joint,product(DIRECTIONS,repeat=4),n)
        for a,b in product(BOUNDS,repeat=2):
            if a!=b:
                d="up" if a<b else "down"
                require(all(self.bands[a,b,k]==0 for k in DIRECTIONS if k!=d),
                        "relative spread band direction mismatch")
        for a,m,i,r in product(DIRECTIONS,repeat=4):
            # Increasing numerator and decreasing denominator forces increase;
            # equal direction on both may give any relative direction.
            if a!=m:
                d="up" if DIRECTIONS.index(a)>DIRECTIONS.index(m) else "down"
                require(r==d or self.joint[a,m,i,r]==0,"relative spread ratio direction mismatch")
            elif a==m=="equal":
                require(r=="equal" or self.joint[a,m,i,r]==0,"relative spread unchanged ratio mismatch")
        for i in DIRECTIONS:
            ref=imbalance_ref["price_movements_by_imbalance_direction"][i]
            for d in DIRECTIONS:
                require(sum(self.joint[d,m,i,r] for m,r in product(DIRECTIONS,repeat=2))
                        ==ref["spread"]["direction_counts"][d]
                        and sum(self.joint[a,d,i,r] for a,r in product(DIRECTIONS,repeat=2))
                        ==ref["doubled_midpoint"]["direction_counts"][d],
                        "relative spread independent conditional projection mismatch")
        dirs={d:sum(self.bands[a,b,d] for a,b in product(BOUNDS,repeat=2)) for d in DIRECTIONS}
        by_dir={}
        combined=GapMoments()
        for d in DIRECTIONS:
            require(dirs[d]==sum(self.joint[a,m,i,d] for a,m,i in product(DIRECTIONS,repeat=3)),
                    "relative spread direction marginal mismatch")
            by_dir[d]=self.gaps[d].report(dirs[d])
            combined.merge(self.gaps[d])
        total=self.total.report(n)
        require(total==combined.report(n) and
                {k:v for k,v in total.items() if k!="sum_squared_ns2"}==price_ref["observation_gaps"],
                "relative spread gap reconciliation mismatch")
        return {"transitions":n,"direction_counts":dirs,
                "before_band_counts":{str(a):sum(self.bands[a,b,d] for b,d in product(BOUNDS,DIRECTIONS)) for a in BOUNDS},
                "after_band_counts":{str(b):sum(self.bands[a,b,d] for a,d in product(BOUNDS,DIRECTIONS)) for b in BOUNDS},
                "band_transition_counts":{str(a):{str(b):sum(self.bands[a,b,d] for d in DIRECTIONS)
                                                for b in BOUNDS} for a in BOUNDS},
                "within_band_direction_counts":{str(a):{d:self.bands[a,a,d] for d in DIRECTIONS} for a in BOUNDS},
                "direction_by_absolute_spread_midpoint_and_imbalance":{a:{m:{i:{r:self.joint[a,m,i,r]
                    for r in DIRECTIONS} for i in DIRECTIONS} for m in DIRECTIONS} for a in DIRECTIONS},
                "observation_gaps":total,"observation_gaps_by_relative_direction":by_dir}


class Support:
    def __init__(self):
        self.groups={(k,b):Group() for k,b in product(gaps.KINDS,gaps.BOUNDS)}

    def add(self,kind,gap,old,new):
        require(kind in gaps.KINDS,"invalid relative spread transition kind")
        self.groups[kind,gaps.bucket(gap)].add(gap,old,new)

    def report(self,price,im,endpoints,segments,transitions):
        require(price["gap_bucket_lower_bounds_ns"]==im["gap_bucket_lower_bounds_ns"]==list(gaps.BOUNDS),
                "relative spread gap bounds mismatch")
        whole=Group()
        by_kind={}
        cross={}
        buckets={b:Group() for b in gaps.BOUNDS}
        for kind in gaps.KINDS:
            subtotal=Group()
            cells={}
            for b in gaps.BOUNDS:
                group=self.groups[kind,b]
                key=str(b)
                cells[key]=group.report(price["by_transition_kind_and_gap_bucket"][kind][key],
                                        im["by_transition_kind_and_gap_bucket"][kind][key])
                subtotal.merge(group)
                buckets[b].merge(group)
            by_kind[kind]=subtotal.report(price["by_transition_kind"][kind],im["by_transition_kind"][kind])
            cross[kind]=cells
            whole.merge(subtotal)
        total=whole.report(price["all_within_segment"],im["all_within_segment"])
        require(total["transitions"]==transitions and by_kind[gaps.KINDS[0]]["transitions"]==segments,
                "relative spread transition inventory mismatch")
        return {"relative_spread_bps_band_lower_bounds":list(BOUNDS),
                "band_lower_bounds_inclusive":True,"gap_bucket_lower_bounds_ns":list(gaps.BOUNDS),
                "observation_inventory":endpoints.report(total,by_kind[gaps.KINDS[0]],segments,transitions),
                "all_within_segment":total,"by_transition_kind":by_kind,
                "by_gap_bucket":{str(b):g.report(price["by_gap_bucket"][str(b)],im["by_gap_bucket"][str(b)])
                                 for b,g in buckets.items()},
                "by_transition_kind_and_gap_bucket":cross,"reset_boundaries_excluded":True,
                **dict.fromkeys(CLAIMS,False)}
