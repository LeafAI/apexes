"""Reconcile selected observation budgets without treating absent windows as data.

Requested observation seconds are nominal limits, not wall-clock coverage or
a scheduling guarantee. Retain recorded elapsed time (including overshoot),
and distinguish admitted, refused and never-started epoch slots.
"""
from collections import Counter

import review_alpaca_observation as obs
import qualify_alpaca_collection as collection
import alpaca_campaign_admission as admission

require = obs.require
MODES = ("single", "reconnect")
STOPS = ("admission_failure", "stream_failure", "unexpected_eof", "duration_limit", "count_limit")
TIME_CLASSES = ("not_admitted", "below", "at", "above")
CAPACITY_CLASSES = ("not_admitted", "below", "at")
CLAIMS = (
    "requested_budget_is_observed_coverage",
    "unstarted_epoch_has_observed_zero_rows",
    "unadmitted_window_has_observed_zero_rows",
    "elapsed_overrun_proves_source_fault",
    "unused_row_capacity_proves_source_loss",
    "representative_arrival_rate_estimated",
)


def dense(counter, keys):
    require(set(counter) <= set(keys), "invalid budget category")
    return {k:counter[k] for k in keys}


def moments(values):
    require(all(type(v) is int and v >= 0 for v in values), "invalid budget magnitude")
    return {"count":len(values),"sum":sum(values),"sum_squared":sum(v*v for v in values),
            "minimum":min(values,default=None),"maximum":max(values,default=None)}


def normalized(ordinal, epoch, mode, requested, report, summary, startup):
    seconds, maximum = requested
    for key, value in (("requested_seconds",seconds),("requested_max_trades",maximum)):
        require(obs.integer(report[key],value,value) == obs.integer(summary[key],value,value),
                "selected observation budget mismatch")
    n = obs.integer(report["count"],0,maximum)
    elapsed = obs.integer(report["observation_elapsed_ns"],0,obs.MAX_U64)
    require(n == len(report["trades"]) == obs.integer(summary["count"],0,maximum)
            and elapsed == obs.integer(summary["observation_elapsed_ns"],0,obs.MAX_U64),
            "budget recorded observation mismatch")
    admitted = report["observation_started_at"] is not None
    require(startup["admitted"] is admitted and report["stop"] == summary["stop"],
            "budget admission boundary mismatch")
    reason = report["stop"]["reason"]
    require(reason in STOPS and admitted == (reason != "admission_failure"),
            "budget stop boundary mismatch")
    require((reason == "count_limit") == (n == maximum),
            "budget count-limit boundary mismatch")
    target = seconds*obs.NS
    if reason == "duration_limit":
        require(elapsed >= target, "budget duration-limit boundary mismatch")
    if not admitted:
        require(n == elapsed == 0, "refused budget contains observations")
    counts = Counter(row["trade"]["symbol"] for row in report["trades"])
    require(set(counts) <= set(admission.SCOPE)
            and all(counts[s] == summary["scopes"][s]["count"] for s in admission.SCOPE),
            "budget symbol inventory mismatch")
    positive = all(counts[s] > 0 for s in admission.SCOPE) and reason in ("duration_limit","count_limit")
    require(report["observed_all_symbols"] is all(counts[s] > 0 for s in admission.SCOPE),
            "budget symbol support mismatch")
    normal_key = ("recorded_normal_limit_and_all_symbols" if mode == "single" else "normal_limit_and_all_symbols")
    require(summary[normal_key] is positive, "budget positive observation mismatch")
    return {
        "collection":ordinal,"epoch":epoch,"mode":mode,"admitted":admitted,
        "stop":dict(report["stop"]),"symbol_support":admission.support_class(admitted,dense(counts,admission.SCOPE)),
        "positive_observation":positive,"requested_observation_ns":target,"requested_rows":maximum,
        "recorded_rows_including_repeats":n,"recorded_observation_ns":elapsed,
        "recorded_within_nominal_budget_ns":min(target,elapsed) if admitted else None,
        "unused_admitted_nominal_budget_ns":max(0,target-elapsed) if admitted else None,
        "recorded_over_nominal_budget_ns":max(0,elapsed-target) if admitted else None,
        "unused_admitted_row_capacity":maximum-n if admitted else None,
        "elapsed_class":("not_admitted" if not admitted else "below" if elapsed<target else
                         "at" if elapsed==target else "above"),
        "row_capacity_class":("not_admitted" if not admitted else "at" if n==maximum else "below"),
        "recorded_symbol_counts":dense(counts,admission.SCOPE),
    }


def epoch_support(rows):
    admitted = [r for r in rows if r["admitted"]]
    refused = [r for r in rows if not r["admitted"]]
    requested = sum(r["requested_observation_ns"] for r in rows)
    row_limit = sum(r["requested_rows"] for r in rows)
    recorded = moments([r["recorded_observation_ns"] for r in admitted])
    within = moments([r["recorded_within_nominal_budget_ns"] for r in admitted])
    unused = moments([r["unused_admitted_nominal_budget_ns"] for r in admitted])
    over = moments([r["recorded_over_nominal_budget_ns"] for r in admitted])
    used_rows = moments([r["recorded_rows_including_repeats"] for r in admitted])
    unused_rows = moments([r["unused_admitted_row_capacity"] for r in admitted])
    refusal_ns = sum(r["requested_observation_ns"] for r in refused)
    refusal_rows = sum(r["requested_rows"] for r in refused)
    require(recorded["sum"] == within["sum"]+over["sum"]
            and requested == within["sum"]+unused["sum"]+refusal_ns
            and row_limit == used_rows["sum"]+unused_rows["sum"]+refusal_rows,
            "budget partition mismatch")
    return {
        "recorded_epochs":len(rows),"recorded_admitted_epochs":len(admitted),
        "recorded_refused_epochs":len(refused),
        "positive_observations":sum(r["positive_observation"] for r in rows),
        "requested_observation_ns":requested,"requested_rows":row_limit,
        "recorded_observation_ns":recorded,"recorded_within_nominal_budget_ns":within,
        "unused_admitted_nominal_budget_ns":unused,"recorded_over_nominal_budget_ns":over,
        "recorded_rows_including_repeats":used_rows,"unused_admitted_row_capacity":unused_rows,
        "refused_nominal_budget_ns":refusal_ns,"refused_row_capacity":refusal_rows,
        "elapsed_class_counts":dense(Counter(r["elapsed_class"] for r in rows),TIME_CLASSES),
        "row_capacity_class_counts":dense(Counter(r["row_capacity_class"] for r in rows),CAPACITY_CLASSES),
        "joint_budget_classes":{a:dense(Counter(r["row_capacity_class"] for r in rows if r["elapsed_class"]==a),
                                       CAPACITY_CLASSES) for a in TIME_CLASSES},
        "recorded_symbol_counts":{s:sum(r["recorded_symbol_counts"][s] for r in rows) for s in admission.SCOPE},
    }


def reserved(rows, slots):
    support = epoch_support(rows)
    missing = sum(r["unstarted_epochs"] for r in slots)
    ns = sum(r["unstarted_nominal_budget_ns"] for r in slots)
    capacity = sum(r["unstarted_row_capacity"] for r in slots)
    require(sum(r["reserved_epochs"] for r in slots) == len(rows)+missing
            and sum(r["reserved_nominal_budget_ns"] for r in slots) == support["requested_observation_ns"]+ns
            and sum(r["reserved_row_capacity"] for r in slots) == support["requested_rows"]+capacity,
            "reserved budget partition mismatch")
    return {"reserved_epochs":len(rows)+missing,"unstarted_epochs":missing,
            "reserved_nominal_budget_ns":support["requested_observation_ns"]+ns,
            "unstarted_nominal_budget_ns":ns,
            "reserved_row_capacity":support["requested_rows"]+capacity,
            "unstarted_row_capacity":capacity, "recorded_epoch_support":support}


class Coverage:
    def __init__(self):
        self.rows = []
        self.collections = []

    def add_collection(self, ordinal, marker, reports):
        require(type(ordinal) is int and ordinal == len(self.collections)+1 and ordinal <= 4,
                "invalid budget collection ordinal")
        mode = marker["mode"]
        seconds, count = marker["requested_seconds"],marker["requested_max_trades"]
        maximum = marker["max_epochs"]
        collection.config(mode,seconds,count,maximum)
        slots = maximum or 1
        require(1 <= len(reports) <= slots, "invalid budget epoch inventory")
        rows = [normalized(ordinal,i,mode,(seconds,count),*record)
                for i,record in enumerate(reports,1)]
        missing = slots-len(rows)
        slot = {"collection":ordinal,"mode":mode,"reserved_epochs":slots,
                "unstarted_epochs":missing,"reserved_nominal_budget_ns":slots*seconds*obs.NS,
                "unstarted_nominal_budget_ns":missing*seconds*obs.NS,
                "reserved_row_capacity":slots*count,"unstarted_row_capacity":missing*count}
        # Verify before committing this bounded collection.
        reserved(rows,[slot])
        self.collections.append(slot)
        self.rows.extend(rows)

    def report(self, admission_ref, cadence_ref, collections_ref, requested_seconds,
               requested_rows, stops):
        total = reserved(self.rows,self.collections)
        support = total["recorded_epoch_support"]
        require(total["reserved_nominal_budget_ns"] == requested_seconds*obs.NS
                and total["reserved_row_capacity"] == requested_rows,
                "budget independent reserved capacity mismatch")
        require(support["recorded_epochs"] == admission_ref["selected_epoch_count"]
                == cadence_ref["all_rows"]["epochs"]
                and support["recorded_admitted_epochs"] == admission_ref["recorded_admitted_epochs"]
                and support["recorded_rows_including_repeats"]["sum"]
                    == cadence_ref["all_rows"]["recorded_rows_including_repeats"]
                and support["recorded_observation_ns"]["sum"] == cadence_ref["all_rows"]["sum_observation_duration_ns"]
                and support["recorded_symbol_counts"] == admission_ref["recorded_rows_by_symbol"],
                "budget independent epoch support mismatch")
        require(len(self.rows) == len(admission_ref["epochs_by_selection"])
                == len(cadence_ref["epochs_by_selection"]), "budget independent epoch inventory mismatch")
        for row,a,c in zip(self.rows,admission_ref["epochs_by_selection"],cadence_ref["epochs_by_selection"]):
            for key in ("collection","epoch","mode"):
                require(row[key] == a[key] == c[key], "budget independent epoch ordinal mismatch")
            require(row["admitted"] is a["admitted"] is c["recorded_admitted"]
                    and row["stop"] == a["stop"] and row["symbol_support"] == a["symbol_support"]
                    and row["recorded_symbol_counts"] == a["recorded_symbol_counts"]
                    and row["recorded_rows_including_repeats"] == a["recorded_rows_including_repeats"]
                        == c["all_rows"]["recorded_rows_including_repeats"]
                    and row["recorded_observation_ns"] == a["observation_elapsed_ns"] == c["observation_elapsed_ns"],
                    "budget independent epoch boundary mismatch")
        require(dict(Counter(r["stop"]["reason"] for r in self.rows)) == stops,
                "budget independent stop mismatch")
        require(len(self.collections) == len(collections_ref), "budget collection inventory mismatch")
        by_collection = []
        for slot,ref in zip(self.collections,collections_ref):
            selected = [r for r in self.rows if r["collection"] == slot["collection"]]
            record = reserved(selected,[slot])
            sub = record["recorded_epoch_support"]
            require(slot["collection"] == ref["ordinal"] and slot["mode"] == ref["mode"]
                    and sub["recorded_epochs"] == ref["recorded_epoch_count"]
                    and sub["recorded_admitted_epochs"] == ref["recorded_admitted_epochs"]
                    and sub["recorded_rows_including_repeats"]["sum"] == ref["recorded_rows_including_repeats"]
                    and sub["recorded_symbol_counts"] == ref["recorded_symbol_counts"],
                    "budget independent collection mismatch")
            by_collection.append({"collection":slot["collection"],"mode":slot["mode"],**record})
        return {
            "all_selected_collections":total,
            "collections_by_selection":by_collection,
            "epochs_by_selection":self.rows,
            "by_mode":{m:reserved([r for r in self.rows if r["mode"] == m],
                                  [r for r in self.collections if r["mode"] == m]) for m in MODES},
            "by_stop_reason":{reason:epoch_support([r for r in self.rows if r["stop"]["reason"] == reason])
                              for reason in STOPS},
            "by_symbol_support":{name:epoch_support([r for r in self.rows if r["symbol_support"] == name])
                                 for name in admission.SUPPORT},
            **dict.fromkeys(CLAIMS,False),
        }
