"""Receipt-local admission, retry and observation support accounting.

Inputs are the normalized records and summaries from the existing selected
collection reviewer. No network access or additional source claims.
"""
from collections import Counter
import review_alpaca_observation as obs
import review_alpaca_reconnect as reconnect

require = obs.require
SCOPE = ("AAPL", "IBM")
RATE_FAILURES = ("limit", "slow_client")
OUTCOMES = ("admitted_first_attempt", "admitted_after_retry",
            "refused_without_attempt", "refused_terminal_attempt",
            "refused_exhausted_transient_budget")
SUPPORT = ("not_admitted", "no_rows", "partial_scope", "all_symbols")
STAGES = ("admission_failure", "stream_failure")
CLAIMS = (
    "retry_outcome_causally_attributed_to_delay",
    "rate_or_capacity_limit_mechanism_verified",
    "cross_collection_recovery_verified",
    "representative_admission_probability_estimated",
)


def dense(counter, keys):
    return {key: counter[key] for key in keys}


def distribution(values):
    values = sorted(values)
    return {"count": len(values),
            "minimum": values[0] if values else None,
            "maximum": values[-1] if values else None,
            "median_lower": values[(len(values)-1)//2] if values else None}


def attempt_outcome(failure):
    return "admitted" if failure is None else failure


def admission_class(startup):
    count = startup["attempt_count"]
    if startup["admitted"]:
        require(1 <= count <= 3, "invalid admitted attempt count")
        return OUTCOMES[0] if count == 1 else OUTCOMES[1]
    if not count:
        require(startup["terminal_failure"] in ("scope", "busy"),
                "invalid local refusal")
        return OUTCOMES[2]
    if startup["terminal_failure"] in reconnect.TRANSIENT:
        require(count == 3, "unexhausted transient admission")
        return OUTCOMES[4]
    return OUTCOMES[3]


def support_class(admitted, counts):
    if not admitted:
        require(not any(counts.values()), "refused epoch contains rows")
        return SUPPORT[0]
    if not any(counts.values()):
        return SUPPORT[1]
    return SUPPORT[3] if all(counts.values()) else SUPPORT[2]


def normalized_epoch(collection, epoch, mode, report, summary, startup):
    """Reconcile the already reviewed observation and startup trace."""
    admitted = report["observation_started_at"] is not None
    require(startup["admitted"] is admitted, "epoch admission mismatch")
    stop = summary["stop"]
    require(stop == report["stop"], "epoch stop mismatch")
    reason, failure = stop["reason"], stop.get("failure")
    require((reason == "admission_failure") == (not admitted),
            "epoch admission stop mismatch")
    require(startup["terminal_failure"] == (None if admitted else failure),
            "epoch terminal admission mismatch")
    count = obs.integer(summary["count"], 0, obs.MAX_TRADES)
    require(count == report["count"] == len(report["trades"]),
            "epoch observation inventory mismatch")
    counts = Counter(row["trade"]["symbol"] for row in report["trades"])
    require(set(counts) <= set(SCOPE) and set(summary["scopes"]) == set(SCOPE),
            "unexpected epoch symbol")
    counts = dense(counts, SCOPE)
    require(all(summary["scopes"][symbol]["count"] == n for symbol, n in counts.items()),
            "epoch symbol support mismatch")
    require(sum(counts.values()) == count, "epoch count mismatch")
    require(report["observed_all_symbols"] is all(counts.values()),
            "epoch symbol flag mismatch")
    subscription = obs.integer(report["subscription_elapsed_ns"], 0, obs.MAX_U64)
    observation = obs.integer(report["observation_elapsed_ns"], 0, obs.MAX_U64)
    elapsed = obs.integer(startup["elapsed_ns"], 0, subscription)
    attempts = startup["attempts"]
    require(len(attempts) == startup["attempt_count"] <= 3, "epoch attempt count mismatch")
    phases, failures = Counter(), Counter()
    for index, attempt in enumerate(attempts, 1):
        require(attempt["ordinal"] == index and attempt["phase"] in reconnect.PHASES,
                "epoch attempt identity mismatch")
        cause = attempt["failure"]
        require(cause is None or cause in obs.FAILURES, "unknown attempt outcome")
        phases[attempt["phase"]] += 1
        if cause is not None:
            failures[cause] += 1
        obs.integer(attempt["duration_ns"], 0, elapsed)
        if index == 1:
            require(attempt["preceding_attempt_end_to_start_ns"] is None,
                    "unexpected initial attempt delay")
        else:
            previous = attempts[index-2]
            delay = reconnect.RETRY_DELAYS[index-2]
            require(previous["failure"] in reconnect.TRANSIENT
                    and previous["configured_next_delay_seconds"] == delay,
                    "invalid receipt-local retry")
            obs.integer(attempt["preceding_attempt_end_to_start_ns"],
                        delay*obs.NS, elapsed)
        if index == len(attempts):
            require(attempt["configured_next_delay_seconds"] is None
                    and cause == startup["terminal_failure"],
                    "invalid final attempt")
    require(dict(phases) == startup["phase_counts"]
            and dict(failures) == startup["failure_counts"],
            "epoch attempt accounting mismatch")
    return {
        "collection": collection, "epoch": epoch, "mode": mode,
        "admitted": admitted, "admission_class": admission_class(startup),
        "startup_elapsed_ns": elapsed,
        "subscription_elapsed_ns": subscription,
        "subscription_outside_startup_ns": subscription-elapsed,
        "observation_elapsed_ns": observation,
        "connection_attempts": len(attempts),
        "attempts": [dict(attempt) for attempt in attempts],
        "stop": dict(stop), "recorded_rows_including_repeats": count,
        "recorded_symbol_counts": counts,
        "symbol_support": support_class(admitted, counts),
    }


class Coverage:
    def __init__(self):
        self.rows = []
        self.collections = 0

    def add_collection(self, ordinal, mode, reports):
        require(type(ordinal) is int and ordinal == self.collections+1
                and ordinal <= 4, "invalid coverage collection ordinal")
        require(mode in ("single", "reconnect"), "unknown coverage mode")
        require(1 <= len(reports) <= (1 if mode == "single" else reconnect.MAX_EPOCHS),
                "invalid coverage epoch inventory")
        rows = [normalized_epoch(ordinal, epoch, mode, *record)
                for epoch, record in enumerate(reports, 1)]
        self.rows.extend(rows)
        self.collections += 1

    def summarize(self):
        admissions, supports = Counter(), Counter()
        phases = {phase: Counter() for phase in reconnect.PHASES}
        failures = Counter()
        terminal = {stage: Counter() for stage in STAGES}
        modes = {mode: Counter() for mode in ("single", "reconnect")}
        retry = {delay: Counter() for delay in reconnect.RETRY_DELAYS}
        retry_excess = {delay: [] for delay in reconnect.RETRY_DELAYS}
        retry_pairs = Counter()
        symbol_epochs = Counter()
        per_symbol_rows = Counter()
        for row in self.rows:
            admissions[row["admission_class"]] += 1
            supports[row["symbol_support"]] += 1
            modes[row["mode"]][row["admission_class"]] += 1
            reason = row["stop"]["reason"]
            if reason in STAGES:
                terminal[reason][row["stop"]["failure"]] += 1
            for symbol, n in row["recorded_symbol_counts"].items():
                symbol_epochs[symbol] += int(n > 0)
                per_symbol_rows[symbol] += n
            attempts = row["attempts"]
            for attempt in attempts:
                cause = attempt["failure"]
                phases[attempt["phase"]][attempt_outcome(cause)] += 1
                if cause is not None:
                    failures[cause] += 1
            for previous, following in zip(attempts, attempts[1:]):
                delay = previous["configured_next_delay_seconds"]
                cause = previous["failure"]
                next_outcome = attempt_outcome(following["failure"])
                retry[delay][cause] += 1
                retry_pairs[(delay, cause, next_outcome)] += 1
                retry_excess[delay].append(
                    following["preceding_attempt_end_to_start_ns"]-delay*obs.NS)
        epochs = len(self.rows)
        admitted = sum(row["admitted"] for row in self.rows)
        attempts = sum(row["connection_attempts"] for row in self.rows)
        retries = sum(sum(counts.values()) for counts in retry.values())
        require(sum(admissions.values()) == sum(supports.values()) == epochs,
                "coverage epoch accounting mismatch")
        require(sum(admissions[key] for key in OUTCOMES[:2]) == admitted
                == sum(phases[phase]["admitted"] for phase in phases),
                "coverage admission accounting mismatch")
        require(sum(sum(counts.values()) for counts in phases.values()) == attempts
                == admitted+sum(failures.values()), "coverage attempt accounting mismatch")
        require(retries == attempts-sum(row["connection_attempts"] > 0 for row in self.rows),
                "coverage retry accounting mismatch")
        require(sum(retry_pairs.values()) == retries, "coverage retry pair mismatch")
        rate = {stage: dense(terminal[stage], RATE_FAILURES) for stage in STAGES}
        return {
            "epochs_by_selection": self.rows,
            "selected_epoch_count": epochs,
            "recorded_admitted_epochs": admitted,
            "recorded_connection_attempts": attempts,
            "admission_class_counts": dense(admissions, OUTCOMES),
            "admission_class_counts_by_mode": {
                mode: dense(counts, OUTCOMES) for mode, counts in modes.items()},
            "symbol_support_counts": dense(supports, SUPPORT),
            "epochs_with_rows_by_symbol": dense(symbol_epochs, SCOPE),
            "recorded_rows_by_symbol": dense(per_symbol_rows, SCOPE),
            "attempt_outcomes_by_phase": {
                phase: dense(counts, ("admitted", *obs.FAILURES)) for phase, counts in phases.items()},
            "recorded_attempt_failure_counts": dict(sorted(failures.items())),
            "terminal_failures_by_stage": {
                stage: dense(counts, obs.FAILURES) for stage, counts in terminal.items()},
            "rate_or_capacity_refusals_by_stage": rate,
            "recorded_retry_count": retries,
            "recorded_retry_causes_by_configured_delay": {
                str(delay): dense(counts, reconnect.TRANSIENT) for delay, counts in retry.items()},
            "retry_delay_excess_ns": {
                str(delay): distribution(values) for delay, values in retry_excess.items()},
            "receipt_local_retry_transitions": [
                {"configured_delay_seconds": delay, "prior_failure": cause,
                 "following_attempt_outcome": outcome, "count": count}
                for (delay, cause, outcome), count in sorted(retry_pairs.items())],
            "unobserved_admission_classes": [key for key in OUTCOMES if not admissions[key]],
            "unobserved_retry_causes_by_configured_delay": {
                str(delay): [cause for cause in reconnect.TRANSIENT if not counts[cause]]
                for delay, counts in retry.items()},
            "unobserved_rate_or_capacity_refusals": [
                {"stage": stage, "failure": cause} for stage in STAGES for cause in RATE_FAILURES
                if not rate[stage][cause]],
            "selection_is_execution_order": False,
            "retry_transitions_cross_collection_boundaries": False,
            **dict.fromkeys(CLAIMS, False),
        }
