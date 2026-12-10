#!/usr/bin/env python3
"""Independently review paired redacted F04.03 receipts without account access.

A receipt is a claim by the selected runtime, not a signed exchange payload.
This reviewer recomputes joint callback completeness from retained fields,
checks explicit time/scope/exit bindings, and retains negative qualifications.
"""
import argparse
import calendar
from contextlib import ExitStack
from datetime import datetime
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re
import sys

import canary_audit as audit

require = audit.require
MAX_SELECTION = 8192
MAX_RECEIPT = 64 * 1024
MAX_RULE_RESPONSE = 8 * 1024 * 1024
SECOND = 1_000_000_000
PRODUCTS = ("Spot", "Perpetual")
LIMITS = ("actual_production_session_qualified", "local_ledger_reconciled_to_venue",
          "historical_archive_authenticated", "trading_authorization")
SELECTION_FIELDS = {"instrument", "order_quantity", "funding_boundary_quantity"}
INSTRUMENT_FIELDS = {"symbol", "market_type", "venue", "asset_class", "base_currency",
                     "quote_currency", "tick_size", "lot_size", "multiplier"}
REPORT_FIELDS = {"schema_version", "symbol", "asset_class", "started_at", "finished_at",
                 "fee_refresh", "wallet_refresh", "position_risk_refresh", "market_events",
                 "valid_top_of_book_seen", "best_joint_callback",
                 "complete_selected_source_observation", "termination", *LIMITS}
CALLBACK_FIELDS = {
    "decision_at", "wallet_transport", "commission_transport", "isolated_managed_gate_running",
    "wallet_context_available", "position_risk_context_available", "fee_observed_at",
    "depth_sequence", "depth_observed_at", "depth_integrity", "depth_source",
    "buy_cost_available", "sell_cost_available", "funding_received_at",
    "funding_payload_sha256", "funding_boundary", "long_funding_scenario_available",
    "short_funding_scenario_available",
}
TERMINATIONS = {"refresh_timeout", "market_timeout", "market_subscription_unavailable",
                "market_stream_ended", "invalid_market_event_scope_or_time", "event_capacity",
                "selected_sources_observed"}
OUTCOMES = {"pending", "succeeded", "not_found", "failed", "cancelled"}
DEPTH_SOURCES = {"BinanceBarterSynchronizedL2": {"snapshot_only", "contiguous"},
                 "BinanceNativeRangeL2": {"snapshot_only", "verified_ranges"}}


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def fields(value, expected):
    require(type(value) is dict and set(value) == expected, "unexpected evidence fields")
    return value


def boolean(value):
    require(type(value) is bool, "expected boolean evidence")
    return value


def integer(value, low, high):
    require(type(value) is int and low <= value <= high, "invalid evidence integer")
    return value


def time_ns(value):
    """Parse native UTC timestamp with exact nanosecond precision."""
    require(type(value) is str, "expected UTC timestamp")
    match = re.fullmatch(r"([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})(?:\.([0-9]{1,9}))?Z", value)
    require(match is not None, "invalid UTC timestamp")
    dt = datetime.strptime(match[1], "%Y-%m-%dT%H:%M:%S")
    return calendar.timegm(dt.utctimetuple()) * SECOND + int((match[2] or "").ljust(9, "0"))


def decimal(value):
    # Match the documented exact positive decimal-string selection, not JSON
    # floats or approximate scientific notation. Enforce Rust Decimal capacity.
    require(type(value) is str and re.fullmatch(r"[0-9]+(?:\.[0-9]{1,28})?", value)
            and len(value) <= 60, "invalid exact decimal selection")
    whole, _, fraction = value.partition(".")
    coefficient = int(whole + fraction)
    require(0 < coefficient <= (1 << 96) - 1, "decimal selection outside capacity")
    return Decimal(value)


def asset(value):
    require(type(value) is str and re.fullmatch(r"[A-Z0-9]{1,32}", value),
            "invalid selected asset")
    return value


def selection(raw, product):
    value = fields(audit.parse(raw, MAX_SELECTION), SELECTION_FIELDS)
    i = fields(value["instrument"], INSTRUMENT_FIELDS)
    require(product in PRODUCTS and i["asset_class"] == product and i["venue"] == "Binance"
            and i["market_type"] == "Crypto", "incorrect selected product/venue")
    base, quote = asset(i["base_currency"]), asset(i["quote_currency"])
    require(base != quote and i["symbol"] == base + quote and len(i["symbol"]) <= 32,
            "incorrect native symbol identity")
    require(decimal(i["multiplier"]) == 1, "unsupported instrument multiplier")
    decimal(i["tick_size"])
    lot, qty = decimal(i["lot_size"]), decimal(value["order_quantity"])
    # Integer rational arithmetic avoids ambient Decimal context rounding.
    qn, qd = qty.as_integer_ratio()
    ln, ld = lot.as_integer_ratio()
    require((qn * ld) % (qd * ln) == 0, "quantity is not on selected lot grid")
    if product == "Spot":
        require(value["funding_boundary_quantity"] is None, "Spot funding selection forbidden")
    else:
        require(quote in ("USDT", "USDC"), "unsupported USD-M quote")
        decimal(value["funding_boundary_quantity"])
    return i["symbol"]


def optional_time(value):
    return None if value is None else time_ns(value)


def age_ok(value, decision, maximum):
    return value is not None and 0 <= decision - value <= maximum


CAPITAL_FIELDS = {"kind", "wallet_requested_at", "wallet_received_at",
                  "local_ledger_available", "local_reservations_available",
                  "local_allocations_qualified"}


def capital_view(value, product, decision, wallet_available, started):
    if value is None:
        return False
    view = fields(value, CAPITAL_FIELDS)
    require(view["kind"] == ("spot_venue_only" if product == "Spot"
                             else "usdm_margin_venue_only"),
            "capital view product mismatch")
    require(wallet_available, "capital view without wallet context")
    require(all(view[k] is False for k in ("local_ledger_available",
                                          "local_reservations_available",
                                          "local_allocations_qualified")),
            "isolated capital view overclaims local qualification")
    requested, received = (time_ns(view[k]) for k in
                           ("wallet_requested_at", "wallet_received_at"))
    require(started <= requested <= received <= decision
            and received - requested <= 5 * SECOND
            and decision - requested <= 30 * SECOND,
            "capital wallet request/observation outside qualified interval")
    return True


# Schema 3 retains redacted evidence for independent interval consistency.
# These are runtime-reported timestamps/counters, not authenticated traffic.
INTERVAL_FIELDS = {"requested_at", "received_at"}
TRANSPORT_FIELDS = {"outcome", "started_at", "completed_at", "sampled_at",
                    "age_ms", "elapsed_ms"}
WINDOW_FIELDS = {"wallet_transport_interval", "commission_transport_interval",
                 "wallet_response_interval", "position_risk_response_interval"}
TRANSPORT_MAX_AGE = 30 * SECOND
MILLISECOND = 1_000_000


def response_interval(value, available, started, decision):
    require((value is not None) is available, "response interval availability mismatch")
    if value is None:
        return None
    value = fields(value, INTERVAL_FIELDS)
    requested, received = (time_ns(value[k]) for k in ("requested_at", "received_at"))
    require(started <= requested <= received <= decision
            and received - requested <= 5 * SECOND
            and decision - requested <= 30 * SECOND,
            "response interval outside selected acquisition window")
    return requested, received


def transport_interval(value, outcome, source, started, decision):
    require((value is None) == (outcome is None), "transport interval availability mismatch")
    if value is None:
        return
    row = fields(value, TRANSPORT_FIELDS)
    require(row["outcome"] == outcome, "transport interval outcome mismatch")
    begin, sample = (time_ns(row[k]) for k in ("started_at", "sampled_at"))
    end = optional_time(row["completed_at"])
    require(started <= begin <= sample <= decision, "transport sample outside selected run")
    require((end is None) == (outcome == "pending"), "transport completion mismatch")
    if end is not None:
        require(begin <= end <= sample, "reversed transport completion")
    anchor = begin if end is None else end
    elapsed_anchor = sample if end is None else end
    age = integer(row["age_ms"], 0, 30_000)
    elapsed = integer(row["elapsed_ms"], 0, (1 << 64) - 1)
    require(age >= (sample - anchor) // MILLISECOND
            and elapsed >= (elapsed_anchor - begin) // MILLISECOND
            and age * MILLISECOND + decision - sample <= TRANSPORT_MAX_AGE
            and decision - anchor <= TRANSPORT_MAX_AGE,
            "inconsistent or stale transport timing")
    if outcome == "succeeded":
        require(source is not None and begin <= source[0] <= source[1] <= end,
                "successful transport lacks matching source interval")


def acquisition_windows(c, product, started, decision, fee):
    wallet = response_interval(c["wallet_response_interval"],
                               c["wallet_context_available"], started, decision)
    if c["capital_view"] is not None:
        view = c["capital_view"]
        require(wallet == (time_ns(view["wallet_requested_at"]), time_ns(view["wallet_received_at"])),
                "wallet interval contradicts capital view")
    risk = c["position_risk_context_available"]
    response_interval(c["position_risk_response_interval"], risk is True, started, decision)
    require(product != "Spot" or c["position_risk_response_interval"] is None,
            "Spot position-risk interval forbidden")
    transport_interval(c["wallet_transport_interval"], c["wallet_transport"],
                       wallet, started, decision)
    transport_interval(c["commission_transport_interval"], c["commission_transport"],
                       None if fee is None else (fee, fee), started, decision)
    for key in ("fee_observed_at", "depth_observed_at", "funding_received_at"):
        value = optional_time(c[key])
        require(value is None or started <= value <= decision,
                "source predates selected run or follows decision")

def callback(value, product, started, finished, schema=1):
    c = fields(value, CALLBACK_FIELDS | ({"capital_view"} if schema >= 2 else set())
               | (WINDOW_FIELDS if schema == 3 else set()))
    decision = time_ns(c["decision_at"])
    require(started <= decision <= finished, "callback outside selected run")
    for key in ("wallet_transport", "commission_transport"):
        require(c[key] is None or (type(c[key]) is str and c[key] in OUTCOMES),
                "unknown transport outcome")
    for key in ("isolated_managed_gate_running", "wallet_context_available",
                "buy_cost_available", "sell_cost_available"):
        boolean(c[key])
    capital_complete = (capital_view(c["capital_view"], product, decision,
                                     c["wallet_context_available"], started)
                        if schema >= 2 else True)
    fee = optional_time(c["fee_observed_at"])
    if fee is not None:
        require(age_ok(fee, decision, 300 * SECOND), "stale/future fee evidence")
    depth_keys = ("depth_sequence", "depth_observed_at", "depth_integrity", "depth_source")
    depth = [c[key] for key in depth_keys]
    if any(value is not None for value in depth):
        require(all(value is not None for value in depth), "partial depth identity")
        integer(c["depth_sequence"], 1, (1 << 64) - 1)
        source, integrity = c["depth_source"], c["depth_integrity"]
        require(type(source) is str and source in DEPTH_SOURCES
                and type(integrity) is str and integrity in DEPTH_SOURCES[source],
                "unsupported depth source/integrity")
        require(product == "Spot" or source == "BinanceBarterSynchronizedL2",
                "cross-product depth source")
        require(age_ok(time_ns(c["depth_observed_at"]), decision, SECOND),
                "stale/future depth evidence")
    if c["buy_cost_available"] or c["sell_cost_available"]:
        # Native estimates can use a fresh validated snapshot, but only
        # synchronized depth qualifies the joint callback below.
        require(fee is not None and all(value is not None for value in depth),
                "cost claim lacks fee/validated depth")
    funding_keys = ("funding_received_at", "funding_payload_sha256", "funding_boundary")
    scenario_keys = ("position_risk_context_available", "long_funding_scenario_available",
                     "short_funding_scenario_available")
    if product == "Spot":
        require(all(c[k] is None for k in (*funding_keys, *scenario_keys)),
                "Spot receipt claims USD-M evidence")
        funding_complete = True
    else:
        for key in scenario_keys:
            boolean(c[key])
        funding = [c[k] for k in funding_keys]
        if any(value is not None for value in funding):
            require(all(value is not None for value in funding), "partial funding identity")
            require(age_ok(time_ns(c["funding_received_at"]), decision, 5 * SECOND)
                    and decision < time_ns(c["funding_boundary"]),
                    "stale/future funding or elapsed boundary")
            audit.sha(c["funding_payload_sha256"])
        if c["long_funding_scenario_available"] or c["short_funding_scenario_available"]:
            require(all(value is not None for value in funding)
                    and c["buy_cost_available"] and c["sell_cost_available"],
                    "funding scenario lacks source evidence")
        funding_complete = (c["position_risk_context_available"]
                            and all(value is not None for value in funding)
                            and c["long_funding_scenario_available"]
                            and c["short_funding_scenario_available"])
    if schema == 3:
        acquisition_windows(c, product, started, decision, fee)
    return (c["isolated_managed_gate_running"] and c["wallet_context_available"]
            and capital_complete
            and c["wallet_transport"] == "succeeded"
            and c["commission_transport"] == "succeeded"
            and fee is not None and c["depth_integrity"] in ("contiguous", "verified_ranges")
            and c["buy_cost_available"] and c["sell_cost_available"] and funding_complete)


RULE_FIELDS = {"source", "symbol", "asset_class", "base_currency", "quote_currency",
               "requested_at", "received_at", "payload_sha256", "price_tick",
               "quantity_step", "min_quantity", "max_quantity"}
RULE_SOURCES = {"Spot": "https://api.binance.com/api/v3/exchangeInfo",
                "Perpetual": "https://fapi.binance.com/fapi/v1/exchangeInfo"}


def parse_rule_response(raw):
    # Other exchangeInfo fields may contain JSON fractions; preserve their
    # types without letting them masquerade as exact required wire strings.
    require(0 < len(raw) <= MAX_RULE_RESPONSE, "invalid public rule response size")

    def unique(pairs):
        result = {}
        for key, value in pairs:
            require(key not in result, "duplicate public rule JSON key")
            result[key] = value
        return result

    def invalid(_):
        raise ValueError("nonfinite public rule JSON number")

    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique,
                      parse_float=Decimal, parse_constant=invalid)


def grid_aligned(value, step):
    vn, vd = value.as_integer_ratio()
    sn, sd = step.as_integer_ratio()
    return (vn * sd) % (vd * sn) == 0


def review_current_rules(product, selection_raw, raw, evidence, started, finished):
    """Independent exact-byte comparison, not independent exchange authentication."""
    e = fields(evidence, RULE_FIELDS)
    selected = audit.parse(selection_raw, MAX_SELECTION)
    i = selected["instrument"]
    require(e["source"] == RULE_SOURCES[product]
            and e["asset_class"] == product and e["symbol"] == i["symbol"]
            and e["base_currency"] == i["base_currency"]
            and e["quote_currency"] == i["quote_currency"]
            and e["payload_sha256"] == digest(raw), "current rule scope or digest mismatch")
    requested, received = time_ns(e["requested_at"]), time_ns(e["received_at"])
    require(requested <= received <= started <= finished
            and received - requested <= 10 * SECOND
            and finished - requested <= 60 * SECOND,
            "current rule response outside observation time bound")
    info = parse_rule_response(raw)
    require(type(info) is dict and type(info.get("symbols")) is list
            and 0 < len(info["symbols"]) <= 10_000
            and all(type(row) is dict for row in info["symbols"]),
            "malformed current rule response")
    matches = [row for row in info["symbols"] if row.get("symbol") == i["symbol"]]
    require(len(matches) == 1, "selected current rule row missing or duplicated")
    row = matches[0]
    require(row.get("baseAsset") == i["base_currency"]
            and row.get("quoteAsset") == i["quote_currency"]
            and row.get("status") == "TRADING", "current rule pair or status mismatch")
    if product == "Spot":
        require(row.get("isSpotTradingAllowed") is True
                and all(row.get(key) is None for key in ("pair", "contractType", "marginAsset")),
                "not selected trading Spot metadata")
    else:
        require(row.get("pair") == i["symbol"] and row.get("contractType") == "PERPETUAL"
                and row.get("marginAsset") == i["quote_currency"]
                and row.get("isSpotTradingAllowed") is None,
                "not selected linear perpetual metadata")
    filters = row.get("filters")
    require(type(filters) is list and 0 < len(filters) <= 64
            and all(type(f) is dict and type(f.get("filterType")) is str for f in filters),
            "invalid current rule filters")

    def filter_one(name):
        matches = [f for f in filters if f["filterType"] == name]
        require(len(matches) == 1, "missing or duplicate current rule filter")
        return matches[0]

    price = filter_one("PRICE_FILTER")
    lot = filter_one("LOT_SIZE")
    tick = decimal(price.get("tickSize"))
    step = decimal(lot.get("stepSize"))
    minimum, maximum = decimal(lot.get("minQty")), decimal(lot.get("maxQty"))
    quantity = decimal(selected["order_quantity"])
    require(minimum <= maximum and step <= maximum and grid_aligned(minimum, step)
            and minimum <= quantity <= maximum and grid_aligned(quantity, step)
            and tick == decimal(i["tick_size"]) and step == decimal(i["lot_size"]),
            "current rule selection mismatch")
    for key, value in (("price_tick", tick), ("quantity_step", step),
                       ("min_quantity", minimum), ("max_quantity", maximum)):
        require(decimal(e[key]) == value, "current rule receipt decimal mismatch")
    return e["payload_sha256"]


# Optional redacted observation diagnostics in newly captured envelopes.
# A transport can succeed while the executor refuses the cache publication,
# so a successful code is not itself evidence of a valid callback.
COMMON_SOURCE_CODES = {"not_attempted", "pending", "succeeded", "timeout",
                       "transport_failed", "http_unavailable", "other_refusal"}
SPOT_SOURCE_CODES = COMMON_SOURCE_CODES | {"invalid_inventory", "selected_assets_unavailable"}
RISK_SOURCE_CODES = COMMON_SOURCE_CODES | {
    "capacity_exceeded", "invalid_wire_shape", "selected_row_absent", "symbol_mismatch",
    "duplicate_rows", "hedge_mode_unsupported", "position_mode_unsupported",
    "incomplete_hedge_pair", "mixed_position_modes",
    "invalid_wire_fields", "invalid_or_stale_values",
}


def validate_source_diagnostics(product, diagnostics, report):
    d = fields(diagnostics, {"spot_wallet", "usdm_position_risk"})
    key, absent, accepted, refresh = (
        ("spot_wallet", "usdm_position_risk", SPOT_SOURCE_CODES, "wallet_refresh")
        if product == "Spot" else
        ("usdm_position_risk", "spot_wallet", RISK_SOURCE_CODES, "position_risk_refresh")
    )
    require(d[absent] is None and type(d[key]) is str and d[key] in accepted,
            "invalid redacted source diagnostic")
    require(report[refresh] is not True or d[key] == "succeeded",
            "source diagnostic contradicts completed refresh")


def review_one(product, selection_raw, receipt_raw, exit_code, rule_raw=None):
    symbol = selection(selection_raw, product)
    selection_pin = digest(selection_raw)
    envelope = audit.parse(receipt_raw, MAX_RECEIPT)
    envelope_keys = {"kind", "selection_sha256", "network", "receipt"}
    require(type(envelope) is dict, "invalid qualification envelope")
    current = "current_rules" in envelope
    optional = {key for key in ("current_rules", "source_diagnostics") if key in envelope}
    fields(envelope, envelope_keys | optional)
    require(current == (rule_raw is not None), "current rule receipt requires retained raw bytes")
    require(envelope["kind"] == "binance_mainnet_read_only_context_qualification"
            and envelope["network"] == "mainnet" and envelope["selection_sha256"] == selection_pin,
            "receipt does not bind independent mainnet selection")
    r = fields(envelope["receipt"], REPORT_FIELDS)
    require(type(r["schema_version"]) is int and r["schema_version"] in (1, 2, 3)
            and r["symbol"] == symbol and r["asset_class"] == product,
            "receipt scope or schema mismatch")
    require(all(r[k] is False for k in LIMITS), "receipt overclaims authority")
    started, finished = time_ns(r["started_at"]), time_ns(r["finished_at"])
    require(started <= finished, "reversed observation interval")
    current_digest = (review_current_rules(product, selection_raw, rule_raw,
                                          envelope["current_rules"], started, finished)
                      if current else None)
    events = integer(r["market_events"], 0, 50000)
    for key in ("fee_refresh", "wallet_refresh", "valid_top_of_book_seen",
                "complete_selected_source_observation"):
        boolean(r[key])
    risk = r["position_risk_refresh"]
    if product == "Spot":
        require(risk is None, "unexpected Spot position refresh")
    else:
        boolean(risk)
    if "source_diagnostics" in envelope:
        validate_source_diagnostics(product, envelope["source_diagnostics"], r)
    term = r["termination"]
    require(type(term) is str and term in TERMINATIONS, "unknown termination")
    c = r["best_joint_callback"]
    if c is not None:
        require(events > 0, "callback without market events")
        joint = callback(c, product, started, finished, r["schema_version"])
    else:
        joint = False
    if not events:
        require(c is None and not r["valid_top_of_book_seen"], "eventless callback evidence")
    if term in ("refresh_timeout", "market_subscription_unavailable"):
        require(events == 0, "events before subscription")
    if term == "refresh_timeout":
        require(not r["fee_refresh"] and not r["wallet_refresh"] and risk is not True,
                "refresh timeout claims completed refresh")
    if term == "event_capacity":
        require(events == 50000, "incorrect event-capacity termination")
    if term == "invalid_market_event_scope_or_time":
        require(events > 0, "invalid event termination without event")
    complete = (joint and r["fee_refresh"] and r["wallet_refresh"]
                and risk is not False and r["valid_top_of_book_seen"]
                and term != "invalid_market_event_scope_or_time")
    require(r["complete_selected_source_observation"] is complete
            and (term == "selected_sources_observed") is complete,
            "receipt completeness contradicts retained evidence")
    require(type(exit_code) is int and exit_code == (0 if complete else 2),
            "reported process exit contradicts receipt")
    return {
        "product": product, "symbol": symbol, "selection_sha256": selection_pin,
        "receipt_sha256": digest(receipt_raw), "reported_exit_code": exit_code,
        "started_at": r["started_at"], "finished_at": r["finished_at"],
        "market_events": events, "termination": term,
        "joint_callback_fields_complete": joint, "selected_source_claim_complete": complete,
        "receipt_schema_version": r["schema_version"],
        "strategy_capital_view_claim_complete": bool(
            r["schema_version"] >= 2 and c is not None and c["capital_view"] is not None),
        "local_capital_reconciliation_verified": False,
        "current_rule_response_sha256": current_digest,
        "current_modeled_rule_comparison_verified": current,
    }


def review_pair(args):
    results = []
    with ExitStack() as stack:
        for product, prefix in (("Spot", "spot"), ("Perpetual", "usdm")):
            def read(name, maximum):
                attr = prefix + "_" + name
                return stack.enter_context(audit.pinned_regular(
                    getattr(args, attr), maximum, getattr(args, attr + "_sha256")))[0]
            path = getattr(args, prefix + "_rule_response", None)
            pin = getattr(args, prefix + "_rule_response_sha256", None)
            require((path is None) == (pin is None), "current rule response requires independent pin")
            rule_raw = (stack.enter_context(audit.pinned_regular(path, MAX_RULE_RESPONSE, pin))[0]
                        if path is not None else None)
            results.append(review_one(product, read("selection", MAX_SELECTION),
                                      read("receipt", MAX_RECEIPT),
                                      getattr(args, prefix + "_exit"), rule_raw))
    both_current = all(r["current_modeled_rule_comparison_verified"] for r in results)
    require(not getattr(args, "require_current_rules", False) or both_current,
            "both products require current rule response evidence")
    both_capital = all(r["strategy_capital_view_claim_complete"] for r in results)
    require(not getattr(args, "require_source_windows", False)
            or all(r["receipt_schema_version"] == 3 for r in results),
            "both products require schema-3 acquisition windows")
    require(not getattr(args, "require_capital_views", False) or both_capital,
            "both products require strategy capital view claims")
    require(results[0]["selection_sha256"] != results[1]["selection_sha256"]
            and results[0]["receipt_sha256"] != results[1]["receipt_sha256"],
            "product evidence must be independently selected")
    return {
        "schema_version": 1, "kind": "selected_live_context_pair_review",
        "selected_revision": revision(args.revision),
        "spot": results[0], "usdm": results[1],
        "both_selected_source_claims_complete": all(r["selected_source_claim_complete"]
                                                    for r in results),
        "retained_receipt_consistency_verified": True,
        "both_current_modeled_rule_comparisons_verified": both_current,
        "both_strategy_capital_view_claims_complete": both_capital,
        "local_capital_reconciliation_verified": False,
        "current_full_trading_rules_qualified": False,
        "reported_process_exit_independently_verified": False,
        "runtime_revision_independently_verified": False,
        "authorized_service_execution_independently_verified": False,
        "exchange_source_authenticity_verified": False,
        "private_account_identity_verified": False,
        "source_arithmetic_replayed": False,
        **dict.fromkeys(LIMITS, False),
    }


def revision(value):
    require(type(value) is str and re.fullmatch(r"[0-9a-f]{40}", value),
            "expected exact selected Git revision")
    return value


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--revision", required=True)
    for product in ("spot", "usdm"):
        for kind in ("selection", "receipt"):
            p.add_argument(f"--{product}-{kind}", type=Path, required=True)
            p.add_argument(f"--{product}-{kind}-sha256", required=True)
        p.add_argument(f"--{product}-exit", type=int, choices=(0, 2), required=True)
        p.add_argument(f"--{product}-rule-response", type=Path)
        p.add_argument(f"--{product}-rule-response-sha256")
    p.add_argument("--require-current-rules", action="store_true")
    p.add_argument("--require-capital-views", action="store_true")
    p.add_argument("--require-source-windows", action="store_true")
    p.add_argument("--output", type=Path)
    return p


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        result = review_pair(args)
        raw = audit.canonical(result)
        if args.output is not None:
            audit.write_exclusive(args.output, raw)
    except (ValueError, OSError, OverflowError, UnicodeError, RecursionError):
        print("Selected live context pair review refused", file=sys.stderr)
        return 1
    sys.stdout.buffer.write(raw)
    return 0 if result["both_selected_source_claims_complete"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
