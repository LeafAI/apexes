#!/usr/bin/env python3
"""Replay selected USD-M one-way weighted-average P&L on an explicit opening basis.

Compare exact rational modeled gross realized P&L against retained venue values.
No inferred opening position, tie order, rounding tolerance, or account authority.
"""
import argparse
from contextlib import ExitStack
from fractions import Fraction
from pathlib import Path
import sys

import attest_execution_export as attest
import canary_audit as audit
import review_spot_trade_aggregates as aggregate
import review_spot_trade_identities as identities
import review_usdm_trade_evidence as trade_review

require = audit.require
fields = attest.exact_fields
KIND = "binance_usdm_selected_opening_basis"
MAX_BASIS_BYTES = 4 * 1024 * 1024
MAX_RECEIPT = 64 * 1024 * 1024
MAX_RATIONAL_BITS = 1024
MAX_REPLAY_FILLS = 10000


def bounded(value):
    require(value.numerator.bit_length() <= MAX_RATIONAL_BITS
            and value.denominator.bit_length() <= MAX_RATIONAL_BITS,
            "exact P&L arithmetic exceeds rational capacity")
    return value


def units(value):
    return Fraction(value, aggregate.SCALE)


def signed(value):
    return units(trade_review.signed_amount(value))


def exact(value):
    """Retain a rational preimage even when decimal expansion cannot terminate."""
    value = bounded(value)
    denominator = value.denominator
    twos = fives = 0
    while denominator % 2 == 0:
        denominator //= 2
        twos += 1
    while denominator % 5 == 0:
        denominator //= 5
        fives += 1
    scale = max(twos, fives)
    decimal = None
    if denominator == 1 and scale <= 56:
        magnitude = abs(value.numerator) * 2**(scale-twos) * 5**(scale-fives)
        whole, fraction = divmod(magnitude, 10**scale)
        decimal = ("-" if value < 0 else "") + str(whole)
        if fraction:
            decimal += "." + str(fraction).zfill(scale).rstrip("0")
    return {"numerator": str(value.numerator), "denominator": str(value.denominator),
            "exact_decimal": decimal}


def opening_basis(raw, receipt, local):
    value = audit.parse(raw, MAX_BASIS_BYTES)
    fields(value, ("schema_version", "kind", "account_scope_sha256",
                   "database_identity_sha256", "journal_sha256", "selection_sha256",
                   "report_sha256", "trade_evidence_sha256", "contracts_sha256",
                   "window", "positions"))
    require(audit.canonical(value) == raw, "noncanonical opening basis")
    require(type(value["schema_version"]) is int and value["schema_version"] == 1
            and value["kind"] == KIND, "unsupported opening basis")
    for key in ("account_scope_sha256", "database_identity_sha256", "journal_sha256",
                "selection_sha256", "report_sha256", "trade_evidence_sha256", "contracts_sha256"):
        require(audit.sha(value[key]) == receipt[key], "opening basis differs from selected evidence")
    require(audit.canonical(value["window"]) == audit.canonical(receipt["window"]),
            "opening basis differs from selected window")
    pairs = {row["symbol"]: row["quote_asset"] for row in receipt["selected_contracts"]}
    local_by_symbol = {symbol: set() for symbol in pairs}
    for (symbol, trade_id) in local:
        require(symbol in pairs, "unexpected local instrument")
        local_by_symbol[symbol].add(trade_id)
    rows = value["positions"]
    require(type(rows) is list and len(rows) == len(pairs),
            "opening positions must cover all selected contracts")
    result = {}
    previous = None
    total = 0
    for row in rows:
        fields(row, ("symbol", "quote_asset", "basis_at", "signed_quantity",
                     "average_entry_price", "trade_ids_in_replay_order"))
        symbol = aggregate.asset(row["symbol"])
        require(symbol in pairs and row["quote_asset"] == pairs[symbol]
                and (previous is None or symbol > previous), "invalid opening instrument scope")
        require(row["basis_at"] == value["window"]["start_inclusive"],
                "opening basis must select exact window start")
        quantity = signed(row["signed_quantity"])
        entry = units(aggregate.quantity(row["average_entry_price"]))
        require((quantity == 0 and entry == 0) or (quantity != 0 and entry > 0),
                "invalid opening entry basis")
        order = row["trade_ids_in_replay_order"]
        require(type(order) is list and len(order) == len(local_by_symbol[symbol]),
                "invalid selected replay order count")
        total += len(order)
        require(total <= identities.MAX_LOCAL_TRADES, "replay order exceeds capacity")
        seen = set()
        previous_time = None
        for identity in order:
            identity = identities.exchange_id(identity)
            require(identity in local_by_symbol[symbol] and identity not in seen,
                    "replay order differs from local trade membership")
            seen.add(identity)
            instant = local[(symbol, identity)]["time_ms"]
            require(previous_time is None or instant >= previous_time,
                    "replay order reverses recorded time")
            previous_time = instant
        result[symbol] = (pairs[symbol], quantity, entry, order)
        previous = symbol
    require(set(result) == set(pairs), "opening basis incomplete")
    return result


def apply_fill(position, average, side, quantity, price):
    """Exact one-way weighted-average economics, not exchange accounting."""
    require(side in ("Buy", "Sell") and quantity > 0 and price > 0,
            "invalid replay fill")
    direction = 1 if side == "Buy" else -1
    signed_fill = quantity * direction
    after = bounded(position + signed_fill)
    closed = Fraction()
    realized = Fraction()
    if position == 0:
        new_average = price
    elif (position > 0) == (signed_fill > 0):
        basis = bounded(bounded(abs(position) * average) + bounded(quantity * price))
        new_average = bounded(basis / abs(after))
    else:
        closed = min(abs(position), quantity)
        realized = bounded(bounded(price-average) * closed * (1 if position > 0 else -1))
        if after == 0:
            new_average = Fraction()
        elif (after > 0) == (position > 0):
            new_average = average
        else:
            new_average = price
    return after, bounded(new_average), closed, realized


def replay(local, venue_pnl, identity_differences, basis):
    modeled_rows, extra_rows, positions, totals = [], [], [], {}
    counts = {"matched": 0, "pnl_disagreement": 0, "identity_disagreement": 0,
              "oms_only": 0, "venue_only": 0}
    for symbol, (quote, opening_quantity, opening_average, order) in basis.items():
        q, avg = opening_quantity, opening_average
        gains = losses = Fraction()
        for trade_id in order:
            key = symbol, trade_id
            row = local[key]
            before_q, before_avg = q, avg
            q, avg, closed, pnl = apply_fill(q, avg, row["side"], units(row["quantity"]),
                                              units(row["price"]))
            gains = bounded(gains + max(pnl, 0))
            losses = bounded(losses + max(-pnl, 0))
            observed = venue_pnl.get(key)
            if observed is None:
                state, delta = "oms_only", None
            elif key in identity_differences:
                state, delta = "identity_disagreement", None
            else:
                delta = bounded(pnl-observed)
                state = "matched" if delta == 0 else "pnl_disagreement"
            counts[state] += 1
            modeled_rows.append({
                "symbol": symbol, "quote_asset": quote, "exchange_trade_id": trade_id,
                "fill_id": row["fill_id"], "order_id": row["order_id"],
                "time_ms": row["time_ms"], "side": row["side"],
                "fill_quantity": exact(units(row["quantity"])),
                "fill_price": exact(units(row["price"])),
                "before_signed_quantity": exact(before_q),
                "before_average_entry_price": exact(before_avg),
                "closed_quantity": exact(closed),
                "after_signed_quantity": exact(q),
                "after_average_entry_price": exact(avg),
                "modeled_gross_realized_pnl": exact(pnl),
                "venue_reported_realized_pnl": exact(observed) if observed is not None else None,
                "modeled_minus_venue": exact(delta) if delta is not None else None,
                "comparison": state,
            })
        positions.append({
            "symbol": symbol, "quote_asset": quote,
            "opening_signed_quantity": exact(opening_quantity),
            "opening_average_entry_price": exact(opening_average),
            "modeled_closing_signed_quantity": exact(q),
            "modeled_closing_average_entry_price": exact(avg),
            "modeled_gross_gain": exact(gains),
            "modeled_gross_loss_magnitude": exact(losses),
            "modeled_signed_net": exact(bounded(gains-losses)),
        })
        values = totals.setdefault(quote, [Fraction(), Fraction()])
        values[0] = bounded(values[0]+gains)
        values[1] = bounded(values[1]+losses)
    for key in sorted(venue_pnl.keys()-local.keys(), key=lambda k: (k[0], int(k[1]))):
        symbol, trade_id = key
        counts["venue_only"] += 1
        extra_rows.append({"symbol": symbol, "quote_asset": basis[symbol][0],
                           "exchange_trade_id": trade_id,
                           "venue_reported_realized_pnl": exact(venue_pnl[key]),
                           "comparison": "venue_only"})
    return {
        "modeled_fills": modeled_rows,
        "venue_only_fills": extra_rows,
        "positions": positions,
        "modeled_totals_by_quote_asset": [
            {"quote_asset": quote, "modeled_gross_gain": exact(gain),
             "modeled_gross_loss_magnitude": exact(loss),
             "modeled_signed_net": exact(bounded(gain-loss))}
            for quote, (gain, loss) in sorted(totals.items())
        ],
        "comparison_counts": counts,
        "all_selected_realized_pnl_values_match": not any(
            count for state, count in counts.items() if state != "matched"),
    }


def compare(selection_raw, report_raw, evidence_raw, manifest_raw, contracts_raw,
            basis_raw, load):
    # Recompute from the original independently pinned evidence, never trust
    # an editable intermediate review receipt as a source of venue P&L.
    receipt = trade_review.compare(selection_raw, report_raw, evidence_raw,
                                   manifest_raw, contracts_raw, load)
    statement = attest.validate_export(selection_raw, report_raw)
    selected = aggregate.manifest(manifest_raw, statement, product="Perpetual")
    local = identities.local_rows(evidence_raw, report_raw, selected, statement,
                                  product="Perpetual")
    require(len(local) <= MAX_REPLAY_FILLS and receipt["venue_trade_count"] <= MAX_REPLAY_FILLS,
            "P&L replay fill count exceeds capacity")
    basis = opening_basis(basis_raw, receipt, local)
    venue_pnl = {(r["symbol"], r["exchange_trade_id"]): signed(r["realized_pnl"])
                 for r in receipt["venue_reported_realized_pnl_rows"]}
    differences = {(r["symbol"], r["exchange_trade_id"])
                   for r in receipt["identity_review"]["differences"]}
    result = {
        "schema_version": 1, "kind": "binance_usdm_selected_weighted_average_pnl_review",
        "method": "one_way_exact_rational_weighted_average_gross_realized_pnl",
        **{key: receipt[key] for key in ("selection_sha256", "report_sha256", "trade_evidence_sha256",
                                          "manifest_sha256", "contracts_sha256",
                                          "database_identity_sha256", "journal_sha256",
                                          "account_scope_sha256", "window", "oms_reported_exit_code")},
        "opening_basis_sha256": attest.sha(basis_raw),
        "recomputed_trade_review_sha256": attest.sha(audit.canonical(receipt)),
        "selected_trade_identity_match": receipt["identity_review"]["selected_trade_identity_match"],
        "selected_trade_quote_match": receipt["selected_trade_quote_match"],
        "venue_reported_realized_pnl_by_asset": receipt["venue_reported_realized_pnl_by_asset"],
        **replay(local, venue_pnl, differences, basis),
        "opening_basis_independently_authenticated": False,
        "same_timestamp_order_authenticated": False,
        "venue_source_authenticity_verified": False,
        "venue_coverage_verified": False,
        "account_scope_independently_verified": False,
        "venue_accounting_method_verified": False,
        "actual_realized_pnl_reconciled": False,
        "rounding_tolerance_applied": False,
        "fees_included": False,
        "funding_included": False,
        "fx_conversion_applied": False,
        "regulatory_certification": False,
        "trading_authorization": False,
    }
    require(len(audit.canonical(result)) <= MAX_RECEIPT, "P&L review exceeds output capacity")
    return result


def run(args):
    with ExitStack() as stack:
        def read(path, maximum, pin):
            return stack.enter_context(audit.pinned_regular(path, maximum, pin))[0]
        selection = read(args.selection, attest.MAX_SELECTION, args.selection_sha256)
        report = read(args.report, attest.MAX_REPORT, args.report_sha256)
        evidence = read(args.trade_evidence, identities.MAX_EVIDENCE, args.trade_evidence_sha256)
        manifest = read(args.manifest, aggregate.MAX_MANIFEST_BYTES, args.manifest_sha256)
        contracts = read(args.contracts, trade_review.MAX_MAPPING, args.contracts_sha256)
        basis = read(args.opening_basis, MAX_BASIS_BYTES, args.opening_basis_sha256)

        def load(key, pin):
            return read(args.capture_dir / aggregate.capture_filename(key), aggregate.MAX_PAGE_BYTES, pin)

        result = compare(selection, report, evidence, manifest, contracts, basis, load)
    audit.write_exclusive(args.output, audit.canonical(result))
    return 0 if (result["selected_trade_identity_match"] and result["selected_trade_quote_match"]
                 and result["all_selected_realized_pnl_values_match"]
                 and result["oms_reported_exit_code"] == 0) else 2


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("selection", "report", "trade-evidence", "manifest", "contracts", "opening-basis"):
        parser.add_argument("--"+name, required=True, type=Path)
        parser.add_argument("--"+name+"-sha256", required=True)
    parser.add_argument("--capture-dir", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    try:
        return run(parser.parse_args(argv))
    except (OSError, ValueError, TypeError, OverflowError, RecursionError):
        print("USD-M realized P&L review refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
