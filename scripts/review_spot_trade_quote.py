#!/usr/bin/env python3
"""Compare modeled Spot gross quote turnover with independently retained quoteQty.

Explicit pair mapping is mandatory; no symbol splitting, FX, fee netting,
exchange authenticity, historical marks, or regulatory conclusions.
"""
import argparse
from contextlib import ExitStack
from pathlib import Path
import sys

import attest_execution_export as attest
import canary_audit as audit
import review_spot_trade_aggregates as aggregate
import review_spot_trade_identities as identities

require = audit.require
fields = attest.exact_fields
KIND = "binance_spot_selected_quote_assets"
MAX_MAPPING = 32 * 1024
MAX_RECEIPT = 64 * 1024 * 1024
SCALE = aggregate.SCALE
PRODUCT_SCALE = SCALE * SCALE


def mapping(raw, selected, statement):
    value = audit.parse(raw, MAX_MAPPING)
    fields(value, ("schema_version", "kind", "account_scope_sha256",
                   "database_identity_sha256", "journal_sha256", "window", "pairs"))
    require(audit.canonical(value) == raw, "noncanonical quote mapping")
    require(type(value["schema_version"]) is int and value["schema_version"] == 1
            and value["kind"] == KIND, "unsupported quote mapping")
    for key in ("database_identity_sha256", "journal_sha256"):
        require(audit.sha(value[key]) == statement[key], "quote mapping differs from selected journal")
    require(audit.sha(value["account_scope_sha256"]) == selected["account_scope_sha256"],
            "quote mapping differs from selected account scope")
    require(audit.canonical(value["window"]) == audit.canonical(statement["window"]),
            "quote mapping differs from selected window")
    pairs = value["pairs"]
    require(type(pairs) is list and 1 <= len(pairs) <= aggregate.MAX_SYMBOLS,
            "invalid selected quote pair count")
    result = {}
    last = None
    for row in pairs:
        fields(row, ("symbol", "base_asset", "quote_asset"))
        symbol, base, quote = (aggregate.asset(row[key])
                               for key in ("symbol", "base_asset", "quote_asset"))
        # Check the explicit pair, never infer either component by slicing.
        require(base != quote and symbol == base + quote, "invalid explicit Spot pair")
        require(last is None or symbol > last, "duplicate or unordered quote pair")
        result[symbol] = (base, quote)
        last = symbol
    require(set(result) == {row["symbol"] for row in selected["captures"]},
            "quote mapping must cover exactly selected symbols")
    return result


def decimal_text(units):
    """Exact signed 56-place product, including sub-28-place residues."""
    sign = "-" if units < 0 else ""
    whole, fraction = divmod(abs(units), PRODUCT_SCALE)
    return sign + str(whole) + (("." + f"{fraction:056d}".rstrip("0")) if fraction else "")


def modeled(row):
    return row["price"] * row["quantity"]


def quoted(row):
    return row["quote_quantity"] * SCALE


def total_rows(local, venue, pairs):
    # Keep distinct symbols and Buy/Sell even if the quote asset is shared.
    # Aggregate only in a second projection by explicit native quote asset.
    by_pair, by_asset = {}, {}

    def add(totals, key, side, row, is_venue):
        values = totals.setdefault((*key, side), [0, 0, 0, 0, 0])
        if is_venue:
            values[2] += 1
            values[3] += modeled(row)
            values[4] += quoted(row)
        else:
            values[0] += 1
            values[1] += modeled(row)

    for rows, is_venue in ((local, False), (venue, True)):
        for (symbol, _), row in rows.items():
            base, quote = pairs[symbol]
            add(by_pair, (symbol, base, quote), row["side"], row, is_venue)
            add(by_asset, (quote,), row["side"], row, is_venue)

    def amounts(values):
        lc, lm, vc, vm, vq = values
        return {
            "oms_fill_count": lc, "venue_trade_count": vc,
            "oms_modeled_gross_quote": decimal_text(lm),
            "venue_modeled_gross_quote": decimal_text(vm),
            "venue_retained_gross_quote": decimal_text(vq),
            "modeled_delta_oms_minus_venue": decimal_text(lm - vm),
            "delta_oms_modeled_minus_venue_retained": decimal_text(lm - vq),
            "delta_venue_modeled_minus_retained": decimal_text(vm - vq),
            "aggregate_modeled_match": lc == vc and lm == vm,
            "aggregate_retained_quote_match": lc == vc and lm == vq,
        }

    return (
        [{"symbol": symbol, "base_asset": base, "quote_asset": quote, "side": side,
          **amounts(values)}
         for (symbol, base, quote, side), values in sorted(by_pair.items())],
        [{"quote_asset": quote, "side": side, **amounts(values)}
         for (quote, side), values in sorted(by_asset.items())],
    )


def trade_rows(local, venue, pairs):
    differences = []
    matched = unmatched = quote_differences = wire_differences = 0
    for key in sorted(local.keys() | venue.keys(), key=lambda k: (k[0], int(k[1]))):
        symbol, trade_id = key
        left, right = local.get(key), venue.get(key)
        lm = modeled(left) if left is not None else None
        vm = modeled(right) if right is not None else None
        vq = quoted(right) if right is not None else None
        identity_match = (left is not None and right is not None
                          and all(left[field] == right[field] for field in identities.MATCH_FIELDS))
        # Equal totals cannot hide offsetting differences, unmatched trades,
        # or equal price*qty products from different execution identities.
        quote_match = left is not None and right is not None and lm == vq
        wire_match = right is not None and vm == vq
        if right is not None and not wire_match:
            wire_differences += 1
        if left is not None and right is not None and not quote_match:
            quote_differences += 1
        if left is None or right is None:
            unmatched += 1
        if identity_match and quote_match and wire_match:
            matched += 1
            continue
        def text(value):
            return None if value is None else decimal_text(value)
        differences.append({
            "symbol": symbol, "quote_asset": pairs[symbol][1], "exchange_trade_id": trade_id,
            "kind": ("venue_only" if left is None else "oms_only" if right is None else
                     "changed_trade" if not identity_match else "quote_amount_difference"),
            "oms_fill_id": left["fill_id"] if left is not None else None,
            "oms_side": left["side"] if left is not None else None,
            "venue_side": right["side"] if right is not None else None,
            "oms_modeled_gross_quote": text(lm),
            "venue_modeled_gross_quote": text(vm),
            "venue_retained_gross_quote": text(vq),
            "delta_oms_modeled_minus_venue_retained": text(lm - vq if lm is not None and vq is not None else None),
            "delta_venue_modeled_minus_retained": text(vm - vq if vm is not None and vq is not None else None),
            "identity_matched": identity_match,
        })
    return {
        "fully_matched_trade_count": matched,
        "unpaired_trade_count": unmatched,
        "paired_quote_difference_count": quote_differences,
        "venue_modeled_quote_difference_count": wire_differences,
        "trade_differences": differences,
        "selected_trade_quote_match": not differences,
    }


def compare(selection_raw, report_raw, evidence_raw, manifest_raw, mapping_raw, capture_loader):
    statement = attest.validate_export(selection_raw, report_raw)
    require(statement["report_kind"] == "window", "windowed export required")
    require(attest.selected(selection_raw).get("expected_journal_sha256") == statement["journal_sha256"],
            "independently selected full journal digest required")
    selected = aggregate.manifest(manifest_raw, statement)
    pairs = mapping(mapping_raw, selected, statement)
    local = identities.local_rows(evidence_raw, report_raw, selected, statement)
    venue, captures = identities.venue_rows(selected, capture_loader, include_quote=True)
    identity = identities.compare_rows(local, venue)
    by_pair, by_asset = total_rows(local, venue, pairs)
    trades = trade_rows(local, venue, pairs)
    # Preserve native fees in a distinct projection. Never deduct base/third
    # asset fees from a quote total or treat quote-asset fees as turnover.
    local_fees, venue_fees = {}, {}
    for rows, totals in ((local, local_fees), (venue, venue_fees)):
        for row in rows.values():
            if row["fee"]:
                aggregate.add_fee(totals, row["fee_asset"], row["fee"])
    fees = [{"asset": key, "oms_fee": aggregate.decimal_text(local_fees.get(key, 0)),
             "venue_fee": aggregate.decimal_text(venue_fees.get(key, 0)),
             "matched": local_fees.get(key, 0) == venue_fees.get(key, 0)}
            for key in sorted(local_fees.keys() | venue_fees.keys())]
    receipt = {
        "schema_version": 1, "kind": "binance_spot_retained_gross_quote_review",
        **{key: statement[key] for key in ("selection_sha256", "report_sha256",
                                            "database_identity_sha256", "journal_sha256", "window")},
        "trade_evidence_sha256": attest.sha(evidence_raw),
        "manifest_sha256": attest.sha(manifest_raw),
        "quote_mapping_sha256": attest.sha(mapping_raw),
        "account_scope_sha256": selected["account_scope_sha256"],
        "oms_reported_exit_code": statement["reported_exit_code"],
        "captures": captures, "selected_pairs": [
            {"symbol": symbol, "base_asset": base, "quote_asset": quote}
            for symbol, (base, quote) in pairs.items()],
        "oms_trade_count": len(local), "venue_trade_count": len(venue),
        "selected_trade_identity_match": identity["selected_trade_identity_match"],
        "identity_changed_count": identity["changed_count"],
        "oms_only_count": identity["oms_only_count"], "venue_only_count": identity["venue_only_count"],
        "gross_quote_by_pair_side": by_pair, "gross_quote_by_asset_side": by_asset,
        "native_fees": fees, **trades,
        "quote_mapping_independently_authenticated": False,
        "account_scope_independently_verified": False,
        "venue_source_authenticity_verified": False,
        "venue_coverage_verified": False,
        "actual_oms_quote_debit_verified": False,
        "fee_netting_applied": False, "fx_conversion_applied": False,
        "historical_mark_to_market_verified": False,
        "external_exchange_reconciled": False, "regulatory_certification": False,
    }
    require(len(audit.canonical(receipt)) <= MAX_RECEIPT, "quote review exceeds output bound")
    return receipt


def run(args):
    with ExitStack() as stack:
        def read(path, limit, pin):
            return stack.enter_context(audit.pinned_regular(path, limit, pin))[0]
        selection = read(args.selection, attest.MAX_SELECTION, args.selection_sha256)
        report = read(args.report, attest.MAX_REPORT, args.report_sha256)
        evidence = read(args.trade_evidence, identities.MAX_EVIDENCE, args.trade_evidence_sha256)
        manifest = read(args.manifest, aggregate.MAX_MANIFEST_BYTES, args.manifest_sha256)
        pairs = read(args.quote_mapping, MAX_MAPPING, args.quote_mapping_sha256)
        def load(symbol, pin):
            return read(args.capture_dir / aggregate.capture_filename(symbol), aggregate.MAX_PAGE_BYTES, pin)
        receipt = compare(selection, report, evidence, manifest, pairs, load)
    audit.write_exclusive(args.output, audit.canonical(receipt))
    return 0 if receipt["selected_trade_quote_match"] and receipt["oms_reported_exit_code"] == 0 else 2


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    for name in ("selection", "report", "trade-evidence", "manifest", "quote-mapping"):
        parser.add_argument("--" + name, required=True, type=Path)
        parser.add_argument("--" + name + "-sha256", required=True)
    parser.add_argument("--capture-dir", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        return run(args)
    except (OSError, ValueError, TypeError, KeyError, OverflowError, RecursionError):
        print("Spot gross quote review refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
