#!/usr/bin/env python3
"""Review independently selected, signed OMS exports as one journal partition.

This is consistency review of retained local reports, not database replay,
exchange completeness, external custody, or regulatory certification.
"""
import argparse
from collections import Counter
from contextlib import ExitStack, contextmanager
from decimal import Decimal, localcontext
from pathlib import Path
import re
import subprocess
import sys
import uuid

import attest_execution_export as attest
import canary_audit as audit

MAX_MANIFEST = 128 * 1024
MAX_WINDOWS = 32
MAX_TOTAL_REPORT_BYTES = 128 * 1024 * 1024
MAX_ORDERS = 10_000
MAX_FILLS = 50_000
MAX_REFUSALS = 20_000
WARNING_ONLY = {
    "persisted_reservation_breach",
    "submission_outcome_unresolved",
    "working_order_without_exchange_identity",
}
MANIFEST_FIELDS = {
    "schema_version", "database_identity_sha256", "journal_sha256",
    "signer_key_sha256", "public_key", "coverage", "complete", "windows",
}
ENTRY_FIELDS = {"selection", "report", "signature"}
require = audit.require
fields = attest.exact_fields


def leaf_name(value):
    require(type(value) is str and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", value),
            "invalid evidence leaf name")
    return value


def file_pin(value):
    fields(value, ("name", "sha256"))
    return leaf_name(value["name"]), audit.sha(value["sha256"])


def manifest(data):
    value = audit.parse(data, MAX_MANIFEST)
    fields(value, MANIFEST_FIELDS)
    require(type(value["schema_version"]) is int and value["schema_version"] == 1,
            "unsupported review manifest")
    for key in ("database_identity_sha256", "journal_sha256", "signer_key_sha256"):
        audit.sha(value[key])
    attest.interval(value["coverage"])
    windows = value["windows"]
    require(type(windows) is list and 1 <= len(windows) <= MAX_WINDOWS,
            "window inventory outside bounds")
    names = {file_pin(value["public_key"])[0]}
    for entry in [value["complete"], *windows]:
        fields(entry, ENTRY_FIELDS)
        for pin in entry.values():
            name, _ = file_pin(pin)
            require(name not in names, "duplicate evidence leaf")
            names.add(name)
    return value


def identifier(value):
    require(type(value) is str, "invalid UUID")
    require(str(uuid.UUID(value)) == value, "noncanonical UUID")
    return value


def ids(value, maximum):
    require(type(value) is list and len(value) <= maximum, "invalid identity inventory")
    parsed = [identifier(item) for item in value]
    require(len(set(parsed)) == len(parsed), "duplicate activity identity")
    return set(parsed)


def native_decimal(value, positive=False):
    require(type(value) is str and re.fullmatch(r"(0|[1-9][0-9]{0,28})(\.[0-9]{1,28})?", value),
            "invalid native decimal")
    require(int(value.replace(".", "")) <= 2**96 - 1, "native decimal coefficient overflow")
    result = Decimal(value)
    require(not positive or result > 0, "nonpositive native amount")
    return result


def amount_map(value):
    require(type(value) is dict and len(value) <= MAX_FILLS, "invalid fee inventory")
    return {attest.label(key): native_decimal(amount, positive=True)
            for key, amount in value.items()}


def counts(value):
    require(type(value) is dict and len(value) <= MAX_ORDERS, "invalid count inventory")
    result = {attest.label(k): attest.count(v) for k, v in value.items()}
    require(all(result.values()), "zero count entry")
    return result


def refusal_index(rows):
    require(type(rows) is list and len(rows) <= MAX_REFUSALS, "invalid refusal inventory")
    result = {}
    for row in rows:
        require(type(row) is dict, "invalid refusal row")
        base_fields = {
            "id", "occurred_at", "symbol", "venue", "asset_class", "side",
            "order_type", "quantity", "price", "stop_price", "leverage",
            "margin_mode", "violations",
        }
        require(set(row) in (base_fields, base_fields | {"reduce_only"}),
                "unsupported refusal fields")
        if "reduce_only" in row:
            require(row["reduce_only"] is True, "invalid optional reduce-only field")
        for label_key in ("symbol", "venue", "asset_class", "side", "order_type"):
            attest.label(row[label_key])
        native_decimal(row["quantity"], positive=True)
        # Refused intents may contain invalid optional signed prices or
        # leverage; preserve the exact evidence rather than normalizing it.
        for optional in ("price", "stop_price", "leverage"):
            amount = row[optional]
            if amount is not None:
                require(type(amount) is str, "invalid refusal decimal")
                native_decimal(amount.removeprefix("-"))
        if row["margin_mode"] is not None:
            attest.label(row["margin_mode"])
        key = identifier(row.get("id"))
        require(key not in result, "duplicate refusal identity")
        attest.timestamp(row.get("occurred_at"))
        violations = row.get("violations")
        require(type(violations) is list and 1 <= len(violations) <= 32, "invalid violation inventory")
        for violation in violations:
            fields(violation, ("code", "detail"))
            attest.label(violation["code"])
            detail = violation["detail"]
            require(type(detail) is str and 0 < len(detail.encode("utf-8")) <= 2048,
                    "invalid violation detail")
        result[key] = row
    return result


def refusal_counts(rows):
    result = Counter()
    for row in rows:
        result.update({v["code"] for v in row["violations"]})
    return dict(result)


def complete_amounts(value):
    result = {}
    for item in value["filled_quantity_by_symbol_side"]:
        fields(item, ("symbol", "side", "quantity"))
        key = (attest.label(item["symbol"]), item["side"])
        require(key[0].strip() and key[1] in ("Buy", "Sell") and key not in result,
                "invalid complete quantity identity")
        result[key] = native_decimal(item["quantity"], positive=True)
    fees = amount_map(value["fees_by_asset"])
    require(len(result) <= value["fill_count"] and len(fees) <= value["fill_count"],
            "complete amount inventory exceeds fill count")
    return result, fees


def window_amounts(value, fill_count):
    fields(value, ("quantities", "fees_by_asset"))
    require(type(value["quantities"]) is list and len(value["quantities"]) <= fill_count,
            "invalid window quantity inventory")
    amounts = Counter()
    instruments = set()
    total_count = 0
    for row in value["quantities"]:
        fields(row, ("instrument", "fill_count", "quantity"))
        instrument = row["instrument"]
        fields(instrument, ("venue", "asset_class", "symbol", "side"))
        key = tuple(attest.label(instrument[k]) for k in ("venue", "asset_class", "symbol", "side"))
        require(key not in instruments and key[0] in
                {"Sse", "Szse", "Hkex", "Nasdaq", "Nyse", "Binance", "Okx", "Coinbase"}
                and key[1] in {"Spot", "Perpetual", "Future", "Option", "Equity"}
                and key[2].strip() and key[-1] in ("Buy", "Sell"),
                "duplicate or invalid window instrument")
        instruments.add(key)
        n = attest.count(row["fill_count"])
        require(n > 0, "zero window fill count")
        total_count += n
        amounts[key[-2:]] += native_decimal(row["quantity"], positive=True)
    require(total_count == fill_count, "window quantity fill count mismatch")
    fees = amount_map(value["fees_by_asset"])
    require(len(fees) <= fill_count, "window fee inventory exceeds fill count")
    return amounts, fees


def add_disjoint(target, current):
    require(target.isdisjoint(current), "activity repeated across windows")
    target.update(current)



# Producer schema v3 emits order-scoped exceptions and fill-scoped
# exceptions. Unknown classifications cannot be treated as qualified
# structural evidence by this version of the partition reviewer.
ORDER_EXCEPTIONS = WARNING_ONLY | {
    "unknown_submission_state", "incomplete_ems_child_identity",
    "unknown_order_venue", "unknown_order_side", "unknown_order_asset_class",
    "unknown_order_type", "empty_order_symbol", "invalid_order_quantity",
    "invalid_order_price", "invalid_submission_refusal_evidence",
    "order_timestamp_regression", "order_fill_quantity_mismatch",
    "order_status_fill_quantity_mismatch",
}
FILL_EXCEPTIONS = {
    "orphan_fill_without_order", "unknown_fill_venue", "unknown_fill_side",
    "empty_fill_symbol", "fill_order_identity_mismatch", "invalid_fill_amount",
    "positive_fee_without_asset", "duplicate_exchange_trade_identity",
    "fill_predates_order_creation",
}
ORDER_STATES = {"New", "PartiallyFilled", "Filled", "Cancelled", "Rejected"}
SUBMISSION_STATES = {"Submitting", "Uncertain", "Accepted", "Rejected"}
RESERVATION_DECIMALS = {
    "reserved_amount", "owned_quantity", "reference_price", "market_buy_cap",
    "commission_rate", "discount_amount", "discount_price",
}
RESERVATION_LABELS = {"spend_asset", "receipt_asset", "discount_asset"}
RESERVATION_TIMES = {"commission_observed_at", "discount_observed_at"}
RESERVATION_FIELDS = (
    RESERVATION_DECIMALS | RESERVATION_LABELS | RESERVATION_TIMES
    | {"order_id", "parent_allocation_id", "fill_ids"}
)


class SnapshotIntegrity:
    """Cross-check facts actually available from signed projection identities.

    No order-to-fill mapping is inferred for fills without a retained link.
    Structural exceptions are retained, not converted into clean reports.
    """

    def __init__(self, full, statuses, submission):
        self.orders = {}
        self.known_fill_owner = {}
        self.fill_windows = {}
        self.window_orders = []
        self.predates = set()
        self.orphan_orders = set()
        self.orphan_fills = set()
        self.reservation_fills = set()
        self.breach_orders = set()
        self.exception_orders = set()
        self.codes = {}
        self.exception_keys = set()
        exceptions = full["exceptions"]
        require(type(exceptions) is list, "invalid exception inventory")
        for row in exceptions:
            fields(row, ("code", "order_id", "fill_id"))
            code = attest.label(row["code"])
            order = identifier(row["order_id"])
            fill = row["fill_id"]
            if code in ORDER_EXCEPTIONS:
                require(fill is None, "order exception has fill identity")
            else:
                require(code in FILL_EXCEPTIONS, "unsupported exception code")
                fill = identifier(fill)
                self.link(fill, order)
                if code == "orphan_fill_without_order":
                    self.orphan_orders.add(order)
                    self.orphan_fills.add(fill)
                elif code == "fill_predates_order_creation":
                    self.predates.add((fill, order))
            key = (code, order, fill)
            require(key not in self.exception_keys, "duplicate snapshot exception")
            self.exception_keys.add(key)
            self.codes.setdefault(code, set()).add((order, fill))
            if code != "orphan_fill_without_order":
                self.exception_orders.add(order)

        # Orphan rows are skipped by the native producer, so an orphan
        # cannot also carry a matched-order/fill diagnostic.
        for code, order, fill in self.exception_keys:
            if code != "orphan_fill_without_order":
                require(fill not in self.orphan_fills, "orphan fill has conflicting exception")
        require(self.orphan_orders.isdisjoint(self.exception_orders),
                "orphan order has contradictory snapshot identity")

        for count_key, code in (
            ("reservation_breach_orders", "persisted_reservation_breach"),
            ("unresolved_submissions", "submission_outcome_unresolved"),
            ("unpriced_fee_count", "positive_fee_without_asset"),
        ):
            require(attest.count(full[count_key]) == self.code_count(code),
                    "snapshot exception count mismatch")
        require(self.code_count("working_order_without_exchange_identity") <= full["working_orders"],
                "working-order exception count exceeds working orders")
        unknown_submissions = sum(count for state, count in submission.items()
                                  if state not in SUBMISSION_STATES)
        require(self.code_count("unknown_submission_state") == unknown_submissions,
                "unknown submission state count mismatch")
        unresolved = self.codes.get("submission_outcome_unresolved", set())
        require(self.codes.get("unknown_submission_state", set()) <= unresolved,
                "unknown submission lacks unresolved exception")
        require(full["unresolved_submissions"] >= (
            submission.get("Submitting", 0) + submission.get("Uncertain", 0)
            + unknown_submissions), "unresolved submission count below state inventory")
        unknown_statuses = sum(count for state, count in statuses.items()
                               if state not in ORDER_STATES)
        require(self.code_count("order_status_fill_quantity_mismatch") >= unknown_statuses,
                "unknown order status lacks structural exception")

        breaches = full["reservation_breaches"]
        require(type(breaches) is list and len(breaches) <= full["order_count"],
                "invalid reservation breach inventory")
        breach_orders = self.breach_orders
        for row in breaches:
            fields(row, RESERVATION_FIELDS)
            order = identifier(row["order_id"])
            require(order not in breach_orders, "duplicate reservation breach order")
            breach_orders.add(order)
            for key in RESERVATION_LABELS:
                require(row[key] is None or type(row[key]) is str,
                        "invalid retained reservation label")
            for key in RESERVATION_DECIMALS:
                if row[key] is not None:
                    require(type(row[key]) is str, "invalid retained reservation decimal")
                    # These are diagnostic values, not an assertion of
                    # positive or usable reservation capital.
                    native_decimal(row[key].removeprefix("-"))
            for key in RESERVATION_TIMES:
                if row[key] is not None:
                    attest.timestamp(row[key])
            if row["parent_allocation_id"] is not None:
                identifier(row["parent_allocation_id"])
            for fill in ids(row["fill_ids"], MAX_FILLS):
                require(fill not in self.reservation_fills, "reservation fill repeated across orders")
                require(fill not in self.orphan_fills, "orphan fill claimed by reservation")
                self.reservation_fills.add(fill)
                self.link(fill, order)
        require(breach_orders == {order for order, _ in
                                  self.codes.get("persisted_reservation_breach", set())},
                "reservation breach rows differ from exception orders")
        require(all(fill in self.reservation_fills
                    for fill, owner in self.known_fill_owner.items() if owner in breach_orders),
                "breached order exception fill missing from reservation inventory")
        self.statuses = statuses

    def code_count(self, code):
        return len(self.codes.get(code, set()))

    def link(self, fill, order):
        require(self.known_fill_owner.get(fill, order) == order,
                "conflicting retained fill ownership")
        self.known_fill_owner[fill] = order

    def observe(self, created, fills, filled_orders):
        index = len(self.window_orders)
        self.window_orders.append(filled_orders)
        self.orders.update((order, index) for order in created)
        known_orders = set()
        reserved_orders = set()
        known_count = 0
        reserved_count = 0
        for fill in fills:
            if fill in self.known_fill_owner:
                order = self.known_fill_owner[fill]
                require(order in filled_orders, "retained fill owner absent from activity window")
                self.fill_windows[fill] = index
                known_count += 1
                known_orders.add(order)
                if fill in self.reservation_fills:
                    reserved_orders.add(order)
                    reserved_count += 1
        require(filled_orders & self.breach_orders <= reserved_orders,
                "breached order activity missing reservation fill")
        if filled_orders <= self.breach_orders:
            require(reserved_count == len(fills),
                    "breached order window has unlisted fills")
        # Each remaining distinct order needs at least one remaining fill.
        require(len(filled_orders - known_orders) <= len(fills) - known_count,
                "window fill inventory cannot cover retained order identities")

    def finish(self, filled_orders, amounts_available):
        created = set(self.orders)
        require(self.exception_orders <= created, "exception order absent from creation inventory")
        require(self.orphan_orders.isdisjoint(created), "orphan order present in creation inventory")
        require(set(self.known_fill_owner) == set(self.fill_windows),
                "retained exception or reservation fill absent from activity inventory")
        require(filled_orders - created == self.orphan_orders,
                "filled order absent from creation inventory without orphan exception")
        require(all(self.fill_windows[fill] <= self.orders[order] for fill, order in self.predates),
                "predates-order exception contradicts activity window")
        predates_windows = {(self.fill_windows[fill], order) for fill, order in self.predates}
        for index, orders in enumerate(self.window_orders):
            for order in orders & created:
                if index < self.orders[order]:
                    require((index, order) in predates_windows,
                            "fill activity precedes creation window without exception")
        if amounts_available:
            require(len(filled_orders) >= self.statuses.get("Filled", 0)
                    + self.statuses.get("PartiallyFilled", 0),
                    "filled order inventory below completed and partial status counts")


def review_partition(selection, full, windows):
    """Check report projections without claiming source authentication from totals."""
    expected = attest.interval(selection["coverage"])
    require(len(windows) == len(selection["windows"]), "window inventory mismatch")
    orders, fills, refusals = (full[k] for k in
                               ("order_count", "fill_count", "pre_trade_risk_refusal_count"))
    require(orders <= MAX_ORDERS and fills <= MAX_FILLS and refusals <= MAX_REFUSALS,
            "snapshot exceeds review bounds")
    statuses = counts(full["order_status_counts"])
    submission = counts(full["submission_state_counts"])
    require(sum(statuses.values()) == orders and sum(submission.values()) == orders,
            "snapshot status counts mismatch")
    require(statuses.get("New", 0) + statuses.get("PartiallyFilled", 0) == full["working_orders"],
            "snapshot working order count mismatch")
    refusal_rows = refusal_index(full["pre_trade_risk_refusals"])
    require(len(refusal_rows) == refusals, "snapshot refusal count mismatch")
    integrity = SnapshotIntegrity(full, statuses, submission)
    exceptions = full["exceptions"]
    require(type(full["reconciled"]) is bool and full["reconciled"] == (not exceptions),
            "inconsistent snapshot reconciliation")
    amounts_available = all(item["code"] in WARNING_ONLY for item in exceptions)
    created, filled, filled_orders, refused = set(), set(), set(), set()
    quantities, fees = Counter(), Counter()
    previous = expected[0]
    # Decimal's default precision (28) is too small for native 96-bit
    # coefficients plus differing scales and multiple partitions.
    with localcontext() as ctx:
        ctx.prec = 100
        for window in windows:
            start, end = attest.interval(window["window"])
            require(start == previous and end <= expected[1], "window gap, overlap or order mismatch")
            previous = end
            for target, source in (
                ("database", "database"), ("schema", "schema"),
                ("snapshot_journal_sha256", "journal_sha256"),
                ("snapshot_reconciled", "reconciled"),
                ("snapshot_order_count", "order_count"),
                ("snapshot_fill_count", "fill_count"),
                ("snapshot_refusal_count", "pre_trade_risk_refusal_count"),
                ("snapshot_exceptions", "exceptions"),
                ("snapshot_reservation_breaches", "reservation_breaches"),
            ):
                require(audit.canonical(window[target]) == audit.canonical(full[source]),
                        "window snapshot differs from complete export")
            current_fills = ids(window["fill_ids"], MAX_FILLS)
            current_orders = ids(window["filled_order_ids"], MAX_ORDERS)
            require(len(current_orders) <= len(current_fills), "too many filled orders")
            require(bool(current_orders) == bool(current_fills), "missing filled order identity")
            current_created = ids(window["created_order_ids"], MAX_ORDERS)
            add_disjoint(created, current_created)
            add_disjoint(filled, current_fills)
            filled_orders.update(current_orders)
            integrity.observe(current_created, current_fills, current_orders)
            current_refusals = refusal_index(window["risk_refusals"])
            for key, row in current_refusals.items():
                require(key in refusal_rows and audit.canonical(refusal_rows[key]) == audit.canonical(row),
                        "window refusal differs from snapshot")
                require(start <= attest.timestamp(row["occurred_at"]) < end,
                        "refusal outside selected window")
            add_disjoint(refused, set(current_refusals))
            require(counts(window["risk_refusal_counts_by_code"]) == refusal_counts(current_refusals.values()),
                    "window refusal code counts mismatch")
            if amounts_available:
                require(window["amounts"] is not None, "available window amounts missing")
                q, f = window_amounts(window["amounts"], len(current_fills))
                quantities.update(q)
                fees.update(f)
            else:
                require(window["amounts"] is None, "structural exception requires amount suppression")
        require(previous == expected[1], "window coverage does not reach selected end")
        require(len(created) == orders and len(filled) == fills and refused == set(refusal_rows),
                "window activity does not partition snapshot counts")
        integrity.finish(filled_orders, amounts_available)
        if amounts_available:
            q, f = complete_amounts(full)
            require(dict(quantities) == q and dict(fees) == f, "window totals differ from complete export")
    return {
        "partitioned_order_count": len(created),
        "partitioned_fill_count": len(filled),
        "partitioned_refusal_count": len(refused),
        "distinct_filled_order_count": len(filled_orders),
        "native_amount_totals_matched": amounts_available,
        "snapshot_reconciled": full["reconciled"],
        "snapshot_exception_count": len(exceptions),
    }


def read_pin(stack, root, pin, maximum):
    name, digest = file_pin(pin)
    data, _ = stack.enter_context(audit.pinned_regular(root / name, maximum, digest))
    return data


@contextmanager
def admitted_partition(args):
    """Keep every pinned input open until the caller finishes verification.

    No receipt is published here. In particular, a replay caller must finish
    the entire admitted partition and exit the descriptor scope first.
    """
    root = args.manifest.absolute().parent
    with ExitStack() as stack:
        raw, _ = stack.enter_context(audit.pinned_regular(args.manifest, MAX_MANIFEST, args.manifest_sha256))
        selected = manifest(raw)
        require(args.manifest.name not in {file_pin(selected["public_key"])[0],
                *(file_pin(pin)[0] for entry in [selected["complete"], *selected["windows"]]
                  for pin in entry.values())}, "manifest aliases evidence")
        key = read_pin(stack, root, selected["public_key"], audit.MAX_PUBLIC_KEY)
        total_bytes = 0
        values, receipts, inputs = [], [], []
        for index, entry in enumerate([selected["complete"], *selected["windows"]]):
            selection_bytes = read_pin(stack, root, entry["selection"], attest.MAX_SELECTION)
            report_bytes = read_pin(stack, root, entry["report"], min(attest.MAX_REPORT,
                                    MAX_TOTAL_REPORT_BYTES - total_bytes))
            total_bytes += len(report_bytes)
            signature = read_pin(stack, root, entry["signature"], audit.SIGNATURE_BYTES)
            pin = attest.selected(selection_bytes)
            require(pin.get("expected_journal_sha256") == selected["journal_sha256"],
                    "missing or mismatched independent journal pin")
            statement = attest.validate_export(selection_bytes, report_bytes)
            require(statement["database_identity_sha256"] == selected["database_identity_sha256"]
                    and statement["journal_sha256"] == selected["journal_sha256"],
                    "export differs from selected snapshot")
            require(statement["report_kind"] == ("complete" if index == 0 else "window"),
                    "incorrect export kind in inventory")
            verified = audit.verify_signature(attest.message(statement), key, signature,
                                              selected["signer_key_sha256"])
            inputs.append((selection_bytes, report_bytes, statement))
            values.append(audit.parse(report_bytes, attest.MAX_REPORT)["report"]["value"])
            receipts.append({"report_sha256": statement["report_sha256"],
                             "selection_sha256": statement["selection_sha256"],
                             "signature_sha256": verified["reviewer_signature_sha256"],
                             "window": statement["window"]})
        result = review_partition(selected, values[0], values[1:])
        receipt = {
            "schema_version": 1,
            "kind": "restricted_execution_window_partition_review",
            "manifest_sha256": attest.sha(raw),
            "database_identity_sha256": selected["database_identity_sha256"],
            "journal_sha256": selected["journal_sha256"],
            "signer_key_sha256": selected["signer_key_sha256"],
            "coverage": selected["coverage"],
            "exports": receipts,
            **result,
            "signatures_verified": True,
            "database_replayed": False,
            "exchange_reconciliation_verified": False,
            "regulatory_certification": False,
        }
        yield receipt, inputs


def review(args):
    with admitted_partition(args) as (receipt, _):
        pass
    audit.write_exclusive(args.output, audit.canonical(receipt))
    return receipt


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--manifest-sha256", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        result = review(args)
    except (ValueError, TypeError, KeyError, OSError, OverflowError, RecursionError,
            subprocess.SubprocessError):
        print("execution window partition review refused", file=sys.stderr)
        return 1
    print(audit.canonical(result).decode("ascii"), end="")
    return 0 if result["snapshot_reconciled"] else 2


if __name__ == "__main__":
    sys.exit(main())
