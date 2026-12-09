"""Independent public exchangeInfo comparison, including legacy receipt fences."""
import json
import unittest

import canary_audit as audit
import review_context_qualification as review
import test_review_context_qualification as legacy
from test_review_context_qualification import fixture


def rule_fixture(product):
    selected, receipt = fixture(product)
    row = {
        "symbol": "BTCUSDT", "status": "TRADING", "baseAsset": "BTC", "quoteAsset": "USDT",
        "filters": [
            {"filterType": "PRICE_FILTER", "tickSize": "0.01000000"},
            {"filterType": "LOT_SIZE", "stepSize": "0.00100000", "minQty": "0.001", "maxQty": "20"},
            {"filterType": "MARKET_LOT_SIZE", "stepSize": "0"},
        ],
    }
    if product == "Spot":
        row["isSpotTradingAllowed"] = True
    else:
        row.update(pair="BTCUSDT", contractType="PERPETUAL", marginAsset="USDT")
    raw = audit.canonical({"symbols": [row]})
    receipt["current_rules"] = {
        "source": review.RULE_SOURCES[product],
        "symbol": "BTCUSDT", "asset_class": product, "base_currency": "BTC",
        "quote_currency": "USDT", "requested_at": "2026-12-09T11:59:55Z",
        "received_at": "2026-12-09T11:59:59Z", "payload_sha256": review.digest(raw),
        "price_tick": "0.01", "quantity_step": "0.001", "min_quantity": "0.001",
        "max_quantity": "20",
    }
    return selected, receipt, raw


def evaluate(product, selected, receipt, raw):
    return review.review_one(product, audit.canonical(selected), audit.canonical(receipt), 0, raw)


def repin(receipt, info):
    raw = audit.canonical(info)
    receipt["current_rules"]["payload_sha256"] = review.digest(raw)
    return raw


class CurrentRuleTests(unittest.TestCase):
    def test_both_products_preserve_exact_original_response_identity(self):
        for product in review.PRODUCTS:
            selected, receipt, raw = rule_fixture(product)
            result = evaluate(product, selected, receipt, raw)
            self.assertTrue(result["current_modeled_rule_comparison_verified"])
            self.assertEqual(result["current_rule_response_sha256"], review.digest(raw))
            self.assertTrue(result["selected_source_claim_complete"])

    def test_raw_bytes_required_no_relabeling_or_digest_substitution(self):
        for product in review.PRODUCTS:
            selected, receipt, raw = rule_fixture(product)
            with self.assertRaises(ValueError):
                evaluate(product, selected, receipt, None)
            with self.assertRaises(ValueError):
                evaluate(product, selected, receipt, raw + b" ")
            receipt.pop("current_rules")
            with self.assertRaises(ValueError):
                evaluate(product, selected, receipt, raw)
            result = evaluate(product, selected, receipt, None)
            self.assertFalse(result["current_modeled_rule_comparison_verified"])
            self.assertIsNone(result["current_rule_response_sha256"])

    def test_receipt_fields_independently_recomputed(self):
        for key, value in [
            ("source", "https://demo-fapi.binance.com/fapi/v1/exchangeInfo"),
            ("asset_class", "Perpetual"), ("symbol", "ETHUSDT"),
            ("base_currency", "ETH"), ("quote_currency", "USDC"),
            ("price_tick", "0.1"), ("quantity_step", "0.01"),
            ("min_quantity", "0.002"), ("max_quantity", "21"),
        ]:
            selected, receipt, raw = rule_fixture("Spot")
            receipt["current_rules"][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                evaluate("Spot", selected, receipt, raw)

    def test_freshness_boundary_uses_original_run_not_review_clock(self):
        selected, receipt, raw = rule_fixture("Spot")
        e = receipt["current_rules"]
        e.update(requested_at="2026-12-09T11:59:06Z", received_at="2026-12-09T11:59:16Z")
        self.assertTrue(evaluate("Spot", selected, receipt, raw)["current_modeled_rule_comparison_verified"])
        for key, value in [
            ("requested_at", "2026-12-09T11:59:05.999999999Z"),
            ("received_at", "2026-12-09T11:59:16.000000001Z"),
            ("received_at", "2026-12-09T11:59:05Z"),
        ]:
            selected, receipt, raw = rule_fixture("Spot")
            receipt["current_rules"].update(requested_at="2026-12-09T11:59:06Z",
                                            received_at="2026-12-09T11:59:16Z")
            receipt["current_rules"][key] = value
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                evaluate("Spot", selected, receipt, raw)

    def test_repin_does_not_admit_different_product_status_or_contract(self):
        for product, key, value in [
            ("Spot", "isSpotTradingAllowed", False), ("Spot", "status", "BREAK"),
            ("Spot", "baseAsset", "ETH"), ("Spot", "contractType", "PERPETUAL"),
            ("Perpetual", "marginAsset", "BTC"), ("Perpetual", "pair", "ETHUSDT"),
            ("Perpetual", "contractType", "CURRENT_QUARTER"),
        ]:
            selected, receipt, raw = rule_fixture(product)
            info = json.loads(raw)
            info["symbols"][0][key] = value
            with self.subTest(product=product, key=key), self.assertRaises(ValueError):
                evaluate(product, selected, receipt, repin(receipt, info))

    def test_filter_duplicates_missing_values_and_numeric_wire_types(self):
        for mode in ("duplicate_symbol", "duplicate_price", "missing_lot", "numeric_tick",
                     "invalid_minimum", "wrong_increment", "too_small_maximum"):
            selected, receipt, raw = rule_fixture("Spot")
            info = json.loads(raw)
            row = info["symbols"][0]
            filters = row["filters"]
            if mode == "duplicate_symbol":
                info["symbols"].append(row)
            elif mode == "duplicate_price":
                filters.append(filters[0])
            elif mode == "missing_lot":
                filters.pop(1)
            elif mode == "numeric_tick":
                filters[0]["tickSize"] = 1
            elif mode == "invalid_minimum":
                filters[1]["minQty"] = "0.0015"
            elif mode == "wrong_increment":
                filters[1]["stepSize"] = "0.01"
            else:
                filters[1]["maxQty"] = "0.0001"
            with self.subTest(mode=mode), self.assertRaises(ValueError):
                evaluate("Spot", selected, receipt, repin(receipt, info))

    def test_duplicate_wire_keys_and_nonfinite_numbers_rejected(self):
        for replacement in (b'"tickSize":"0.01","tickSize":"0.01000000"',
                            b'"tickSize":NaN'):
            selected, receipt, raw = rule_fixture("Spot")
            raw = raw.replace(b'"tickSize":"0.01000000"', replacement)
            receipt["current_rules"]["payload_sha256"] = review.digest(raw)
            with self.assertRaises(ValueError):
                evaluate("Spot", selected, receipt, raw)


class CurrentPairTests(unittest.TestCase):
    def setUp(self):
        self.base = legacy.PairTests()
        self.base.setUp()
        self.addCleanup(self.base.temp.cleanup)

    def test_required_pair_checks_independent_raw_file_pins(self):
        args = self.base.args
        args.require_current_rules = True
        with self.assertRaises(ValueError):
            review.review_pair(args)
        for prefix, product in (("spot", "Spot"), ("usdm", "Perpetual")):
            selected, receipt, raw = rule_fixture(product)
            self.base.put(prefix, "selection", selected)
            self.base.put(prefix, "receipt", receipt)
            self.base.put(prefix, "rule_response", json.loads(raw))
        result = review.review_pair(args)
        self.assertTrue(result["both_current_modeled_rule_comparisons_verified"])
        self.assertFalse(result["current_full_trading_rules_qualified"])
        self.assertFalse(result["historical_archive_authenticated"])
        self.assertFalse(result["exchange_source_authenticity_verified"])
        args.usdm_rule_response.write_bytes(args.usdm_rule_response.read_bytes() + b" ")
        with self.assertRaises(ValueError):
            review.review_pair(args)

    def test_legacy_remains_reviewable_but_never_current_rule_qualified(self):
        result = review.review_pair(self.base.args)
        self.assertTrue(result["both_selected_source_claims_complete"])
        self.assertFalse(result["both_current_modeled_rule_comparisons_verified"])
        self.base.args.require_current_rules = True
        with self.assertRaises(ValueError):
            review.review_pair(self.base.args)


if __name__ == "__main__":
    unittest.main()
