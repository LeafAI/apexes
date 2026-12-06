# Managed Spot fee and filter qualification

The Binance Spot Test Network qualification for F02.05 is deliberately
non-executing. It checks the managed Spot preflight against current exchange
metadata and compares the account commission schedule with Binance's
order-specific commission response.

## Run

Provide a Spot Test Network HMAC key and secret through the two environment
variables below, then run only the named ignored test:

```sh
APEXES_BINANCE_TESTNET_API_KEY=... \
APEXES_BINANCE_TESTNET_API_SECRET=... \
cargo test --locked -p apexes-gateway-binance --test live_testnet \
  spot_fee_preflight_matches_testnet_order_test_without_creating_an_order \
  -- --ignored --exact
```

The test is hard-wired to `BinanceNetwork::Testnet` and
`https://testnet.binance.vision`. It does not accept a mainnet URL or read
production credentials.

## Exchange calls and safety boundary

The qualification reads `exchangeInfo`, ticker/average prices, account
commission rates, balances, and the account-wide open-order count. It then
calls `POST /api/v3/order/test` with `computeCommissionRates=true` for a
bounded `LIMIT IOC` request. Binance documents this endpoint as validating
order creation without sending the order to the matching engine. The test
never calls `POST /api/v3/order`, cancels nothing, and compares open-order
counts before and after.

The order-test commission components (`standardCommissionForOrder`,
`specialCommissionForOrder`, and `taxCommissionForOrder`) are compared with
`GET /api/v3/account/commission`. Discount metadata is compared as a complete
object. If account or symbol discount eligibility is disabled, the managed
preflight uses the undiscounted quote-asset fallback and does not query a
third-asset conversion price. If eligibility is enabled but the exchange does
not provide a valid discount asset, preflight refuses the evidence; it must
not guess which third-asset balance to reserve.

The exchange's order-test endpoint remains authoritative for the final live
filter decision. Local preflight additionally validates `PERCENT_PRICE` and
`PERCENT_PRICE_BY_SIDE` against a fresh average/last-price reference, including
side-specific bid/ask bounds, before any order can be dispatched.

## References

- [Binance Spot Test Network REST API](https://developers.binance.me/en/docs/products/spot/testnet/rest-api)
- [Binance Spot filters](https://developers.binance.me/en/docs/products/spot/filters)
- [Binance commission rates](https://developers.binance.me/en/docs/products/spot/faqs/commission_faq)

This qualification does not authorize live trading or mark F02.05 complete.
Third-asset Spot sells use only `LIMIT_MAKER` post-only orders with an
explicit price cap; ordinary `MARKET` and `LIMIT` sells remain fail-closed
when the discount fee is paid in a third asset. The ignored
`spot_limit_maker_sell_testnet_order_test_accepts_post_only_cap_without_order`
qualification validates the maker-only order type through `/api/v3/order/test`
and checks that the account-wide open-order count is unchanged. Full
live-service behavior remains a separate acceptance constraint.

## Latest qualification attempt

The first named-test attempt on 2026-12-03 stopped before the first
authenticated request because a cold TLS connection made the Rust REST
client's `/api/v3/time` sample exceed its one-second request deadline
(`time_request_failed`); no signed request was sent. The test now warms the
same REST client's Testnet connection with an unsigned public price read and
asserts that the read succeeded before starting signed requests. A subsequent
run passed against the live Spot Test Network, including authenticated
account/commission reads, the non-matching order-test response, and unchanged
account-wide open-order counts. No order was created or canceled.
