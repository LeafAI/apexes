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
Full live-service behavior and the third-asset sell maximum-execution-price
bound remain separate acceptance constraints.

## Latest qualification attempt

The named ignored test was attempted on 2026-12-03 using the local Spot
Test Network HMAC credentials. It stopped before the first authenticated
request because the Rust REST client's `/api/v3/time` sample exceeded its
one-second request deadline (`time_request_failed`); the signed request was
not sent. A separate unauthenticated `curl` probe reached the same endpoint,
but that does not qualify authenticated account, commission, or order-test
behavior. The live-service acceptance therefore remains open.
