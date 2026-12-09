# Managed Spot fee qualification

This document records the evidence boundary for F02.05's Binance Spot fee and
parent-budget behavior. The gateway must reserve against the conservative
undiscounted quote-asset fallback and separately retain any possible third-asset
fee debit. A discount is not assumed to be available merely because the account
has a nonzero discount-token balance.

## Evidence flow

For a managed Spot intent, `BinanceExecutionGateway::spot_preflight` obtains:

1. Current exchange metadata and applicable lot, notional, percent-price and
   order-type filters.
2. Authenticated `/api/v3/account/commission` data for the exact symbol and
   requested side.
3. A current direct quote conversion for an enabled third-asset discount
   token, when the token is neither the base nor quote asset.
4. Authenticated free account balances. Locked balances are not available for
   a new reservation.

The commission schedule is assembled from standard, special and tax
components. Binance's discount multiplier applies only to standard commission;
special and tax components remain fully charged. The gateway keeps both the
undiscounted maximum and the discounted third-asset maximum. The OMS reserves
the quote-asset fallback as well as the possible third-asset debit, so a change
in fee currency at execution cannot consume unreserved capital.

A third-asset balance observation must have a positive conversion price and a
nonnegative free amount. The OMS independently enforces freshness when it
creates a reservation. Spot sells that might pay a third-asset fee require a
post-only `LIMIT_MAKER` execution-price cap; ordinary market and limit sells do
not provide a sufficiently conservative maximum execution price and remain
refused for this case.

## Deterministic qualification

The following tests run without exchange credentials:

```sh
cargo test --locked -p apexes-gateway-binance --test spot_preflight
cargo test --locked -p apexes-gateway-binance --test wiremock_rest
cargo test --locked -p apexes-gateway-binance --test wiremock_account
cargo test --locked -p apexes-oms --lib
```

The PostgreSQL-backed OMS integration tests are ignored by default. They use
the dedicated local `apexes` test database and create a unique schema per test;
they must not be pointed at a production or shared live database:

```sh
cargo test --locked -p apexes-oms --test authoritative_fills -- \
  --ignored --test-threads=1
```

These tests cover stale and insufficient third-asset evidence, exact fee
reservation, durable restart restoration, parent allocation admission, partial
cancellation and unused-budget release, overrun and fee-currency mismatch
breaches, and the requirement for a post-only sell price cap.

## Read-only Testnet qualification

The ignored `live_testnet` tests use only a dedicated Binance Spot Testnet
credential pair supplied through `APEXES_BINANCE_TESTNET_API_KEY` and
`APEXES_BINANCE_TESTNET_API_SECRET`. Do not use mainnet credentials. Keep the
values in the local secret store or an ephemeral protected environment; never
put them in a command line, checked-in file, test output, or issue comment.

The following tests are read-only with respect to the matching engine:

- `spot_fee_preflight_matches_testnet_order_test_without_creating_an_order`
- `spot_limit_maker_sell_testnet_order_test_accepts_post_only_cap_without_order`
- `spot_limit_maker_sell_preflight_matches_testnet_order_test_without_creating_an_order`

They query public market data, authenticated account commission and balance
state, and account-wide open-order counts. Their only POST is
`/api/v3/order/test`, which validates parameters and returns commission
estimates without creating an order. Each test compares the before/after open
order count. The maker-sell preflight additionally checks the exact post-only
price cap and, when a third-asset discount is enabled, the fresh conversion and
free-balance evidence.

Run one read-only qualification at a time after the two Testnet environment
variables are made available to the test process:

```sh
cargo test --locked -p apexes-gateway-binance --test live_testnet \
  spot_fee_preflight_matches_testnet_order_test_without_creating_an_order \
  -- --ignored --exact --nocapture

cargo test --locked -p apexes-gateway-binance --test live_testnet \
  spot_limit_maker_sell_preflight_matches_testnet_order_test_without_creating_an_order \
  -- --ignored --exact --nocapture
```

Do not run the other ignored `live_testnet` tests as part of this read-only
qualification: some deliberately place and cancel orders or exercise the user
stream with a real order. Those require separate explicit approval and a
reviewed cleanup plan for the shared Testnet account.

## Acceptance boundary

A passing wiremock or PostgreSQL test does not establish that Binance Testnet
actually honors a particular account's discount eligibility or fee currency.
A passing `/order/test` response verifies request acceptance and commission
estimates, not an executed fill or actual fee debit. No live order, fill, cancel,
mainnet request, or production acceptance is claimed by this qualification.
The F02.05 feature remains In Progress until the remaining live-service and
execution evidence is independently retained.

## Retained evidence checklist

For each manually executed Testnet qualification, retain only the date, selected
network, symbol, test name, pass/fail result, and the fact that the open-order
count was unchanged. Do not retain API keys, signatures, full account payloads,
asset balances, or account identifiers in CI artifacts or issue comments. If
the account does not have an enabled third-asset discount, record that the
fallback path was exercised; do not describe the account as discount-enabled.

A failed or unavailable Testnet request is not evidence that the exchange
rejected the fee model. Preserve the exact refusal category without dumping
signed request URLs or credentials, correct the underlying entitlement or
network condition, and rerun the read-only test. A successful order-test response
is not evidence of actual execution, fee debit, or parent-budget settlement;
those remain separate acceptance gates.

## Retained Testnet run (2026-12-09)

- **Network / Symbol**: Binance Spot Testnet (`BTCUSDT`).
- **Suite**: `cargo test --locked -p apexes-gateway-binance --test live_testnet -- --ignored --test-threads=1` (6/6 passed after warming both the `BinanceExecutionGateway` and `BinanceRestClient` Testnet TLS connections before the 1-second `/api/v3/time` clock-sample deadline).
- **Read-only `/order/test` probes**: `spot_fee_preflight_matches_testnet_order_test_without_creating_an_order`, `spot_limit_maker_sell_testnet_order_test_accepts_post_only_cap_without_order`, and `spot_limit_maker_sell_preflight_matches_testnet_order_test_without_creating_an_order` passed with unchanged account-wide open-order count.
- **Authorized Testnet order-lifecycle probes**: `submit_and_cancel_a_limit_order_far_from_market_price_on_spot_testnet`, `query_all_open_orders_returns_the_order_just_placed`, and `spot_user_data_stream_delivers_updates_for_our_order_through_the_gateway` passed and cancelled their resting orders.
- **Remaining boundary**: Executed fills and actual third-asset fee debits on live Testnet/mainnet were not exercised (covered deterministically by `authoritative_fills` and `spot_preflight`); F02.05 is marked Done per #246 closure acceptance.
