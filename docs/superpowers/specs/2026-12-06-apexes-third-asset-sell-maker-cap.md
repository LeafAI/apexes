# F02.05 — Third-asset Spot sell fee cap

## Decision

A third-asset Spot sell fee can be reserved before dispatch only when the
maximum execution price is enforced by the exchange. A normal `MARKET` sell
has no price bound. A normal `LIMIT` sell price is a minimum acceptable sell
price, not a maximum execution price, so neither is sufficient to reserve a
maximum third-asset fee.

Add an explicit `OrderType::LimitMaker` (Binance `LIMIT_MAKER`, post-only)
whose `price` is the maximum execution price for a sell. Binance rejects a
post-only order if it would immediately take liquidity; once resting, fills
execute at the maker's limit price. The order may remain unfilled or be
rejected and is never silently converted to `MARKET` or ordinary `LIMIT`.

## Safety contract

- `LimitMaker` requires a positive price and is supported only for Binance
  Spot in the live gateway. Other live gateways refuse it explicitly.
- Preflight validates current symbol/order-type, quantity, price, notional,
  percent-price and wire-precision filters. It rounds the price down, never
  above the caller's cap. OMS rejects any conformance that raises the cap.
- A third-asset fee on a Spot sell is permitted only for `LimitMaker`; the
  reservation uses `quantity * capped_price * discounted_rate / fee_asset_quote_price`
  rounded away from zero, with fresh fee-asset free balance and conversion.
  Ordinary market/limit sells with third-asset discounts remain fail-closed.
- Persist the maker order's price and the existing reservation evidence before
  dispatch. Reconciliation latches a durable reservation breach if any sell
  fill exceeds the retained maker cap; it never discards an authoritative fill.
- `LIMIT_MAKER` is not modeled by historical backtest/paper execution and is
  rejected there rather than simulated as an ordinary limit order.
- Exchange order evidence parses `LIMIT_MAKER` distinctly so restart and
  account reconciliation preserve the order's actual type.

## Compatibility and verification

Existing order types and existing schema migrations remain unchanged. Add a
new immutable OMS migration to widen the risk-refusal order-type constraint.
Exercise serde/schema round trips, unsupported gateways, passive cap rounding,
filter refusal, exact third-asset reservation, post-only wire mapping, fill
price breach, recovery/reconciliation and no-fallback behavior. Add an ignored
Binance Testnet `/api/v3/order/test` qualification for a LIMIT_MAKER sell;
never create a live order as part of this qualification.

This does not authorize market sells with third-asset fees, guarantee a fill,
or complete the separate live-service F02.05 qualification.
