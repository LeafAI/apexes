# Authenticated USD-M wallet observation boundary (F04.03 / #253)

The existing combined account balance interface adds the Spot and USD-M
wallet quantities for a currency. That ledger interface is unchanged; it
cannot be used as evidence of futures collateral availability.

The new optional `ExecutionGateway::usdm_wallet_snapshot` interface
returns a typed USD-M-only observation. Unsupported adapters return an
error, and a Binance Spot-only gateway refuses before any request.
The Binance implementation reads the existing authenticated
`GET /fapi/v2/balance` endpoint, with a five-second request budget
including transport retries and time synchronization. It does not read
Spot, submit orders, change leverage, or move funds.

The response admits exact plain decimal strings and required typed
fields. It preserves wallet, cross-wallet, cross unrealized PnL,
available balance, maximum withdrawal and the margin-available flag
separately. Signed balances, PnL and availability are not clamped to
zero. A negative maximum withdrawal, invalid or duplicate asset, missing
required field, or invalid asset update timestamp refuses the complete
snapshot. A zero update timestamp is represented as absent; an older
last-update time does not itself make a newly fetched balance stale.
Incidental account aliases are not retained. HTTP/parse errors do not
include the raw account payload.

Admission limits the already received response to 256 KiB before JSON
decoding, and the resulting inventory to 128 distinct asset rows. This
is an observation/decoder bound, not a new transport-level body cap.
The request and receipt timestamps must be causal and no more than five
seconds apart. Observation expiry is measured from request start,
including the inclusive 30-second age boundary, not from the asset's
last update. No projection is available before receipt. Subsequent
callers must enforce their independent wall-clock freshness at the
actual decision boundary.

The quote observation is scoped to a full supported Binance linear
unit-multiplier perpetual instrument with explicit USDT or USDC
settlement/quote currency. A missing asset is unavailable, not zero.
USDT and USDC amounts are not summed or converted. A detached observation
cannot be attached to another symbol, product or changed instrument
metadata. The margin-available flag describes a venue-reported asset
property; it does not establish that the account is using multi-assets
mode or that all balances can be used as collateral.

This batch establishes the gateway and core observation contract only.
It deliberately does not introduce background requests, a strategy
context cache, a Drift accessor, account allocation, a margin calculation
or trading admission. Available balance and maximum withdrawal are not
strategy spendable capital or guarantees of successful orders or
withdrawals. The existing separately reconciled demo account observation
and the local ledger margin view remain distinct. The tests use local
signed HTTP fixtures, not actual venue accounts or credentials.
