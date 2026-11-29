# F04.05 — Managed seeded executions

## Contract and fixture

Extend the existing managed execution progression fixture with
a dedicated multi-asset case. Do not change production replay,
market readiness, order admission or startup authority. Scope
the recovered manager and strategy checkpoint to BNBUSDT and
BTCUSDT before recovery. Independently collect an opening wallet
of 1 BNB, zero BTC and 100000 USDT; select completed pre-start
BNB 300 and BTC 100 marks. Seal 100300 USDT opening equity and
retain both receipts before the startup claim. The zero BTC
allocation does not require a nonzero equity input. The BNB
trade establishes executable-market readiness without replacing
the independent risk mark or triggering a BTC order.

Drive two actual managed BTC orders via the existing OMS/EMS
mock exchange update path, waiting for each terminal callback
before sending the next observation. Buy 1.001 BTC at 100 with
0.001 BTC native fee (net 1 BTC); sell 1 BTC at 110 with
0.11 USDT quote fee. Independently program exchange terminal
evidence and settled wallet; collect the closing wallet and
qualify the actual receipt-bound transition. Net quote gain
is 9.79 USDT; closing BTC is zero and BNB remains 1.

| Retained observation | Applied fills | BTC balance | USDT balance | Seeded equity | Actual equity |
|---|---:|---:|---:|---:|---:|
| BNB trade | 0 | 0 | 100000 | 100300 | 100001 |
| BTC buy trade | 0 | 0 | 100000 | 100300 | 100001 |
| BTC mark 110 after buy | 1 | 1 | 99899.9 | 100309.9 | 100010.9 |
| BTC sell trade | 1 | 1 | 99899.9 | 100309.9 | 100010.9 |
| BTC mark 110 after sell | 2 | 0 | 100009.79 | 100309.79 | 100010.79 |

Independently verify the exact retained cursors, complete
sample balance rows, mark source provenance, selected opening
mark and transition digests, and applied-fill prefixes (2,4).
BNB mark provenance is unchanged throughout; BTC has the
actual post-buy mark source only while nonzero. Actual samples
retain unit fallback for BNB rather than a fabricated seeded
valuation. Validate the closing ledger is flat (including retained zero-quantity
position rows) with exact
wallet balances, two fee decisions (base and quote), historical
fee value 0.21, and no external fee. The actual receipt-bound
transition independently reconciles marked fees and cash flows.

Require create-new opening evidence retention, wrong selected
digest refusal, no-order-only seeded API refusal on the
executed boundary and actual cold risk progression refusal.
Reopen the original sealed mark receipt and reproduce the
complete qualified history. Requalify the actual transition
and verify the one-time claim and acknowledged boundary are
unchanged. This is an inspection-only counterfactual, not a
claim that live consumed the independently selected marks.

## Verification and limits

An initial strengthened test incorrectly required an empty
position vector after the round trip. The retained zero-quantity
row is valid flat evidence; verify zero quantity instead. No
production position or safety semantics were changed.

271 OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting
and diff checks with Rust 1.99.0 locked. The managed fixture
uses mocked exchange and market evidence. Full workspace
build/test, remote CI, independent review and real-exchange
qualification remain outstanding. No production code,
runnable restoration or startup admission changes.

## Next

Seal the complete seeded execution equity history in a bounded
durable witness that binds both selected digests, every cursor,
application prefix, exact projected inputs and mark source
rows, and separately retained actual samples. Require
create-new persistence, independent digest selection and
fresh qualification before comparison. Preserve all startup
authority gates and flat-only successor admission.
