# F04.05 — Managed multi-asset opening equity preview

## Contract

Exercise the public read-only multi-asset opening equity preview
on an actual managed PostgreSQL-backed no-order boundary. Bind
a distinct BTCUSDT/BNBUSDT strategy identity and predecessor;
independently collect the opening allocation and account wallet
before the startup claim. Preserve closing wallet evidence,
empty strategy-owned positions, exact scoped instruments, actual
registered risk handoffs and completed observation history.

Use the fixture's source-availability clock. The separately
selected pre-start history ends at the checkpoint, starts
strictly before the five-minute lookback, and contains BTC mark
100 and BNB mark 300. Persist and reopen the observation receipt.
The managed cold run observes BTC mark 110, then a BTC trade at
110 and BNB trade at 300. Both executable-market trade observations
are required by the existing managed health gate: a MarkPrice
alone is not executable-market readiness. The BNB trade must
not populate the risk mark map. Seed reporting prices separately
from risk marks.

| Asset | Balance | Actual first risk mark | Preview mark |
|---|---:|---:|---:|
| BNB | 1 | Missing (unit fallback) | 300 |
| BTC | 4 | 110 | 110 |
| USDT | 1000 | Quote (unit) | Quote (unit) |

All three actual risk samples have zero applied fills and
equity 1441 USDT. The public preview reconstructs 1740 USDT
from exact balance-times-mark arithmetic, with BNB source time
at the predecessor checkpoint and BTC source time at the first
completed observation. Compare the actual retained first inputs,
valuation and dispatched value, and require the preview to
report the numerical mismatch without granting authority.

## Refusal and persistence

Independently qualify the actual receipt-bound transition before
preview inspection. Missing BNB mark, a mark already stale at
the predecessor, and a BNB mark fresh at the predecessor but
expired at the actual first sample all refuse EquityMismatch.
Altered history against the selected receipt also refuses.
Actual cold risk progression must still refuse EquityMismatch
after the valid counterfactual preview. Reopen the same durable
opening observation receipt again and compare a fresh preview;
requalify the actual transition and verify the original coherent
boundary and one-time claim remain unchanged. No runnable state
is issued and no live valuation or startup gate is changed.

## Verification and scope

269 OMS/EMS/live-trading tests passed with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting
and diff checks with Rust 1.99.0 locked. The managed callbacks,
checkpoint publication and read-only reinspection are actual,
with mocked exchange and market evidence. The first fixture
attempt refused publication until both scoped instruments received
executable-market observations; no production gate was weakened.
Full workspace build/test, remote CI, independent review,
real-exchange evidence and actual ledger/risk restoration remain
outstanding.

## Next

Specify sealed pre-event multi-asset risk mark initialization
evidence binding owner, predecessor, independently collected
allocation, scope, selected history and source timestamps.
Qualify the isolated seeded equity projection without applying
it to live state or issuing a restoration permit. Preserve
exact arithmetic, flat-only successor admission and existing
startup authority gates.
