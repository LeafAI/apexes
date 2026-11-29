# F04.05 — Managed seeded mark histories

## Contract and fixture

Exercise the public receipt-bound seeded equity history API
on three independently preserved PostgreSQL-backed managed
no-order boundaries. Each has a separately collected opening
and closing wallet, exact 1 BNB / 4 BTC / 1000 USDT allocation,
complete scoped instrument and observation evidence, and actual
opening/closing risk handoffs. Retain and reopen the independent
pre-start observation receipt and the sealed opening mark receipt
before starting the managed loop. Pre-start marks BNB 300 and
BTC 100 imply sealed equity 1700 USDT.

The first retained event is a BTC mark 110 in every history.
All first seeded samples qualify at 1740 USDT; actual cold
equity is 1441 because BNB is unmarked. Verify the exact
first cursor and mark source timestamps. Independently qualify
the actual transition before inspecting the seeded history.

| History | Subsequent observations | Expected |
|---|---|---|
| Replacement | Fresh BNB mark 310, BTC and BNB trades | Qualified, 1740 then 1750 USDT |
| Expiration | BTC and BNB trades after original BNB source expires | EquityMismatch |
| Regression | BTC mark 120 with source one second earlier than first BTC mark, then both trades | EquityMismatch |

The delayed histories use the consumer clock: BNB source time
is 280 seconds before the checkpoint, which is about 10
seconds before first execution of the loop. Delay the later
observations by 12 seconds; assert the first BNB mark is
fresh and the next sample lies beyond the five-minute source
age. A fresh BNB replacement must qualify at that later
sample without changing BTC source provenance. The reordered
history has a fresh BNB mark and a fresh but regressing BTC
source, so the failure cannot be attributed to stale BNB.
Wait for actual source availability before delivering future
trade events; this preserves the clock contract. Each feed
contains executable trade observations for both scoped
instruments, preserving the managed health gate.

For the qualifying history, compare every cursor, all nonzero
balance/mark inputs, full mark source rows, exact projected
equity, retained sample ordinal, zero applied fills, exact
actual equity and both receipt digests. Actual equity becomes
1750 at the BNB replacement; the initial actual sample remains
1441. Reopening both receipts must reproduce the full history.
Both negative histories must independently qualify their
first seeded sample and then refuse the complete history.
Actual receipt-bound cold risk progression refuses for all
three histories. Independently requalify the actual transition
and original sealed receipt after inspection and verify the
one-time claim and acknowledged boundary remain unchanged.

## Verification and limits

The initial reordered fixture attempted to deliver a future
trade under the consumer clock; the managed clock correctly
refused. The fixture now waits for source availability while
preserving the intentionally regressing mark source time.
No production code or safety gate is changed.

270 OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting
and diff checks with Rust 1.99.0 locked. Exchange and market
evidence mocked. Full workspace build/test, remote CI,
independent review and real-exchange qualification remain
outstanding. This qualifies only a counterfactual projection,
not actual runtime mark consumption or restoration authority.

## Next

Specify and qualify isolated seeded equity reconstruction
across independently retained execution application prefixes.
Maintain exact cash-flow and balance reconciliation, per-sample
mark source provenance and separate actual cold samples.
Refuse unsupported arithmetic and fill evidence; preserve
flat-only successor admission and all startup authority gates.
