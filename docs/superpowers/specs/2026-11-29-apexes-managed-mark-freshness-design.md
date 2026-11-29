# F04.05 — Managed causal mark histories

## Contract

Exercise three separately preserved PostgreSQL-backed managed
no-order histories. Each starts with independently collected
0.498498 BTC and 99955 USDT, no owned position, and actual
registered risk callbacks. The opening allocation and closing
wallet are independently selected before and after the run.

Use the existing live ConsumerUtc observation policy. Select
event bytes from the test's script and independently retain
completed availability times from the strategy callback's
context, rather than deriving the selected receipt from the
durable observation capture. Require the first mark to be
fresh at the first sample and explicit monotonic consumer
availability. The initial BTC mark is 110 USDT; quote balance
has no mark. Initial equity is exactly 100009.83478 USDT.

## Scenarios

- Expired: the first mark starts approximately 290 seconds old.
  Deliver a subsequent trade after its original source timestamp
  exceeds the five-minute bound. The ordinary runtime retains the
  prior mark and produces self-consistent equity; the independent
  transition qualifies but risk progression refuses EquityMismatch.
- Replacement: start with the same near-expiry mark; deliver a
  new 120 USDT mark after the old mark expires, before another
  valuation sample. Follow with a trade. Both new samples use
  the fresh 120 mark and equity 100014.81976 USDT. Independent
  risk progression qualifies. Write and reopen the durable witness,
  refuse overwrite and wrong digest, and compare a fresh inspection.
- Reordered: deliver a newer 110 source, followed by a 120 mark
  whose source timestamp is one second earlier despite advancing
  consumer availability. Both marks are fresh by age; the actual
  runtime map overwrites the value, but independent progression
  refuses EquityMismatch specifically.

Explicitly compare all actual equity inputs, zero fills, balances,
absence of owned inventory, and registered handoffs. Requalify
each receipt-bound transition independently; verify its original
boundary and one-time claim remain unchanged. Do not synthesize
missing marks, alter the durable capture, relax receipt chronology
or change live runtime risk admission.

Controlled delivery delays are approximately 11–12 seconds in
each expiry/replacement case. This keeps genuine consumer-clock
qualification without waiting five minutes or fabricating consumer
time. Source-age assertions also catch an unintentionally expired
opening mark. Exchange and market evidence are mocked.

## Verification

267 OMS/EMS/live-trading tests with disposable PostgreSQL, no
failures or ignored; strict workspace Clippy, formatting and diff
checks with Rust 1.99.0 locked. Full workspace build/test, remote
CI, independent review and real-service qualification remain open.
The existing single-event cold-start valuation cannot qualify
multiple nonzero opening nonquote assets; do not infer values.

## Next

Specify and independently qualify complete multi-asset opening
valuation evidence with causal provenance, exact initial equity
and refusal of missing or stale marks, preserving flat-only
successor admission and all startup authority gates.
