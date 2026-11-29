# F04.05 — Seeded circuit-risk projection

## Contract

The actual built-in circuit breaker receives an unpriced sum
of post-application wallet balances, not marked equity. Preserve
this existing runtime behavior and verify actual closing circuit
slots independently using the retained fill callbacks. The
counterfactual changes only the account-floor input to marked
equity. It does not speculate about changed fills or order admission,
modify production circuit code, or authorize resetting live trips.

Freshly requalify the independently selected seeded execution
receipt and opening mark history against the actual transition.
Independently inspect the selected opening and closing actual
risk handoffs and exact journal-bound capture. Require complete
supported registered slot topology, independent pristine
configuration, qualified opening/closing ordering and at least
one actual circuit in-trade monitor.

Reconstruct the same isolated execution ledger and causal marks
as the sealed execution history. Require exactly one retained
registered fill callback per applied fill in application order,
including batch callbacks that observe the same final applied
prefix. At each exact logical observation and applied-fill
prefix independently compare complete retained balance and
position rows to the reconstructed ledger; reject missing,
altered or reordered callbacks and unknown or zero-observation
prefixes. Value the nonzero balances using the marks available
at that logical observation cursor, with the same bounded
arithmetic and freshness checks as seeded equity. Do not borrow
a later equity sample or use execution prices as risk marks.
The retained prefix is a logical time, not a measured wall-clock
callback timestamp or proof of wall-clock mark freshness.

Compare the reconstructed execution sample history and fill
prefixes to the freshly requalified receipt. Independently
advance actual circuit states using the exact retained fill
symbol, position quantity and unpriced balance sum. Advance a
separate projection using the same symbol and quantity but
marked equity at the callback prefix. Retain the original role,
slot index and optional alias; standalone pre-trade slots do
not receive fill callbacks. Return only read-only circuit
slots and callback evidence, with separate actual/projected
closing state and selected evidence digests.

## Evidence

The managed native buy/quote sell multi-asset case independently
checks both complete callback rows, exact fill and observation
prefixes (2,4), original positions (1,0 BTC), and actual
unpriced balance sums (99901.9,100010.79). The hypothetical
marked equities are 100299.9 and 100309.79. The buy uses the
pre-start BTC 100 mark, not the next sample's BTC 110 mark.
BNB remains marked at 300. The actual configured floor is
99000, so both closing circuit states are healthy in this
managed case. Both registered-only and combined-monitor
fixtures preserve exact digests, alias identity, repeatability,
cold-risk refusal and unchanged claims/boundaries.

An independent private ledger fixture verifies exact callback
equity and source rows for interleaved quote/base commission
fills and refuses modified positions/balances, missing or
reordered callbacks. The isolated circuit replay test checks
distinct account trip outcomes for identical fill position
quantities and differing floor inputs, unchanged standalone
pre-trade slots, shared aliases, unsupported slots and missing
alias topology.

## Verification and limits

356 risk/OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting
and diff checks with Rust 1.99.0 locked. Managed exchange and
market evidence mocked. Full workspace build/test, remote CI,
independent review and real-exchange qualification outstanding.
The counterfactual account-floor input is intentionally different
from the actual runtime's unpriced balance sum. This is not a
claim that live risk consumed marked equity.

## Next

Seal a bounded canonical durable seeded circuit-risk witness
binding independent execution and actual risk handoff digests,
exact callback prefixes, retained positions and balances,
actual unpriced balances and projected equity/source rows,
registered slot identities and separate projected/actual
closing states. Require create-new retention, independent
digest selection and fresh qualification before comparison.
Preserve all startup authority gates.
