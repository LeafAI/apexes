# F04.05 — Receipt-bound seeded no-order equity history

## Contract

Extend sealed opening mark qualification from the first sample
to the entire retained no-order history. Independently qualify
the actual receipt-bound transition, then reconstruct the same
isolated opening projection that reproduces the independently
selected opening mark receipt. Use the actual transition's
opening collection, tracked allocation and instrument scope.
Share receipt requalification with the first-sample API.

Require exactly zero retained orders and fills, an explicitly
present empty fill observation prefix, nonempty complete
retained observation and equity sample coverage (up to 8192
records), exact predecessor and closing cursor, contiguous
ordinals, nondecreasing consumer availability after opening
collection completion, and zero applied fills at every sample.
Refuse execution-bearing boundaries, including zero-fill orders,
and legacy missing fill or equity evidence. The independently
qualified durable capture supplies the exact records and funding
boundaries; no actual equity sample may be silently dropped.

Apply one observation at a time to the same isolated projection.
Recompute complete nonzero balance rows and exact checked decimal
equity; verify identical actual balance rows at every sample.
Require positive bounded causal mark prices and fresh source
timestamps at each sample (five minutes inclusive), refuse
regressing source time or conflicting equal-time marks; identical
duplicates cannot renew source freshness. Trade prices are not
risk marks. A fresh replacement affects only its own asset.
Return selected opening mark and actual transition digests plus
each exact cursor, inputs, mark provenance and counterfactual
equity, keeping each retained actual sample distinct. A refusal
returns no partially qualified history.

## Evidence

The existing managed BTC/BNB no-order boundary independently
collects 1 BNB, 4 BTC and 1000 USDT; sealed opening marks 300
and 100 give 1700 USDT. The actual first BTC mark 110 followed
by BTC and BNB trades gives isolated equity 1740 USDT across
all three samples. Actual cold equity stays 1441. Verify the
cursor, every input and mark source, exact actual samples and
both selected digests; wrong seed digest refuses. Reopening
the original receipt and history reproduces the complete
projection while the actual risk progression still refuses.
The coherent boundary and one-time claim remain unchanged.

Independent unit fixture uses structurally valid captured
observations and actual isolated ledger equity: first equity
1740; BTC replacement at source time 300 gives 1780 with BNB
exactly 300 seconds old; fresh BNB replacement at 301 gives
1790. Source provenance preserves unaffected marks. Replacing
only BTC at 301 refuses expired BNB, regression of BTC source
time refuses, and an identical delayed BTC duplicate cannot
renew freshness. Nonzero order/fill counts, missing or nonempty
fill prefixes, a nonzero applied-fill prefix, missing sample
and changed retained balance refuse. The original attempted
duplicate of a pre-checkpoint source was rejected by the
observation receipt chronology itself; use a post-checkpoint
duplicate to exercise the freshness gate directly.

## Verification and limits

269 OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting
and diff checks with Rust 1.99.0 locked. Existing tests extended
rather than duplicating fixtures. Managed multi-sample dynamic
expiry/replacement/regression histories remain to be exercised
through the public API (the dynamic cases here are unit-level).
Exchange and market evidence mocked; full workspace build/test,
remote CI, independent review and real-exchange qualification
remain outstanding. This is an inspection-only counterfactual,
not an actual risk progression witness, runnable state, or
startup authorization.

## Next

Exercise independently preserved managed multi-asset histories
with fresh replacement, expired mark and regressing source
refusals through the public seeded history API. Preserve exact
arithmetic, flat-only successor admission and all startup gates.
