# F04.05 — Rounded open inventory inspection

## Contract

Extend the independently rounded owned-inventory comparison to
open read-only inspection boundaries. Do not return runnable ledger
or risk state or authorize a successor carrying owned inventory.
Keep the existing supported cycle entry and post-flat restrictions,
exact wallet and gross shadow arithmetic, and fail-closed numeric
envelope.

At each prefix let R denote accumulated independently rounded
realized P&L (zero for the economic equation if no sale has
occurred), B the exact wide-integer product of current owned
quantity and independently rounded entry price, and C the exact
execution proceeds minus acquisition costs. The independent
reconciliation is

    abs(R - B - C) <= sum(abs(local residuals)).

The sign follows cash flows: before any sale R is zero while
the acquisition reduces C and increases B. A sale contributes
proceeds and removes sold and native-fee book cost. Purchases
contribute negative cash and increase book value. Signed local
residuals telescope to R - B - C, so the sum of absolute
residuals bounds the error. At flat B is zero and the earlier
flat reconciliation is recovered. No configurable epsilon,
rounded cash flow or rounded intermediate book product is used
to establish the bound.

Exact comparison of the retained owned quantity, rounded entry,
realized P&L presence/value, gross shadow and fee evidence remains
mandatory; the residual bound is not a tolerance for captured
state. A missing realized entry before sales is different from
a fabricated zero entry. Independently check the bound with
checked wide integer arithmetic. Unsupported arithmetic is refused.

The existing successor inventory gate still independently requires
both retained position evidence and actual captured ledger to be
flat, and tracked allocations to match. An open read-only
qualification cannot bypass that gate.

## Verification

Exercise the actual PortfolioLedger at open prefixes of repeated
acquisition, partial liquidation and native sell-commission cases.
Require exact retained comparisons and reject changed basis,
quantity, realized value and spurious zero realized entry before
a sale. Direct reference test covers interleaved reacquisition
after native fee-bearing partial sale, preserving accumulated
realized state and independently checking remaining book value;
altered entry, realized P&L and quantity outside the bound refuse.
The flat-only successor gate rejects a rounded open position even
if independent allocation matches exactly and even if the supplied
closing position row is omitted.

All 265 OMS/EMS/live-trading tests passed with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting and
diff checks passed with Rust 1.99.0 locked. The new open-prefix
cases compare actual ledger evidence at unit level. Existing managed
successor regressions pass; managed nonflat rounded receipt-bound
qualification, full workspace build/test, remote CI, independent
review and real-service qualification remain outstanding.

## Next

Exercise a managed nonflat rounded receipt-bound transition and
risk progression with actual wallet, position and fee evidence,
causal equity observations and explicit successor refusal. Preserve
flat-only successor admission and all existing startup authority
gates.
