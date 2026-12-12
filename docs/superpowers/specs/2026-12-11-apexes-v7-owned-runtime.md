# Native V7 owned USD-M demo runtime

Follow-up to #1194 and #1200. All runtime implementation changes in this
branch are reviewed together. This is not a production or Spot strategy.

## Explicit selection and ownership

The native V7 plan sets `native_v7: true`, pins the exact no-op identity
marker `deploy/strategy.futures-demo-v7.drift`, uses no parameter overrides,
and requires BTCUSDT isolated 2x. Its configuration/owner digest is separate
from the legacy Drift plan. `provision-v7` requires a freshly selected empty
schema; the runtime grant script accepts `v7_funding_journal=true` explicitly.
Neither upgrades nor resets an existing armed owner. The execute contract
requires the matching native plan, direct demo feed and an empty private
checkpoint directory. Duration is bounded to six days and attempts to 20.

## Runtime and durable settlement

The native adapter consumes the original owned market feed and lifecycle,
refreshes completed mark history and the quiescent account, and selects at
most one decision per completed interval. It binds each checkpoint to the
exact original OMS prefix before constructing an intent. Submission and
terminal reconciliation remain in the existing one-shot dispatch gate;
ambiguous outcomes retain the original owner. The existing stop, drain,
deadline, position, collateral and notional controls are not bypassed.

The dedicated funding journal is append-only and bound to the owner, epoch,
session, transaction identity, committed fill prefix, signed exposure, and
exact before/after wallet. The running gateway requires a matching private
funding event, repeated unfiltered income evidence and reconciled account
samples before committing it. The lifecycle incorporates the authenticated
payment into realized wallet, episode net and loss cooldown. Unsupported,
missing, duplicate or ambiguous evidence fails closed. No public rate is
substituted for account income.

## Recovery and explicit restart

`audit-v7-runtime` remains read-only. It verifies the original owner,
checkpoint chain, OMS prefix and bounded authenticated account evidence.
The separate `resume-v7` command requires explicit original epoch, session,
latest checkpoint sequence and SHA-256, and dedicated-account confirmation,
in addition to the native plan, direct feed and execution bounds. It never
runs implicitly or from an old audit receipt.

A restart is admitted only at an exact reconciled checkpoint, with
no pending order, durable or remote suffix, missed decision boundary, stale
checkpoint, or interrupted checkpoint publication. It opens the private
stream before fresh bounded funding/order/trade/account verification, then
transfers the existing locked connection into the original writer lease.
No owner marker, epoch, session, baseline, funding row or order history is
reset. The native lifecycle reconstructs the wallet, fills, cooldown and
risk peak/lock without replaying callbacks or repeating a decision. Existing
orders count against the selected session-wide attempt budget. Restart is
bounded by the 48-hour complete-history qualification window.

A non-flat restart additionally requires an explicit signed position pin
(`--confirm-position`, default zero), a persisted Hold decision with
matching entry reference, no outstanding reduction advice or drawdown lock,
and stable positive isolated collateral. The original position must match
the reconstructed durable fills and fresh account observations. The gateway
restores the exact signed position; the engine reconstructs basis, fees,
funding, episode and cooldown, retaining the trailing reference and peak.
No action is replayed from the selected checkpoint. Any mismatch, missed
boundary, ambiguous pending order or journal suffix refuses. The legacy
flat archive still refuses a nonempty V7 funding journal.

## Qualification

Local aarch64 macOS: 213 targeted tests passed (OMS funding 2, gateway 96,
engine 95, operator 20), and strict all-target Clippy passed for the affected
crates. The separate PostgreSQL 17 integration fixture exercised the actual
operator grant script, funded open/close journal, exact original lock handoff,
wrong-proof rejection, and denial of update/delete on committed income.
The disposable database was stopped and removed after passing.

Public Binance USD-M Demo qualification also passed: 2,784 contiguous
completed mark bars, zero missing bars, and a 45-second WebSocket soak with
251 admitted events through 12 simulated processing pauses (maximum retained
buffer 9, maximum event age 1,258 ms).

No private exchange endpoint, credential, actual order or active trading
instance was used during these tests. Authenticated bounded Demo execution
and real restart qualification remain outstanding. Do not interpret local
and public checks as permission to restart the existing unresolved owner,
or as evidence of strategy profitability. Frozen paper research is unchanged.


## Non-flat restart and authenticated qualification evidence

The local PostgreSQL 17 test now hands off the original lock while a
synthetic funded position is open, rejects the wrong position sign, verifies
the identical journal and marker, and continues through a terminal close
and subsequent flat restart. It uses the actual runtime grants. Both long
and short native checkpoint tests verify exact Hold admission, restoration
of the equity ledger, no regenerated intent, and refusal of pending orders,
reduction advice, wrong reference and missed boundaries.

The expanded targeted gateway/engine/operator suites passed 212 tests;
strict all-target Clippy and workspace formatting passed. The separate
disposable PostgreSQL test passed with both handoffs. These are local
tests, not authenticated exchange execution.

The native `audit-v7-runtime` action now verifies the latest checkpoint
and repeats bounded regular order, selected trade, conditional order,
funding and account observations when the local and remote projections
are reconciled. It emits `bounded_history` counts and timing, without
granting restart authority. A read-only audit cannot execute the strategy.

For actual Demo qualification, the operator must retain three independently
pinned reports on the same selected owner and native build: the last
non-flat `audit-v7-runtime` report before restart, the explicit `resume-v7`
run report, and the latest flat `audit-v7-runtime` report afterward.
The offline `scripts/verify_v7_demo_qualification.py` command checks their
SHA-256 pins, same owner/epoch/session, exact checkpoint selection, bounded
history, unchanged original orders/funding, settled reducing suffix,
zero uncertainty and final reconciled flat state. Its five synthetic
regression tests include refusal of stale pins, changed history and
incomplete terminal evidence. See its `--help` for file and pin arguments.

The verifier checks consistency only, not independent provenance of
operator-supplied bytes. Real authenticated Demo execution and restart
receipts from a separately reconciled dedicated account are still required.
No authenticated account or trading process was accessed for this change.
