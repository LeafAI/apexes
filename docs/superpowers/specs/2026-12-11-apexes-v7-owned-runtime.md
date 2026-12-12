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

A restart is admitted only at an exact reconciled **flat** checkpoint, with
no pending order, durable or remote suffix, missed decision boundary, stale
checkpoint, or interrupted checkpoint publication. It opens the private
stream before fresh bounded funding/order/trade/account verification, then
transfers the existing locked connection into the original writer lease.
No owner marker, epoch, session, baseline, funding row or order history is
reset. The native lifecycle reconstructs the wallet, fills, cooldown and
risk peak/lock without replaying callbacks or repeating a decision. Existing
orders count against the selected session-wide attempt budget. Restart is
bounded by the 48-hour complete-history qualification window. Non-flat or
ambiguous recovery remains fail-closed; the legacy flat archive still
refuses a nonempty V7 funding journal.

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
