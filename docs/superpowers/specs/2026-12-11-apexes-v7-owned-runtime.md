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

## Recovery and qualification boundary

`audit-v7-runtime` verifies an independently selected checkpoint chain,
original unresolved owner and exact OMS prefix, then uses the bounded
funding-aware authenticated recovery audit. It reports durable and remote
suffixes separately. It never restarts an armed owner, replays callbacks,
resubmits an order or clears the owner marker. The legacy flat archive gate
refuses a nonempty V7 funding journal rather than dropping payment evidence.
The current recovery path is read-only; a safe restart/release procedure for
a funded armed owner is not established by these changes.

Local aarch64 macOS: 212 targeted tests passed (OMS funding 2, gateway 96,
engine 94, operator 20); 11 pre-existing opt-in fixtures were ignored.
Strict all-target Clippy passed for the three affected crates. Tests use
synthetic evidence and local checkpoint files. No private exchange endpoint,
credentials, orders or active trading instance were used in qualification.
A real isolated PostgreSQL funding-journal/grant qualification and a bounded
authenticated Demo run remain required before enabling the runtime in an
operator environment. The frozen prospective research is unchanged.
