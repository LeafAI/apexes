# Consolidated V7 funding, checkpoint and decision diagnostics (#1194)

This single batch extends the merged V7 strategy, market, admission and
settled fill ledger. It is deliberately not a registered execution strategy.
The existing demo operator and its recovery/finalization restrictions remain
unchanged. No actual account was accessed for local qualification.

## Funding-aware recovery audit

The explicit operator action `audit-v7-funding` uses the original selected
configuration and unresolved epoch/session confirmations. It retains the
existing recovery lock, known-order audit, bounded unfiltered account-wide
income request and repeated account observations. Unlike the legacy
trade-only audit, it may privately inspect a wallet difference before
requiring a complete funding-aware reconciliation. The legacy public
recovery, history and finalization gates still reject that difference.

Only BTCUSDT isolated 2x USDT funding rows are eligible. Each is matched to
nonzero reconstructed owned exposure at the eight-hour settlement boundary;
missing rows for exposed boundaries, duplicate identities, ambiguous timing
within two seconds of a fill, foreign assets/symbols, other cash flows and a
full income page refuse. A zero amount is not imputed. Commission and
realized P&L must still match all known committed fills and any positively
identified remote suffix. The signed funding sum plus the trade-only
baseline projection must exactly equal the repeatedly observed wallet.
No private evidence is committed and no restart/finalization is authorized.
The fixed timing and row-shape assumptions require real Demo qualification.

## Fresh quiescent account and native diagnostic adapter

The optional quiescent refresh verifies the actual owner/lease and quiet
stream around two account samples against the original committed projection.
It checks account mode, rules, empty order inventory, position and wallet.
A failed or canceled refresh does not leave a cached observation to reuse.
It does not accept a funding-induced change to the running projection.
The distinct SDK observation source is `demo_quiescent_reconciliation`.

The lifecycle's checkpoint method combines the existing causal public
history, price frame, native Decimal opening preview and settled close-equity
observation. It records one decision per boundary and at most one daily
entry proposal, never creates a position based on a proposal, and checks
subsequent committed exposure against the prior proposal. It distinguishes
hold/skip, entry candidate, risk-lock reduction, stale-history reduction,
trailing reduction, daily momentum reversal and reconciliation-required.
Sticky drawdown and cooldown cannot regress. The calculation is diagnostic;
no generated advice is an order intent or execution permission.

## Durable checkpoint and offline inspection

Use a private Unix directory chosen explicitly by the operator. Each record
is bounded, schema-versioned and bound to the actual owner digest, epoch,
session UUID and fixed policy domain. It contains the close boundary, actual
evaluation time, committed position and count, risk peak, lock, cooldown,
entry reference/trail and prior SHA-256. Publication uses exclusive temporary
creation, fsync and a non-replacing hard link; a failed publication requires
inspection, not truncation or silent retry. Keep the returned head SHA-256
independently. An offline diagnostic command verifies the selected chain:

    demo-v7-checkpoint-verify DIRECTORY SEQUENCE HEAD_SHA256 OWNER_SHA256 EPOCH:SESSION_UUID

This proves local selected-chain consistency, not that the supplied head
is latest, the exchange agrees, or the armed owner can resume. There is
no automatic checkpoint-to-OMS state restoration or owner release.

## Qualification and remaining boundary

On aarch64 macOS, 81 targeted tests passed across recovery income (13),
dispatch (17), account context (5), V7 checkpoint (4), lifecycle (22) and
operator (20). One existing network/database fixture was ignored. Strict
all-target Clippy passed on the three affected packages. Tests use synthetic
account/settlement evidence and local temporary checkpoint files. No actual
credentials, private endpoints, orders, or user trading environment were
used. Frozen prospective paper research is unchanged.

Remaining execution prerequisites: authenticated real Demo evidence and
funding-aware *running* OMS/private-stream and durable income settlement,
checkpoint-to-OMS restart reconciliation, explicit once-per-boundary runtime
scheduling and submission integration, bounded testnet qualification. The
funding recovery audit and running trade-only diagnostic cannot substitute
for those prerequisites. Do not close #1194 or enable V7 trading on merge.
