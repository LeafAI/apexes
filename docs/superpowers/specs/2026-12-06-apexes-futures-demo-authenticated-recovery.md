# Authenticated recovery audit (#825)

The recovery audit guard holds the canonical advisory lock on the
actual independently pinned database connection. It validates the
runtime writer role, exact schema, original marker and full read-only
journal snapshot. It is not an execution lease. Repeated verification
reads the complete journal; changed owner/history, lock loss or
cancellation during verification poison the guard.

The gateway accepts only the matching original owner/configuration
and execution_unresolved phase. It audits at most 20 known local
orders (10,000 total trades), with a 120-second outer deadline.
Each known UUID is read by authenticated order lookup, bounded
complete trade page, and matching second order lookup. Unknown or
missing orders, still-working orders and a full-size trade page
are refused. No private stream event is invented. The entire
committed prefix including realized PnL must match. Remote suffixes
are retained in the report but never written.

Reconstruct signed quantity, realized PnL and fees from actual
authenticated order histories and validate cross-order trade
identity, chronology, direction and reduce-only quantity. Verify
one-way single-asset account configuration, explicit margin/leverage,
current exchange metadata, account-wide position risk and absence
of regular/conditional orders in two independent account samples.
The position and isolated wallet must be consistent across both.
The USDT wallet is only an observed exchange value: no durable
startup wallet baseline exists yet. No claim is made that transfers,
funding or external flat round trips are absent. A successful report
sets wallet_baseline_verified=false and resume_authorized=false.
No independent atomic snapshot or account-wide history completeness
is implied by a matching report; an exclusive dedicated demo account
remains an operational prerequisite.

This is read-only evidence for recovery, not recovery execution:
no missing-fill commits, cancel, owner transition, listen-key mutation,
or automatic resume. A working remote order requires manual/operator
recovery in a separately qualified workflow. A persistent startup
baseline, complete income/history coverage and guarded finalization
remain necessary. The live strategy integration remains outstanding.
Tests cover lock exclusivity, poisoned guards, remote suffix projection,
terminal round trip, conflicting identities, missing PnL, incomplete
and nonterminal histories. No authenticated network operation was
executed during development.
