# Write-once Futures demo startup wallet baseline (#825)

New combined owner + OMS provisioning creates a separate singleton
futures_demo_startup_baseline relation in the same provisioning
transaction. Existing owner-only and legacy combined schemas remain
recognizable for read-only diagnosis; no automatic migration or reset
of an existing schema is performed. New dispatch requires the baseline
relation. claim_with_oms_baseline_writer refuses a legacy schema
before updating the owner marker. The older writer claim and unarmed
diagnostic APIs remain available for existing tests and old evidence;
they do not imply dispatch authorization.

The exact table shape, constraints, owner/role and column privileges
are verified with the other owner checks. The reader receives SELECT;
the writer additionally receives only column INSERT(singleton,
owner_sha256,epoch,session_id,wallet_usdt,available_usdt,observed_at_ms).
No UPDATE, DELETE, table-wide INSERT or DDL. The singleton prevents
replacement by a second insert. A nonempty baseline with an idle or
observing marker is a refusal, not an invitation to delete history.

The session obtains the original flat inventory through the owned
private-stream/startup REST seam and records the local completion
time. At its first dispatch attempt, arm_with_startup_baseline
atomically inserts the original wallet, available collateral, owner
digest, epoch and session UUID and updates the marker to unresolved.
Values must satisfy the original minimum collateral and positive
wallet; the observed time must be plausible. A canceled or ambiguous
transaction poisons the handle. The committed row is rechecked with the
cached baseline on every lease verification. No order request follows
an unsuccessful write; subsequent dispatch still requires all settled
account, stream and risk checks.

The recovery inspector includes the original baseline in its complete
repeatable-read snapshots. The authenticated audit compares the
exchange wallet to the exact startup wallet plus realized PnL minus
USDT fees from authenticated terminal histories, including any
uncommitted suffix. Mismatch, negative or overflowing arithmetic,
foreign epoch/session and orders created before the observation are
refusals. Without a baseline, the legacy report explicitly leaves the
expected wallet absent and wallet_baseline_verified false.

Even matching arithmetic does not prove absence of offsetting external
activity, funding, transfers or gaps in account-wide history. An
authenticated recovery report remains diagnostic, resume_authorized
false; no suffix is written, no marker cleared, and no new owner
session admitted. Independent complete income/history reconciliation
and explicit finalization remain outstanding.

The local PostgreSQL smoke executed the actual DDL, catalog checks and
role checks, exact restricted INSERT, duplicate rejection, UPDATE
denial and refusal of an added UPDATE grant, all rolled back. Four new
PostgreSQL integration tests and two pure wallet-comparison regressions
cover persistence, invalid values, changed marker/epoch, legacy schema
refusal and arithmetic. Hosted Rust CI remains necessary. No exchange
order or authenticated network operation was executed during
development.
