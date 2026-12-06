# Native durable recovery inspection (#825)

The source-only recovery example remains available, but a staged native
operator now exposes the original durable journal inspection directly.
An operator who receives a nonzero execution exit, a retained armed
marker, an interrupted session, or a failed observation does not have
to compile another Cargo example to examine the selected journal.

This action is not recovery execution. It does not claim a replacement
session, cancel an order, commit missing fills, reset the owner, release
armed ownership, authenticate to Binance, or authorize another run.

## Select the original session

Retain the exact original strategy source, plan configuration, the
reviewed plan stdout including its final newline, and the independently
verified account/owner and runtime database identities. Retain the
actual execution report or failure receipt as well. Do not derive a
new plan from an apparently flat account after an unresolved run.

Use the original dedicated runtime database URL in
`APEXES_FUTURES_DEMO_DATABASE_URL`. It must identify the original
database, role and canonical schema. The migration URL, generic database
URL, Spot credentials and exchange credentials are not consulted.
Verify the plan and identity independently before the action.

From the source checkout, the command is:

    scripts/run-futures-demo-operator.sh inspect-recovery /path/demo.json \
      --confirm-product binance-usdm-demo \
      --confirm-owner-sha256 REVIEWED_ORIGINAL_OWNER_SHA256 \
      --confirm-runtime-db-sha256 REVIEWED_ORIGINAL_RUNTIME_SHA256 \
      --confirm-plan-sha256 REVIEWED_ORIGINAL_PLAN_STDOUT_SHA256

For a previously staged native installation, use:

    python3 -B "$HOME/.apexes/futures-demo-native-1/run_futures_demo_native.py" \
      --binary-sha256 REVIEWED_NATIVE_SHA256 inspect-recovery /path/demo.json \
      --confirm-product binance-usdm-demo \
      --confirm-owner-sha256 REVIEWED_ORIGINAL_OWNER_SHA256 \
      --confirm-runtime-db-sha256 REVIEWED_ORIGINAL_RUNTIME_SHA256 \
      --confirm-plan-sha256 REVIEWED_ORIGINAL_PLAN_STDOUT_SHA256

Use a native binary containing this action; an older binary will refuse
the unknown action. The action reloads and validates the original source
and configuration before reading the dedicated runtime environment. A
changed source, role, product, plan or owner refuses. Missing source is
not a reason to reconstruct or guess the original plan; if independently
retained original raw owner inputs are available, use the existing
source-only `inspect-futures-demo-recovery.sh` path instead.

## Read-only boundary and report

The existing durable recovery inspector verifies the selected connected
database, exact schema and restricted writer role. It holds the canonical
exclusive cooperating advisory lock and obtains matching bounded
read-only snapshots. It refuses an active competing lease or changed
journal rather than waiting for or replacing an owner. A successful
snapshot describes the recorded local evidence at inspection, not a
future reservation or a remote exchange snapshot. Other database actors
outside the cooperating protocol are not covered.

The JSON report has a distinct recovery version and binds the exact plan,
original owner, strategy, canonical schema and database selections.
It retains:

* The recorded owner phase, epoch and session identifier, including
  unresolved state even when the local signed position is zero.
* Local signed quantity, realized PnL and fees, and pending order ID.
* The ordered durable order prefix with status, submission status,
  quantity, price, filled quantity, side, reduce-only and timestamps,
  and the recorded fill identifiers, trade IDs, quantities, prices,
  realized PnL, fees and timestamps.
* The original startup baseline if present, including its owner, epoch
  and session identity, wallet values and observed time.

Decimals are strings rather than binary floating-point values. Missing
baseline or pending order is null, not evidence of exchange absence.
The report contains private order and journal data. Retain its exact
bytes under a private directory with restricted file permissions.
Do not paste the report into public issues or logs.

Success means only that the read-only local inspection completed. The
report explicitly denies exchange verification, execution, ownership
reservation, release, resume and automatic restart authority. On refusal
or interruption there is no positive inspection report; retain the
original owner and investigate the cause. A successful inspection does
not replace the separate authenticated recovery audit and safe
finalization requirements.
An authorized operator may explicitly select the
[native authenticated read-only audit](2026-12-07-apexes-futures-demo-native-authenticated-audit.md)
for the original unresolved epoch and session; no finalization is implied.

## Qualification

Offline subprocess tests exercise the explicit argument and identity
boundary with sentinel database sockets and fictional credentials.
Native staging and both macOS archive jobs exercise parser refusal and
the absence of any fallback runtime URL. Hosted PostgreSQL integration
uses the actual compiled binary and a disposable synthetic schema:
inspect a newly provisioned idle owner, an observing marker and an
unresolved marker with a startup baseline, a filled order, one
committed fill and a pending reducing order. Compare exact staged and
original executable output. Verify the original journal, sequences and
privileges are unchanged, and refuse unsafe grants or another owner.
The test administrator's synthetic state changes are not real engine
transitions, and none of the tests uses an actual demo credential or
makes an exchange request.
