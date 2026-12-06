# Independent non-execution receipt review (#825)

The operator has four non-execution process receipt families: provision,
observe, prepare-execute, and check-runtime. Provision can create durable
relations; observe may acquire an ownership lease and perform authenticated
startup checks. Preparation is offline. Runtime preflight is read-only and
point-in-time. None of their reports authorize a subsequent execution,
recovery, release, restart, or mainnet Futures operation.

Use scripts/review_futures_demo_setup.py with the action, exact retained
plan stdout and its independently recorded SHA-256, product, owner and
runtime database digest selected outside the report. Provision additionally
requires the independently selected migration database digest. Preparation
and runtime preflight require the complete selected execution contract
(duration, drain, order and event limits, feed, drain policy, and relay port
only for loopback relay). Setup forbids those options.

Supply --receipt and --receipt-sha256 for the exact retained stdout bytes
(including a deliberately retained empty stdout), or --receipt-missing
without a hash if stdout was unavailable. Supply --observed-exit-code
from the actual process observation, not the receipt. The tool reads only
bounded regular files without following final symlinks or blocking on FIFOs.
A digest mismatch or invalid selection is a refusal, never a rewritten pin.

Exit statuses of this independent tool:

- 0: locally consistent positive receipt, with observed operator exit zero.
- 1: invalid independent selection or unreadable/mismatched pinned artifact.
- 2: retained missing, unusable, or failed-process evidence; JSON emitted
  for audit, but not a positive receipt.

Exact field sets and versions, duplicate identity fields, both role-specific
database hashes where appropriate, source/strategy identity reconstructed
from the plan, execution bounds, feed and drain policy must match. The
runtime epoch is a nonnegative non-exhausted signed 64-bit integer. Boolean
flags are strict booleans: a report cannot imply execution, ownership
reservation, exchange verification, or automatic restart.

A failed, missing or malformed receipt for either state-changing setup
action requires inspection of the original owner/schema before any
further action. Positive reports are only locally consistent process
claims. They do not independently prove a database or exchange fact;
a later claim must revalidate runtime state. A preflight may be stale
immediately after completion. No report is a recovery authorization.

The offline regression matrix exercises all receipt families, both feed
modes, action substitution, exact contract and role pins, type confusion,
epoch bounds, prohibited authority flags, nonzero exits, empty/missing
artifacts, stale hashes and nonregular/oversized files.

Hosted CI also uses the real compiled operator with fictional credentials,
a poisoned unused environment and deliberately invalid loopback database
URLs. It reviews actual positive offline preparation and setup/preflight
refusal stdout without contacting a real venue or successfully claiming a
database. Positive provision, observe and runtime preflight shape tests
are synthetic; authenticated demo qualification remains outstanding.
