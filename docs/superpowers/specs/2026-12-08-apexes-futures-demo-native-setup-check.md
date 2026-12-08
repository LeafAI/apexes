# Portable read-only initial database qualification (#825)

Native package v4 adds a bounded, nontrading setup check for the same
independently selected offline workspace. This is the step after explicit
fresh schema preparation, native role inspection and plan review,
provision, and initial runtime grants. It replaces manual assembly of
multiple read-only command outputs with one private, portable record.

The check does not make the initial role inspection redundant: the
independently selected role fingerprints are required inputs. It never
provisions, grants privileges, contacts Binance, reserves ownership,
executes a strategy, attempts recovery or retries a failed action.

## Prepare the inputs

Use a trusted v4 installation and the
[offline workspace](2026-12-07-apexes-futures-demo-rehearsal-workspace.md)
prepared using that exact native binary. Independently retain the
workspace manifest, original selection, source, binary, exact plan,
owner and both connected database identity SHA-256 pins. Reconfirm the
plan and role selection before supplying any database connection.
Existing v1–v3 installations are not upgraded in place.

Use the two independently selected dedicated database URLs in the
native operator's local environment:

- APEXES_FUTURES_DEMO_MIGRATION_DATABASE_URL
- APEXES_FUTURES_DEMO_DATABASE_URL

Unset ambient PostgreSQL defaults as required by the
[native environment policy](2026-12-08-apexes-futures-demo-native-environment.md).
Use the existing role connection policy, with explicit canonical
schema search paths and appropriate verified TLS configuration. Use
absolute paths for any URL-selected certificate files. Do not pass
secrets as command-line flags, in workspace JSON, or in retained
receipts. This helper passes each URL unchanged to only its intended
native child, and does not independently establish physical server
identity or invent a TLS policy for the existing native connections.

## Run only the read-only check

From a separately trusted installation, substitute the independently
selected values and a new private output path:

    python3 -B "$INSTALL/qualify_futures_demo_native_setup.py" check \
      --install "$INSTALL" --workspace "$WORKSPACE" --output "$OUTPUT" \
      --workspace-sha256 "$WORKSPACE_SHA256" --binary-sha256 "$BINARY_SHA256" \
      --selection-sha256 "$SELECTION_SHA256" --source-sha256 "$SOURCE_SHA256" \
      --plan-sha256 "$PLAN_SHA256" --owner-sha256 "$OWNER_SHA256" \
      --migration-database-sha256 "$MIGRATION_SHA256" \
      --runtime-database-sha256 "$RUNTIME_SHA256" \
      --confirm read-only-initial-runtime-check

Before starting a process, the helper reconstructs the complete
workspace manifest and verifies exact bytes, original selection,
source, plan and independent identities. It copies only the validated
workspace members to the fresh output directory. The input workspace
is not modified. Each native subprocess uses the trusted staged
launcher and independently selected binary digest; no Cargo, PATH
lookup, arbitrary executable selection or shell is used.

The fixed sequence is:

1. inspect-db migration, with only the migration URL.
2. inspect-db runtime, with only the runtime URL.
3. check-runtime, with only the runtime URL and the retained plan,
   confirmations and exact selected execution contract.

Each call is bounded and must succeed with no stderr and a bounded,
strictly validated stdout receipt. Generic database URLs, exchange
credentials, interpreter, loader and proxy environment are stripped.
Role fingerprints must match their independent pins. The preflight
must be read-only, retain no ownership and report initial idle epoch
zero. This workflow is specifically for a newly provisioned owner,
not requalification after a completed or interrupted execution.

On refusal or interruption, the helper stops immediately and leaves
only any completed, validated intermediate records in an incomplete
output directory. It does not emit a successful manifest, raw
diagnostics or an automatic recovery action. Inspect the original
selection and database; never use an incomplete record as approval.
A later successful check requires a separately selected fresh output.

## Review retained evidence offline

The completion marker contains hashes and byte counts for the exact
copied workspace and three validated process receipts. Retain its
SHA-256 independently. Review the complete record offline:

    python3 -B "$INSTALL/qualify_futures_demo_native_setup.py" verify \
      --bundle "$OUTPUT" --manifest-sha256 "$CHECK_SHA256" \
      --workspace-sha256 "$WORKSPACE_SHA256" --binary-sha256 "$BINARY_SHA256" \
      --selection-sha256 "$SELECTION_SHA256" --source-sha256 "$SOURCE_SHA256" \
      --plan-sha256 "$PLAN_SHA256" --owner-sha256 "$OWNER_SHA256" \
      --migration-database-sha256 "$MIGRATION_SHA256" \
      --runtime-database-sha256 "$RUNTIME_SHA256"

Verification reconstructs the workspace, role and preflight receipts
without executing native code or connecting anywhere. It requires exact
private membership and canonical manifest contents. Missing, changed,
unexpected or unsafe members refuse. A trusted owner-controlled parent
and installation are prerequisites, not an adversarial local sandbox.

Success establishes only local consistency of these read-only reports;
not independent physical database attestation, current venue state,
authenticated demo qualification or permission to execute. Explicit,
separately authorized demo observation and subsequent explicit
execution remain separate actions.

## Qualification

The Python regressions exercise exact input selection, fixed process
sequence, credential environment isolation, mismatch and timeout
refusals, ownership/epoch guards, incomplete output, and portable
offline verification. The existing disposable PostgreSQL fixture now
runs the packaged command with the actual native binary after fresh
schema, provision and grant setup, refuses swapped role connections
and excess privileges, checks unchanged owner state and ACLs, and
independently verifies the successful retained record. Linux and both
native macOS archive gates include the new members. Actual
authenticated venue qualification remains outstanding.
