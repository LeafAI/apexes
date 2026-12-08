# Portable initial PostgreSQL runtime grants (#825)

A native installation now includes the existing transactional initial
runtime grant SQL and a separate administrator command,
`apply_futures_demo_native_grants.py`. The operator can complete initial
database setup without keeping a Cargo checkout or copying an arbitrary
SQL file. This is a deployment capability, not an automated trading or
recovery workflow.

## Package selection

The grant helper was introduced in native package v2 and macOS artifact v2.
New stages use v3, which additionally includes the [fresh schema preparation
workflow](2026-12-08-apexes-futures-demo-portable-schema.md). The installer
from the same independently trusted source verifies the exact member
allowlist including the SQL and administrator helper. Old v1 packages
retain their own installed launcher; the current installer does not silently
adopt an older archive or upgrade an existing installation. Stage or
install into a fresh private directory using separately reviewed binary
and archive pins. Independently record the manifest and SQL SHA-256
digests from trusted source/build evidence before applying any grant.

## Preconditions

Follow the [initial PostgreSQL grants specification](2026-12-06-apexes-futures-demo-runtime-grants.md)
for the dedicated database, separate migration/runtime principals,
canonical empty schema and independently inspected connection
identities. Use the selected native operator to produce an exact plan
and an explicitly confirmed successful provision receipt. Preserve
original stdout bytes and the external exit status. Provisioning and
grants are separate operations; neither is automatically retried.

Select the administrator's host, port, database name and catalog OID,
and the three distinct role names independently. The portable helper
admits simple ASCII PostgreSQL identifiers (letters, digits and
underscore, at most 63 characters); more complex identifiers require
the original reviewed manual SQL procedure. A Unix socket directory or
loopback IP requires explicit local connection selection. Any nonlocal
hostname or address requires verified TLS (libpq sslmode=verify-full);
the connection must have the same observed server route as the
migration/runtime identities. Do not downgrade TLS to work around a
failed connection.

Configure the authorized administrator's password file (PGPASSFILE)
and, for TLS, the trusted libpq CA/client-certificate files locally.
The helper strips generic application database URLs, exchange secrets,
implicit libpq host/user/service/startup settings and other environment
variables. It passes only explicitly permitted libpq authentication
settings and basic process context. Never put a password on the command
line or in a retained report.

## Review and apply

With the independently selected paths and pins substituted, first use:

    python3 -B "$INSTALL/apply_futures_demo_native_grants.py" review \
      --manifest-sha256 "$MANIFEST_SHA256" --sql-sha256 "$SQL_SHA256" \
      --plan "$PLAN" --plan-sha256 "$PLAN_SHA256" \
      --provision "$PROVISION" --provision-sha256 "$PROVISION_SHA256" \
      --provision-exit 0 --product binance-usdm-demo \
      --owner-sha256 "$OWNER_SHA256" \
      --migration-database-sha256 "$MIGRATION_SHA256" \
      --runtime-database-sha256 "$RUNTIME_SHA256" \
      --database-name "$DB_NAME" --database-oid "$DB_OID" \
      --migration-role "$MIGRATION_ROLE" --runtime-role "$RUNTIME_ROLE" \
      --admin-role "$ADMIN_ROLE" --host "$DB_HOST" --port "$DB_PORT" \
      --connection local

Use `--connection tls` for a nonlocal endpoint. Review never starts a
subprocess or connects to a database. It validates the private
installation manifest, its exact SQL member, original selected plan
and provision receipt, explicit independent owner/database digests,
and the successful externally selected provision status.

After separate administrator approval, use the same complete selection
with `apply` in place of `review`, adding:

    --psql /absolute/trusted/bin/psql \
    --confirm initial-demo-runtime-grants

The helper executes exactly one explicit psql invocation with no rc
file or password prompt, a bounded connection and process deadline,
and supplies the already verified SQL bytes via stdin. There is no
PATH search for the executable, shell interpolation, automatic role
selection, or source-tree fallback. It does not run the native
operator, create roles/databases/schemas or contact Binance.

The portable invocation additionally supplies both independently
selected connected-database digests to the grant transaction. Before
granting, PostgreSQL recomputes the role-specific canonical connection
tuples using the selected roles, actual database/schema catalog OIDs,
required single explicit schema, and observed server address and port.
The hashes must agree with both original role pins. This guards against
a mistyped role or route even if the database/owner otherwise appears
valid. It is not evidence of an actual migration/runtime login or
physical server identity. The existing SQL still holds its cooperating
lock, checks the epoch-zero idle owner and empty journal, validates
all effective ACLs, and refuses non-admitted privileges. The original
manual SQL invocation remains supported; when either optional role pin
is supplied both must be present and match.

A successful process receipt is not an authorization to trade. Run the
existing native read-only `check-runtime` with the independently
selected runtime principal and plan before any separate observation or
explicit execution. The wrapper intentionally emits no raw psql output
or connection details. If the process fails, times out or its result
is ambiguous, inspect the original database and owner; do not assume
the transaction rolled back, do not invoke provision again or repair
privileges automatically. No cleanup, ownership reservation, recovery,
restart or deployment authority is implied.

## Verification

The new Python tests verify exact artifact pins, explicit action and
administrator selection, one stdin-bound invocation, environment
isolation, verified TLS for remote connections, and refusal without
retry or raw output. CI's existing real PostgreSQL qualification
reconstructs the selected role digests independently, refuses missing,
swapped and incorrect pins without changing ACLs, stages the actual
compiled native operator, and applies the packaged command to its
freshly provisioned isolated schema. The real runtime preflight
must then succeed, with the original owner epoch unchanged. The
existing macOS selection gate includes the new distribution members.
Authenticated demo end-to-end qualification remains outstanding.
