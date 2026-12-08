# Initial PostgreSQL runtime grants for a Futures demo owner (#825)

The dedicated demo operator requires column-level privileges, not the
generic Spot engine runtime grant script. The initial grant helper
`scripts/grant_futures_demo_runtime.sql` supplies that exact writer
matrix in a transaction after successful provisioning. It is not a
migration, recovery command, or grant-repair utility.

Native v2 installations include an independently pinned [portable administrator
workflow](2026-12-08-apexes-futures-demo-portable-grants.md). The following
manual SQL path remains available.

## Administrator prerequisites

1. Select a dedicated demo database and independent migration/runtime
   logins. Neither login should inherit the other; runtime must not own
   the database, schema or tables, have role memberships, superuser,
   database/role creation, replication or bypass-RLS powers.
2. Create the empty canonical schema owned by the migration login.
   Native v3 includes a [fresh schema preparation command](2026-12-08-apexes-futures-demo-portable-schema.md). Its
   name is the literal prefix `apexes_futures_demo_` followed by the
   first 40 lowercase hex characters of the selected credential digest.
   Allow the runtime login CONNECT to the database and USAGE on that
   schema, but no DDL or broad DML. Each role's connection must use
   that schema as its only explicit search path, with implicit
   pg_catalog first and no temporary namespace.
3. Independently inspect both connections using the operator's
   `inspect-db` commands and record their distinct fingerprints in the
   plan. Retain and independently review the exact offline plan, then
   run the explicitly confirmed `provision` action as the migration
   principal. Do not proceed if provisioning failed or was interrupted.
4. Confirm database name and OID from the independently selected
   administrator connection, e.g.
   `SELECT current_database(), oid FROM pg_database WHERE datname=current_database();`.
   Compare the credential and owner digests with the retained reviewed
   plan and successful provision receipt. The name/OID check is a local
   catalog identity guard, not physical server attestation.

## Apply the initial grants

Configure an authorized administrator connection using libpq's local
service/password-file or environment settings. Do not put secrets in
the SQL file, shell arguments, logs, or plan. From the trusted checkout:

    psql -X --no-password -v ON_ERROR_STOP=1 \
      -v database_name=REVIEWED_DB_NAME \
      -v database_oid=REVIEWED_DB_OID \
      -v schema_name=REVIEWED_CANONICAL_SCHEMA \
      -v migration_role=REVIEWED_MIGRATION_LOGIN \
      -v runtime_role=REVIEWED_RUNTIME_LOGIN \
      -v credential_sha256=REVIEWED_CREDENTIAL_SHA256 \
      -v owner_sha256=REVIEWED_OWNER_SHA256 \
      -f scripts/grant_futures_demo_runtime.sql

All variables are explicit; PostgreSQL identifier quoting is applied to
the selected schema and role. The script requires an exact canonical
schema, the selected database and roles, a matching fresh epoch-zero
idle owner, the exact relation set, required writable columns and empty
non-migration journal tables. It holds the same cooperating advisory
lock as the operator during the transaction.

The helper refuses unsafe pre-existing effective privileges, including
excessive PUBLIC-derived rights, table-level mutation privileges,
column grants outside the allowlist, schema CREATE, role membership and
sequence SELECT/UPDATE. It checks the complete effective column
matrix before and after granting. The successful matrix is schema
USAGE, table SELECT, selected order INSERT/UPDATE, fill INSERT,
owner transition UPDATE, immutable startup-baseline INSERT, and
USAGE on the two journal sequences. It neither grants database CREATE
nor changes other roles, default privileges, other schemas or row data.
It does not revoke unexpected privileges automatically. Any error rolls
back the transaction; inspect the cause with the database administrator.
Reapplying the exact grants is permitted only while the owner is still
fresh, idle and empty.

## Verify, do not assume

Connect as the independently selected restricted runtime role and run
the operator's `check-runtime` action with the same reviewed exact plan
and execution contract. A positive result must report epoch 0 for a
new installation. It remains read-only, does not reserve ownership,
and is not proof of exchange state. No runtime grant, check-runtime
receipt or successful provision authorizes a later execution, recovery
or restart. Only the operator may explicitly select authenticated
observation and later the order-capable demo execution.

## Qualification

Local development qualification runs the actual script in a disposable,
isolated PostgreSQL instance with a minimal fixture schema. Hosted CI
creates separate randomly named database and roles in the disposable
PostgreSQL service and uses the real compiled operator to inspect
both role fingerprints, produce a real plan, provision the real
migration schema, confirm preflight refuses insufficient grants, apply
the helper, check the full privilege matrix and verify that the actual
read-only runtime preflight succeeds. Wrong DB/schema/owner/role
selection, busy lease, prior epoch/history, unexpected relations,
role membership and unsafe grant mutations must refuse without ACL
changes. An excessive table grant must make the real runtime preflight
refuse; only the test fixture removes that deliberate mutation.
The owner epoch stays unchanged. Neither path makes an exchange
request, uses real demo credentials, or qualifies authenticated trading.
