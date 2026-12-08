# Portable fresh PostgreSQL schema preparation (#825)

Native package v3 and macOS artifact v3 contain a separately pinned
`prepare_futures_demo_native_schema.py` and its exact SQL. This removes
the remaining manual canonical schema creation step before the existing
role inspection, plan and owner provision workflow. The database and
three logins must already exist and be independently selected.

## Admission

Use a fresh, dedicated PostgreSQL database; this is not a migration or
repair utility and must not be run against an existing Apexes schema.
The selected database must not be a template. The migration and
runtime roles must be distinct restricted logins, independent of the
administrator and database owner, with CONNECT but no database CREATE,
no role membership, elevated role attributes, public-schema CREATE or
custom default ACLs. The administrator must already be authorized to
create a schema owned by the migration role and grant the runtime
role USAGE. No passwords, role creation, database creation, role
settings or default privileges are managed by this helper.

Independently record the database name and OID and the three existing
role names and OIDs from a trusted administrator connection. The
catalog identity check is not physical server attestation. Independently
select the demo credential digest as described in the operator plan;
the helper does not access the API key or secret.

Install into a new private directory using a trusted v3 installer or
stage command and separately selected native binary pin. Retain the
manifest and SQL digest from trusted source/build evidence. The
administrator commands share the same explicit connection admission
and verified SQL stdin mechanism as the
[portable initial grants](2026-12-08-apexes-futures-demo-portable-grants.md).
Use local mode for a socket directory or loopback IP, and TLS mode
(verify-full) for other endpoints. Configure the administrator
password file and trusted TLS material locally.

## Review and apply

Substitute the independently selected values:

    python3 -B "$INSTALL/prepare_futures_demo_native_schema.py" review \
      --manifest-sha256 "$MANIFEST_SHA256" --sql-sha256 "$SCHEMA_SQL_SHA256" \
      --product binance-usdm-demo --credential-sha256 "$CREDENTIAL_SHA256" \
      --database-name "$DB_NAME" --database-oid "$DB_OID" \
      --admin-role "$ADMIN_ROLE" --admin-role-oid "$ADMIN_OID" \
      --migration-role "$MIGRATION_ROLE" --migration-role-oid "$MIGRATION_OID" \
      --runtime-role "$RUNTIME_ROLE" --runtime-role-oid "$RUNTIME_OID" \
      --host "$DB_HOST" --port "$DB_PORT" --connection local

Review checks the explicit selection and pinned packaged SQL but never
starts a process or connects to the database. Only after independent
administrator approval, use the same selection with `apply` and add:

    --psql /absolute/trusted/bin/psql --confirm fresh-demo-schema-only

The single transaction checks the selected identities and role
restrictions, requires a fresh database with no other application
schemas or objects in public, and obtains both a database-scoped
cooperating bootstrap lock and the existing canonical owner lock.
It creates exactly the credential-derived schema owned by migration,
grants only USAGE to runtime, and verifies the resulting ACLs and
empty relation/function/type inventory. Existing schemas are never
adopted; retries, another credential in the same database, wrong
identities and unsafe privileges refuse. Unrelated non-cooperating
administrative changes are outside the advisory lock protocol. The
helper never revokes privileges or drops objects. The original manual
procedure remains available for reviewed installations with different
requirements.

After a successful receipt, configure each role connection's explicit
search path to the new canonical schema (for example in the separately
reviewed connection configuration). Use the actual native
`inspect-db migration` and `inspect-db runtime` actions, independently
review their fingerprints, then create and review the exact plan.
Explicitly provision and separately apply the initial runtime grants.
Finally run read-only `check-runtime`, or use the
[v4 portable setup check](2026-12-08-apexes-futures-demo-native-setup-check.md)
to retain both role inspections and the exact preflight together. None of these steps runs
automatically, and schema creation alone never authorizes exchange
observation, ownership reservation, trading or restart. If any
administrator action fails or is interrupted, inspect the original
database; do not assume rollback or automatically repeat the command.

## Verification

The new regressions cover offline review, exact selected SQL and
catalog OIDs, environment/TLS isolation, malformed pins and role
selection, and fail-closed subprocess handling. The disposable real
PostgreSQL suite checks wrong identities, nonempty databases, role
membership, excessive privileges, custom defaults, busy locks,
duplicate creation and different credentials, verifying refusal
preserves catalog state. It then runs native role inspection,
provision, packaged grants, runtime preflight and recovery inspection
against the actual freshly prepared schema. Hosted CI also rebuilds
the unchanged native Rust operator and qualifies the new archive
member allowlist on both macOS architectures. Live authenticated
demo end-to-end qualification remains a separate requirement.
