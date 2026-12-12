-- Explicit fresh, dedicated Futures demo schema creation. Never adopts a
-- schema or creates databases, roles, owners, tables, credentials or defaults.
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL search_path = pg_catalog;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '20s';
SELECT set_config('apexes.bootstrap_database', :'database_name', true) AS db,
       set_config('apexes.bootstrap_database_oid', :'database_oid', true) AS db_oid,
       set_config('apexes.bootstrap_admin', :'admin_role', true) AS admin_role,
       set_config('apexes.bootstrap_admin_oid', :'admin_role_oid', true) AS admin_oid,
       set_config('apexes.bootstrap_migration', :'migration_role', true) AS migration_role,
       set_config('apexes.bootstrap_migration_oid', :'migration_role_oid', true) AS migration_oid,
       set_config('apexes.bootstrap_runtime', :'runtime_role', true) AS runtime_role,
       set_config('apexes.bootstrap_runtime_oid', :'runtime_role_oid', true) AS runtime_oid,
       set_config('apexes.bootstrap_credential', :'credential_sha256', true) AS credential
\gset
\if :{?schema_prefix}
SELECT set_config('apexes.bootstrap_schema_prefix', :'schema_prefix', true) AS schema_prefix
\gset
\else
SELECT set_config('apexes.bootstrap_schema_prefix', 'apexes_futures_demo_', true) AS schema_prefix
\gset
\endif
DO $bootstrap$
DECLARE
    db_name text := current_setting('apexes.bootstrap_database');
    db_id oid := current_setting('apexes.bootstrap_database_oid')::oid;
    admin_name text := current_setting('apexes.bootstrap_admin');
    admin_id oid := current_setting('apexes.bootstrap_admin_oid')::oid;
    migration_name text := current_setting('apexes.bootstrap_migration');
    migration_id oid := current_setting('apexes.bootstrap_migration_oid')::oid;
    runtime_name text := current_setting('apexes.bootstrap_runtime');
    runtime_id oid := current_setting('apexes.bootstrap_runtime_oid')::oid;
    credential text := current_setting('apexes.bootstrap_credential');
    schema_prefix text := current_setting('apexes.bootstrap_schema_prefix');
    schema_name text := schema_prefix || left(credential,40);
    db_owner oid;
    schema_id oid;
    role_id oid;
BEGIN
    IF schema_prefix NOT IN ('apexes_futures_demo_', 'apexes_futures_mainnet_') THEN
        RAISE EXCEPTION 'Futures bootstrap refused: unsupported schema prefix';
    END IF;
    IF credential !~ '^[0-9a-f]{64}$' OR db_name <> current_database()
       OR current_user <> session_user OR current_user::text <> admin_name
       OR admin_id <> (SELECT oid FROM pg_roles WHERE rolname=current_user)
       OR migration_id=runtime_id OR admin_id IN (migration_id,runtime_id)
       OR admin_name IN (migration_name,runtime_name) OR migration_name=runtime_name THEN
        RAISE EXCEPTION 'Futures demo bootstrap refused: selected database or role identity';
    END IF;
    SELECT datdba INTO db_owner FROM pg_database
      WHERE datname=db_name AND oid=db_id AND datallowconn AND NOT datistemplate;
    IF db_owner IS NULL OR db_owner IN (migration_id,runtime_id) THEN
        RAISE EXCEPTION 'Futures demo bootstrap refused: dedicated database identity';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE oid=migration_id AND rolname=migration_name)
       OR NOT EXISTS (SELECT 1 FROM pg_roles WHERE oid=runtime_id AND rolname=runtime_name) THEN
        RAISE EXCEPTION 'Futures demo bootstrap refused: selected principal mismatch';
    END IF;
    FOREACH role_id IN ARRAY ARRAY[migration_id,runtime_id] LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE oid=role_id AND rolcanlogin
                       AND NOT rolsuper AND NOT rolcreaterole AND NOT rolcreatedb
                       AND NOT rolreplication AND NOT rolbypassrls)
           OR EXISTS (SELECT 1 FROM pg_auth_members WHERE member=role_id)
           OR EXISTS (SELECT 1 FROM pg_default_acl WHERE defaclrole=role_id)
           OR NOT has_database_privilege(role_id,db_id,'CONNECT')
           OR has_database_privilege(role_id,db_id,'CREATE')
           OR EXISTS (SELECT 1 FROM pg_namespace WHERE nspname='public'
                      AND has_schema_privilege(role_id,oid,'CREATE')) THEN
            RAISE EXCEPTION 'Futures demo bootstrap refused: non-dedicated principal or defaults';
        END IF;
    END LOOP;
    -- Cooperating bootstrap operations for this dedicated database share a
    -- lock, including different credential digests. The owner protocol
    -- also uses the canonical schema lock. Non-cooperating external DDL
    -- remains outside this boundary.
    IF NOT pg_try_advisory_xact_lock(hashtext(db_name),20261208)
       OR NOT pg_try_advisory_xact_lock(hashtext(schema_name),20261126) THEN
        RAISE EXCEPTION 'Futures demo bootstrap refused: busy database or schema';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_namespace
               WHERE nspname NOT IN ('public','information_schema')
                 AND left(nspname,3)<>'pg_')
       OR EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                  WHERE n.nspname='public')
       OR EXISTS (SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
                  WHERE n.nspname='public')
       OR EXISTS (SELECT 1 FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace
                  WHERE n.nspname='public')
       OR EXISTS (SELECT 1 FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace
                  WHERE n.nspname='public') THEN
        RAISE EXCEPTION 'Futures demo bootstrap refused: database is not fresh';
    END IF;
    EXECUTE format('CREATE SCHEMA %I AUTHORIZATION %I',schema_name,migration_name);
    EXECUTE format('GRANT USAGE ON SCHEMA %I TO %I',schema_name,runtime_name);
    SELECT oid INTO schema_id FROM pg_namespace
      WHERE nspname=schema_name AND nspowner=migration_id;
    IF schema_id IS NULL
       OR NOT has_schema_privilege(migration_id,schema_id,'CREATE')
       OR NOT has_schema_privilege(migration_id,schema_id,'USAGE')
       OR NOT has_schema_privilege(runtime_id,schema_id,'USAGE')
       OR has_schema_privilege(runtime_id,schema_id,'CREATE')
       OR has_schema_privilege(runtime_id,schema_id,'USAGE WITH GRANT OPTION')
       OR EXISTS (
           SELECT 1 FROM pg_namespace n
           CROSS JOIN LATERAL aclexplode(coalesce(n.nspacl,acldefault('n',n.nspowner))) a
           WHERE n.oid=schema_id AND NOT (
               a.grantee=migration_id OR
               (a.grantee=runtime_id AND a.privilege_type='USAGE' AND NOT a.is_grantable)))
       OR EXISTS (SELECT 1 FROM pg_class WHERE relnamespace=schema_id)
       OR EXISTS (SELECT 1 FROM pg_proc WHERE pronamespace=schema_id)
       OR EXISTS (SELECT 1 FROM pg_type WHERE typnamespace=schema_id) THEN
        RAISE EXCEPTION 'Futures demo bootstrap refused: unexpected resulting schema privileges';
    END IF;
END
$bootstrap$;
COMMIT;
-- Success does not inspect actual role connections, provision the owner,
-- grant journal privileges or authorize observation, execution or restart.
