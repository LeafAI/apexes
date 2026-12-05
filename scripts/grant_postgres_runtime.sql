-- Apply as a database administrator after all required migrations.
-- Usage: psql "$APEXES_POSTGRES_ADMIN_URL" -X -v ON_ERROR_STOP=1 \
--   -v schema_name=apexes -v runtime_role=apexes_runtime \
--   -v owner_role=apexes_owner -f scripts/grant_postgres_runtime.sql
\if :{?schema_name}
\else
  \echo 'schema_name is required'
  \quit 2
\endif
\if :{?runtime_role}
\else
  \echo 'runtime_role is required'
  \quit 2
\endif
\if :{?owner_role}
\else
  \echo 'owner_role is required'
  \quit 2
\endif

BEGIN;
SELECT format('GRANT CONNECT ON DATABASE %I TO %I', current_database(), :'runtime_role') \gexec
SELECT format('REVOKE CREATE ON DATABASE %I FROM %I', current_database(), :'runtime_role') \gexec
REVOKE ALL ON SCHEMA :"schema_name" FROM PUBLIC;
REVOKE CREATE ON SCHEMA :"schema_name" FROM :"runtime_role";
GRANT USAGE ON SCHEMA :"schema_name" TO :"runtime_role";
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA :"schema_name" TO :"runtime_role";
REVOKE INSERT, UPDATE, DELETE ON TABLE
  :"schema_name".oms_schema_migrations,
  :"schema_name".ems_schema_migrations,
  :"schema_name".apexes_catalog_migration
  FROM :"runtime_role", PUBLIC;
REVOKE TRUNCATE, REFERENCES, TRIGGER ON ALL TABLES IN SCHEMA :"schema_name"
  FROM :"runtime_role", PUBLIC;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA :"schema_name" TO :"runtime_role";
REVOKE UPDATE ON ALL SEQUENCES IN SCHEMA :"schema_name" FROM :"runtime_role", PUBLIC;
SELECT CASE WHEN current_setting('server_version_num')::integer >= 170000
  THEN format('REVOKE MAINTAIN ON ALL TABLES IN SCHEMA %I FROM %I, PUBLIC', :'schema_name', :'runtime_role')
  ELSE 'SELECT 1' END
\gexec
ALTER DEFAULT PRIVILEGES FOR ROLE :"owner_role" IN SCHEMA :"schema_name"
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO :"runtime_role";
ALTER DEFAULT PRIVILEGES FOR ROLE :"owner_role" IN SCHEMA :"schema_name"
  GRANT USAGE, SELECT ON SEQUENCES TO :"runtime_role";
COMMIT;
