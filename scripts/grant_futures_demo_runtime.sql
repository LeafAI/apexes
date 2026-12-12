-- Grant the exact USD-M demo runtime writer privileges after provisioning.
-- Run only against the independently selected, freshly provisioned database:
-- psql -X -v ON_ERROR_STOP=1 -v database_name=... -v database_oid=... \
--   -v schema_name=... -v migration_role=... -v runtime_role=... \
--   -v credential_sha256=... -v owner_sha256=... \
--   -f scripts/grant_futures_demo_runtime.sql
-- Use a separately authorized administrator connection; never the runtime URL.
-- Does not create roles/databases/schemas, revoke broader grants, or reset data.
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL search_path = pg_catalog;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '20s';
SELECT set_config('apexes.demo_database_name', :'database_name', true) AS selected_db,
       set_config('apexes.demo_database_oid', :'database_oid', true) AS selected_oid,
       set_config('apexes.demo_schema', :'schema_name', true) AS selected_schema,
       set_config('apexes.demo_migration_role', :'migration_role', true) AS selected_migration,
       set_config('apexes.demo_runtime_role', :'runtime_role', true) AS selected_runtime,
       set_config('apexes.demo_credential', :'credential_sha256', true) AS selected_credential,
       set_config('apexes.demo_owner', :'owner_sha256', true) AS selected_owner
\gset
\if :{?schema_prefix}
SELECT set_config('apexes.demo_schema_prefix', :'schema_prefix', true) AS selected_schema_prefix
\gset
\else
SELECT set_config('apexes.demo_schema_prefix', 'apexes_futures_demo_', true) AS selected_schema_prefix
\gset
\endif
-- Portable applications additionally bind both role-specific fingerprints
-- to the observed administrator connection's catalog and route.
\if :{?migration_database_sha256}
  \if :{?runtime_database_sha256}
SELECT set_config('apexes.demo_migration_pin', :'migration_database_sha256', true) AS migration_pin,
       set_config('apexes.demo_runtime_pin', :'runtime_database_sha256', true) AS runtime_pin
\gset
  \else
SELECT 1/0;
  \endif
\else
  \if :{?runtime_database_sha256}
SELECT 1/0;
  \endif
\endif
\if :{?v7_funding_journal}
SELECT set_config('apexes.demo_v7_journal', :'v7_funding_journal', true) AS v7_pin
\gset
\endif
DO $grant$
DECLARE
    db_name text := current_setting('apexes.demo_database_name');
    db_id oid := current_setting('apexes.demo_database_oid')::oid;
    schema_name text := current_setting('apexes.demo_schema');
    migration_name text := current_setting('apexes.demo_migration_role');
    runtime_name text := current_setting('apexes.demo_runtime_role');
    credential text := current_setting('apexes.demo_credential');
    owner_pin text := current_setting('apexes.demo_owner');
    migration_pin text := current_setting('apexes.demo_migration_pin', true);
    runtime_pin text := current_setting('apexes.demo_runtime_pin', true);
    role_name text;
    route_bytes text;
    route_pin text;
    runtime_id oid;
    migration_id oid;
    schema_id oid;
    db_owner oid;
    actual text[];
    tbl text;
    seq text;
    col record;
    rel record;
    matches boolean;
    allowed_insert boolean;
    allowed_update boolean;
    after_grant boolean;
    phase_index integer;
    tables text[] := ARRAY[
        'account_capital_journal', 'account_capital_state', 'fills',
        'futures_demo_owner', 'futures_demo_startup_baseline', 'oms_pre_trade_risk_refusals',
        'oms_schema_migrations', 'orders', 'spot_inventory_owner', 'spot_parent_allocations',
        'strategy_checkpoint_batch', 'strategy_checkpoint_batch_members',
        'strategy_checkpoint_boundary', 'strategy_checkpoint_head',
        'strategy_checkpoint_startup_claim', 'strategy_coherent_startup_claim'
    ];
    sequences constant text[] := ARRAY['fills_delivery_seq_seq', 'oms_terminal_delivery_seq'];
    owner_update constant text[] := ARRAY['epoch','phase','session_id'];
    order_insert constant text[] := ARRAY[
        'id','symbol','venue','asset_class','side','order_type','quantity','price',
        'leverage','margin_mode','filled_quantity','status','created_at','updated_at',
        'submission_state','reduce_only'
    ];
    order_update constant text[] := ARRAY[
        'exchange_order_id','status','filled_quantity','updated_at','submission_state',
        'terminal_delivery_seq'
    ];
    fill_insert constant text[] := ARRAY[
        'id','order_id','exchange_trade_id','symbol','venue','side','price',
        'quantity','fee','fee_currency','filled_at','futures_realized_pnl_usdt'
    ];
    v7_insert constant text[] := ARRAY['sequence','owner_sha256','epoch','session_id','transaction_id',
      'settlement_ms','observed_at_ms','fill_count','signed_position','amount_usdt','wallet_before_usdt','wallet_after_usdt'];
    v7_selected boolean := coalesce(current_setting('apexes.demo_v7_journal',true),'')='true';
    baseline_insert constant text[] := ARRAY[
        'singleton','owner_sha256','epoch','session_id','wallet_usdt','available_usdt','observed_at_ms'
    ];
BEGIN
    IF v7_selected THEN tables := tables || ARRAY['futures_demo_v7_funding']; END IF;
    IF credential !~ '^[0-9a-f]{64}$' OR owner_pin !~ '^[0-9a-f]{64}$'
       OR current_setting('apexes.demo_schema_prefix') NOT IN ('apexes_futures_demo_', 'apexes_futures_mainnet_')
       OR schema_name <> current_setting('apexes.demo_schema_prefix') || left(credential,40)
       OR db_name <> current_database() OR current_user <> session_user THEN
        RAISE EXCEPTION 'Futures demo grant refused: selected database, schema or owner identity';
    END IF;
    SELECT datdba INTO db_owner FROM pg_database
      WHERE datname=db_name AND oid=db_id;
    SELECT oid INTO migration_id FROM pg_roles WHERE rolname=migration_name;
    SELECT oid INTO runtime_id FROM pg_roles WHERE rolname=runtime_name
      AND rolcanlogin AND NOT rolsuper AND NOT rolcreaterole AND NOT rolcreatedb
      AND NOT rolreplication AND NOT rolbypassrls;
    IF db_owner IS NULL OR migration_id IS NULL OR runtime_id IS NULL
       OR migration_id=runtime_id OR runtime_id=db_owner
       OR EXISTS (SELECT 1 FROM pg_auth_members WHERE member=runtime_id)
       OR current_user=runtime_name
       OR has_database_privilege(runtime_id,db_id,'CREATE')
       OR NOT has_database_privilege(runtime_id,db_id,'CONNECT') THEN
        RAISE EXCEPTION 'Futures demo grant refused: dedicated runtime principal';
    END IF;
    SELECT oid INTO schema_id FROM pg_namespace
      WHERE nspname=schema_name AND nspowner=migration_id;
    IF schema_id IS NULL OR has_schema_privilege(runtime_id,schema_id,'CREATE') THEN
        RAISE EXCEPTION 'Futures demo grant refused: migration-owned schema';
    END IF;
    IF migration_pin IS NOT NULL OR runtime_pin IS NOT NULL THEN
        IF migration_pin IS NULL OR runtime_pin IS NULL
           OR migration_pin !~ '^[0-9a-f]{64}$' OR runtime_pin !~ '^[0-9a-f]{64}$' THEN
            RAISE EXCEPTION 'Futures demo grant refused: selected role route pins';
        END IF;
        FOREACH role_name IN ARRAY ARRAY[migration_name,runtime_name] LOOP
            -- Match ConnectedDatabaseIdentity's compact JSON tuple, assuming
            -- the required canonical single explicit schema search path.
            -- Does not claim to observe a runtime or migration login here.
            route_bytes := format('[%s,[%s,%s,%s,%s,%s,[%s],%s,%s]]',
                to_json('apexes.connected-database.v1'::text),
                to_json(db_name), to_json(role_name), to_json(schema_name),
                db_id::bigint, schema_id::bigint, to_json(schema_name),
                coalesce(to_json(host(inet_server_addr()))::text,'null'),
                coalesce(inet_server_port()::text,'null'));
            route_pin := encode(sha256(convert_to(route_bytes,'UTF8')),'hex');
            IF route_pin <> (CASE WHEN role_name=migration_name THEN migration_pin ELSE runtime_pin END) THEN
                RAISE EXCEPTION 'Futures demo grant refused: selected role route mismatch';
            END IF;
        END LOOP;
    END IF;
    IF NOT pg_try_advisory_xact_lock(hashtext(schema_name),20261126) THEN
        RAISE EXCEPTION 'Futures demo grant refused: owner lease busy';
    END IF;

    -- Exact ordinary relation set; neither create nor adopt anything.
    SELECT array_agg(c.relname::text ORDER BY c.relname::text COLLATE "C")
      INTO actual FROM pg_class c WHERE c.relnamespace=schema_id
        AND c.relkind IN ('r','p','v','m','f','S');
    IF actual IS DISTINCT FROM (
        SELECT array_agg(name ORDER BY name COLLATE "C")
          FROM unnest(tables || sequences) AS t(name)) THEN
        RAISE EXCEPTION 'Futures demo grant refused: unexpected relation set';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_class c WHERE c.relnamespace=schema_id
        AND c.relkind IN ('r','S') AND (
          c.relowner<>migration_id OR c.relpersistence<>'p' OR c.relrowsecurity
          OR c.relforcerowsecurity
          OR EXISTS(SELECT 1 FROM pg_trigger t WHERE t.tgrelid=c.oid AND NOT t.tgisinternal)
          OR EXISTS(SELECT 1 FROM pg_rewrite r WHERE r.ev_class=c.oid)))
       OR EXISTS (SELECT 1 FROM pg_class c WHERE c.relnamespace=schema_id
          AND c.relname::text=ANY(tables) AND c.relkind<>'r')
       OR EXISTS (SELECT 1 FROM pg_class c WHERE c.relnamespace=schema_id
          AND c.relname::text=ANY(sequences) AND c.relkind<>'S') THEN
        RAISE EXCEPTION 'Futures demo grant refused: unexpected relation ownership or shape';
    END IF;

    -- Only a fresh epoch-zero idle owner may receive initial grants. This
    -- cannot be used to repair a previously active or unresolved owner.
    EXECUTE format('SELECT count(*)=1 AND coalesce(bool_and(singleton AND
        credential_sha256=$1 AND owner_sha256=$2 AND epoch=0 AND phase=''idle''
        AND session_id IS NULL),false) FROM %I.futures_demo_owner', schema_name)
      INTO matches USING credential, owner_pin;
    IF matches IS DISTINCT FROM true THEN
        RAISE EXCEPTION 'Futures demo grant refused: owner not freshly provisioned';
    END IF;
    FOREACH tbl IN ARRAY tables LOOP
        IF tbl NOT IN ('futures_demo_owner','oms_schema_migrations') THEN
            EXECUTE format('SELECT NOT EXISTS(SELECT 1 FROM %I.%I)', schema_name,tbl)
              INTO matches;
            IF matches IS DISTINCT FROM true THEN
                RAISE EXCEPTION 'Futures demo grant refused: prior journal or auxiliary state';
            END IF;
        END IF;
    END LOOP;

    -- Require every declared writable column before touching privileges.
    FOR rel IN SELECT * FROM (VALUES
        ('futures_demo_owner',owner_update),
        ('orders',order_insert || order_update),
        ('fills',fill_insert),
        ('futures_demo_startup_baseline',baseline_insert)
    ) AS needed(name,cols) LOOP
        IF EXISTS (SELECT 1 FROM unnest(rel.cols) AS required(name)
            WHERE NOT EXISTS (SELECT 1 FROM pg_class c JOIN pg_attribute a ON a.attrelid=c.oid
              WHERE c.relnamespace=schema_id AND c.relname=rel.name
                AND a.attname=required.name AND a.attnum>0 AND NOT a.attisdropped)) THEN
            RAISE EXCEPTION 'Futures demo grant refused: required writable columns absent';
        END IF;
    END LOOP;

    -- Check effective privileges both before and after. Existing excessive
    -- grants (including PUBLIC-derived privileges) are refusals, not repaired.
    FOR phase_index IN 1..2 LOOP
        after_grant := phase_index=2;
        IF has_schema_privilege(runtime_id,schema_id,'CREATE')
           OR has_schema_privilege(runtime_id,schema_id,'USAGE WITH GRANT OPTION')
           OR (after_grant AND NOT has_schema_privilege(runtime_id,schema_id,'USAGE')) THEN
            RAISE EXCEPTION 'Futures demo grant refused: unsafe schema privileges';
        END IF;
        FOR rel IN SELECT oid,relname::text AS name FROM pg_class
                   WHERE relnamespace=schema_id AND relname::text=ANY(tables) LOOP
            IF has_table_privilege(runtime_id,rel.oid,'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
               OR has_table_privilege(runtime_id,rel.oid,'SELECT WITH GRANT OPTION')
               OR (after_grant AND NOT has_table_privilege(runtime_id,rel.oid,'SELECT')) THEN
                RAISE EXCEPTION 'Futures demo grant refused: unsafe or incomplete table privileges';
            END IF;
            IF current_setting('server_version_num')::int >= 170000 THEN
                IF has_table_privilege(runtime_id,rel.oid,'MAINTAIN') THEN
                    RAISE EXCEPTION 'Futures demo grant refused: unsafe maintain privilege';
                END IF;
            END IF;
            FOR col IN SELECT attnum,attname::text AS name FROM pg_attribute
                       WHERE attrelid=rel.oid AND attnum>0 AND NOT attisdropped LOOP
                allowed_insert := (rel.name='orders' AND col.name=ANY(order_insert))
                    OR (rel.name='fills' AND col.name=ANY(fill_insert))
                    OR (rel.name='futures_demo_startup_baseline' AND col.name=ANY(baseline_insert))
                    OR (v7_selected AND rel.name='futures_demo_v7_funding' AND col.name=ANY(v7_insert));
                allowed_update := (rel.name='orders' AND col.name=ANY(order_update))
                    OR (rel.name='futures_demo_owner' AND col.name=ANY(owner_update));
                IF has_column_privilege(runtime_id,rel.oid,col.attnum,'REFERENCES')
                   OR has_column_privilege(runtime_id,rel.oid,col.attnum,'SELECT WITH GRANT OPTION')
                   OR has_column_privilege(runtime_id,rel.oid,col.attnum,'INSERT WITH GRANT OPTION')
                   OR has_column_privilege(runtime_id,rel.oid,col.attnum,'UPDATE WITH GRANT OPTION')
                   OR (has_column_privilege(runtime_id,rel.oid,col.attnum,'INSERT')
                       AND NOT allowed_insert)
                   OR (has_column_privilege(runtime_id,rel.oid,col.attnum,'UPDATE')
                       AND NOT allowed_update)
                   OR (after_grant AND (
                       has_column_privilege(runtime_id,rel.oid,col.attnum,'INSERT')<>allowed_insert
                       OR has_column_privilege(runtime_id,rel.oid,col.attnum,'UPDATE')<>allowed_update)) THEN
                    RAISE EXCEPTION 'Futures demo grant refused: unsafe or incomplete column privileges';
                END IF;
            END LOOP;
        END LOOP;
        FOR rel IN SELECT oid FROM pg_class WHERE relnamespace=schema_id
                   AND relname::text=ANY(sequences) LOOP
            IF has_sequence_privilege(runtime_id,rel.oid,'SELECT,UPDATE')
               OR has_sequence_privilege(runtime_id,rel.oid,'USAGE WITH GRANT OPTION')
               OR (after_grant AND NOT has_sequence_privilege(runtime_id,rel.oid,'USAGE')) THEN
                RAISE EXCEPTION 'Futures demo grant refused: unsafe or incomplete sequence privileges';
            END IF;
        END LOOP;
        IF NOT after_grant THEN
            EXECUTE format('GRANT USAGE ON SCHEMA %I TO %I',schema_name,runtime_name);
            FOREACH tbl IN ARRAY tables LOOP
                EXECUTE format('GRANT SELECT ON TABLE %I.%I TO %I',schema_name,tbl,runtime_name);
            END LOOP;
            FOR rel IN SELECT * FROM (VALUES
                ('futures_demo_owner','UPDATE',owner_update),
                ('orders','INSERT',order_insert), ('orders','UPDATE',order_update),
                ('fills','INSERT',fill_insert),
                ('futures_demo_startup_baseline','INSERT',baseline_insert)
            ) AS grants(name,privilege,cols) LOOP
                EXECUTE format('GRANT %s (%s) ON TABLE %I.%I TO %I',rel.privilege,
                    (SELECT string_agg(format('%I',name),',') FROM unnest(rel.cols) AS t(name)),
                    schema_name,rel.name,runtime_name);
            END LOOP;
            IF v7_selected THEN
                EXECUTE format('GRANT INSERT (%s) ON TABLE %I.futures_demo_v7_funding TO %I',
                    (SELECT string_agg(format('%I',name),',') FROM unnest(v7_insert) AS t(name)),
                    schema_name,runtime_name);
            END IF;
            FOREACH seq IN ARRAY sequences LOOP
                EXECUTE format('GRANT USAGE ON SEQUENCE %I.%I TO %I',schema_name,seq,runtime_name);
            END LOOP;
        END IF;
    END LOOP;
END
$grant$;
COMMIT;
-- Successful grant is not runtime claim qualification. Connect as the
-- selected runtime role and independently run check-runtime afterwards.
