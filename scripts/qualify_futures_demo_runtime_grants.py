#!/usr/bin/env python3
"""Exercise initial Futures demo grants on disposable PostgreSQL objects.

Local fixture mode requires an isolated Unix-socket cluster supplied by the
developer. Hosted mode uses only the disposable CI service at 127.0.0.1:5432
and the real compiled operator. Never connects to an authenticated venue.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import uuid

import qualify_futures_demo_binary_evidence as q
import review_futures_demo_operator as reviewer

SCRIPT = Path(__file__).resolve().with_name("grant_futures_demo_runtime.sql")
TABLES = (
    "account_capital_journal", "account_capital_state", "fills", "futures_demo_owner",
    "futures_demo_startup_baseline", "oms_pre_trade_risk_refusals", "oms_schema_migrations",
    "orders", "spot_inventory_owner", "spot_parent_allocations", "strategy_checkpoint_batch",
    "strategy_checkpoint_batch_members", "strategy_checkpoint_boundary",
    "strategy_checkpoint_head", "strategy_checkpoint_startup_claim",
    "strategy_coherent_startup_claim",
)
ORDER_INSERT = ("id symbol venue asset_class side order_type quantity price leverage "
                "margin_mode filled_quantity status created_at updated_at submission_state "
                "reduce_only").split()
ORDER_UPDATE = ("exchange_order_id status filled_quantity updated_at submission_state "
                "terminal_delivery_seq").split()
FILL_INSERT = ("id order_id exchange_trade_id symbol venue side price quantity fee "
               "fee_currency filled_at futures_realized_pnl_usdt").split()
BASELINE_INSERT = ("singleton owner_sha256 epoch session_id wallet_usdt available_usdt "
                   "observed_at_ms").split()
SEQUENCES = ("fills_delivery_seq_seq", "oms_terminal_delivery_seq")
OWNER_UPDATE = ("epoch", "phase", "session_id")
PASSWORD = "SyntheticLocalDbPasswordOnly"
CREDENTIAL = hashlib.sha256(f"{q.PRODUCT}:{q.KEY}".encode()).hexdigest()
SCHEMA = "apexes_futures_demo_" + CREDENTIAL[:40]


def require(ok, detail):
    if not ok:
        raise q.Refusal(detail)


def ident(name):
    return '"' + name.replace('"', '""') + '"'


class Fixture:
    def __init__(self, host, port, admin, admin_db, admin_password):
        self.host, self.port, self.admin, self.admin_db = host, port, admin, admin_db
        self.admin_password = admin_password
        suffix = uuid.uuid4().hex[:20]
        self.db = "fdg_" + suffix
        self.migration = "fdgm_" + suffix
        self.runtime = "fdgr_" + suffix
        self.created_roles = []
        self.created_db = False
        self.owner = "a" * 64

    def command(self, database=None, role=None):
        return ["psql", "-X", "--no-password", "-qAt", "-v", "ON_ERROR_STOP=1",
                "-h", self.host, "-p", str(self.port), "-U", role or self.admin,
                "-d", database or self.db]

    def environment(self, role=None):
        return {"PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "LC_ALL": "C", "PGCONNECT_TIMEOUT": "5",
                "PGPASSWORD": self.admin_password if role is None else PASSWORD}

    def psql(self, sql=None, *, database=None, role=None, flags=(), success=True):
        command = self.command(database, role) + list(flags)
        if sql is not None:
            command += ["-c", sql]
        run = subprocess.run(command, env=self.environment(role), stdin=subprocess.DEVNULL,
                             capture_output=True, text=True, timeout=30, check=False)
        require((run.returncode == 0) == success,
                "unexpected PostgreSQL fixture status: " + run.stderr[-800:])
        return run.stdout.strip()

    def create(self):
        for role in (self.migration, self.runtime):
            self.psql(f"CREATE ROLE {ident(role)} LOGIN PASSWORD '{PASSWORD}' "
                      "NOSUPERUSER NOCREATEROLE NOCREATEDB NOREPLICATION NOBYPASSRLS",
                      database=self.admin_db)
            self.created_roles.append(role)
        self.psql(f"CREATE DATABASE {ident(self.db)}", database=self.admin_db)
        self.created_db = True
        self.psql(f"CREATE SCHEMA {ident(SCHEMA)} AUTHORIZATION {ident(self.migration)}; "
                  f"GRANT USAGE ON SCHEMA {ident(SCHEMA)} TO {ident(self.runtime)}")
        self.oid = self.psql("SELECT oid FROM pg_database WHERE datname=current_database()")

    def cleanup(self):
        if self.created_db:
            self.psql(f"DROP DATABASE {ident(self.db)} WITH (FORCE)", database=self.admin_db)
        for role in reversed(self.created_roles):
            self.psql(f"DROP ROLE {ident(role)}", database=self.admin_db)

    def fixture_schema(self):
        # Actual PostgreSQL ACL/catalog behavior, deliberately minimal local
        # table shapes. Hosted mode instead provisions the real Rust schema.
        commands = [f"SET search_path TO {ident(SCHEMA)}"]
        for table in TABLES:
            if table == "futures_demo_owner":
                columns = ("singleton boolean, credential_sha256 text, owner_sha256 text, "
                           "epoch bigint, phase text, session_id uuid")
            else:
                names = {
                    "orders": set(ORDER_INSERT + ORDER_UPDATE) | {"unrelated"},
                    "fills": set(FILL_INSERT) | {"unrelated"},
                    "futures_demo_startup_baseline": set(BASELINE_INSERT),
                }.get(table, {"fixture"})
                columns = ", ".join(ident(name) + " text" for name in sorted(names))
            commands.append(f"CREATE TABLE {ident(table)} ({columns})")
        for sequence in SEQUENCES:
            commands.append(f"CREATE SEQUENCE {ident(sequence)}")
        commands.append("INSERT INTO futures_demo_owner VALUES "
                        f"(true,'{CREDENTIAL}','{self.owner}',0,'idle',NULL)")
        self.psql("; ".join(commands), role=self.migration)

    def urls(self):
        def url(role):
            return (f"postgresql://{role}:{PASSWORD}@127.0.0.1:{self.port}/{self.db}"
                    f"?options=-csearch_path%3D{SCHEMA}")
        return {"APEXES_FUTURES_DEMO_DATABASE_URL": url(self.runtime),
                "APEXES_FUTURES_DEMO_MIGRATION_DATABASE_URL": url(self.migration)}

    def real_schema(self, binary, directory):
        env = self.urls()
        config, raw = q.fixture(directory)
        for action in ("migration", "runtime"):
            out, err, _ = q.run(binary, directory, ["inspect-db", action], 0, env)
            require(not err, "inspect-db stderr")
            value = reviewer.decode_artifact(out)
            raw[action + "_database_sha256"] = reviewer.digest(
                value["database_sha256"], "connected database identity")
        config.write_text(json.dumps(raw), encoding="utf-8")
        plan_bytes, err, _ = q.run(binary, directory, ["plan", str(config)], 0)
        require(not err, "plan stderr")
        plan = reviewer.decode_artifact(plan_bytes)
        reviewer.validate_plan(plan)
        require(plan["schema"] == SCHEMA, "actual canonical schema differs")
        self.owner = plan["owner_sha256"]
        selected = q.flags(config, plan, q.sha(plan_bytes), "direct", "observe-only", None)
        common = selected[:9]
        require(common[-2] == "--confirm-plan-sha256", "setup flags shape")
        out, err, _ = q.run(binary, directory, ["provision", *common,
            "--confirm-migration-db-sha256", plan["migration_database_sha256"]], 0, env)
        require(not err, "provision stderr")
        report = reviewer.decode_artifact(out)
        require(report["provisioned"] is True and report["identity"]["owner_sha256"] == self.owner,
                "real provision receipt")
        self.real = (binary, directory, selected, env)
        self.check_runtime(False)

    def check_runtime(self, success):
        binary, directory, selected, env = self.real
        out, err, _ = q.run(binary, directory, ["check-runtime", *selected],
                           0 if success else 1, env)
        if success:
            report = reviewer.decode_artifact(out)
            require(not err and report["observed_idle_epoch"] == 0 and
                    report["runtime_claim_prerequisites_observed"] is True and
                    report["ownership_reserved"] is False and
                    report["exchange_state_verified"] is False,
                    "real runtime prerequisites receipt")
        else:
            require(not out and err, "unsafe runtime must refuse")

    def apply(self, success=True, **overrides):
        args = {"database_name": self.db, "database_oid": self.oid,
                "schema_name": SCHEMA, "migration_role": self.migration,
                "runtime_role": self.runtime, "credential_sha256": CREDENTIAL,
                "owner_sha256": self.owner}
        args.update(overrides)
        flags = []
        for key, value in args.items():
            flags += ["-v", f"{key}={value}"]
        return self.psql(flags=[*flags, "-f", str(SCRIPT)], success=success)

    def grant_sql(self, command):
        self.psql(command)

    def state(self):
        return self.psql(f"SELECT epoch || ':' || phase || ':' || "
                         f"(session_id IS NULL)::text FROM {SCHEMA}.futures_demo_owner")

    def acl(self):
        # Catalog snapshot includes all object and column ACLs, no mutation.
        return self.psql(f"""SELECT json_build_array(
            (SELECT nspacl FROM pg_namespace WHERE nspname='{SCHEMA}'),
            (SELECT json_agg(json_build_array(c.relname,c.relacl) ORDER BY c.relname)
             FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
             WHERE n.nspname='{SCHEMA}'),
            (SELECT json_agg(json_build_array(c.relname,a.attname,a.attacl)
                             ORDER BY c.relname,a.attnum)
             FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
             JOIN pg_attribute a ON a.attrelid=c.oid
             WHERE n.nspname='{SCHEMA}' AND a.attnum>0 AND NOT a.attisdropped))""")

    def refuse_without_changes(self, **overrides):
        before = self.acl()
        self.apply(False, **overrides)
        require(self.acl() == before, "refused grant changed ACLs")

    def assert_permissions(self):
        role = self.runtime
        for table in TABLES:
            name = f"{SCHEMA}.{table}"
            require(self.psql(f"SELECT has_table_privilege('{role}','{name}','SELECT') "
                              f"AND NOT has_table_privilege('{role}','{name}',"
                              "'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')") == "t",
                    "table privilege matrix mismatch")
            columns = self.psql(f"SELECT attname FROM pg_attribute WHERE "
                                f"attrelid='{name}'::regclass AND attnum>0 AND NOT attisdropped"
                                ).splitlines()
            expected_insert = {"orders": ORDER_INSERT, "fills": FILL_INSERT,
                               "futures_demo_startup_baseline": BASELINE_INSERT}.get(table, ())
            expected_update = {"orders": ORDER_UPDATE,
                               "futures_demo_owner": OWNER_UPDATE}.get(table, ())
            for column in columns:
                # Catalog names are internal schema names, not external input.
                escaped = column.replace("'", "''")
                flags = self.psql(f"SELECT has_column_privilege('{role}','{name}',"
                                  f"'{escaped}','INSERT')::int || ':' || "
                                  f"has_column_privilege('{role}','{name}',"
                                  f"'{escaped}','UPDATE')::int")
                require(flags == f"{int(column in expected_insert)}:{int(column in expected_update)}",
                        "column privilege matrix mismatch")
        for sequence in SEQUENCES:
            require(self.psql(f"SELECT has_sequence_privilege('{role}',"
                              f"'{SCHEMA}.{sequence}','USAGE') AND NOT "
                              f"has_sequence_privilege('{role}','{SCHEMA}.{sequence}',"
                              "'SELECT,UPDATE')") == "t", "sequence privilege mismatch")

    def busy_lock_refusal(self):
        command = self.command() + ["-c",
            f"SELECT pg_advisory_lock(hashtext('{SCHEMA}'),20261126); SELECT pg_sleep(20)"]
        lock = subprocess.Popen(command, env=self.environment(),
                                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL)
        try:
            for _ in range(30):
                if self.psql("SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' "
                             f"AND database={self.oid} AND objid=20261126 AND granted)") == "t":
                    break
                time.sleep(0.1)
            else:
                raise q.Refusal("fixture owner lock unavailable")
            self.refuse_without_changes()
        finally:
            lock.terminate()
            lock.wait(timeout=5)
            # psql termination may leave pg_sleep running until the server
            # notices; terminate only this isolated fixture DB's lock holder.
            self.psql(f"SELECT pg_terminate_backend(pid) FROM pg_locks "
                      f"WHERE locktype='advisory' AND database={self.oid} "
                      "AND objid=20261126 AND pid<>pg_backend_pid()")


def exercise(fixture, real=False):
    f = fixture
    for overrides in (
        {"database_name": "postgres"}, {"database_oid": "1"},
        {"schema_name": "public"}, {"credential_sha256": "b" * 64},
        {"owner_sha256": "b" * 64}, {"runtime_role": f.migration},
        {"migration_role": f.runtime}, {"runtime_role": "missing_role"},
    ):
        f.refuse_without_changes(**overrides)
    f.busy_lock_refusal()
    f.grant_sql(f"UPDATE {SCHEMA}.futures_demo_owner SET epoch=1")
    f.refuse_without_changes()
    f.grant_sql(f"UPDATE {SCHEMA}.futures_demo_owner SET epoch=0")
    f.grant_sql(f"CREATE TABLE {SCHEMA}.unexpected (id integer)")
    f.refuse_without_changes()
    f.grant_sql(f"DROP TABLE {SCHEMA}.unexpected")
    if real:
        f.grant_sql(f"INSERT INTO {SCHEMA}.spot_inventory_owner(singleton,owner) "
                    "VALUES(true,'synthetic prior inventory')")
    else:
        f.grant_sql(f"INSERT INTO {SCHEMA}.spot_inventory_owner VALUES('prior inventory')")
    f.refuse_without_changes()
    f.grant_sql(f"DELETE FROM {SCHEMA}.spot_inventory_owner")
    if not real:
        f.grant_sql(f"ALTER TABLE {SCHEMA}.orders RENAME COLUMN reduce_only TO wrong_column")
        f.refuse_without_changes()
        f.grant_sql(f"ALTER TABLE {SCHEMA}.orders RENAME COLUMN wrong_column TO reduce_only")
    r = ident(f.runtime)
    extra = [
        (f"GRANT CREATE ON SCHEMA {SCHEMA} TO {r}",
         f"REVOKE CREATE ON SCHEMA {SCHEMA} FROM {r}"),
        (f"GRANT UPDATE ON TABLE {SCHEMA}.orders TO {r}",
         f"REVOKE UPDATE ON TABLE {SCHEMA}.orders FROM {r}"),
        (f"GRANT UPDATE(owner_sha256) ON TABLE {SCHEMA}.futures_demo_owner TO {r}",
         f"REVOKE UPDATE(owner_sha256) ON TABLE {SCHEMA}.futures_demo_owner FROM {r}"),
        (f"GRANT SELECT ON SEQUENCE {SCHEMA}.fills_delivery_seq_seq TO {r}",
         f"REVOKE SELECT ON SEQUENCE {SCHEMA}.fills_delivery_seq_seq FROM {r}"),
        (f"GRANT {ident(f.migration)} TO {r}", f"REVOKE {ident(f.migration)} FROM {r}"),
        (f"GRANT DELETE ON TABLE {SCHEMA}.fills TO PUBLIC",
         f"REVOKE DELETE ON TABLE {SCHEMA}.fills FROM PUBLIC"),
    ]
    for grant, revoke in extra:
        f.grant_sql(grant)
        f.refuse_without_changes()
        f.grant_sql(revoke)
    require(f.state() == "0:idle:true", "pre-grant owner mutation")
    f.apply()
    f.assert_permissions()
    first_acl = f.acl()
    f.apply()
    require(f.acl() == first_acl, "idempotent fresh grant changed ACLs")
    require(f.state() == "0:idle:true", "grant changed owner")
    if real:
        f.check_runtime(True)
        f.grant_sql(f"GRANT UPDATE ON TABLE {SCHEMA}.orders TO {r}")
        f.check_runtime(False)
        f.refuse_without_changes()
        f.grant_sql(f"REVOKE UPDATE ON TABLE {SCHEMA}.orders FROM {r}")
        # Table-level revoke can leave valid column grants intact; ensure
        # the script restores only its admitted subset on the fresh owner.
        f.apply()
        f.check_runtime(True)
        require(f.state() == "0:idle:true", "runtime preflight changed owner")
    return {"real_postgres_acl_matrix_verified": True,
            "compiled_operator_provision_and_preflight_verified": real,
            "wrong_selection_and_unsafe_grants_refused": True,
            "owner_epoch_unchanged": True,
            "authenticated_demo_qualification_claimed": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--ci-binary", type=Path)
    mode.add_argument("--isolated-socket", type=Path)
    parser.add_argument("--port", type=int, default=55479)
    args = parser.parse_args()
    real = args.ci_binary is not None
    if real:
        f = Fixture("127.0.0.1", 5432, "apexes", "apexes", "apexes")
    else:
        require(args.isolated_socket.is_absolute() and args.port != 5432,
                "explicit isolated Unix socket and non-default port required")
        f = Fixture(str(args.isolated_socket), args.port, "postgres", "postgres", "")
    try:
        f.create()
        with tempfile.TemporaryDirectory(prefix="futures-demo-grant-") as temp:
            if real:
                f.real_schema(args.ci_binary.resolve(strict=True), Path(temp))
            else:
                f.fixture_schema()
            result = exercise(f, real)
    except (q.Refusal, reviewer.Refusal, OSError, subprocess.SubprocessError) as exc:
        print("Futures demo grant qualification refused: " + str(exc), file=sys.stderr)
        return 1
    finally:
        f.cleanup()
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
