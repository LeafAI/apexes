#!/usr/bin/env python3
"""Exercise initial Futures demo grants on disposable PostgreSQL objects.

Local fixture mode requires an isolated Unix-socket cluster supplied by the
developer. Hosted mode uses only the disposable CI service at 127.0.0.1:5432
and the real compiled operator. Never connects to an authenticated venue.
"""
import argparse
from decimal import Decimal
import hashlib
import json
import os
import shutil
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import uuid

import qualify_futures_demo_binary_evidence as q
import prepare_futures_demo_workspace as workspace
import review_futures_demo_operator as reviewer
import stage_futures_demo_native as native_stage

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

    def create(self, prepare_schema=True):
        for role in (self.migration, self.runtime):
            self.psql(f"CREATE ROLE {ident(role)} LOGIN PASSWORD '{PASSWORD}' "
                      "NOSUPERUSER NOCREATEROLE NOCREATEDB NOREPLICATION NOBYPASSRLS",
                      database=self.admin_db)
            self.created_roles.append(role)
        self.psql(f"CREATE DATABASE {ident(self.db)}", database=self.admin_db)
        self.created_db = True
        self.oid = self.psql("SELECT oid FROM pg_database WHERE datname=current_database()")
        if prepare_schema:
            self.psql(f"CREATE SCHEMA {ident(SCHEMA)} AUTHORIZATION {ident(self.migration)}; "
                      f"GRANT USAGE ON SCHEMA {ident(SCHEMA)} TO {ident(self.runtime)}")

    def bootstrap(self, binary, directory):
        # Actual packaged pre-provision administration against the disposable
        # database. The local minimal fixture uses a nonexecuted stub binary.
        install = directory / "bootstrap-install"
        staged = native_stage.stage(binary, reviewer.sha(binary.read_bytes()), install,
                                    SCRIPT.parent)
        sql = "prepare_futures_demo_schema.sql"
        role_ids = {}
        for field, role in (("admin", self.admin), ("migration", self.migration),
                            ("runtime", self.runtime)):
            role_ids[field] = self.psql(f"SELECT oid FROM pg_roles WHERE rolname='{role}'")
        selection = {
            "manifest-sha256": staged["manifest_sha256"],
            "sql-sha256": reviewer.sha((SCRIPT.parent / sql).read_bytes()),
            "product": q.PRODUCT, "credential-sha256": CREDENTIAL,
            "database-name": self.db, "database-oid": self.oid,
            "admin-role": self.admin, "admin-role-oid": role_ids["admin"],
            "migration-role": self.migration, "migration-role-oid": role_ids["migration"],
            "runtime-role": self.runtime, "runtime-role-oid": role_ids["runtime"],
            "host": self.host, "port": str(self.port), "connection": "local",
        }

        def invoke(action="apply", success=True, **changes):
            args = {**selection, **changes}
            if action == "apply":
                args.update(psql=shutil.which("psql"), confirm="fresh-demo-schema-only")
            cmd = [sys.executable, "-B", str(install / "prepare_futures_demo_native_schema.py"), action]
            for key, value in args.items():
                cmd.extend(["--" + key, value])
            process = subprocess.run(cmd, env=self.environment(), capture_output=True,
                                     timeout=60, check=False)
            require((process.returncode == 0) == success, "packaged schema admission status")
            if success:
                result = reviewer.decode_artifact(process.stdout)
                require(result["schema_creation_reported"] is (action == "apply")
                        and result["owner_provisioned"] is False
                        and result["independent_role_connection_inspection_required"] is True
                        and result["authenticated_demo_qualification_claimed"] is False,
                        "packaged schema receipt")
                require(not process.stderr, "packaged schema receipt stderr")
            else:
                require(not process.stdout, "failed bootstrap emitted a success receipt")

        def inventory():
            return self.psql("""SELECT json_build_array(
                (SELECT json_agg(json_build_array(nspname,nspowner,nspacl::text) ORDER BY nspname)
                 FROM pg_namespace WHERE left(nspname,3)<>'pg_'),
                (SELECT json_agg(json_build_array(rolname,rolconfig) ORDER BY rolname)
                 FROM pg_roles WHERE rolname IN ('""" + self.migration + "','" + self.runtime + """')),
                (SELECT json_agg(setconfig ORDER BY setrole,setdatabase)
                 FROM pg_db_role_setting))""")

        def refused(**changes):
            before = inventory()
            invoke(success=False, **changes)
            require(inventory() == before, "bootstrap refusal changed schema or role defaults")

        before = inventory()
        invoke("review")
        require(inventory() == before, "offline schema review changed catalog")
        for changes in (
            {"database-name": "postgres"}, {"database-oid": "1"},
            {"migration-role-oid": role_ids["admin"]},
            {"runtime-role-oid": role_ids["migration"]},
            {"migration-role": "missing_role"},
            {"admin-role-oid": "1"},
        ):
            refused(**changes)

        # Refuse preexisting objects, any other application schema, unsafe
        # effective privileges or defaults, and never revoke or adopt them.
        mutations = [
            ("CREATE SCHEMA foreign_fixture", "DROP SCHEMA foreign_fixture"),
            ("CREATE TABLE public.foreign_fixture(id integer)", "DROP TABLE public.foreign_fixture"),
            (f"GRANT CREATE ON DATABASE {ident(self.db)} TO {ident(self.runtime)}",
             f"REVOKE CREATE ON DATABASE {ident(self.db)} FROM {ident(self.runtime)}"),
            (f"GRANT CREATE ON SCHEMA public TO {ident(self.runtime)}",
             f"REVOKE CREATE ON SCHEMA public FROM {ident(self.runtime)}"),
            (f"GRANT {ident(self.migration)} TO {ident(self.runtime)}",
             f"REVOKE {ident(self.migration)} FROM {ident(self.runtime)}"),
            (f"ALTER DEFAULT PRIVILEGES FOR ROLE {ident(self.migration)} GRANT SELECT ON TABLES TO PUBLIC",
             f"ALTER DEFAULT PRIVILEGES FOR ROLE {ident(self.migration)} REVOKE SELECT ON TABLES FROM PUBLIC"),
        ]
        for grant, revoke in mutations:
            self.psql(grant)
            refused()
            self.psql(revoke)
        for lock_key, namespace in ((20261208, self.db), (20261126, SCHEMA)):
            command = self.command() + ["-c",
                f"SELECT pg_advisory_lock(hashtext('{namespace}'),{lock_key}); SELECT pg_sleep(20)"]
            lock = subprocess.Popen(command, env=self.environment(),
                                    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                    stderr=subprocess.DEVNULL)
            try:
                for _ in range(30):
                    if self.psql("SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' "
                                 f"AND database={self.oid} AND objid={lock_key} AND granted)") == "t":
                        break
                    time.sleep(0.1)
                else:
                    raise q.Refusal("fixture bootstrap lock unavailable")
                refused()
            finally:
                lock.terminate()
                lock.wait(timeout=5)
                self.psql(f"SELECT pg_terminate_backend(pid) FROM pg_locks "
                          f"WHERE locktype='advisory' AND database={self.oid} "
                          f"AND objid={lock_key} AND pid<>pg_backend_pid()")
        invoke()
        require(self.psql(f"""SELECT n.nspowner=(SELECT oid FROM pg_roles WHERE rolname='{self.migration}')
              AND has_schema_privilege('{self.runtime}',n.oid,'USAGE')
              AND NOT has_schema_privilege('{self.runtime}',n.oid,'CREATE')
              AND NOT EXISTS(SELECT 1 FROM pg_class WHERE relnamespace=n.oid)
              FROM pg_namespace n WHERE n.nspname='{SCHEMA}'""") == "t",
                "fresh schema ownership, privilege or inventory mismatch")
        refused()
        # Another credential must not create another application schema in
        # the now selected dedicated database.
        refused(**{"credential-sha256": "b" * 64})
        # The fixture owns this staged copy; release it before the next stage.
        shutil.rmtree(install)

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
        self.portable = (plan, plan_bytes, out)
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

    def recovery_snapshot(self):
        # Record all inspected rows and the two journal sequence values from
        # the disposable administrator connection before and after the child.
        return self.psql(f"""SELECT jsonb_build_object(
            'owner', (SELECT jsonb_agg(to_jsonb(r)) FROM {SCHEMA}.futures_demo_owner r),
            'baseline', (SELECT jsonb_agg(to_jsonb(r)) FROM {SCHEMA}.futures_demo_startup_baseline r),
            'orders', (SELECT jsonb_agg(to_jsonb(r) ORDER BY id) FROM {SCHEMA}.orders r),
            'fills', (SELECT jsonb_agg(to_jsonb(r) ORDER BY id) FROM {SCHEMA}.fills r),
            'terminal_sequence', (SELECT jsonb_build_object('last_value',last_value,'is_called',is_called,'log_cnt',log_cnt) FROM {SCHEMA}.oms_terminal_delivery_seq),
            'fill_sequence', (SELECT jsonb_build_object('last_value',last_value,'is_called',is_called,'log_cnt',log_cnt) FROM {SCHEMA}.fills_delivery_seq_seq))""")

    def inspect_recovery(self, success=True):
        binary, directory, selected, env = self.real
        runtime_env = {"APEXES_FUTURES_DEMO_DATABASE_URL":
                       env["APEXES_FUTURES_DEMO_DATABASE_URL"]}
        before = self.recovery_snapshot()
        acl = self.acl()
        out, err, _ = q.run(binary, directory, ["inspect-recovery", *selected[:9]],
                           0 if success else 1, runtime_env)
        require(self.recovery_snapshot() == before and self.acl() == acl,
                "inspection changed the original journal, sequence or ACL")
        if not success:
            require(not out and err, "unsafe inspection must refuse")
            return None
        require(not err, "inspect-recovery stderr")
        report = reviewer.decode_artifact(out)
        identity = report["identity"]
        require(report["recovery_report_version"] == "apexes-futures-demo-native-recovery-v1"
                and report["action"] == "inspect-recovery"
                and identity["owner_sha256"] == self.owner
                and identity["product"] == q.PRODUCT and identity["schema"] == SCHEMA
                and identity["plan_sha256"] == selected[8]
                and identity["runtime_database_sha256"] == selected[6]
                and report["database_snapshot_only"] is True, "recovery identity")
        for key in ("owner_marker_changed", "ownership_reserved", "exchange_verified",
                    "strategy_execution_enabled", "authenticated_demo_qualification_claimed",
                    "ownership_release_authorized", "resume_authorized", "automatic_restart_allowed"):
            require(report[key] is False, "unexpected recovery authority")
        # Re-run the actual staged native binary with only the runtime role.
        # No Cargo, credential, exchange, or migration environment.
        install = directory / "native-recovery"
        if not install.exists():
            digest = hashlib.sha256()
            with binary.open("rb") as stream:
                for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(chunk)
            self.native_recovery_pin = digest.hexdigest()
            native_stage.stage(binary, self.native_recovery_pin, install,
                               Path(__file__).resolve().parent)
        run = subprocess.run(
            [sys.executable, "-B", str(install / native_stage.LAUNCHER),
             "--binary-sha256", self.native_recovery_pin, "inspect-recovery", *selected[:9]],
            cwd=directory, env={"HOME": str(directory), "PATH": "/nonexistent", **runtime_env},
            stdin=subprocess.DEVNULL, capture_output=True, timeout=30, check=False)
        require(run.returncode == 0 and run.stdout == out and not run.stderr,
                "staged recovery output changed")
        require(self.recovery_snapshot() == before and self.acl() == acl,
                "staged recovery changed journal or privileges")
        return report

    def refuse_audit(self, epoch, session, expected, action="audit-recovery"):
        binary, directory, selected, env = self.real
        runtime_env = {"APEXES_FUTURES_DEMO_DATABASE_URL":
                       env["APEXES_FUTURES_DEMO_DATABASE_URL"]}
        before = self.recovery_snapshot()
        acl = self.acl()
        args = [action, *selected[:9], "--confirm-epoch", str(epoch),
                "--confirm-session-id", session]
        out, err, _ = q.run(binary, directory, args, 1, runtime_env)
        require(not out and expected.encode() in err, "audit admission refusal")
        require(self.recovery_snapshot() == before and self.acl() == acl,
                "refused audit mutated journal or privileges")
        run = subprocess.run(
            [sys.executable, "-B", str(directory / "native-recovery" / native_stage.LAUNCHER),
             "--binary-sha256", self.native_recovery_pin, *args],
            cwd=directory, env={"HOME": str(directory), "PATH": "/nonexistent", **runtime_env},
            stdin=subprocess.DEVNULL, capture_output=True, timeout=30, check=False)
        require(run.returncode == 1 and not run.stdout and expected.encode() in run.stderr,
                "staged audit admission refusal")
        require(self.recovery_snapshot() == before and self.acl() == acl,
                "refused staged audit mutated journal or privileges")

    def exercise_recovery(self):
        report = self.inspect_recovery()
        require(report["phase"] == "idle" and report["epoch"] == 0
                and report["session_id"] is None and report["startup_baseline"] is None
                and report["pending_order"] is None and not report["orders"],
                "fresh idle recovery evidence")
        self.refuse_audit(1, str(uuid.uuid4()), "original unresolved epoch/session confirmation differs")
        self.grant_sql(f"GRANT UPDATE ON TABLE {SCHEMA}.orders TO {ident(self.runtime)}")
        self.inspect_recovery(False)
        self.grant_sql(f"REVOKE UPDATE ON TABLE {SCHEMA}.orders FROM {ident(self.runtime)}")
        self.apply()
        # All mutations below are synthetic fixture setup on the isolated CI
        # database, not operator transitions or venue actions.
        session = str(uuid.uuid4())
        self.grant_sql(f"UPDATE {SCHEMA}.futures_demo_owner SET epoch=1,phase='observing',"
                       f"session_id='{session}'")
        report = self.inspect_recovery()
        require(report["phase"] == "observing" and report["epoch"] == 1
                and report["session_id"] == session and report["startup_baseline"] is None
                and not report["orders"], "observing marker evidence")
        self.refuse_audit(1, session, "original unresolved epoch/session confirmation differs")
        self.check_runtime(False)
        first, fill, pending = (str(uuid.uuid4()) for _ in range(3))
        self.grant_sql(f"""UPDATE {SCHEMA}.futures_demo_owner SET phase='execution_unresolved';
            INSERT INTO {SCHEMA}.futures_demo_startup_baseline
            VALUES(true,'{self.owner}',1,'{session}',250.25,200.125,
                (extract(epoch from now())*1000)::bigint);
            INSERT INTO {SCHEMA}.orders(id,exchange_order_id,symbol,venue,asset_class,side,
                order_type,quantity,leverage,margin_mode,filled_quantity,status,created_at,
                updated_at,submission_state,reduce_only,terminal_delivery_seq)
            VALUES('{first}','42','BTCUSDT','Binance','Perpetual','Buy','Market',0.01,2,
                'Isolated',0.01,'Filled',now()-interval '2 seconds',now()-interval '1 second',
                'Accepted',false,nextval('{SCHEMA}.oms_terminal_delivery_seq')),
                ('{pending}','43','BTCUSDT','Binance','Perpetual','Sell','Market',0.01,2,
                'Isolated',0,'New',now(),now(),'Accepted',true,NULL);
            INSERT INTO {SCHEMA}.fills(id,order_id,exchange_trade_id,symbol,venue,side,
                price,quantity,fee,fee_currency,filled_at,futures_realized_pnl_usdt)
            VALUES('{fill}','{first}','100','BTCUSDT','Binance','Buy',
                50000,0.01,0.05,'USDT',now()-interval '1 second',0);""")
        report = self.inspect_recovery()
        require(report["phase"] == "execution_unresolved" and report["epoch"] == 1
                and report["session_id"] == session and report["pending_order"] == pending,
                "unresolved owner evidence")
        self.refuse_audit(2, session, "original unresolved epoch/session confirmation differs")
        self.refuse_audit(1, str(uuid.uuid4()), "original unresolved epoch/session confirmation differs")
        self.refuse_audit(1, session, "missing APEXES_FUTURES_DEMO_API_KEY")
        self.refuse_audit(2, session, "original unresolved epoch/session confirmation differs",
                          "audit-recovery-income")
        self.refuse_audit(1, session, "missing APEXES_FUTURES_DEMO_API_KEY",
                          "audit-recovery-income")

        self.refuse_audit(2, session, "original unresolved epoch/session confirmation differs",
                          "audit-recovery-history")
        self.refuse_audit(1, session, "missing APEXES_FUTURES_DEMO_API_KEY",
                          "audit-recovery-history")

        require(Decimal(report["signed_quantity"]) == Decimal("0.01")
                and Decimal(report["realized_pnl_usdt"]) == 0
                and Decimal(report["fees_usdt"]) == Decimal("0.05"),
                "durable accounting projection")
        baseline = report["startup_baseline"]
        require(baseline["owner_sha256"] == self.owner and baseline["epoch"] == 1
                and baseline["session_id"] == session
                and Decimal(baseline["wallet_usdt"]) == Decimal("250.25")
                and Decimal(baseline["available_usdt"]) == Decimal("200.125"),
                "original startup baseline evidence")
        one, two = report["orders"]
        require(one["client_order_id"] == first and one["status"] == "Filled"
                and one["exchange_order_id"] == "42" and one["reduce_only"] is False
                and Decimal(one["filled_quantity"]) == Decimal("0.01")
                and two["client_order_id"] == pending and two["status"] == "New"
                and two["exchange_order_id"] == "43" and two["reduce_only"] is True
                and two["fills"] == [], "durable order evidence")
        trade, = one["fills"]
        require(trade["fill_id"] == fill and trade["exchange_trade_id"] == 100
                and Decimal(trade["quantity"]) == Decimal("0.01")
                and Decimal(trade["price"]) == Decimal("50000")
                and Decimal(trade["fee_usdt"]) == Decimal("0.05")
                and Decimal(trade["realized_pnl_usdt"]) == 0,
                "durable fill evidence")
        # An incompatible original marker must refuse; restore only in this
        # disposable test fixture so cleanup cannot affect any other schema.
        self.grant_sql(f"UPDATE {SCHEMA}.futures_demo_owner SET owner_sha256='{'b'*64}'")
        self.inspect_recovery(False)
        self.grant_sql(f"UPDATE {SCHEMA}.futures_demo_owner SET owner_sha256='{self.owner}'")
        self.check_runtime(False)
        require(self.state() == "1:execution_unresolved:false",
                "inspection released armed marker")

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

    def route_pins(self):
        # Independently reconstruct the catalog/route tuple for both
        # selected canonical role connections (the actual Rust probe is
        # also compared in real mode).
        row = json.loads(self.psql(f"""SELECT json_build_array(
            oid::bigint, (SELECT oid::bigint FROM pg_namespace WHERE nspname='{SCHEMA}'),
            host(inet_server_addr()), inet_server_port())
            FROM pg_database WHERE datname=current_database()"""))
        db_id, schema_id, address, port = row
        def pin(role):
            route = [self.db, role, SCHEMA, db_id, schema_id, [SCHEMA], address, port]
            return reviewer.sha(json.dumps(["apexes.connected-database.v1", route],
                                           separators=(",", ":")).encode())
        return {"migration_database_sha256": pin(self.migration),
                "runtime_database_sha256": pin(self.runtime)}

    def apply_portable(self):
        binary, directory, _, _ = self.real
        plan, plan_bytes, receipt_bytes = self.portable
        install = directory / "portable-grants"
        staged = native_stage.stage(binary, reviewer.sha(binary.read_bytes()), install,
                                    SCRIPT.parent)
        plan_path = directory / "grant-plan.stdout"
        receipt_path = directory / "grant-provision.stdout"
        plan_path.write_bytes(plan_bytes)
        receipt_path.write_bytes(receipt_bytes)
        cmd = [sys.executable, "-B", str(install / "apply_futures_demo_native_grants.py"),
               "apply", "--confirm", "initial-demo-runtime-grants",
               "--psql", shutil.which("psql"), "--connection", "local",
               "--host", self.host, "--port", str(self.port),
               "--database-name", self.db, "--database-oid", self.oid,
               "--admin-role", self.admin, "--migration-role", self.migration,
               "--runtime-role", self.runtime, "--product", q.PRODUCT,
               "--manifest-sha256", staged["manifest_sha256"],
               "--sql-sha256", reviewer.sha(SCRIPT.read_bytes()),
               "--plan", str(plan_path), "--plan-sha256", reviewer.sha(plan_bytes),
               "--provision", str(receipt_path), "--provision-sha256", reviewer.sha(receipt_bytes),
               "--provision-exit", "0", "--owner-sha256", self.owner,
               "--migration-database-sha256", plan["migration_database_sha256"],
               "--runtime-database-sha256", plan["runtime_database_sha256"]]
        for field, pin in self.route_pins().items():
            require(plan[field] == pin, "Rust database pin and catalog route disagree")
        process = subprocess.run(cmd, env=self.environment(), capture_output=True,
                                 timeout=60, check=False)
        require(process.returncode == 0 and not process.stderr,
                "packaged grant application failed")
        result = reviewer.decode_artifact(process.stdout)
        require(result["administrator_process_succeeded"] is True
                and result["runtime_preflight_required"] is True
                and result["ownership_reserved"] is False
                and result["authenticated_demo_qualification_claimed"] is False,
                "portable grants receipt flags")
        shutil.rmtree(install)

    def qualify_native_environment(self, install, binary_pin, manifest_pin):
        # Exercise all three actual native launch entry points against the
        # disposable database, not a mock of the connection or CLI.
        _, directory, _, env = self.real
        plan, plan_raw, _ = self.portable
        migration = "APEXES_FUTURES_DEMO_MIGRATION_DATABASE_URL"
        runtime = "APEXES_FUTURES_DEMO_DATABASE_URL"
        inherited = {
            **env, "HOME": str(directory), "PATH": os.defpath,
            "LC_ALL": "C", "DATABASE_URL": env[migration],
            "APEXES_FUTURES_DEMO_API_KEY": "not-a-venue-credential",
            "APEXES_FUTURES_DEMO_API_SECRET": "not-a-venue-secret",
            "APEXES_TESTNET_API_KEY": "not-a-spot-credential",
            "RUST_BACKTRACE": "full",
        }
        base = ["--binary-sha256", binary_pin]
        commands = [
            [sys.executable, "-I", "-B", str(install / native_stage.LAUNCHER), *base],
            [sys.executable, "-I", "-B", str(SCRIPT.parent / native_stage.LAUNCHER),
             "--launch-install", str(install), *base, "--manifest-sha256", manifest_pin],
            [sys.executable, "-I", "-B", str(SCRIPT.parent / "run_testnet_futures_demo.py"),
             "--native-install", str(install), *base, "--manifest-sha256", manifest_pin],
        ]
        before = self.acl(), self.state()

        def invoke(command, arguments, selected_env, success):
            process = subprocess.run(command + arguments, cwd=directory, env=selected_env,
                                     stdin=subprocess.DEVNULL, capture_output=True,
                                     timeout=30, check=False)
            require((process.returncode == 0) == success, "native environment qualification status")
            require(b"not-a-venue-secret" not in process.stdout + process.stderr
                    and b"ambient-secret" not in process.stdout + process.stderr,
                    "native environment diagnostics leaked selected values")
            if success:
                require(not process.stderr, "native environment qualification stderr")
                return process.stdout
            require(not process.stdout and process.stderr, "native environment refusal output")
            return process.stderr

        for command in commands:
            for role, key in (("migration", migration), ("runtime", runtime)):
                result = reviewer.decode_artifact(invoke(command, ["inspect-db", role], inherited, True))
                require(result == {"database_sha256": plan[role + "_database_sha256"],
                                   "source": key, "independent_verification_required": True},
                        "selected native database identity drift")
                missing = {name: value for name, value in inherited.items() if name != key}
                result = invoke(command, ["inspect-db", role], missing, False)
                require(("missing " + key).encode() in result, "selected role URL must not fall back")
            for name in ("PGSSLMODE", "PGOPTIONS", "PGPASSWORD"):
                # Refuse even when the explicit selected role would otherwise
                # connect. Never silently weaken ambient TLS requirements.
                value = "verify-full" if name == "PGSSLMODE" else "ambient-secret"
                result = invoke(command, ["inspect-db", "runtime"],
                                {**inherited, name: value}, False)
                require(b"environment refused" in result or b"ambient PostgreSQL" in result,
                        "ambient database defaults must refuse before native connection")
            # Offline plan remains exactly reproducible with ambient database
            # settings and unrelated credentials present in the caller.
            config = self.real[2][0]
            result = invoke(command, ["plan", config],
                            {**inherited, "PGSSLMODE": "verify-full", "PGPASSWORD": "ambient-secret"}, True)
            require(result == plan_raw, "offline plan changed under ambient configuration")
        require((self.acl(), self.state()) == before, "native environment check mutated owner or ACL")

    def qualify_portable_setup(self):
        binary, directory, selected, env = self.real
        plan, plan_raw, _ = self.portable
        config = Path(selected[0])
        original = reviewer.decode_artifact(config.read_bytes())
        source = config.parent / original.pop("strategy_path")
        source_pin = original.pop("source_sha256")
        selection = {"plan": original, "execution": {
            "duration_seconds": 10, "drain_seconds": 5, "max_orders": 1,
            "max_market_events": 10, "market_source": "direct",
            "drain_policy": "observe-only", "relay_port": None}}
        selection_path = directory / "setup-selection.json"
        selection_raw = workspace.encoded(selection)
        selection_path.write_bytes(selection_raw)
        install = directory / "setup-check-install"
        binary_pin = reviewer.sha(binary.read_bytes())
        staged = native_stage.stage(binary, binary_pin, install, SCRIPT.parent)
        self.qualify_native_environment(install, binary_pin, staged["manifest_sha256"])
        selected_workspace = directory / "setup-check-workspace"
        prepared = workspace.prepare(selection_path, reviewer.sha(selection_raw),
                                     source, source_pin, install, binary_pin, selected_workspace)
        require((selected_workspace / workspace.PLAN).read_bytes() == plan_raw,
                "portable workspace changed reviewed plan")
        base = [sys.executable, "-B", str(install / "qualify_futures_demo_native_setup.py")]
        pins = ["--workspace-sha256", prepared["manifest_sha256"],
                "--binary-sha256", binary_pin, "--selection-sha256", reviewer.sha(selection_raw),
                "--source-sha256", source_pin, "--plan-sha256", reviewer.sha(plan_raw),
                "--owner-sha256", plan["owner_sha256"],
                "--migration-database-sha256", plan["migration_database_sha256"],
                "--runtime-database-sha256", plan["runtime_database_sha256"]]

        def invoke(action, extra, success=True, selected_env=None):
            command = base + [action, *extra, *pins]
            process = subprocess.run(command, env=selected_env or {}, capture_output=True,
                                     timeout=100, check=False)
            require((process.returncode == 0) == success, "portable setup check status")
            if success:
                require(not process.stderr, "portable setup check stderr")
                return reviewer.decode_artifact(process.stdout)
            require(not process.stdout, "portable setup failure published success")

        def run(name, success=True, selected_env=None):
            output = directory / name
            before = self.acl(), self.state()
            result = invoke("check", ["--workspace", str(selected_workspace),
                            "--install", str(install), "--output", str(output),
                            "--confirm", "read-only-initial-runtime-check"],
                            success, selected_env if selected_env is not None else env)
            require((self.acl(), self.state()) == before, "read-only setup mutated owner or ACL")
            if not success:
                require(not (output / "manifest.json").exists(), "failed setup completed bundle")
            return output, result

        # Swapped roles and excessive grants must stop without mutation.
        swapped = {**env}
        a, b = "APEXES_FUTURES_DEMO_MIGRATION_DATABASE_URL", "APEXES_FUTURES_DEMO_DATABASE_URL"
        swapped[a], swapped[b] = swapped[b], swapped[a]
        run("setup-wrong-roles", False, swapped)
        role = ident(self.runtime)
        self.grant_sql(f"GRANT UPDATE ON TABLE {SCHEMA}.orders TO {role}")
        run("setup-excessive-grants", False)
        self.grant_sql(f"REVOKE UPDATE ON TABLE {SCHEMA}.orders FROM {role}")
        self.apply()
        output, result = run("setup-verified")
        require(result["local_runtime_preflight_consistent"] is True
                and result["observed_idle_epoch_as_reported"] == 0
                and result["venue_contacted_by_check"] is False
                and result["runtime_ownership_reserved"] is False
                and result["authenticated_demo_qualification_claimed"] is False,
                "portable setup check authority flags")
        reread = invoke("verify", ["--bundle", str(output), "--manifest-sha256",
                                    result["manifest_sha256"]])
        require(reread == result, "offline portable setup verification mismatch")
        shutil.rmtree(install)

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
    pins = f.route_pins()
    f.refuse_without_changes(migration_database_sha256=pins["migration_database_sha256"])
    f.refuse_without_changes(runtime_database_sha256=pins["runtime_database_sha256"])
    f.refuse_without_changes(**{**pins, "migration_database_sha256": "f" * 64})
    f.refuse_without_changes(**{**pins, "runtime_database_sha256": "f" * 64})
    f.refuse_without_changes(migration_database_sha256=pins["runtime_database_sha256"],
                             runtime_database_sha256=pins["migration_database_sha256"])
    if real:
        f.apply_portable()
    else:
        f.apply(**pins)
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
        f.qualify_portable_setup()
        f.exercise_recovery()
    return {"real_postgres_acl_matrix_verified": True,
            "compiled_operator_provision_and_preflight_verified": real,
            "packaged_portable_grants_verified": real,
            "packaged_read_only_setup_check_verified": real,
            "native_selected_role_environment_verified": real,
            "role_catalog_route_pins_verified": True,
            "compiled_native_recovery_inspection_verified": real,
            "wrong_selection_and_unsafe_grants_refused": True,
            "owner_epoch_unchanged": True,
            "recovery_inspection_nonmutating": real,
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
        f.create(prepare_schema=False)
        with tempfile.TemporaryDirectory(prefix="futures-demo-grant-") as temp:
            directory = Path(temp)
            if real:
                binary = args.ci_binary.resolve(strict=True)
            else:
                binary = directory / "nonexecuted-fixture"
                binary.write_bytes(b"synthetic nonexecuted binary")
                binary.chmod(0o700)
            f.bootstrap(binary, directory)
            if real:
                f.real_schema(binary, directory)
            else:
                f.fixture_schema()
            result = exercise(f, real)
            result["packaged_fresh_schema_preparation_verified"] = True
    except (q.Refusal, reviewer.Refusal, OSError, subprocess.SubprocessError) as exc:
        print("Futures demo grant qualification refused: " + str(exc), file=sys.stderr)
        return 1
    finally:
        f.cleanup()
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
