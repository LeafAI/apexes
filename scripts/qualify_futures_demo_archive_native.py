#!/usr/bin/env python3
"""Qualify the compiled archive/finalization CLI against disposable PostgreSQL.

Never forwards exchange credentials or performs authenticated finalization.
The post-finalization readback scenario uses an explicitly synthetic idle
state in the disposable fixture, not a successful finalization invocation.
The Rust isolated integration tests separately exercise the actual transaction.
"""
import argparse
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import uuid

import qualify_futures_demo_runtime_grants as grants
import qualify_futures_demo_binary_evidence as binary_evidence
import review_futures_demo_archived_audit as archived
import review_futures_demo_finalization as finalized
import review_futures_demo_operator as r
import stage_futures_demo_native as stage

SCHEMA = grants.SCHEMA
TABLE = SCHEMA + ".futures_demo_recovery_archive"
MIGRATION = "APEXES_FUTURES_DEMO_MIGRATION_DATABASE_URL"
RUNTIME = "APEXES_FUTURES_DEMO_DATABASE_URL"
SESSION = "1c5e0000-0000-4000-8000-000000000001"
EPOCH = 1
ARCHIVE_ACTIONS = {
    "inspect-local-archive", "preserve-local-archive", "audit-archived-flat",
    "finalize-archived-flat", "inspect-finalized-archive",
}


def require(ok, detail):
    if not ok:
        raise binary_evidence.Refusal(detail)


def canonical(raw):
    value = r.decode_artifact(raw)
    require((json.dumps(value, sort_keys=True, indent=2, ensure_ascii=False) + "\n").encode() == raw,
            "native receipt bytes not canonical")
    return value


def change(flags, flag, value):
    require(flags.count(flag) == 1, "fixture flag selection not unique")
    result = list(flags)
    result[result.index(flag) + 1] = str(value)
    return result


def select_archive_args(receipt):
    r.digest(receipt["archive_sha256"], "archive digest")
    return ["--confirm-archive-sha256", receipt["archive_sha256"],
            "--confirm-archive-bytes", str(r.integer(receipt["archive_bytes"], 1, 2*1024*1024, "archive bytes")),
            "--confirm-order-count", str(r.integer(receipt["order_count"], 0, 20, "archive orders")),
            "--confirm-fill-count", str(r.integer(receipt["fill_count"], 0, 999, "archive fills"))]


def validate_original_archive(value, plan, local, plan_pin, action, present):
    # Shared offline receipt validator expects a positive readback. For the
    # independently inspected pre-insert candidate only, validate the
    # separate false readback flag and use a local normalized copy.
    require(value["local_archive_readback_verified"] is present,
            "unexpected archive presence")
    args = argparse.Namespace(
        plan_sha256=plan_pin, epoch=local["epoch"], session_id=local["session_id"],
        archive_sha256=value["archive_sha256"],
    )
    archived.validate_archive(
        args, plan, local, {**value, "local_archive_readback_verified": True}, action)
    select_archive_args(value)


def validate_exact_payload(raw, receipt, before, migration_sha):
    require(0 < len(raw) <= 2*1024*1024, "archive payload bound")
    require(hashlib.sha256(raw).hexdigest() == receipt["archive_sha256"]
            and len(raw) == receipt["archive_bytes"], "stored archive byte identity differs")
    # Use Decimal for fractional numbers; never compare or reserialize
    # monetary values through binary floating point.
    value = json.loads(raw, parse_float=Decimal)
    r.keys(value, {"version", "schema", "migration_database_sha256", "owner",
                   "baseline", "orders", "fills"}, "stored snapshot fields")
    require(value["version"] == "apexes-futures-demo-local-archive-v1"
            and value["schema"] == SCHEMA
            and value["migration_database_sha256"] == migration_sha,
            "stored archive identity differs")
    original = json.loads(before, parse_float=Decimal)
    for key in ("owner", "baseline"):
        require(len(original[key]) == 1 and value[key] == original[key][0],
                "stored original " + key + " differs")
    for key, count in (("orders", "order_count"), ("fills", "fill_count")):
        rows = original[key] or []
        observed = value[key]
        require(isinstance(observed, list) and len(rows) == len(observed) == receipt[count],
                "stored original " + key + " count differs")
        require(len({row["id"] for row in observed}) == len(observed)
                and {row["id"]: row for row in rows} == {row["id"]: row for row in observed},
                "stored original " + key + " fields differ")
    require(all(row["terminal_delivery_seq"] > 0 for row in value["orders"])
            and all(row["delivery_seq"] > 0 for row in value["fills"]),
            "stored original delivery identity missing")


class Qualification:
    def __init__(self, fixture):
        self.f = fixture
        self.binary, self.directory, selected, env = fixture.real
        self.common = selected[:9]
        self.plan_raw, _, _ = binary_evidence.run(
            self.binary, self.directory, ["plan", self.common[0]], 0)
        self.plan = canonical(self.plan_raw)
        self.plan_pin = binary_evidence.sha(self.plan_raw)
        require(self.common[-1] == self.plan_pin, "fixture plan pin")
        self.migration = {MIGRATION: env[MIGRATION]}
        self.runtime = {RUNTIME: env[RUNTIME]}
        self.original = [*self.common, "--confirm-migration-db-sha256",
                         self.plan["migration_database_sha256"],
                         "--confirm-epoch", str(EPOCH), "--confirm-session-id", SESSION]
        self.install = self.directory / "native-archive-qualification"
        self.binary_pin = hashlib.sha256(self.binary.read_bytes()).hexdigest()
        stage.stage(self.binary, self.binary_pin, self.install, Path(__file__).resolve().parent)

    def state(self):
        exists = self.f.psql(f"SELECT to_regclass('{TABLE}') IS NOT NULL") == "t"
        archive = self.f.psql(f"SELECT coalesce(jsonb_agg(to_jsonb(a) ORDER BY epoch)::text,'[]') FROM {TABLE} a") if exists else None
        return self.f.recovery_snapshot(), self.f.acl(), archive

    def invoke(self, action, flags, expected, *, installed=False, env=None):
        require(action in ARCHIVE_ACTIONS | {"inspect-recovery"},
                "fixture action not explicitly allowed")
        # Exact synthetic DB credential allowlists. In particular neither
        # exchange credentials nor an arbitrary external database URL can
        # enter the child process, even via the caller's environment.
        env = self.migration if env is None else env
        require(env in (self.runtime, self.migration, {}),
                "fixture credential scope differs")
        if installed:
            executable = Path(sys.executable)
            args = ["-B", str(self.install / stage.LAUNCHER),
                    "--binary-sha256", self.binary_pin, action, *flags]
        else:
            executable = self.binary
            args = [action, *flags]
        out, err, _ = binary_evidence.run(executable, self.directory, args, expected, env)
        for secret in (grants.PASSWORD, *env.values()):
            require(secret.encode() not in out and secret.encode() not in err,
                    "native operator exposed fixture database secret")
        if expected:
            require(not out and err, "refusal did not fail closed")
        else:
            require(not err, "successful native action wrote stderr")
            canonical(out)
        return out, err

    def readonly(self, action, flags, *, env=None):
        before = self.state()
        raw, _ = self.invoke(action, flags, 0, env=env)
        staged, _ = self.invoke(action, flags, 0, installed=True, env=env)
        require(raw == staged, "installed native readback bytes differ")
        require(self.state() == before, "read-only action mutated fixture")
        return raw, canonical(raw)

    def refuse(self, action, flags, detail=None, *, env=None):
        before = self.state()
        for installed in (False, True):
            _, err = self.invoke(action, flags, 1, installed=installed, env=env)
            if detail:
                require(detail.encode() in err, "native refusal boundary differs: " + detail)
        require(self.state() == before, "refusal mutated original journal/archive/ACL")

    def seed(self, filled):
        # All SQL state changes in this harness are explicit fixture setup
        # in a freshly created disposable database, not operator transitions.
        self.f.grant_sql(f"""
            UPDATE {SCHEMA}.futures_demo_owner SET epoch={EPOCH},phase='execution_unresolved',
                session_id='{SESSION}';
            INSERT INTO {SCHEMA}.futures_demo_startup_baseline
            VALUES(true,'{self.f.owner}',{EPOCH},'{SESSION}',250.25,250.25,
                (extract(epoch from now())*1000)::bigint-5000)
        """)
        if filled:
            first, second, fill1, fill2 = (str(uuid.uuid4()) for _ in range(4))
            self.f.grant_sql(f"""
                INSERT INTO {SCHEMA}.orders(id,exchange_order_id,symbol,venue,asset_class,side,
                    order_type,quantity,leverage,margin_mode,filled_quantity,status,created_at,
                    updated_at,submission_state,reduce_only,terminal_delivery_seq)
                VALUES('{first}','42','BTCUSDT','Binance','Perpetual','Buy','Market',0.01,2,
                    'Isolated',0.01,'Filled',now()-interval '4 seconds',now()-interval '3 seconds',
                    'Accepted',false,nextval('{SCHEMA}.oms_terminal_delivery_seq')),
                    ('{second}','43','BTCUSDT','Binance','Perpetual','Sell','Market',0.01,2,
                    'Isolated',0.01,'Filled',now()-interval '2 seconds',now()-interval '1 second',
                    'Accepted',true,nextval('{SCHEMA}.oms_terminal_delivery_seq'));
                INSERT INTO {SCHEMA}.fills(id,order_id,exchange_trade_id,symbol,venue,side,
                    price,quantity,fee,fee_currency,filled_at,futures_realized_pnl_usdt)
                VALUES('{fill1}','{first}','100','BTCUSDT','Binance','Buy',
                    50000,0.01,0.05,'USDT',now()-interval '3 seconds',0),
                    ('{fill2}','{second}','101','BTCUSDT','Binance','Sell',
                    50300,0.01,0.05,'USDT',now()-interval '1 second',3)
            """)
        return self.readonly("inspect-recovery", self.common, env=self.runtime)

    def hold_lock_refusal(self):
        command = self.f.command() + ["-c",
            f"SELECT pg_advisory_lock(hashtext('{SCHEMA}'),20261126); SELECT pg_sleep(20)"]
        lock = subprocess.Popen(command, env=self.f.environment(), stdin=subprocess.DEVNULL,
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            for _ in range(30):
                if self.f.psql("SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' "
                               f"AND database={self.f.oid} AND objid=20261126 AND granted)") == "t":
                    break
                time.sleep(0.1)
            else:
                raise binary_evidence.Refusal("fixture owner lock unavailable")
            self.refuse("inspect-local-archive", self.original)
        finally:
            lock.terminate()
            lock.wait(timeout=5)
            self.f.psql(f"SELECT pg_terminate_backend(pid) FROM pg_locks "
                        f"WHERE locktype='advisory' AND database={self.f.oid} "
                        "AND objid=20261126 AND pid<>pg_backend_pid()")

    def exercise(self, filled):
        local_raw, local = self.seed(filled)
        require(local["phase"] == "execution_unresolved" and local["epoch"] == EPOCH
                and local["session_id"] == SESSION and local["pending_order"] is None
                and Decimal(local["signed_quantity"]) == 0
                and len(local["orders"]) == (2 if filled else 0),
                "fixture original flat journal differs")
        original_pin = binary_evidence.sha(local_raw)
        self.hold_lock_refusal()
        for flag, bad in (("--confirm-epoch", EPOCH+1),
                          ("--confirm-session-id", str(uuid.uuid4())),
                          ("--confirm-migration-db-sha256", "f"*64)):
            self.refuse("inspect-local-archive", change(self.original, flag, bad))
        self.refuse("inspect-local-archive", self.original, env=self.runtime)
        self.refuse("inspect-local-archive", self.original, env={})
        self.f.grant_sql(f"UPDATE {SCHEMA}.futures_demo_startup_baseline SET available_usdt=249")
        self.refuse("inspect-local-archive", self.original)
        self.f.grant_sql(f"UPDATE {SCHEMA}.futures_demo_startup_baseline SET available_usdt=wallet_usdt")
        before = self.state()
        require(before[2] is None, "archive already exists")
        _, candidate = self.readonly("inspect-local-archive", self.original)
        validate_original_archive(candidate, self.plan, local, self.plan_pin,
                                  "inspect-local-archive", False)
        self.refuse("preserve-local-archive", self.original + [
            "--confirm-archive-sha256", "f"*64, "--confirm-archive-write", "preserve-local-only"])
        preserve = self.original + ["--confirm-archive-sha256", candidate["archive_sha256"],
                                    "--confirm-archive-write", "preserve-local-only"]
        # Default privileges must not expose a new archive. Rollback must
        # remove the new relation as well as the attempted row.
        role = grants.ident(self.f.migration)
        reader = grants.ident(self.f.runtime)
        self.f.grant_sql(f"ALTER DEFAULT PRIVILEGES FOR ROLE {role} IN SCHEMA {SCHEMA} GRANT SELECT ON TABLES TO {reader}")
        self.refuse("preserve-local-archive", preserve)
        self.f.grant_sql(f"ALTER DEFAULT PRIVILEGES FOR ROLE {role} IN SCHEMA {SCHEMA} REVOKE SELECT ON TABLES FROM {reader}")
        require(self.state()[2] is None, "failed create retained archive")
        if filled:
            # Changed terminal timestamp preserves net position but must
            # invalidate the exact independently selected archive digest.
            self.f.grant_sql(f"UPDATE {SCHEMA}.orders SET updated_at=updated_at+interval '1 millisecond'")
            self.refuse("preserve-local-archive", preserve)
            self.f.grant_sql(f"UPDATE {SCHEMA}.orders SET updated_at=updated_at-interval '1 millisecond'")
            require(self.f.recovery_snapshot() == before[0], "fixture journal restore differs")
        out, _ = self.invoke("preserve-local-archive", preserve, 0, installed=filled)
        receipt = canonical(out)
        validate_original_archive(receipt, self.plan, local, self.plan_pin, "preserve-local-archive", True)
        require(receipt == {**candidate, "action": "preserve-local-archive",
                            "local_archive_readback_verified": True}, "archive receipt differs from selection")
        require(self.f.recovery_snapshot() == before[0], "preservation changed active journal")
        _, retained = self.readonly("inspect-local-archive", self.original)
        require(retained == {**receipt, "action": "inspect-local-archive"},
                "preservation and readback differ")
        raw = self.f.psql(f"SELECT snapshot_text FROM {TABLE}").encode()
        validate_exact_payload(raw, retained, before[0], self.plan["migration_database_sha256"])
        archive_before = self.state()
        self.refuse("preserve-local-archive", preserve)
        # The ordinary runtime may inspect the original live journal,
        # but cannot read or write the migration-private archive.
        for statement in (f"SELECT snapshot_text FROM {TABLE}",
                          f"DELETE FROM {TABLE}",
                          f"UPDATE {TABLE} SET snapshot_text='corrupt'"):
            self.f.psql(statement, role=self.f.runtime, success=False)
        self.readonly("inspect-recovery", self.common, env=self.runtime)
        require(self.state() == archive_before, "runtime access attempt mutated archive")
        self.f.grant_sql(f"GRANT SELECT ON {TABLE} TO {reader}")
        self.refuse("inspect-local-archive", self.original)
        self.refuse("inspect-recovery", self.common, env=self.runtime)
        self.f.grant_sql(f"REVOKE SELECT ON {TABLE} FROM {reader}")
        require(self.state() == archive_before, "archive ACL restore differs")

        bound = self.original + select_archive_args(retained)
        audit = self.original + ["--confirm-archive-sha256", retained["archive_sha256"],
                                 "--confirm-inspection-sha256", original_pin]
        finalization = bound + ["--confirm-inspection-sha256", original_pin,
                                "--confirm-history-selection-sha256", "c"*64,
                                "--confirm-history-not-before-ms", "9000",
                                "--confirm-dedicated-account", "exclusive-demo-account",
                                "--confirm-finalization-write", "finalize-original-flat-only"]
        # No authenticated success is simulated. Both compiled paths must
        # verify the real stored archive and original runtime inspection
        # before reading the intentionally absent exchange credentials.
        for action, flags in (("audit-archived-flat", audit), ("finalize-archived-flat", finalization)):
            self.refuse(action, change(flags, "--confirm-inspection-sha256", "f"*64),
                        "original runtime inspection digest differs")
            self.refuse(action, flags, "missing APEXES_FUTURES_DEMO_API_KEY")
        self.refuse("finalize-archived-flat", change(finalization, "--confirm-dedicated-account", "shared"))
        self.refuse("finalize-archived-flat", change(finalization, "--confirm-order-count", 20))
        self.refuse("inspect-finalized-archive", bound)
        # Explicitly synthetic idle marker for the independently selected
        # readback test. Do not infer that any native finalization occurred.
        self.f.grant_sql(f"""BEGIN;
            DELETE FROM {SCHEMA}.fills;
            DELETE FROM {SCHEMA}.orders;
            DELETE FROM {SCHEMA}.futures_demo_startup_baseline;
            UPDATE {SCHEMA}.futures_demo_owner SET phase='idle',session_id=NULL;
            COMMIT""")
        idle_before = self.state()
        require(idle_before[2] == archive_before[2], "fixture idle setup changed archive")
        original_sequences = json.loads(archive_before[0])
        idle_sequences = json.loads(idle_before[0])
        for key in ("terminal_sequence", "fill_sequence"):
            require(original_sequences[key] == idle_sequences[key], "fixture reset a delivery sequence")
        _, readback = self.readonly("inspect-finalized-archive", bound)
        selected = {"epoch": EPOCH, "session_id": SESSION,
                    **{k: retained[k] for k in ("archive_sha256", "archive_bytes", "order_count", "fill_count")}}
        finalized.validate_idle(selected, retained, readback)
        for flag, bad in (("--confirm-archive-sha256", "f"*64),
                          ("--confirm-archive-bytes", retained["archive_bytes"]+1),
                          ("--confirm-order-count", 20),
                          ("--confirm-fill-count", 999),
                          ("--confirm-epoch", EPOCH+1),
                          ("--confirm-session-id", str(uuid.uuid4()))):
            self.refuse("inspect-finalized-archive", change(bound, flag, bad))
        self.refuse("finalize-archived-flat", finalization)
        self.f.grant_sql(f"UPDATE {SCHEMA}.futures_demo_owner SET epoch={EPOCH+1}")
        self.refuse("inspect-finalized-archive", bound)
        self.f.grant_sql(f"UPDATE {SCHEMA}.futures_demo_owner SET epoch={EPOCH}")
        require(self.state() == idle_before, "fixture idle restore differs")
        self.f.grant_sql(f"UPDATE {TABLE} SET snapshot_text='corrupted'")
        self.refuse("inspect-finalized-archive", bound)
        self.refuse("finalize-archived-flat", finalization)
        return {"archive_order_count": retained["order_count"], "archive_fill_count": retained["fill_count"],
                "actual_native_archive_preserved": True, "installed_native_exact_readback": True,
                "original_journal_and_sequences_unchanged_on_preservation": True,
                "native_finalization_admission_refused_without_credentials": True,
                "synthetic_idle_readback_verified": True,
                "replacement_epoch_and_corruption_refused": True,
                "actual_finalization_performed": False, "authenticated_demo_qualification_claimed": False}


def run_fixture(factory, binary, filled):
    fixture = factory()
    try:
        fixture.create()
        with tempfile.TemporaryDirectory(prefix="futures-archive-native-") as temp:
            fixture.real_schema(binary, Path(temp))
            fixture.apply()
            return Qualification(fixture).exercise(filled)
    finally:
        fixture.cleanup()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--ci-binary", type=Path)
    mode.add_argument("--local-binary", type=Path)
    parser.add_argument("--isolated-socket", type=Path)
    parser.add_argument("--port", type=int)
    args = parser.parse_args()
    try:
        if args.ci_binary:
            require(args.isolated_socket is None and args.port is None, "CI service is fixed")
            factory = lambda: grants.Fixture("127.0.0.1", 5432, "apexes", "apexes", "apexes")
            binary = args.ci_binary.resolve(strict=True)
        else:
            require(args.isolated_socket is not None and args.isolated_socket.is_absolute()
                    and args.port is not None and 1024 <= args.port <= 65535 and args.port != 5432,
                    "local mode requires explicit isolated Unix socket and nondefault port")
            factory = lambda: grants.Fixture(str(args.isolated_socket), args.port, "postgres", "postgres", "")
            binary = args.local_binary.resolve(strict=True)
        result = {"empty": run_fixture(factory, binary, False),
                  "terminal": run_fixture(factory, binary, True)}
    except (binary_evidence.Refusal, r.Refusal, OSError, subprocess.SubprocessError, ValueError, KeyError) as exc:
        print("Native archive qualification refused: " + str(exc), file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
