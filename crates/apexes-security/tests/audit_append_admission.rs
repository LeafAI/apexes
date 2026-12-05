//! Audit restart and append admission regressions. No live services.
use apexes_security::{AuditLog, MAX_AUDIT_RECORD_BYTES};
use serde_json::{Value, json};
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
};

#[cfg(unix)]
use std::{fs::OpenOptions, io::Write};

const TS: &str = "2026-12-05T00:00:00+00:00";

fn row(actor: &str, action: &str, detail: Value) -> Vec<u8> {
    let mut raw = serde_json::to_vec(&json!({
        "actor": actor, "action": action, "detail": detail, "ts": TS,
    }))
    .unwrap();
    raw.push(b'\n');
    raw
}

fn private_file(path: &Path, raw: &[u8]) {
    fs::write(path, raw).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    }
}

fn fixture() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("audit.jsonl");
    (dir, path)
}

fn records(path: &Path) -> Vec<Value> {
    let raw = fs::read(path).unwrap();
    assert!(raw.ends_with(b"\n"));
    std::str::from_utf8(&raw)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[test]
fn empty_and_existing_logs_are_appendable_across_restarts() {
    let (_dir, path) = fixture();
    for index in 0..3 {
        let audit = AuditLog::open(&path).unwrap();
        audit
            .try_record("operator", "command", &json!({"index": index}))
            .unwrap();
    }
    let rows = records(&path);
    assert_eq!(rows.len(), 3);
    for (index, record) in rows.iter().enumerate() {
        assert_eq!(record["actor"], "operator");
        assert_eq!(record["action"], "command");
        assert_eq!(record["detail"]["index"], index);
    }
}

#[test]
fn torn_tail_is_never_repaired_or_appended() {
    let (_dir, path) = fixture();
    let mut valid = row("alice", "halt", json!({}));
    valid.extend_from_slice(b"{\"actor\":\"alice\"");
    private_file(&path, &valid);
    assert!(AuditLog::open(&path).is_err());
    assert_eq!(fs::read(&path).unwrap(), valid);
    let mut missing_newline = row("alice", "halt", json!({}));
    missing_newline.pop();
    private_file(&path, &missing_newline);
    assert!(AuditLog::open(&path).is_err());
    assert_eq!(fs::read(&path).unwrap(), missing_newline);
}

#[test]
fn malformed_final_records_are_refused_without_modification() {
    let (_dir, path) = fixture();
    let prefix = row("alice", "halt", json!({}));
    for tail in [
        b"\n".as_slice(),
        b"not-json\n",
        b"{}\n",
        b"[]\n",
        b"[\"2026-12-05T00:00:00Z\",\"alice\",\"halt\",{}]\n",
        b"\xff\n",
        b"{\"ts\":\"bad\",\"actor\":\"alice\",\"action\":\"halt\",\"detail\":{}}\n",
        b"{\"ts\":\"2026-12-05T00:00:00Z\",\"actor\":\"\",\"action\":\"halt\",\"detail\":{}}\n",
        b"{\"ts\":\"2026-12-05T00:00:00Z\",\"actor\":\"alice\",\"action\":\"halt\"}\n",
        b"{\"ts\":\"2026-12-05T00:00:00Z\",\"actor\":\"alice\",\"action\":\"halt\",\"detail\":{},\"extra\":1}\n",
        b"{\"ts\":\"2026-12-05T00:00:00Z\",\"actor\":\"alice\",\"actor\":\"bob\",\"action\":\"halt\",\"detail\":{}}\n",
        b"{\"ts\":\"2026-12-05T00:00:00Z\",\"actor\":\"alice\",\"action\":\"halt\",\"detail\":{}}\r\n",
    ] {
        let mut raw = prefix.clone();
        raw.extend_from_slice(tail);
        private_file(&path, &raw);
        assert!(AuditLog::open(&path).is_err(), "accepted malformed tail");
        assert_eq!(fs::read(&path).unwrap(), raw);
    }
}

#[test]
fn null_detail_and_escaped_newlines_remain_supported() {
    let (_dir, path) = fixture();
    {
        let audit = AuditLog::open(&path).unwrap();
        audit.try_record("alice", "test", &Value::Null).unwrap();
    }
    {
        let audit = AuditLog::open(&path).unwrap();
        audit
            .try_record("alice", "test", &json!({"text": "line\nbreak\r\t"}))
            .unwrap();
    }
    drop(AuditLog::open(&path).unwrap());
    let rows = records(&path);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["detail"], Value::Null);
    assert_eq!(rows[1]["detail"]["text"], "line\nbreak\r\t");
}

#[test]
fn tail_byte_bound_includes_newline() {
    let (_dir, path) = fixture();
    let base = row("alice", "test", json!(""));
    let text = "x".repeat(MAX_AUDIT_RECORD_BYTES - base.len());
    let exact = row("alice", "test", json!(text));
    assert_eq!(exact.len(), MAX_AUDIT_RECORD_BYTES);
    // The boundary is also accepted as the first and only record.
    private_file(&path, &exact);
    drop(AuditLog::open(&path).unwrap());
    let mut prior = row("bob", "test", json!({}));
    prior.extend_from_slice(&exact);
    private_file(&path, &prior);
    drop(AuditLog::open(&path).unwrap());
    let oversized = row("alice", "test", json!(format!("{text}x")));
    assert_eq!(oversized.len(), MAX_AUDIT_RECORD_BYTES + 1);
    private_file(&path, &oversized);
    assert!(AuditLog::open(&path).is_err());
    assert_eq!(fs::read(&path).unwrap(), oversized);
}

#[test]
fn startup_checks_only_final_record_not_historical_integrity() {
    let (_dir, path) = fixture();
    let mut raw = b"historical-invalid-line\n".to_vec();
    raw.extend_from_slice(&row("alice", "test", json!({})));
    private_file(&path, &raw);
    let audit = AuditLog::open(&path).unwrap();
    audit.try_record("alice", "next", &json!({})).unwrap();
    let observed = fs::read(&path).unwrap();
    assert!(observed.starts_with(&raw));
    // The invalid history was not rewritten, removed, or certified.
    assert!(observed.len() > raw.len());
}

#[test]
fn rejected_record_admission_does_not_modify_or_poison_log() {
    let (_dir, path) = fixture();
    let audit = AuditLog::open(&path).unwrap();
    audit.try_record("alice", "valid", &json!({})).unwrap();
    let before = fs::read(&path).unwrap();
    for (actor, action) in [
        ("", "test"),
        (" ", "test"),
        ("alice\n", "test"),
        ("alice", ""),
        ("alice", "test\0"),
        ("alice", "\t"),
    ] {
        assert!(audit.try_record(actor, action, &json!({})).is_err());
    }
    assert!(
        audit
            .try_record(&"a".repeat(257), "test", &json!({}))
            .is_err()
    );
    assert!(
        audit
            .try_record("alice", &"a".repeat(257), &json!({}))
            .is_err()
    );
    for detail in [
        json!({"private": "a".repeat(MAX_AUDIT_RECORD_BYTES)}),
        json!("\n".repeat(MAX_AUDIT_RECORD_BYTES / 2)),
        json!(vec![Value::Null; MAX_AUDIT_RECORD_BYTES + 1]),
    ] {
        assert!(audit.try_record("alice", "test", &detail).is_err());
    }
    assert_eq!(fs::read(&path).unwrap(), before);
    audit
        .try_record("alice", "valid-again", &json!({}))
        .unwrap();
    assert_eq!(records(&path).len(), 2);
}

#[test]
fn detail_depth_is_bounded_before_serialization() {
    let (_dir, path) = fixture();
    let audit = AuditLog::open(&path).unwrap();
    let mut nested = Value::Null;
    for _ in 0..33 {
        nested = Value::Array(vec![nested]);
    }
    assert!(audit.try_record("alice", "nested", &nested).is_err());
    assert_eq!(fs::metadata(&path).unwrap().len(), 0);
    audit
        .try_record("alice", "ordinary", &json!([1, {"ok": true}]))
        .unwrap();
    assert_eq!(records(&path).len(), 1);
}

#[test]
fn only_one_cooperative_writer_can_open_same_file() {
    let (_dir, path) = fixture();
    let audit = AuditLog::open(&path).unwrap();
    assert!(AuditLog::open(&path).is_err());
    audit.try_record("alice", "first", &json!({})).unwrap();
    assert!(AuditLog::open(&path).is_err());
    drop(audit);
    let audit = AuditLog::open(&path).unwrap();
    audit.try_record("bob", "second", &json!({})).unwrap();
    drop(audit);
    assert_eq!(records(&path).len(), 2);
}

#[test]
fn child_writer_probe() {
    let Some(path) = std::env::var_os("APEXES_TEST_AUDIT_LOCK_PATH") else {
        return;
    };
    let expected = std::env::var("APEXES_TEST_AUDIT_LOCK_EXPECT").unwrap();
    let result = AuditLog::open(Path::new(&path));
    match expected.as_str() {
        "busy" => assert!(result.is_err()),
        "free" => result
            .unwrap()
            .try_record("child", "test", &json!({}))
            .unwrap(),
        _ => panic!("unexpected probe mode"),
    }
}

#[test]
fn cooperative_lock_is_enforced_across_processes_and_released() {
    let (_dir, path) = fixture();
    let audit = AuditLog::open(&path).unwrap();
    let child = |expected: &str| {
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "child_writer_probe"])
            .env("APEXES_TEST_AUDIT_LOCK_PATH", &path)
            .env("APEXES_TEST_AUDIT_LOCK_EXPECT", expected)
            .output()
            .unwrap()
    };
    let result = child("busy");
    assert!(result.status.success(), "{:?}", result);
    assert_eq!(fs::metadata(&path).unwrap().len(), 0);
    drop(audit);
    let result = child("free");
    assert!(result.status.success(), "{:?}", result);
    assert_eq!(records(&path)[0]["actor"], "child");
}

#[test]
fn concurrent_clones_share_writer_and_expected_length() {
    let (_dir, path) = fixture();
    let audit = Arc::new(AuditLog::open(&path).unwrap());
    std::thread::scope(|scope| {
        for worker in 0..6 {
            let log = audit.clone();
            scope.spawn(move || {
                for index in 0..12 {
                    log.try_record(
                        "alice",
                        "concurrent",
                        &json!({"worker":worker,"index":index}),
                    )
                    .unwrap();
                }
            });
        }
    });
    assert!(AuditLog::open(&path).is_err());
    drop(audit);
    let rows = records(&path);
    assert_eq!(rows.len(), 72);
    let pairs: std::collections::BTreeSet<_> = rows
        .iter()
        .map(|r| {
            (
                r["detail"]["worker"].as_u64().unwrap(),
                r["detail"]["index"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(pairs.len(), 72);
    drop(AuditLog::open(&path).unwrap());
}

#[cfg(unix)]
#[test]
fn external_append_latches_writer_without_appending_new_record() {
    let (_dir, path) = fixture();
    let audit = AuditLog::open(&path).unwrap();
    audit.try_record("alice", "first", &json!({})).unwrap();
    let before = fs::read(&path).unwrap();
    let external = row("external", "test", json!({}));
    OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(&external)
        .unwrap();
    let changed = fs::read(&path).unwrap();
    assert!(audit.try_record("alice", "refused", &json!({})).is_err());
    assert_eq!(fs::read(&path).unwrap(), changed);
    fs::write(&path, &before).unwrap();
    assert!(
        audit
            .try_record("alice", "still-refused", &json!({}))
            .is_err()
    );
    assert_eq!(fs::read(&path).unwrap(), before);
}

#[cfg(unix)]
#[test]
fn external_truncation_latches_writer_even_after_restore() {
    let (_dir, path) = fixture();
    let audit = AuditLog::open(&path).unwrap();
    audit.try_record("alice", "first", &json!({})).unwrap();
    let before = fs::read(&path).unwrap();
    OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(0)
        .unwrap();
    assert!(audit.try_record("alice", "refused", &json!({})).is_err());
    assert_eq!(fs::metadata(&path).unwrap().len(), 0);
    fs::write(&path, &before).unwrap();
    assert!(
        audit
            .try_record("alice", "still-refused", &json!({}))
            .is_err()
    );
    assert_eq!(fs::read(&path).unwrap(), before);
}

#[test]
fn refused_reopen_does_not_leak_lock() {
    let (_dir, path) = fixture();
    private_file(&path, b"torn");
    assert!(AuditLog::open(&path).is_err());
    // Explicit operator reconciliation, not an automatic repair.
    private_file(&path, &row("alice", "reconciled", json!({})));
    let audit = AuditLog::open(&path).unwrap();
    audit.try_record("alice", "next", &json!({})).unwrap();
    assert_eq!(records(&path).len(), 2);
}
