//! Bounded tail checks and exact append acknowledgments.
//! No test assumes that receipt hashes attest earlier history.
use apexes_security::{AuditAppendReceipt, AuditLog, MAX_AUDIT_RECORD_BYTES};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

fn fixture() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("audit.jsonl");
    (dir, path)
}

fn row(actor: &str, action: &str, detail: Value) -> Vec<u8> {
    let mut bytes = serde_json::to_vec(&json!({
        "ts":"2026-12-05T00:00:00Z","actor":actor,"action":action,"detail":detail
    }))
    .unwrap();
    bytes.push(b'\n');
    bytes
}

fn private_file(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    }
}

fn check(receipt: &AuditAppendReceipt, raw: &[u8]) -> Value {
    let start = usize::try_from(receipt.start_offset).unwrap();
    let end = usize::try_from(receipt.end_offset_exclusive).unwrap();
    let selected = &raw[start..end];
    assert!(selected.ends_with(b"\n"));
    assert!(selected.len() <= MAX_AUDIT_RECORD_BYTES);
    assert!(!selected[..selected.len() - 1].contains(&b'\n'));
    assert_eq!(
        receipt.record_sha256,
        format!("{:x}", Sha256::digest(selected))
    );
    if start != 0 {
        assert_eq!(raw[start - 1], b'\n');
    }
    serde_json::from_slice(selected).unwrap()
}

#[test]
fn receipt_covers_exact_bytes_including_lf_and_has_only_fixed_fields() {
    let (_dir, path) = fixture();
    let log = AuditLog::open(&path).unwrap();
    let detail = json!({"text":"line\nbreak\t😀","price":"1.0200"});
    let receipt = log
        .try_record_with_receipt("alice", "test", &detail)
        .unwrap();
    let raw = fs::read(&path).unwrap();
    assert_eq!(receipt.start_offset, 0);
    assert_eq!(receipt.end_offset_exclusive, raw.len() as u64);
    assert_eq!(check(&receipt, &raw)["detail"], detail);
    let wire = serde_json::to_value(&receipt).unwrap();
    assert_eq!(wire.as_object().unwrap().len(), 3);
    assert!(!wire.to_string().contains("alice"));
    assert!(!wire.to_string().contains("price"));
    assert!(!wire.to_string().contains("test"));
    assert_ne!(
        receipt.record_sha256,
        format!("{:x}", Sha256::digest(&raw[..raw.len() - 1]))
    );
}

#[test]
fn legacy_and_receipt_appends_share_exact_offsets_across_restart() {
    let (_dir, path) = fixture();
    let prefix = row("previous", "test", json!(null));
    private_file(&path, &prefix);
    let first;
    {
        let log = AuditLog::open(&path).unwrap();
        first = log
            .try_record_with_receipt("alice", "first", &json!({}))
            .unwrap();
        assert_eq!(first.start_offset, prefix.len() as u64);
        log.try_record("bob", "legacy", &json!({})).unwrap();
    }
    let length = fs::metadata(&path).unwrap().len();
    let log = AuditLog::open(&path).unwrap();
    let third = log
        .try_record_with_receipt("alice", "third", &json!({}))
        .unwrap();
    let raw = fs::read(&path).unwrap();
    assert!(raw.starts_with(&prefix));
    assert_eq!(third.start_offset, length);
    assert_eq!(third.end_offset_exclusive, raw.len() as u64);
    assert_eq!(check(&first, &raw)["action"], "first");
    assert_eq!(check(&third, &raw)["action"], "third");
}

#[test]
fn equal_length_valid_tail_replacement_after_reopen_latches_sink() {
    let (_dir, path) = fixture();
    let original = row("alice", "test", json!({"value":"a"}));
    let alternate = row("alice", "test", json!({"value":"b"}));
    assert_eq!(original.len(), alternate.len());
    private_file(&path, &original);
    let log = AuditLog::open(&path).unwrap();
    fs::write(&path, &alternate).unwrap();
    assert!(
        log.try_record_with_receipt("alice", "refused", &json!({}))
            .is_err()
    );
    assert_eq!(fs::read(&path).unwrap(), alternate);
    fs::write(&path, &original).unwrap();
    assert!(
        log.try_record_with_receipt("alice", "still-refused", &json!({}))
            .is_err()
    );
    assert_eq!(fs::read(&path).unwrap(), original);
    drop(log);
    let reopened = AuditLog::open(&path).unwrap();
    let receipt = reopened
        .try_record_with_receipt("alice", "reconciled", &json!({}))
        .unwrap();
    assert_eq!(receipt.start_offset, original.len() as u64);
}

#[test]
fn same_length_edit_to_acknowledged_record_is_detected() {
    let (_dir, path) = fixture();
    let log = AuditLog::open(&path).unwrap();
    let first = log
        .try_record_with_receipt("alice", "first", &json!({"marker":"original"}))
        .unwrap();
    let before = fs::read(&path).unwrap();
    let changed = String::from_utf8(before.clone())
        .unwrap()
        .replace("original", "modified")
        .into_bytes();
    assert_eq!(changed.len(), before.len());
    fs::write(&path, &changed).unwrap();
    assert!(log.try_record("alice", "next", &json!({})).is_err());
    assert_eq!(fs::read(&path).unwrap(), changed);
    fs::write(&path, &before).unwrap();
    assert_eq!(check(&first, &before)["detail"]["marker"], "original");
    assert!(log.try_record("alice", "next", &json!({})).is_err());
}

#[test]
fn preceding_separator_is_checked_even_if_final_record_is_unchanged() {
    let (_dir, path) = fixture();
    let mut raw = row("alice", "first", json!({}));
    let boundary = raw.len() - 1;
    raw.extend(row("alice", "second", json!({})));
    private_file(&path, &raw);
    let log = AuditLog::open(&path).unwrap();
    raw[boundary] = b' ';
    fs::write(&path, &raw).unwrap();
    assert!(
        log.try_record_with_receipt("alice", "next", &json!({}))
            .is_err()
    );
    assert_eq!(fs::read(&path).unwrap(), raw);
}

#[test]
fn invalid_admission_is_nonpoisoning_and_consumes_no_offsets() {
    let (_dir, path) = fixture();
    let log = AuditLog::open(&path).unwrap();
    let a = log
        .try_record_with_receipt("alice", "a", &json!({}))
        .unwrap();
    assert!(
        log.try_record_with_receipt("alice", "", &json!({}))
            .is_err()
    );
    assert!(
        log.try_record_with_receipt("alice", "b", &json!("a".repeat(MAX_AUDIT_RECORD_BYTES)))
            .is_err()
    );
    let b = log
        .try_record_with_receipt("alice", "b", &json!({}))
        .unwrap();
    assert_eq!(a.end_offset_exclusive, b.start_offset);
    let raw = fs::read(&path).unwrap();
    assert_eq!(check(&a, &raw)["action"], "a");
    assert_eq!(check(&b, &raw)["action"], "b");
}

#[test]
fn concurrent_receipts_partition_exact_file_without_overlap() {
    let (_dir, path) = fixture();
    let log = Arc::new(AuditLog::open(&path).unwrap());
    let mut receipts = std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for worker in 0..4 {
            let log = Arc::clone(&log);
            handles.push(scope.spawn(move || {
                (0..8)
                    .map(|index| {
                        let receipt = log
                            .try_record_with_receipt(
                                "alice",
                                "append",
                                &json!({
                                    "worker":worker,"index":index
                                }),
                            )
                            .unwrap();
                        (receipt, worker, index)
                    })
                    .collect::<Vec<_>>()
            }));
        }
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    receipts.sort_by_key(|(r, _, _)| r.start_offset);
    let raw = fs::read(&path).unwrap();
    let mut cursor = 0;
    assert_eq!(receipts.len(), 32);
    for (receipt, worker, index) in receipts {
        assert_eq!(receipt.start_offset, cursor);
        assert_eq!(
            check(&receipt, &raw)["detail"],
            json!({"worker":worker,"index":index})
        );
        cursor = receipt.end_offset_exclusive;
    }
    assert_eq!(cursor, raw.len() as u64);
}

#[test]
fn exact_maximum_tail_is_retained_and_checked() {
    let (_dir, path) = fixture();
    let template = row("alice", "test", json!(""));
    let mut raw = row(
        "alice",
        "test",
        json!("x".repeat(MAX_AUDIT_RECORD_BYTES - template.len())),
    );
    assert_eq!(raw.len(), MAX_AUDIT_RECORD_BYTES);
    private_file(&path, &raw);
    let log = AuditLog::open(&path).unwrap();
    let offset = raw.iter().position(|&byte| byte == b'x').unwrap();
    raw[offset] = b'y';
    fs::write(&path, &raw).unwrap();
    assert!(
        log.try_record_with_receipt("alice", "next", &json!({}))
            .is_err()
    );
    assert_eq!(fs::read(&path).unwrap(), raw);
}

#[test]
fn earlier_prefix_is_explicitly_not_attested() {
    let (_dir, path) = fixture();
    let mut raw = row("alice", "prefix", json!({"label":"a"}));
    let prefix_len = raw.len();
    raw.extend(row("alice", "tail", json!({})));
    private_file(&path, &raw);
    let log = AuditLog::open(&path).unwrap();
    let changed = row("alice", "prefix", json!({"label":"b"}));
    assert_eq!(changed.len(), prefix_len);
    raw[..prefix_len].copy_from_slice(&changed);
    fs::write(&path, &raw).unwrap();
    let receipt = log
        .try_record_with_receipt("alice", "append", &json!({}))
        .unwrap();
    assert_eq!(receipt.start_offset, raw.len() as u64);
    let observed = fs::read(&path).unwrap();
    assert!(observed.starts_with(&raw));
    assert_eq!(check(&receipt, &observed)["action"], "append");
}

#[test]
fn external_extension_and_truncation_still_refuse_receipts() {
    for extend in [false, true] {
        let (_dir, path) = fixture();
        let log = AuditLog::open(&path).unwrap();
        log.try_record_with_receipt("alice", "first", &json!({}))
            .unwrap();
        let mut raw = fs::read(&path).unwrap();
        if extend {
            raw.extend(row("external", "append", json!({})));
        } else {
            raw.pop();
        }
        fs::write(&path, &raw).unwrap();
        assert!(
            log.try_record_with_receipt("alice", "refused", &json!({}))
                .is_err()
        );
        assert_eq!(fs::read(&path).unwrap(), raw);
    }
}

#[cfg(unix)]
#[test]
fn replaced_path_with_identical_bytes_cannot_receive_an_acknowledgment() {
    let (dir, path) = fixture();
    let log = AuditLog::open(&path).unwrap();
    log.try_record_with_receipt("alice", "first", &json!({}))
        .unwrap();
    let raw = fs::read(&path).unwrap();
    let old = dir.path().join("original.jsonl");
    fs::rename(&path, &old).unwrap();
    private_file(&path, &raw);
    assert!(
        log.try_record_with_receipt("alice", "refused", &json!({}))
            .is_err()
    );
    assert_eq!(fs::read(&old).unwrap(), raw);
    assert_eq!(fs::read(&path).unwrap(), raw);
    fs::remove_file(&path).unwrap();
    fs::rename(&old, &path).unwrap();
    assert!(
        log.try_record_with_receipt("alice", "still-refused", &json!({}))
            .is_err()
    );
    assert_eq!(fs::read(&path).unwrap(), raw);
}

#[test]
fn maximum_prior_record_can_be_followed_by_a_verified_append() {
    let (_dir, path) = fixture();
    let template = row("alice", "test", json!(""));
    let raw = row(
        "alice",
        "test",
        json!("x".repeat(MAX_AUDIT_RECORD_BYTES - template.len())),
    );
    assert_eq!(raw.len(), MAX_AUDIT_RECORD_BYTES);
    private_file(&path, &raw);
    let log = AuditLog::open(&path).unwrap();
    let receipt = log
        .try_record_with_receipt("alice", "next", &json!({}))
        .unwrap();
    let bytes = fs::read(&path).unwrap();
    assert_eq!(receipt.start_offset, MAX_AUDIT_RECORD_BYTES as u64);
    assert!(bytes.starts_with(&raw));
    assert_eq!(check(&receipt, &bytes)["action"], "next");
}
