use super::{
    tests::{event, scope},
    *,
};

const PIN: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const OTHER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn create(path: &Path) -> ConsumerInbox {
    ConsumerInbox::create_pinned(path, scope(), "worker".into(), PIN).unwrap()
}

fn reopen(path: &Path) -> ConsumerInbox {
    ConsumerInbox::open_pinned(path, scope(), "worker".into(), PIN).unwrap()
}

#[test]
fn version_one_remains_byte_compatible_and_cannot_be_promoted_implicitly() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut inbox = ConsumerInbox::create(path, scope(), "worker".into()).unwrap();
    let first = scope().prepare(1, event()).unwrap();
    inbox.append(1, first.payload()).unwrap();
    drop(inbox);
    let raw = fs::read(path.join(STATE)).unwrap();
    #[derive(Serialize)]
    struct Legacy<'a> {
        version: u8,
        scope: String,
        durable: &'a str,
        payloads: Vec<&'a str>,
    }
    let expected = serde_json::to_vec(&Legacy {
        version: 1,
        scope: scope().identity().unwrap(),
        durable: "worker",
        payloads: vec![std::str::from_utf8(first.payload()).unwrap()],
    })
    .unwrap();
    assert_eq!(raw, expected);
    fs::write(path.join(STAGING), b"legacy uncertain staging").unwrap();
    assert!(ConsumerInbox::open_pinned(path, scope(), "worker".into(), PIN).is_err());
    assert_eq!(
        fs::read(path.join(STAGING)).unwrap(),
        b"legacy uncertain staging"
    );
    assert_eq!(fs::read(path.join(STATE)).unwrap(), raw);
    let old = ConsumerInbox::open(path, scope(), "worker".into()).unwrap();
    assert_eq!(old.event(1).unwrap(), Some(event()));
    assert!(!path.join(STAGING).exists());
    assert_eq!(fs::read(path.join(STATE)).unwrap(), raw);
}

#[test]
fn pinned_prefix_retains_original_selection_on_every_append_and_replay() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut inbox = create(path);
    let first = scope().prepare(1, event()).unwrap();
    let second = scope().prepare(2, event()).unwrap();
    assert!(inbox.append(2, second.payload()).is_err());
    assert_eq!(
        inbox.append(1, first.payload()).unwrap(),
        CommitOutcome::Appended
    );
    let committed = fs::read(path.join(STATE)).unwrap();
    assert_eq!(
        inbox.append(1, first.payload()).unwrap(),
        CommitOutcome::AlreadyCommitted
    );
    assert_eq!(fs::read(path.join(STATE)).unwrap(), committed);
    drop(inbox);
    let mut inbox = reopen(path);
    assert_eq!(inbox.read_prefix(1).unwrap(), vec![event()]);
    assert_eq!(
        inbox.append(2, second.payload()).unwrap(),
        CommitOutcome::Appended
    );
    drop(inbox);
    let snapshot: Snapshot = serde_json::from_slice(&fs::read(path.join(STATE)).unwrap()).unwrap();
    assert_eq!(snapshot.version, 2);
    assert_eq!(snapshot.policy_sha256.as_deref(), Some(PIN));
    assert_eq!(snapshot.payloads.len(), 2);
    assert_eq!(reopen(path).high_water().unwrap(), 2);
}

#[test]
fn omitted_replaced_or_invalid_selection_never_removes_staging() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut inbox = create(path);
    inbox
        .append(1, scope().prepare(1, event()).unwrap().payload())
        .unwrap();
    drop(inbox);
    let raw = fs::read(path.join(STATE)).unwrap();
    fs::write(path.join(STAGING), b"unconfirmed staging").unwrap();
    assert!(ConsumerInbox::open(path, scope(), "worker".into()).is_err());
    assert!(ConsumerInbox::open_pinned(path, scope(), "worker".into(), OTHER).is_err());
    assert!(ConsumerInbox::open_pinned(path, scope(), "worker".into(), "invalid").is_err());
    assert!(ConsumerInbox::open_pinned(path, scope(), "replacement".into(), PIN).is_err());
    assert!(ConsumerInbox::create_pinned(path, scope(), "worker".into(), OTHER).is_err());
    assert_eq!(fs::read(path.join(STATE)).unwrap(), raw);
    assert_eq!(
        fs::read(path.join(STAGING)).unwrap(),
        b"unconfirmed staging"
    );
    let inbox = reopen(path);
    assert_eq!(inbox.high_water().unwrap(), 1);
    assert!(!path.join(STAGING).exists());
}

#[test]
fn invalid_pin_creation_does_not_create_a_lock_or_snapshot() {
    let root = tempfile::tempdir().unwrap();
    for pin in ["", "A", "not-a-pin"] {
        assert!(ConsumerInbox::create_pinned(root.path(), scope(), "worker".into(), pin).is_err());
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
    }
}

#[test]
fn inconsistent_version_pin_and_null_are_refused_without_recovery_mutation() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    drop(create(path));
    let raw = fs::read(path.join(STATE)).unwrap();
    let original: serde_json::Value = serde_json::from_slice(&raw).unwrap();
    fs::write(path.join(STAGING), b"staging").unwrap();
    for (version, pin) in [
        (1, serde_json::json!(PIN)),
        (2, serde_json::Value::Null),
        (2, serde_json::json!("invalid")),
        (3, serde_json::json!(PIN)),
        (2, serde_json::json!(OTHER)),
    ] {
        let mut changed = original.clone();
        changed["version"] = serde_json::json!(version);
        changed["policy_sha256"] = pin;
        let changed = serde_json::to_vec(&changed).unwrap();
        fs::write(path.join(STATE), &changed).unwrap();
        assert!(ConsumerInbox::open_pinned(path, scope(), "worker".into(), PIN).is_err());
        assert!(ConsumerInbox::open(path, scope(), "worker".into()).is_err());
        assert_eq!(fs::read(path.join(STATE)).unwrap(), changed);
        assert_eq!(fs::read(path.join(STAGING)).unwrap(), b"staging");
    }
    fs::write(path.join(STATE), raw).unwrap();
    assert_eq!(reopen(path).high_water().unwrap(), 0);
}

#[test]
fn policy_mutation_during_open_handle_latches_continuity_failure() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut inbox = create(path);
    let raw = fs::read(path.join(STATE)).unwrap();
    let mut changed = inbox.state.clone();
    changed.policy_sha256 = Some(OTHER.into());
    fs::write(path.join(STATE), serde_json::to_vec(&changed).unwrap()).unwrap();
    assert!(inbox.high_water().is_err());
    assert!(
        inbox
            .append(1, scope().prepare(1, event()).unwrap().payload())
            .is_err()
    );
    assert!(inbox.poisoned);
    fs::write(path.join(STATE), raw).unwrap();
    assert!(inbox.high_water().is_err());
    drop(inbox);
    assert_eq!(reopen(path).high_water().unwrap(), 0);
}
