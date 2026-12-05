use super::{
    tests::{event, scope},
    *,
};
use std::os::unix::fs::PermissionsExt;
use std::sync::atomic::{AtomicUsize, Ordering};

fn replace(path: &Path, raw: &[u8]) {
    let temp = path.with_extension("replacement");
    fs::write(&temp, raw).unwrap();
    fs::set_permissions(&temp, fs::Permissions::from_mode(0o600)).unwrap();
    fs::rename(temp, path).unwrap();
}

fn create(path: &Path) -> ConsumerInbox {
    ConsumerInbox::create(path, scope(), "worker".into()).unwrap()
}

#[test]
fn replacement_with_identical_bytes_is_not_the_opened_snapshot() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut inbox = create(path);
    let first = scope().prepare(1, event()).unwrap();
    inbox.append(1, first.payload()).unwrap();
    let state = path.join(STATE);
    let raw = fs::read(&state).unwrap();
    replace(&state, &raw);
    assert!(inbox.event(1).is_err());
    assert!(inbox.high_water().is_err());
    assert!(inbox.append(1, first.payload()).is_err());
    assert!(inbox.poisoned);
    assert_eq!(fs::read(&state).unwrap(), raw);
    drop(inbox);
    let mut recovered = ConsumerInbox::open(path, scope(), "worker".into()).unwrap();
    assert_eq!(
        recovered.append(1, first.payload()).unwrap(),
        CommitOutcome::AlreadyCommitted
    );
}

#[test]
fn changed_same_length_payload_is_not_overwritten_by_next_append() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut inbox = create(path);
    let first = scope().prepare(1, event()).unwrap();
    inbox.append(1, first.payload()).unwrap();
    let state = path.join(STATE);
    let raw = fs::read_to_string(&state).unwrap();
    let changed = raw.replace("trade-1", "trade-2");
    assert_ne!(changed, raw);
    assert_eq!(changed.len(), raw.len());
    fs::write(&state, &changed).unwrap();
    let next = scope().prepare(2, event()).unwrap();
    assert!(inbox.append(2, next.payload()).is_err());
    assert!(inbox.poisoned);
    assert_eq!(fs::read_to_string(&state).unwrap(), changed);
    assert!(!path.join(STAGING).exists());
}

#[test]
fn lost_lock_and_recreated_name_cannot_authorize_replay() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut inbox = create(path);
    let first = scope().prepare(1, event()).unwrap();
    inbox.append(1, first.payload()).unwrap();
    let lock = path.join(LOCK);
    fs::remove_file(&lock).unwrap();
    let other = journal_files::lock(&lock, true).unwrap();
    assert!(inbox.high_water().is_err());
    assert!(inbox.append(1, first.payload()).is_err());
    assert!(inbox.poisoned);
    drop(inbox);
    assert!(ConsumerInbox::open(path, scope(), "worker".into()).is_err());
    drop(other);
}

#[test]
fn deleted_or_unsafe_state_never_recreated_by_append() {
    for case in 0..3 {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        let mut inbox = create(path);
        let state = path.join(STATE);
        match case {
            0 => fs::remove_file(&state).unwrap(),
            1 => fs::set_permissions(&state, fs::Permissions::from_mode(0o644)).unwrap(),
            2 => fs::hard_link(&state, path.join("alias")).unwrap(),
            _ => unreachable!(),
        }
        let first = scope().prepare(1, event()).unwrap();
        assert!(inbox.append(1, first.payload()).is_err());
        assert!(inbox.poisoned);
        assert!(!path.join(STAGING).exists());
        if case == 0 {
            assert!(!state.exists());
        }
    }
}

#[tokio::test]
async fn changed_snapshot_refuses_ack_before_polling() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut inbox = create(path);
    let first = scope().prepare(1, event()).unwrap();
    inbox.append(1, first.payload()).unwrap();
    let state = path.join(STATE);
    replace(&state, &fs::read(&state).unwrap());
    let result = inbox.append(1, first.payload());
    let calls = AtomicUsize::new(0);
    let outcome = inbox
        .finish_ack(
            DeliveryCoordinates {
                producer_sequence: 1,
                stream_sequence: 1,
                delivery_count: 2,
            },
            result,
            async {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
        )
        .await;
    assert!(matches!(
        outcome,
        Err(CommitAckFailure::PersistenceUncertain(_))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn successful_commits_refresh_stamp_and_replay_keeps_it() {
    let root = tempfile::tempdir().unwrap();
    let mut inbox = create(root.path());
    let first = scope().prepare(1, event()).unwrap();
    let initial = inbox.stamp;
    inbox.append(1, first.payload()).unwrap();
    assert_ne!(inbox.stamp, initial);
    let current = inbox.stamp;
    inbox.append(1, first.payload()).unwrap();
    assert_eq!(inbox.stamp, current);
    let second = scope().prepare(2, event()).unwrap();
    inbox.append(2, second.payload()).unwrap();
    assert_ne!(inbox.stamp, current);
    assert_eq!(inbox.event(2).unwrap(), Some(event()));
}
