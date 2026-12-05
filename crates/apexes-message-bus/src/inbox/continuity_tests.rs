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

fn distinct_event(n: u64) -> MarketEvent {
    let MarketEvent::Trade(mut trade) = event() else {
        unreachable!("test fixture trade");
    };
    trade.trade_id = Some(format!("trade-{n:04}"));
    MarketEvent::Trade(trade)
}

fn populate(inbox: &mut ConsumerInbox, count: u64) {
    for sequence in 1..=count {
        let prepared = scope().prepare(sequence, distinct_event(sequence)).unwrap();
        assert_eq!(
            inbox.append(sequence, prepared.payload()).unwrap(),
            CommitOutcome::Appended,
        );
    }
}

#[test]
fn exact_and_partial_prefix_preserve_order_and_do_not_mutate() {
    let root = tempfile::tempdir().unwrap();
    let mut inbox = create(root.path());
    populate(&mut inbox, 12);
    let bytes = fs::read(root.path().join(STATE)).unwrap();
    let stamp = inbox.stamp;
    let expected: Vec<_> = (1..=12).map(distinct_event).collect();
    assert_eq!(inbox.read_prefix(1).unwrap(), expected[..1]);
    assert_eq!(inbox.read_prefix(12).unwrap(), expected);
    assert_eq!(inbox.read_prefix_up_to(8).unwrap(), expected[..8]);
    assert_eq!(inbox.read_prefix_up_to(1024).unwrap(), expected);
    assert!(inbox.read_prefix(13).unwrap_err().contains("incomplete"));
    assert_eq!(inbox.stamp, stamp);
    assert_eq!(inbox.committed_bytes, bytes);
    assert_eq!(fs::read(root.path().join(STATE)).unwrap(), bytes);
    assert_eq!(inbox.high_water().unwrap(), 12);
}

#[test]
fn empty_prefix_is_distinct_from_incomplete_and_out_of_bounds() {
    let root = tempfile::tempdir().unwrap();
    let inbox = create(root.path());
    assert!(inbox.read_prefix_up_to(1).unwrap().is_empty());
    assert!(inbox.read_prefix(1).unwrap_err().contains("incomplete"));
    for count in [0, 1025, u16::MAX] {
        assert!(inbox.read_prefix(count).unwrap_err().contains("bound"));
        assert!(
            inbox
                .read_prefix_up_to(count)
                .unwrap_err()
                .contains("bound")
        );
    }
    assert_eq!(inbox.high_water().unwrap(), 0);
}

#[test]
fn batch_verification_count_is_independent_of_row_count() {
    let root = tempfile::tempdir().unwrap();
    let mut inbox = create(root.path());
    populate(&mut inbox, 40);
    // More than one scratch buffer, so this also exercises multiple
    // chunks of the committed bytes under actual prefix reads.
    assert!(inbox.committed_bytes.len() > 8192);
    let _ = journal_files::take_verify_calls();
    for count in [1, 12, 40] {
        let actual = inbox.read_prefix(count).unwrap();
        assert_eq!(journal_files::take_verify_calls(), 2);
        let individually = (1..=u64::from(count))
            .map(|seq| inbox.event(seq).unwrap().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(journal_files::take_verify_calls(), usize::from(count));
        assert_eq!(actual, individually);
    }
    assert_eq!(inbox.read_prefix_up_to(1024).unwrap().len(), 40);
    assert_eq!(journal_files::take_verify_calls(), 2);
}

#[test]
fn committed_bytes_refresh_only_on_successful_append_and_open() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut inbox = create(path);
    assert_eq!(inbox.committed_bytes, fs::read(path.join(STATE)).unwrap());
    let initial = inbox.committed_bytes.clone();
    populate(&mut inbox, 1);
    assert_ne!(inbox.committed_bytes, initial);
    let retained = inbox.committed_bytes.clone();
    let replay = scope().prepare(1, distinct_event(1)).unwrap();
    assert_eq!(
        inbox.append(1, replay.payload()).unwrap(),
        CommitOutcome::AlreadyCommitted
    );
    assert_eq!(inbox.committed_bytes, retained);
    let gap = scope().prepare(3, distinct_event(3)).unwrap();
    assert!(inbox.append(3, gap.payload()).is_err());
    assert_eq!(inbox.committed_bytes, retained);
    fs::write(path.join(STAGING), b"interrupted").unwrap();
    let second = scope().prepare(2, distinct_event(2)).unwrap();
    assert!(inbox.append(2, second.payload()).is_err());
    assert_eq!(inbox.committed_bytes, retained);
    assert!(inbox.read_prefix(1).is_err());
    drop(inbox);
    let mut recovered = ConsumerInbox::open(path, scope(), "worker".into()).unwrap();
    assert_eq!(recovered.committed_bytes, retained);
    recovered.append(2, second.payload()).unwrap();
    assert_eq!(
        recovered.committed_bytes,
        fs::read(path.join(STATE)).unwrap()
    );
    assert_eq!(
        recovered.read_prefix(2).unwrap(),
        vec![distinct_event(1), distinct_event(2)]
    );
}

#[test]
fn small_prefix_refuses_changed_unselected_suffix() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut inbox = create(path);
    populate(&mut inbox, 4);
    let before = fs::read_to_string(path.join(STATE)).unwrap();
    let changed = before.replace("trade-0004", "trade-9999");
    assert_ne!(before, changed);
    assert_eq!(before.len(), changed.len());
    fs::write(path.join(STATE), &changed).unwrap();
    // The selected first event is intact but the full journal changed.
    assert!(inbox.read_prefix(1).is_err());
    assert!(inbox.read_prefix_up_to(1).is_err());
    assert!(inbox.event(1).is_err());
    assert_eq!(fs::read_to_string(path.join(STATE)).unwrap(), changed);
}

#[test]
fn batch_read_refuses_same_byte_replacement_and_replaced_lock() {
    for replace_lock in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        let mut inbox = create(path);
        populate(&mut inbox, 3);
        let selected = path.join(if replace_lock { LOCK } else { STATE });
        let raw = fs::read(&selected).unwrap();
        replace(&selected, &raw);
        assert!(inbox.read_prefix(1).is_err());
        assert!(inbox.read_prefix_up_to(3).is_err());
        let replay = scope().prepare(1, distinct_event(1)).unwrap();
        assert!(inbox.append(1, replay.payload()).is_err());
        assert!(inbox.poisoned);
    }
}

#[test]
fn prefix_return_is_detached_from_later_commits() {
    let root = tempfile::tempdir().unwrap();
    let mut inbox = create(root.path());
    populate(&mut inbox, 1);
    let first = inbox.read_prefix(1).unwrap();
    let next = scope().prepare(2, distinct_event(2)).unwrap();
    inbox.append(2, next.payload()).unwrap();
    assert_eq!(first, vec![distinct_event(1)]);
    assert_eq!(
        inbox.read_prefix_up_to(2).unwrap(),
        vec![distinct_event(1), distinct_event(2)]
    );
}
