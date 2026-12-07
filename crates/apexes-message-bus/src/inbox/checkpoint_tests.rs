use super::{
    tests::{event, scope},
    *,
};

const POLICY: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

fn create(path: &Path, pinned: bool) -> ConsumerInbox {
    if pinned {
        ConsumerInbox::create_pinned(path, scope(), "worker".into(), POLICY).unwrap()
    } else {
        ConsumerInbox::create(path, scope(), "worker".into()).unwrap()
    }
}

fn append(inbox: &mut ConsumerInbox, sequence: u64) {
    let payload = scope().prepare(sequence, event()).unwrap();
    assert_eq!(
        inbox.append(sequence, payload.payload()).unwrap(),
        CommitOutcome::Appended
    );
}

fn checkpointed(
    path: &Path,
    policy: Option<&str>,
    checkpoint: &PrefixCheckpoint,
) -> Result<ConsumerInbox, String> {
    ConsumerInbox::open_checkpointed(path, scope(), "worker".into(), policy, checkpoint)
}

fn observe(
    path: &Path,
    policy: Option<&str>,
    prior: Option<&PrefixCheckpoint>,
    count: u16,
) -> Result<PrefixObservation, String> {
    ConsumerInbox::inspect_prefix(path, scope(), "worker".into(), policy, prior, count)
}

#[test]
fn retained_prefix_checkpoint_is_stable_when_journal_grows() {
    for pinned in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        let policy = pinned.then_some(POLICY);
        let mut inbox = create(path, pinned);
        append(&mut inbox, 1);
        let first = inbox.prefix_checkpoint(1).unwrap();
        append(&mut inbox, 2);
        assert_eq!(inbox.prefix_checkpoint(1).unwrap(), first);
        let second = inbox.prefix_checkpoint(2).unwrap();
        assert_ne!(first.sha256, second.sha256);
        drop(inbox);
        let result = observe(path, policy, Some(&first), 2).unwrap();
        assert_eq!(result.checkpoint, second);
        assert_eq!(result.committed_high_water, 2);
        assert!(!result.staging_present);
        let mut inbox = checkpointed(path, policy, &first).unwrap();
        append(&mut inbox, 3);
        assert_eq!(inbox.prefix_checkpoint(2).unwrap(), second);
    }
}

#[test]
fn rollback_and_conflicting_replacement_refuse_before_stage_cleanup() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut inbox = create(path, true);
    append(&mut inbox, 1);
    let old = fs::read(path.join(STATE)).unwrap();
    append(&mut inbox, 2);
    let selected = inbox.prefix_checkpoint(2).unwrap();
    let exact = fs::read(path.join(STATE)).unwrap();
    let mut conflicting = inbox.state.clone();
    let mut changed = event();
    if let MarketEvent::Trade(trade) = &mut changed {
        trade.trade_id = Some("different-event".into());
    }
    let different = scope().prepare(1, changed).unwrap();
    conflicting.payloads[0] = std::str::from_utf8(different.payload()).unwrap().into();
    drop(inbox);
    fs::write(path.join(STAGING), b"uncertain").unwrap();
    for raw in [old, serde_json::to_vec(&conflicting).unwrap()] {
        fs::write(path.join(STATE), &raw).unwrap();
        assert!(checkpointed(path, Some(POLICY), &selected).is_err());
        assert!(observe(path, Some(POLICY), Some(&selected), 1).is_err());
        assert_eq!(fs::read(path.join(STATE)).unwrap(), raw);
        assert_eq!(fs::read(path.join(STAGING)).unwrap(), b"uncertain");
    }
    fs::write(path.join(STATE), &exact).unwrap();
    let observed = observe(path, Some(POLICY), Some(&selected), 2).unwrap();
    assert_eq!(observed.checkpoint, selected);
    assert!(observed.staging_present);
    assert_eq!(fs::read(path.join(STAGING)).unwrap(), b"uncertain");
    assert_eq!(fs::read(path.join(STATE)).unwrap(), exact);
    assert_eq!(
        checkpointed(path, Some(POLICY), &selected)
            .unwrap()
            .high_water()
            .unwrap(),
        2
    );
    assert!(!path.join(STAGING).exists());
}

#[test]
fn checkpoint_binds_exact_identity_version_and_payload_not_just_count() {
    let root = tempfile::tempdir().unwrap();
    let mut inbox = create(root.path(), true);
    append(&mut inbox, 1);
    let original = inbox.prefix_checkpoint(1).unwrap();
    let mut snapshot = inbox.state.clone();
    snapshot.version = 1;
    snapshot.policy_sha256 = None;
    assert_ne!(snapshot.checkpoint(1).unwrap(), original);
    snapshot = inbox.state.clone();
    snapshot.policy_sha256 = Some("b".repeat(64));
    assert_ne!(snapshot.checkpoint(1).unwrap(), original);
    snapshot = inbox.state.clone();
    snapshot.durable = "other".into();
    assert_ne!(snapshot.checkpoint(1).unwrap(), original);
    snapshot = inbox.state.clone();
    snapshot.scope = "different-scope".into();
    assert_ne!(snapshot.checkpoint(1).unwrap(), original);
    snapshot = inbox.state.clone();
    snapshot.payloads[0].push(' ');
    assert_ne!(snapshot.checkpoint(1).unwrap(), original);
}

#[test]
fn malformed_and_unavailable_checkpoints_refuse_without_mutation() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut inbox = create(path, false);
    append(&mut inbox, 1);
    let correct = inbox.prefix_checkpoint(1).unwrap();
    assert!(inbox.prefix_checkpoint(0).is_err());
    assert!(inbox.prefix_checkpoint(2).is_err());
    assert!(inbox.prefix_checkpoint(1025).is_err());
    drop(inbox);
    let raw = fs::read(path.join(STATE)).unwrap();
    fs::write(path.join(STAGING), b"uncertain").unwrap();
    for bad in [
        PrefixCheckpoint {
            count: 0,
            sha256: correct.sha256.clone(),
        },
        PrefixCheckpoint {
            count: 1025,
            sha256: correct.sha256.clone(),
        },
        PrefixCheckpoint {
            count: 2,
            sha256: correct.sha256.clone(),
        },
        PrefixCheckpoint {
            count: 1,
            sha256: "A".repeat(64),
        },
        PrefixCheckpoint {
            count: 1,
            sha256: "f".repeat(64),
        },
    ] {
        assert!(checkpointed(path, None, &bad).is_err());
        assert_eq!(fs::read(path.join(STATE)).unwrap(), raw);
        assert_eq!(fs::read(path.join(STAGING)).unwrap(), b"uncertain");
    }
    assert!(observe(path, None, Some(&correct), 2).is_err());
    assert!(path.join(STAGING).exists());
}

#[test]
fn observation_never_creates_files_or_bypasses_the_existing_owner_lock() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    assert!(observe(path, None, None, 1).is_err());
    assert_eq!(fs::read_dir(path).unwrap().count(), 0);
    let mut inbox = create(path, false);
    append(&mut inbox, 1);
    assert!(observe(path, None, None, 1).is_err());
    let expected = inbox.prefix_checkpoint(1).unwrap();
    drop(inbox);
    let before = fs::read(path.join(STATE)).unwrap();
    assert_eq!(observe(path, None, None, 1).unwrap().checkpoint, expected);
    assert_eq!(fs::read(path.join(STATE)).unwrap(), before);
}

#[test]
fn an_open_handle_cannot_observe_a_changed_snapshot() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut inbox = create(path, true);
    append(&mut inbox, 1);
    let selected = inbox.prefix_checkpoint(1).unwrap();
    let raw = fs::read(path.join(STATE)).unwrap();
    let mut changed = inbox.state.clone();
    changed.payloads.clear();
    fs::write(path.join(STATE), serde_json::to_vec(&changed).unwrap()).unwrap();
    assert!(inbox.prefix_checkpoint(1).is_err());
    fs::write(path.join(STATE), raw).unwrap();
    // Observed continuity failure poisons the opened handle, even
    // if the original bytes and filesystem stamp were restored.
    assert!(inbox.prefix_checkpoint(1).is_err());
    drop(inbox);
    assert_eq!(
        observe(path, Some(POLICY), Some(&selected), 1)
            .unwrap()
            .checkpoint,
        selected
    );
}
