use super::{
    tests::{event, scope},
    *,
};
use async_trait::async_trait;
use std::sync::atomic::{AtomicUsize, Ordering};

fn receipt(duplicate: bool) -> PublishReceipt {
    PublishReceipt {
        stream: "MARKET".into(),
        stream_sequence: 41,
        duplicate,
    }
}

struct Publisher<'a> {
    path: &'a Path,
    result: Result<PublishReceipt, String>,
    calls: AtomicUsize,
    block_cleanup: bool,
    pending: bool,
}

impl<'a> Publisher<'a> {
    fn new(path: &'a Path, result: Result<PublishReceipt, String>) -> Self {
        Self {
            path,
            result,
            calls: AtomicUsize::new(0),
            block_cleanup: false,
            pending: false,
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl DurablePublisher for Publisher<'_> {
    async fn publish(&self, prepared: &PreparedEvent) -> Result<PublishReceipt, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        // Read the actual committed state, not the in-memory marker.
        let raw = fs::read(self.path.join(STATE)).unwrap();
        let snapshot: Snapshot = serde_json::from_slice(&raw).unwrap();
        let pending = snapshot.pending.unwrap();
        assert!(pending.attempted);
        assert_eq!(pending.payload, prepared.payload());
        assert_eq!(
            prepared.message_id(),
            scope().message_id(snapshot.high_water)
        );
        if self.block_cleanup {
            // Fail the next durable commit, after the transport call.
            fs::write(self.path.join(STAGING), b"interrupted cleanup").unwrap();
        }
        if self.pending {
            std::future::pending::<()>().await;
        }
        self.result.clone()
    }
}

fn assert_confirmed(value: &ConfirmedPublish, sequence: u64, retry: bool, duplicate: bool) {
    assert_eq!(value.producer_sequence, sequence);
    assert_eq!(value.explicit_retry, retry);
    assert_eq!(value.receipt, receipt(duplicate));
}

#[tokio::test]
async fn confirmed_first_submission_clears_pending_and_persists_sequence() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut outbox = ProducerOutbox::create(path, scope()).unwrap();
    let transport = Publisher::new(path, Ok(receipt(false)));
    for sequence in 1..=2 {
        assert_eq!(outbox.stage(event()).unwrap(), sequence);
        let result = outbox.publish_pending_observed(&transport).await.unwrap();
        assert_confirmed(&result, sequence, false, false);
        assert!(outbox.pending().unwrap().is_none());
        assert_eq!(outbox.high_water().unwrap(), sequence);
        drop(outbox);
        outbox = ProducerOutbox::open(path, scope()).unwrap();
        assert_eq!(outbox.high_water().unwrap(), sequence);
        assert!(outbox.pending().unwrap().is_none());
    }
    assert_eq!(transport.calls(), 2);
}

#[tokio::test]
async fn missing_pending_and_wrong_mode_never_call_transport() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut outbox = ProducerOutbox::create(path, scope()).unwrap();
    let transport = Publisher::new(path, Ok(receipt(false)));
    assert!(matches!(outbox.publish_pending_observed(&transport).await,
        Err(PublishFailure::Refused(reason)) if reason == "outbox has no pending event"));
    assert!(matches!(
        outbox.retry_pending_observed(&transport).await,
        Err(PublishFailure::Refused(_))
    ));
    outbox.stage(event()).unwrap();
    let raw = fs::read(path.join(STATE)).unwrap();
    assert!(matches!(
        outbox.retry_pending_observed(&transport).await,
        Err(PublishFailure::Refused(_))
    ));
    assert_eq!(fs::read(path.join(STATE)).unwrap(), raw);
    assert!(!outbox.pending_attempted().unwrap());
    assert_eq!(transport.calls(), 0);
}

#[tokio::test]
async fn marker_persistence_failure_never_submits_and_latches_handle() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut outbox = ProducerOutbox::create(path, scope()).unwrap();
    outbox.stage(event()).unwrap();
    let original = fs::read(path.join(STATE)).unwrap();
    fs::write(path.join(STAGING), b"interrupted").unwrap();
    let transport = Publisher::new(path, Ok(receipt(false)));
    let failure = outbox
        .publish_pending_observed(&transport)
        .await
        .unwrap_err();
    assert!(matches!(
        &failure,
        PublishFailure::BeforePublishUncertain {
            phase: BeforePublishPhase::MarkAttempt,
            ..
        }
    ));
    assert!(outbox.pending_attempted().is_err());
    for retry in [false, true] {
        let result = if retry {
            outbox.retry_pending_observed(&transport).await
        } else {
            outbox.publish_pending_observed(&transport).await
        };
        assert!(matches!(
            result,
            Err(PublishFailure::BeforePublishUncertain {
                phase: BeforePublishPhase::PreviouslyPoisoned,
                ..
            })
        ));
    }
    assert_eq!(transport.calls(), 0);
    assert_eq!(fs::read(path.join(STATE)).unwrap(), original);
    drop(outbox);
    let mut recovered = ProducerOutbox::open(path, scope()).unwrap();
    assert!(!recovered.pending_attempted().unwrap());
    assert!(!path.join(STAGING).exists());
    assert_confirmed(
        &recovered
            .publish_pending_observed(&transport)
            .await
            .unwrap(),
        1,
        false,
        false,
    );
}

#[tokio::test]
async fn unconfirmed_receipt_keeps_same_payload_across_explicit_retry() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut outbox = ProducerOutbox::create(path, scope()).unwrap();
    outbox.stage(event()).unwrap();
    let payload = outbox.pending().unwrap().unwrap().payload().to_vec();
    let lost = Publisher::new(path, Err("lost receipt".into()));
    for retry in [false, true] {
        let result = if retry {
            outbox.retry_pending_observed(&lost).await
        } else {
            outbox.publish_pending_observed(&lost).await
        };
        assert_eq!(
            result.unwrap_err(),
            PublishFailure::PublishUnconfirmed {
                producer_sequence: 1,
                explicit_retry: retry,
                reason: "lost receipt".into(),
            }
        );
        assert!(outbox.pending_attempted().unwrap());
        assert_eq!(outbox.pending().unwrap().unwrap().payload(), payload);
        drop(outbox);
        outbox = ProducerOutbox::open(path, scope()).unwrap();
    }
    assert_eq!(lost.calls(), 2);
    assert!(matches!(
        outbox.publish_pending_observed(&lost).await,
        Err(PublishFailure::Refused(_))
    ));
    assert_eq!(lost.calls(), 2);
    let accepted = Publisher::new(path, Ok(receipt(true)));
    assert_confirmed(
        &outbox.retry_pending_observed(&accepted).await.unwrap(),
        1,
        true,
        true,
    );
    assert!(outbox.pending().unwrap().is_none());
}

#[tokio::test]
async fn invalid_transport_receipts_are_not_confirmed() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut outbox = ProducerOutbox::create(path, scope()).unwrap();
    outbox.stage(event()).unwrap();
    for (retry, invalid) in [
        (
            false,
            PublishReceipt {
                stream: "OTHER".into(),
                ..receipt(false)
            },
        ),
        (
            true,
            PublishReceipt {
                stream_sequence: 0,
                ..receipt(true)
            },
        ),
    ] {
        let transport = Publisher::new(path, Ok(invalid));
        let result = if retry {
            outbox.retry_pending_observed(&transport).await
        } else {
            outbox.publish_pending_observed(&transport).await
        };
        assert_eq!(
            result.unwrap_err(),
            PublishFailure::PublishUnconfirmed {
                producer_sequence: 1,
                explicit_retry: retry,
                reason: "durable publish acknowledgment mismatch".into(),
            }
        );
        assert_eq!(transport.calls(), 1);
        assert!(outbox.pending_attempted().unwrap());
    }
}

#[tokio::test]
async fn cleanup_failure_preserves_confirmed_receipt_and_forbids_further_use() {
    for retry in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        let mut outbox = ProducerOutbox::create(path, scope()).unwrap();
        outbox.stage(event()).unwrap();
        if retry {
            let lost = Publisher::new(path, Err("lost receipt".into()));
            outbox.publish_pending_observed(&lost).await.unwrap_err();
        }
        let mut transport = Publisher::new(path, Ok(receipt(retry)));
        transport.block_cleanup = true;
        let result = if retry {
            outbox.retry_pending_observed(&transport).await
        } else {
            outbox.publish_pending_observed(&transport).await
        };
        let failure = result.unwrap_err();
        let PublishFailure::ConfirmationPersistenceUncertain { confirmed, reason } = &failure
        else {
            panic!("expected confirmed receipt and uncertain cleanup");
        };
        assert_confirmed(confirmed, 1, retry, retry);
        assert_eq!(failure.to_string(), *reason);
        assert_eq!(transport.calls(), 1);
        assert!(outbox.high_water().is_err());
        assert!(outbox.pending().is_err());
        assert!(outbox.stage(event()).is_err());
        assert!(matches!(
            outbox.retry_pending_observed(&transport).await,
            Err(PublishFailure::BeforePublishUncertain {
                phase: BeforePublishPhase::PreviouslyPoisoned,
                ..
            })
        ));
        assert_eq!(transport.calls(), 1);
        drop(outbox);
        let mut recovered = ProducerOutbox::open(path, scope()).unwrap();
        // This fixture fails before rename, so the earlier committed marker survives.
        // A real failure after rename may instead reopen without pending.
        assert!(recovered.pending_attempted().unwrap());
        assert_eq!(recovered.high_water().unwrap(), 1);
        let accepted = Publisher::new(path, Ok(receipt(true)));
        assert_confirmed(
            &recovered.retry_pending_observed(&accepted).await.unwrap(),
            1,
            true,
            true,
        );
        assert!(recovered.pending().unwrap().is_none());
    }
}

#[tokio::test]
async fn cancellation_retains_attempt_marker_for_explicit_reconciliation() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut outbox = ProducerOutbox::create(path, scope()).unwrap();
    outbox.stage(event()).unwrap();
    let mut transport = Publisher::new(path, Ok(receipt(false)));
    transport.pending = true;
    {
        let mut future = Box::pin(outbox.publish_pending_observed(&transport));
        assert!(futures::poll!(&mut future).is_pending());
    }
    assert_eq!(transport.calls(), 1);
    assert!(outbox.pending_attempted().unwrap());
    drop(outbox);
    let mut recovered = ProducerOutbox::open(path, scope()).unwrap();
    assert!(matches!(
        recovered.publish_pending_observed(&transport).await,
        Err(PublishFailure::Refused(_))
    ));
    assert_eq!(transport.calls(), 1);
    let accepted = Publisher::new(path, Ok(receipt(true)));
    assert_confirmed(
        &recovered.retry_pending_observed(&accepted).await.unwrap(),
        1,
        true,
        true,
    );
}

#[tokio::test]
async fn legacy_wrapper_preserves_transport_error_and_attempt_gate() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut outbox = ProducerOutbox::create(path, scope()).unwrap();
    outbox.stage(event()).unwrap();
    let transport = Publisher::new(path, Err("legacy ambiguous".into()));
    assert_eq!(
        outbox.publish_pending(&transport).await.unwrap_err(),
        "legacy ambiguous"
    );
    assert_eq!(
        outbox.publish_pending(&transport).await.unwrap_err(),
        "outbox attempt state mismatch; explicit retry required after ambiguous attempt"
    );
    assert_eq!(transport.calls(), 1);
    let accepted = Publisher::new(path, Ok(receipt(true)));
    assert_eq!(
        outbox.retry_pending(&accepted).await.unwrap(),
        receipt(true)
    );
}

fn replace_state(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let state = path.join(STATE);
    let replacement = path.join("replacement");
    fs::write(&replacement, fs::read(&state).unwrap()).unwrap();
    fs::set_permissions(&replacement, fs::Permissions::from_mode(0o600)).unwrap();
    fs::rename(replacement, state).unwrap();
}

#[tokio::test]
async fn replaced_snapshot_refuses_first_and_explicit_retry_before_transport() {
    for retry in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        let mut outbox = ProducerOutbox::create(path, scope()).unwrap();
        outbox.stage(event()).unwrap();
        if retry {
            let lost = Publisher::new(path, Err("lost".into()));
            outbox.publish_pending_observed(&lost).await.unwrap_err();
        }
        replace_state(path);
        let raw = fs::read(path.join(STATE)).unwrap();
        assert!(outbox.pending().is_err());
        let transport = Publisher::new(path, Ok(receipt(false)));
        let result = if retry {
            outbox.retry_pending_observed(&transport).await
        } else {
            outbox.publish_pending_observed(&transport).await
        };
        assert!(matches!(
            result,
            Err(PublishFailure::BeforePublishUncertain {
                phase: BeforePublishPhase::ContinuityCheck,
                ..
            })
        ));
        assert!(outbox.poisoned);
        assert_eq!(transport.calls(), 0);
        assert_eq!(fs::read(path.join(STATE)).unwrap(), raw);
    }
}

#[tokio::test]
async fn recreated_lock_refuses_transport_and_preserves_pending_marker() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut outbox = ProducerOutbox::create(path, scope()).unwrap();
    outbox.stage(event()).unwrap();
    fs::remove_file(path.join(LOCK)).unwrap();
    let other = journal_files::lock(&path.join(LOCK), true).unwrap();
    let raw = fs::read(path.join(STATE)).unwrap();
    let transport = Publisher::new(path, Ok(receipt(false)));
    assert!(matches!(
        outbox.publish_pending_observed(&transport).await,
        Err(PublishFailure::BeforePublishUncertain {
            phase: BeforePublishPhase::ContinuityCheck,
            ..
        })
    ));
    assert_eq!(transport.calls(), 0);
    assert_eq!(fs::read(path.join(STATE)).unwrap(), raw);
    drop(outbox);
    assert!(ProducerOutbox::open(path, scope()).is_err());
    drop(other);
}

struct ReplacingPublisher<'a> {
    path: &'a Path,
    confirm: bool,
}

#[async_trait]
impl DurablePublisher for ReplacingPublisher<'_> {
    async fn publish(&self, _: &PreparedEvent) -> Result<PublishReceipt, String> {
        replace_state(self.path);
        if self.confirm {
            Ok(receipt(false))
        } else {
            Err("receipt lost".into())
        }
    }
}

#[tokio::test]
async fn replacement_after_transport_preserves_confirmation_or_ambiguous_result() {
    for confirm in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        let mut outbox = ProducerOutbox::create(path, scope()).unwrap();
        outbox.stage(event()).unwrap();
        let failure = outbox
            .publish_pending_observed(&ReplacingPublisher { path, confirm })
            .await
            .unwrap_err();
        if confirm {
            let PublishFailure::ConfirmationPersistenceUncertain { confirmed, .. } = failure else {
                panic!("confirmed receipt missing");
            };
            assert_confirmed(&confirmed, 1, false, false);
        } else {
            assert_eq!(
                failure,
                PublishFailure::PublishUnconfirmed {
                    producer_sequence: 1,
                    explicit_retry: false,
                    reason: "receipt lost".into()
                }
            );
        }
        assert!(outbox.poisoned);
        let snapshot: Snapshot =
            serde_json::from_slice(&fs::read(path.join(STATE)).unwrap()).unwrap();
        assert!(snapshot.pending.unwrap().attempted);
        let next = Publisher::new(path, Ok(receipt(true)));
        assert!(matches!(
            outbox.retry_pending_observed(&next).await,
            Err(PublishFailure::BeforePublishUncertain {
                phase: BeforePublishPhase::PreviouslyPoisoned,
                ..
            })
        ));
        assert_eq!(next.calls(), 0);
    }
}

#[test]
fn external_high_water_change_never_overwritten_by_stage() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut outbox = ProducerOutbox::create(path, scope()).unwrap();
    let state = path.join(STATE);
    let mut snapshot: Snapshot = serde_json::from_slice(&fs::read(&state).unwrap()).unwrap();
    snapshot.high_water = 7;
    let raw = serde_json::to_vec(&snapshot).unwrap();
    fs::write(&state, &raw).unwrap();
    assert!(outbox.high_water().is_err());
    assert!(outbox.stage(event()).is_err());
    assert!(outbox.poisoned);
    assert_eq!(fs::read(&state).unwrap(), raw);
}

#[tokio::test]
async fn retained_bytes_refresh_at_each_successful_outbox_boundary() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut outbox = ProducerOutbox::create(path, scope()).unwrap();
    assert_eq!(outbox.committed_bytes, fs::read(path.join(STATE)).unwrap());
    let initial = outbox.committed_bytes.clone();
    outbox.stage(event()).unwrap();
    assert_eq!(outbox.committed_bytes, fs::read(path.join(STATE)).unwrap());
    assert_ne!(outbox.committed_bytes, initial);
    let staged = outbox.committed_bytes.clone();
    let lost = Publisher::new(path, Err("lost".into()));
    outbox.publish_pending_observed(&lost).await.unwrap_err();
    let attempted = outbox.committed_bytes.clone();
    assert_ne!(staged, attempted);
    assert_eq!(attempted, fs::read(path.join(STATE)).unwrap());
    drop(outbox);
    let mut outbox = ProducerOutbox::open(path, scope()).unwrap();
    assert_eq!(outbox.committed_bytes, attempted);
    let accepted = Publisher::new(path, Ok(receipt(true)));
    outbox.retry_pending_observed(&accepted).await.unwrap();
    assert_ne!(outbox.committed_bytes, attempted);
    assert_eq!(outbox.committed_bytes, fs::read(path.join(STATE)).unwrap());
    assert!(outbox.pending().unwrap().is_none());
}

#[tokio::test]
async fn failed_cleanup_keeps_last_committed_byte_image_without_reserializing() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut outbox = ProducerOutbox::create(path, scope()).unwrap();
    outbox.stage(event()).unwrap();
    let lost = Publisher::new(path, Err("lost".into()));
    outbox.publish_pending_observed(&lost).await.unwrap_err();
    let attempted = outbox.committed_bytes.clone();
    let mut accepted = Publisher::new(path, Ok(receipt(true)));
    accepted.block_cleanup = true;
    assert!(matches!(
        outbox.retry_pending_observed(&accepted).await,
        Err(PublishFailure::ConfirmationPersistenceUncertain { .. }),
    ));
    assert_eq!(outbox.committed_bytes, attempted);
    assert!(outbox.high_water().is_err());
    assert!(outbox.poisoned);
}
