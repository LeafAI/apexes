use super::{
    tests::{event, scope},
    *,
};
use async_trait::async_trait;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Lost;
#[async_trait]
impl DurablePublisher for Lost {
    async fn publish(&self, _: &PreparedEvent) -> Result<PublishReceipt, String> {
        Err("no valid receipt".into())
    }
}

async fn attempted(path: &Path) -> ProducerOutbox {
    let mut o = ProducerOutbox::create(path, scope()).unwrap();
    o.stage(event()).unwrap();
    assert!(o.publish_pending(&Lost).await.is_err());
    o
}

#[tokio::test]
async fn refuses_unattempted_absent_and_zero_without_lookup() {
    let root = tempfile::tempdir().unwrap();
    let mut o = ProducerOutbox::create(root.path(), scope()).unwrap();
    let calls = AtomicUsize::new(0);
    let lookup = |_: DurableScope, _: PreparedEvent, _: u64| {
        calls.fetch_add(1, Ordering::SeqCst);
        async { Ok(()) }
    };
    assert!(matches!(
        o.reconcile_with(1, lookup).await,
        Err(ReconcileFailure::Refused(_))
    ));
    o.stage(event()).unwrap();
    assert!(matches!(
        o.reconcile_with(1, lookup).await,
        Err(ReconcileFailure::Refused(_))
    ));
    assert!(o.publish_pending(&Lost).await.is_err());
    assert!(matches!(
        o.reconcile_with(0, lookup).await,
        Err(ReconcileFailure::Refused(_))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(o.pending_attempted().unwrap());
}

#[tokio::test]
async fn failed_observation_preserves_exact_attempt_for_later_explicit_reconciliation() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut o = attempted(path).await;
    let snapshot = fs::read(path.join(STATE)).unwrap();
    let expected = o.pending().unwrap().unwrap().payload().to_vec();
    let result = o
        .reconcile_with(7, |s, p, sequence| async move {
            assert_eq!(s, scope());
            assert_eq!(sequence, 7);
            assert_eq!(p.payload(), expected);
            Err("not retained".into())
        })
        .await;
    assert_eq!(
        result,
        Err(ReconcileFailure::Unverified("not retained".into()))
    );
    assert_eq!(fs::read(path.join(STATE)).unwrap(), snapshot);
    drop(o);
    let mut o = ProducerOutbox::open(path, scope()).unwrap();
    let confirmed = o
        .reconcile_with(8, |_, p, _| async move {
            assert_eq!(p.message_id(), "v1:feed-1:1");
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(
        confirmed,
        RetainedPublication {
            producer_sequence: 1,
            stream: "MARKET".into(),
            stream_sequence: 8,
            message_id: "v1:feed-1:1".into(),
        }
    );
    assert!(o.pending().unwrap().is_none());
    drop(o);
    let mut o = ProducerOutbox::open(path, scope()).unwrap();
    assert_eq!(o.high_water().unwrap(), 1);
    assert_eq!(o.stage(event()).unwrap(), 2);
}

#[tokio::test]
async fn cancellation_during_observation_does_not_clear_attempt() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut o = attempted(path).await;
    let before = fs::read(path.join(STATE)).unwrap();
    let result = tokio::time::timeout(
        std::time::Duration::from_millis(20),
        o.reconcile_with(2, |_, _, _| std::future::pending()),
    )
    .await;
    assert!(result.is_err());
    assert_eq!(fs::read(path.join(STATE)).unwrap(), before);
    assert!(o.pending_attempted().unwrap());
}

#[tokio::test]
async fn cleanup_failure_preserves_observation_and_latches_handle() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut o = attempted(path).await;
    let before = fs::read(path.join(STATE)).unwrap();
    let result = o
        .reconcile_with(42, |_, _, _| async {
            fs::write(path.join(STAGING), b"uncommitted").unwrap();
            Ok(())
        })
        .await;
    assert!(
        matches!(result, Err(ReconcileFailure::CleanupUncertain { observed, .. })
        if observed.stream_sequence == 42 && observed.producer_sequence == 1)
    );
    assert!(o.pending().is_err());
    assert!(o.retry_pending(&Lost).await.is_err());
    assert_eq!(fs::read(path.join(STATE)).unwrap(), before);
    drop(o);
    let o = ProducerOutbox::open(path, scope()).unwrap();
    assert!(o.pending_attempted().unwrap());
}

#[tokio::test]
async fn replaced_snapshot_after_observation_cannot_be_cleared() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let mut o = attempted(path).await;
    let original = fs::read(path.join(STATE)).unwrap();
    let result = o
        .reconcile_with(9, |_, _, _| async {
            fs::rename(path.join(STATE), path.join("original")).unwrap();
            fs::write(path.join(STATE), &original).unwrap();
            Ok(())
        })
        .await;
    assert!(matches!(
        result,
        Err(ReconcileFailure::CleanupUncertain { .. })
    ));
    assert!(o.pending().is_err());
    assert_eq!(fs::read(path.join(STATE)).unwrap(), original);
}
