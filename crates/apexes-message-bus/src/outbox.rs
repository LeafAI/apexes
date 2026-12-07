//! Single-slot Unix-local durable producer outbox. No automatic retry.
use crate::durable::{DurablePublisher, DurableScope, PreparedEvent, PublishReceipt};
use crate::journal_files::{self, JournalLock, SnapshotStamp};
use apexes_core::MarketEvent;
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};

const LOCK: &str = ".producer.lock";
const STATE: &str = "producer.json";
const STAGING: &str = ".producer.tmp";
const MAX_BYTES: u64 = 2 * 1024 * 1024;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Pending {
    payload: Vec<u8>,
    attempted: bool,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    version: u8,
    scope: String,
    high_water: u64,
    pending: Option<Pending>,
}

impl Snapshot {
    fn prepared(&self, scope: &DurableScope) -> Result<Option<PreparedEvent>, String> {
        if self.version != 1 || self.scope != scope.identity()? {
            return Err("outbox scope or version mismatch".into());
        }
        self.pending
            .as_ref()
            .map(|pending| {
                let (sequence, event) = scope.decode(
                    &scope.subject(),
                    &scope.message_id(self.high_water),
                    &pending.payload,
                )?;
                if sequence != self.high_water {
                    return Err("outbox pending sequence mismatch".into());
                }
                let prepared = scope.prepare(sequence, event)?;
                if prepared.payload() != pending.payload.as_slice() {
                    return Err("outbox retry payload mismatch".into());
                }
                Ok(prepared)
            })
            .transpose()
    }
}

fn sync_directory(path: &Path) -> Result<(), String> {
    File::open(path)
        .and_then(|f| f.sync_all())
        .map_err(|e| format!("sync outbox directory: {e}"))
}

fn persist_checked(
    path: &Path,
    snapshot: &Snapshot,
    before_rename: impl FnOnce() -> Result<(), String>,
) -> Result<(SnapshotStamp, Vec<u8>), String> {
    let bytes = serde_json::to_vec(snapshot).map_err(|_| "encode outbox state")?;
    if bytes.len() as u64 > MAX_BYTES {
        return Err("outbox state exceeds byte limit".into());
    }
    let staging = path.join(STAGING);
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&staging)
        .map_err(|e| format!("create outbox staging: {e}"))?;
    file.write_all(&bytes)
        .and_then(|()| file.sync_all())
        .map_err(|e| format!("write outbox staging: {e}"))?;
    drop(file);
    before_rename()?;
    fs::rename(staging, path.join(STATE)).map_err(|e| format!("commit outbox state: {e}"))?;
    sync_directory(path)?;
    let (committed, stamp) = journal_files::read_stamped_snapshot(&path.join(STATE), MAX_BYTES)?;
    if committed != bytes {
        return Err("journal committed snapshot differs from expected bytes".into());
    }
    Ok((stamp, bytes))
}

fn lock(path: &Path, create: bool) -> Result<JournalLock, String> {
    if !path.is_absolute() || !path.is_dir() {
        return Err("outbox requires an existing absolute private directory".into());
    }
    journal_files::lock(&path.join(LOCK), create)
}

/// Local producer coordinates and the validated transport receipt.
/// The sequence is scoped to this outbox's durable producer identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfirmedPublish {
    pub producer_sequence: u64,
    pub explicit_retry: bool,
    pub receipt: PublishReceipt,
}

/// No new publication was initiated during this call. Previous attempts
/// may still have reached the broker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BeforePublishPhase {
    /// An earlier persistence failure already latched the journal.
    PreviouslyPoisoned,
    /// Durably marking the first attempt failed before transport submission.
    MarkAttempt,
    /// The retained snapshot or lock no longer matches the opened journal.
    ContinuityCheck,
}

/// Distinguish the local journal boundary from transport confirmation.
/// A validated receipt is not independent evidence of payload equality,
/// broker retention, or an external strategy effect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublishFailure {
    /// The requested submission mode or pending payload was refused.
    Refused(String),
    /// No transport call in this invocation; reopen before further use.
    BeforePublishUncertain {
        phase: BeforePublishPhase,
        reason: String,
    },
    /// The attempted marker is durable; no valid receipt was returned.
    /// The broker may have accepted the event.
    PublishUnconfirmed {
        producer_sequence: u64,
        explicit_retry: bool,
        reason: String,
    },
    /// Transport returned a validated receipt, but clearing the pending
    /// state failed. Preserve the receipt and reconcile before any retry.
    ConfirmationPersistenceUncertain {
        confirmed: ConfirmedPublish,
        reason: String,
    },
}

impl std::fmt::Display for PublishFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let reason = match self {
            Self::Refused(reason)
            | Self::BeforePublishUncertain { reason, .. }
            | Self::PublishUnconfirmed { reason, .. }
            | Self::ConfirmationPersistenceUncertain { reason, .. } => reason,
        };
        f.write_str(reason)
    }
}

impl std::error::Error for PublishFailure {}

/// Exact pending bytes observed at one explicitly selected broker stream
/// sequence. This is not a publish receipt, deduplication result, proof of
/// uniqueness, future retention, consumption, or application effects.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetainedPublication {
    pub producer_sequence: u64,
    pub stream: String,
    pub stream_sequence: u64,
    pub message_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReconcileFailure {
    /// No reconciliation was attempted; the requested local state or selection
    /// was invalid, or the opened journal no longer has continuity.
    Refused(String),
    /// The selected broker message could not be verified. No publish was sent
    /// and no pending bytes were cleared by this call.
    Unverified(String),
    /// Exact retained bytes were observed, but the durable cleanup outcome is
    /// uncertain. Reopen the original journal before deciding on further work.
    CleanupUncertain {
        observed: RetainedPublication,
        reason: String,
    },
}

impl std::fmt::Display for ReconcileFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let reason = match self {
            Self::Refused(reason)
            | Self::Unverified(reason)
            | Self::CleanupUncertain { reason, .. } => reason,
        };
        f.write_str(reason)
    }
}

impl std::error::Error for ReconcileFailure {}

/// Exclusive local producer state. The directory must be private, on a
/// filesystem supporting atomic rename, file and directory fsync, and OS locks.
/// Never copy/roll back state, delete the lock, or reuse the producer namespace
/// in another outbox. Losing state requires a new producer identity.
/// File operations are synchronous; no network retry or background task.
pub struct ProducerOutbox {
    directory: PathBuf,
    lock: JournalLock,
    stamp: SnapshotStamp,
    committed_bytes: Vec<u8>,
    scope: DurableScope,
    state: Snapshot,
    poisoned: bool,
}

impl ProducerOutbox {
    /// Initialize a NEW producer in an empty directory. Does not overwrite
    /// prior state. Use `open` for recovery, never create on missing state.
    pub fn create(directory: &Path, scope: DurableScope) -> Result<Self, String> {
        let file = lock(directory, true)?;
        for entry in fs::read_dir(directory).map_err(|e| format!("read outbox directory: {e}"))? {
            if entry
                .map_err(|e| format!("read outbox entry: {e}"))?
                .file_name()
                != LOCK
            {
                return Err("new outbox directory is not empty".into());
            }
        }
        let state = Snapshot {
            version: 1,
            scope: scope.identity()?,
            high_water: 0,
            pending: None,
        };
        let (stamp, bytes) = persist_checked(directory, &state, || {
            file.verify(&directory.join(LOCK))?;
            match fs::symlink_metadata(directory.join(STATE)) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                _ => Err("new journal state appeared before commit".into()),
            }
        })?;
        file.verify(&directory.join(LOCK))?;
        stamp.verify_bytes(&directory.join(STATE), MAX_BYTES, &bytes)?;
        Ok(Self {
            directory: directory.into(),
            lock: file,
            stamp,
            committed_bytes: bytes,
            scope,
            state,
            poisoned: false,
        })
    }

    /// Recover only a valid committed snapshot under the existing lock.
    /// Staging never authorizes publication and may be discarded after the
    /// committed snapshot is validated and the directory synced.
    pub fn open(directory: &Path, scope: DurableScope) -> Result<Self, String> {
        let file = lock(directory, false)?;
        let (bytes, stamp) =
            journal_files::read_stamped_snapshot(&directory.join(STATE), MAX_BYTES)?;
        let state: Snapshot = serde_json::from_slice(&bytes).map_err(|_| "invalid outbox state")?;
        if serde_json::to_vec(&state).map_err(|_| "encode outbox state")? != bytes {
            return Err("noncanonical outbox state".into());
        }
        let _ = state.prepared(&scope)?;
        sync_directory(directory)?;
        match fs::remove_file(directory.join(STAGING)) {
            Ok(()) => sync_directory(directory)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(format!("remove uncommitted outbox staging: {e}")),
        }
        file.verify(&directory.join(LOCK))?;
        stamp.verify_bytes(&directory.join(STATE), MAX_BYTES, &bytes)?;
        Ok(Self {
            directory: directory.into(),
            lock: file,
            stamp,
            committed_bytes: bytes,
            scope,
            state,
            poisoned: false,
        })
    }

    fn check(&self) -> Result<(), String> {
        if self.poisoned {
            return Err("outbox persistence outcome uncertain; reopen before use".into());
        }
        Ok(())
    }

    fn verify_continuity(&mut self) -> Result<(), String> {
        let result = self.check_read();
        if result.is_err() {
            self.poisoned = true;
        }
        result
    }

    fn check_read(&self) -> Result<(), String> {
        self.check()?;
        self.lock.verify(&self.directory.join(LOCK))?;
        self.stamp.verify_bytes(
            &self.directory.join(STATE),
            MAX_BYTES,
            &self.committed_bytes,
        )?;
        self.lock.verify(&self.directory.join(LOCK))
    }

    fn commit(&mut self, state: Snapshot) -> Result<(), String> {
        self.verify_continuity()?;
        let _ = state.prepared(&self.scope)?;
        let stamp = persist_checked(&self.directory, &state, || self.check_read()).and_then(
            |(stamp, bytes)| {
                self.lock.verify(&self.directory.join(LOCK))?;
                stamp.verify_bytes(&self.directory.join(STATE), MAX_BYTES, &bytes)?;
                Ok((stamp, bytes))
            },
        );
        match stamp {
            Ok((stamp, bytes)) => {
                self.stamp = stamp;
                self.committed_bytes = bytes;
            }
            Err(error) => {
                self.poisoned = true;
                return Err(error);
            }
        }
        self.state = state;
        Ok(())
    }

    /// Allocate the next producer sequence and durably retain exact bytes
    /// before any transport call. Backpressure: only one pending event.
    pub fn stage(&mut self, event: MarketEvent) -> Result<u64, String> {
        self.check()?;
        if self.state.pending.is_some() {
            return Err("outbox already has a pending event".into());
        }
        let sequence = self
            .state
            .high_water
            .checked_add(1)
            .ok_or("producer sequence exhausted")?;
        let prepared = self.scope.prepare(sequence, event)?;
        let mut next = self.state.clone();
        next.high_water = sequence;
        next.pending = Some(Pending {
            payload: prepared.payload().to_vec(),
            attempted: false,
        });
        self.commit(next)?;
        Ok(sequence)
    }

    pub fn scope(&self) -> &DurableScope {
        &self.scope
    }

    pub fn high_water(&self) -> Result<u64, String> {
        self.check_read()?;
        Ok(self.state.high_water)
    }

    /// Inspect the exact pending payload; submit only through the outbox.
    pub fn pending(&self) -> Result<Option<PreparedEvent>, String> {
        self.check_read()?;
        self.state.prepared(&self.scope)
    }

    /// True means submission may have occurred, even if no receipt returned.
    pub fn pending_attempted(&self) -> Result<bool, String> {
        self.check_read()?;
        Ok(self.state.pending.as_ref().is_some_and(|p| p.attempted))
    }

    /// First submission only. Persist the ambiguous-attempt marker before
    /// network I/O. Cancellation, transport error and crash leave it pending.
    pub async fn publish_pending(
        &mut self,
        transport: &dyn DurablePublisher,
    ) -> Result<PublishReceipt, String> {
        self.publish_pending_observed(transport)
            .await
            .map(|confirmed| confirmed.receipt)
            .map_err(|failure| failure.to_string())
    }

    /// Explicit operator/caller decision to retry the same immutable bytes
    /// after an ambiguous attempt. May duplicate beyond broker dedup window;
    /// caller must reconcile the prior outcome and ensure idempotent consumers.
    /// No attempt to infer the dedup window or guarantee exactly-once.
    pub async fn retry_pending(
        &mut self,
        transport: &dyn DurablePublisher,
    ) -> Result<PublishReceipt, String> {
        self.retry_pending_observed(transport)
            .await
            .map(|confirmed| confirmed.receipt)
            .map_err(|failure| failure.to_string())
    }

    /// First submission only, retaining the distinct local and transport
    /// outcomes. No automatic retry, including after a confirmed receipt
    /// whose local cleanup could not be acknowledged.
    pub async fn publish_pending_observed(
        &mut self,
        transport: &dyn DurablePublisher,
    ) -> Result<ConfirmedPublish, PublishFailure> {
        self.send(transport, false).await
    }

    /// Explicit retry of the same retained payload. The caller must
    /// reconcile prior attempts before making this decision.
    pub async fn retry_pending_observed(
        &mut self,
        transport: &dyn DurablePublisher,
    ) -> Result<ConfirmedPublish, PublishFailure> {
        self.send(transport, true).await
    }

    /// Explicit, read-only broker reconciliation of an attempted publication.
    /// The operator supplies the **broker stream sequence**, not the producer
    /// sequence. Only an exact selected message can clear the retained pending
    /// bytes. No publish, retry, scan, or consumer ACK is performed. A missing
    /// message is not evidence that the earlier attempt failed.
    ///
    /// The caller must independently establish the correct broker account,
    /// original stream and producer identity. The observation is point-in-time,
    /// not proof of historical uniqueness or future availability.
    pub async fn reconcile_pending_retained(
        &mut self,
        transport: &crate::jetstream::JetStreamPublisher,
        stream_sequence: u64,
    ) -> Result<RetainedPublication, ReconcileFailure> {
        self.reconcile_with(stream_sequence, |scope, prepared, sequence| async move {
            transport.verify_retained(&scope, &prepared, sequence).await
        })
        .await
    }

    // The verification callback is private so a public caller cannot forge a
    // successful observation. Own the immutable selection across the await.
    async fn reconcile_with<F, Fut>(
        &mut self,
        stream_sequence: u64,
        verify: F,
    ) -> Result<RetainedPublication, ReconcileFailure>
    where
        F: FnOnce(DurableScope, PreparedEvent, u64) -> Fut,
        Fut: std::future::Future<Output = Result<(), String>>,
    {
        self.verify_continuity()
            .map_err(ReconcileFailure::Refused)?;
        if stream_sequence == 0 {
            return Err(ReconcileFailure::Refused(
                "broker stream sequence must be positive".into(),
            ));
        }
        let prepared = self
            .state
            .prepared(&self.scope)
            .map_err(ReconcileFailure::Refused)?
            .ok_or_else(|| ReconcileFailure::Refused("outbox has no pending event".into()))?;
        if !self.state.pending.as_ref().is_some_and(|p| p.attempted) {
            return Err(ReconcileFailure::Refused(
                "outbox pending event has not been attempted".into(),
            ));
        }
        let observed = RetainedPublication {
            producer_sequence: self.state.high_water,
            stream: prepared.expected_stream().into(),
            stream_sequence,
            message_id: prepared.message_id(),
        };
        if let Err(reason) = verify(self.scope.clone(), prepared, stream_sequence).await {
            // Detect concurrent on-disk replacement even on an unsuccessful read.
            let _ = self.verify_continuity();
            return Err(ReconcileFailure::Unverified(reason));
        }
        let mut next = self.state.clone();
        next.pending = None;
        // commit rechecks the same lock, inode and bytes before persisting.
        if let Err(reason) = self.commit(next) {
            self.poisoned = true;
            return Err(ReconcileFailure::CleanupUncertain { observed, reason });
        }
        Ok(observed)
    }

    async fn send(
        &mut self,
        transport: &dyn DurablePublisher,
        retry: bool,
    ) -> Result<ConfirmedPublish, PublishFailure> {
        self.check()
            .map_err(|reason| PublishFailure::BeforePublishUncertain {
                phase: BeforePublishPhase::PreviouslyPoisoned,
                reason,
            })?;
        self.verify_continuity()
            .map_err(|reason| PublishFailure::BeforePublishUncertain {
                phase: BeforePublishPhase::ContinuityCheck,
                reason,
            })?;
        let prepared = self
            .state
            .prepared(&self.scope)
            .map_err(PublishFailure::Refused)?
            .ok_or_else(|| PublishFailure::Refused("outbox has no pending event".into()))?;
        if self.state.pending.as_ref().is_some_and(|p| p.attempted) != retry {
            return Err(PublishFailure::Refused(
                "outbox attempt state mismatch; explicit retry required after ambiguous attempt"
                    .into(),
            ));
        }
        let producer_sequence = self.state.high_water;
        if !retry {
            let mut next = self.state.clone();
            if let Some(pending) = &mut next.pending {
                pending.attempted = true;
            }
            self.commit(next).map_err(|reason| {
                if self.poisoned {
                    PublishFailure::BeforePublishUncertain {
                        phase: BeforePublishPhase::MarkAttempt,
                        reason,
                    }
                } else {
                    PublishFailure::Refused(reason)
                }
            })?;
        }
        let receipt = match prepared.publish(transport).await {
            Ok(receipt) => receipt,
            Err(reason) => {
                // No valid receipt: preserve the original transport outcome,
                // but latch observed local changes before any future retry.
                let _ = self.verify_continuity();
                return Err(PublishFailure::PublishUnconfirmed {
                    producer_sequence,
                    explicit_retry: retry,
                    reason,
                });
            }
        };
        let confirmed = ConfirmedPublish {
            producer_sequence,
            explicit_retry: retry,
            receipt,
        };
        let mut next = self.state.clone();
        next.pending = None;
        if let Err(reason) = self.commit(next) {
            // Even a refusal before persistence must stop use of this
            // handle once a transport receipt exists but cleanup failed.
            self.poisoned = true;
            return Err(PublishFailure::ConfirmationPersistenceUncertain { confirmed, reason });
        }
        Ok(confirmed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{TradeEvent, Venue};
    use async_trait::async_trait;
    use rust_decimal_macros::dec;
    use std::sync::atomic::{AtomicUsize, Ordering};

    pub(super) fn scope() -> DurableScope {
        DurableScope::new(
            "MARKET".into(),
            "feed-1".into(),
            Venue::Binance,
            "BTCUSDT".into(),
        )
        .unwrap()
    }

    pub(super) fn event() -> MarketEvent {
        MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            price: dec!(123.45),
            quantity: dec!(0.001),
            side: None,
            trade_id: Some("trade-1".into()),
            timestamp: chrono::DateTime::from_timestamp(1700000000, 0).unwrap(),
        })
    }

    struct Transport {
        result: Result<PublishReceipt, String>,
        calls: AtomicUsize,
    }

    #[async_trait]
    impl DurablePublisher for Transport {
        async fn publish(&self, event: &PreparedEvent) -> Result<PublishReceipt, String> {
            assert_eq!(event.message_id(), "v1:feed-1:1");
            assert_eq!(
                event.payload(),
                include_bytes!("../tests/fixtures/durable-trade-v1.json")
            );
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.result.clone()
        }
    }

    #[tokio::test]
    async fn exact_recovery_ambiguous_attempt_and_monotonic_sequence() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        assert!(ProducerOutbox::open(path, scope()).is_err());
        let mut outbox = ProducerOutbox::create(path, scope()).unwrap();
        assert!(ProducerOutbox::create(path, scope()).is_err());
        assert!(ProducerOutbox::open(path, scope()).is_err());
        assert_eq!(outbox.stage(event()).unwrap(), 1);
        assert!(outbox.stage(event()).is_err());
        drop(outbox);
        let mut outbox = ProducerOutbox::open(path, scope()).unwrap();
        assert!(!outbox.pending_attempted().unwrap());
        assert_eq!(
            outbox.pending().unwrap().unwrap().payload(),
            include_bytes!("../tests/fixtures/durable-trade-v1.json")
        );
        let lost = Transport {
            result: Err("ambiguous transport failure".into()),
            calls: AtomicUsize::new(0),
        };
        assert!(outbox.retry_pending(&lost).await.is_err());
        assert_eq!(lost.calls.load(Ordering::SeqCst), 0);
        assert!(outbox.publish_pending(&lost).await.is_err());
        assert_eq!(lost.calls.load(Ordering::SeqCst), 1);
        drop(outbox);
        let mut outbox = ProducerOutbox::open(path, scope()).unwrap();
        assert!(outbox.pending_attempted().unwrap());
        assert!(outbox.publish_pending(&lost).await.is_err());
        assert_eq!(lost.calls.load(Ordering::SeqCst), 1);
        let invalid = Transport {
            result: Ok(PublishReceipt {
                stream: "OTHER".into(),
                stream_sequence: 1,
                duplicate: false,
            }),
            calls: AtomicUsize::new(0),
        };
        assert!(outbox.retry_pending(&invalid).await.is_err());
        assert!(outbox.pending_attempted().unwrap());
        let accepted = Transport {
            result: Ok(PublishReceipt {
                stream: "MARKET".into(),
                stream_sequence: 1,
                duplicate: true,
            }),
            calls: AtomicUsize::new(0),
        };
        assert!(outbox.retry_pending(&accepted).await.unwrap().duplicate);
        assert!(outbox.pending().unwrap().is_none());
        drop(outbox);
        let mut outbox = ProducerOutbox::open(path, scope()).unwrap();
        assert_eq!(outbox.high_water().unwrap(), 1);
        assert!(outbox.pending().unwrap().is_none());
        assert_eq!(outbox.stage(event()).unwrap(), 2);
    }

    #[test]
    fn unsafe_committed_snapshot_preserves_staging() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        drop(ProducerOutbox::create(path, scope()).unwrap());
        let state = path.join(STATE);
        let original = path.join("original");
        fs::rename(&state, &original).unwrap();
        std::os::unix::fs::symlink(&original, &state).unwrap();
        fs::write(path.join(STAGING), b"uncommitted").unwrap();
        assert!(ProducerOutbox::open(path, scope()).is_err());
        assert!(path.join(STAGING).exists());
        fs::remove_file(&state).unwrap();
        fs::rename(&original, &state).unwrap();
        assert!(ProducerOutbox::open(path, scope()).is_ok());
        assert!(!path.join(STAGING).exists());
    }

    #[test]
    fn rejects_wrong_scope_missing_or_damaged_state_and_discards_staging() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        let mut outbox = ProducerOutbox::create(path, scope()).unwrap();
        outbox.stage(event()).unwrap();
        drop(outbox);
        fs::write(path.join(STAGING), b"uncommitted").unwrap();
        let wrong = DurableScope::new(
            "MARKET".into(),
            "feed-1".into(),
            Venue::Sse,
            "BTCUSDT".into(),
        )
        .unwrap();
        assert!(ProducerOutbox::open(path, wrong).is_err());
        assert!(path.join(STAGING).exists());
        let outbox = ProducerOutbox::open(path, scope()).unwrap();
        assert!(!path.join(STAGING).exists());
        assert_eq!(outbox.high_water().unwrap(), 1);
        drop(outbox);
        fs::write(path.join(STATE), b"{}").unwrap();
        assert!(ProducerOutbox::open(path, scope()).is_err());
        fs::remove_file(path.join(STATE)).unwrap();
        assert!(ProducerOutbox::open(path, scope()).is_err());
        assert!(ProducerOutbox::create(path, scope()).is_err());
    }

    #[test]
    fn failed_commit_poisoned_until_reopen() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        let mut outbox = ProducerOutbox::create(path, scope()).unwrap();
        fs::write(path.join(STAGING), b"uncommitted").unwrap();
        assert!(outbox.stage(event()).is_err());
        assert!(outbox.high_water().is_err());
        assert!(outbox.pending().is_err());
        assert!(outbox.stage(event()).is_err());
        drop(outbox);
        let mut outbox = ProducerOutbox::open(path, scope()).unwrap();
        assert_eq!(outbox.high_water().unwrap(), 0);
        assert_eq!(outbox.stage(event()).unwrap(), 1);
    }
}

#[cfg(test)]
#[path = "outbox/observed_tests.rs"]
mod observed_tests;

#[cfg(test)]
#[path = "outbox/retained_tests.rs"]
mod retained_tests;
