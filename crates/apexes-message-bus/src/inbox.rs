//! Bounded Unix-local idempotent receipt journal. The durable application
//! effect provided here is the retained event itself, not arbitrary effects.
use crate::journal_files::{self, JournalLock, SnapshotStamp};
use crate::{
    durable::DurableScope,
    jetstream_consumer::{
        AckFailure, AckProgress, Delivery, JetStreamConsumer, RetainedPrefixRow,
        validate_policy_sha256,
    },
};
use apexes_core::MarketEvent;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};

const LOCK: &str = ".consumer.lock";
const STATE: &str = "consumer.json";
const STAGING: &str = ".consumer.tmp";
const MAX_BYTES: u64 = 8 * 1024 * 1024;
const MAX_EVENTS: usize = 1024;

/// Independently retained checkpoint of an exact committed prefix. The
/// count is a lower bound, not the total required journal length.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrefixCheckpoint {
    pub count: u16,
    pub sha256: String,
}

impl PrefixCheckpoint {
    pub fn validate(&self) -> Result<(), String> {
        if !(1..=MAX_EVENTS as u16).contains(&self.count) {
            return Err("invalid inbox checkpoint count".into());
        }
        validate_policy_sha256(&self.sha256).map_err(|_| "invalid inbox checkpoint SHA-256".into())
    }
}

/// Read-only local observation; no staging cleanup, broker request or ACK.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PrefixObservation {
    pub checkpoint: PrefixCheckpoint,
    pub committed_high_water: u64,
    pub staging_present: bool,
}

/// Read-only receipt of a stable broker observation and exact local
/// prefix comparison. It is not an ACK, cleanup or restart capability.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AckFloorObservation {
    pub policy_sha256: String,
    pub checkpoint: PrefixCheckpoint,
    pub committed_high_water: u64,
    pub staging_present: bool,
    pub progress: AckProgress,
    pub retained_producer_sequence: Option<u64>,
    pub retained_payload_sha256: Option<String>,
    pub retained_floor_bytes_match: bool,
    pub floor_within_independent_checkpoint: bool,
}

/// Exact retained prefix evidence, independently selected on disk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RetainedPrefixObservation {
    pub policy_sha256: String,
    pub checkpoint: PrefixCheckpoint,
    pub committed_high_water: u64,
    pub staging_present: bool,
    pub progress: AckProgress,
    pub rows: Vec<RetainedPrefixRow>,
    pub ack_floor_mapped_producer_sequence: Option<u64>,
}

/// Holds the existing cooperating local journal lock during the audit,
/// without exposing mutation or staging cleanup methods.
pub struct AckFloorAudit {
    inbox: ConsumerInbox,
    checkpoint: PrefixCheckpoint,
}

impl AckFloorAudit {
    pub fn open(
        directory: &Path,
        scope: DurableScope,
        durable: String,
        policy_sha256: &str,
        checkpoint: &PrefixCheckpoint,
    ) -> Result<Self, String> {
        let inbox = ConsumerInbox::read_selected(
            directory,
            scope,
            durable,
            Some(policy_sha256),
            Some(checkpoint),
        )?;
        Ok(Self {
            inbox,
            checkpoint: checkpoint.clone(),
        })
    }

    /// Consume a read-only audit and pinned consumer. Scan only the
    /// independently selected prefix, never the unselected local suffix.
    pub async fn observe_retained_prefix(
        self,
        mut consumer: JetStreamConsumer,
    ) -> Result<RetainedPrefixObservation, String> {
        let mut inbox = self.inbox;
        inbox.verify_consumer(&consumer)?;
        inbox.verify_continuity()?;
        let stage = staging_present(&inbox.directory)?;
        let high_water = inbox.high_water()?;
        let (progress, rows) = consumer
            .read_retained_prefix(&inbox.state.payloads[..usize::from(self.checkpoint.count)])
            .await?;
        if stage != staging_present(&inbox.directory)? {
            return Err("inbox staging presence changed during retained prefix audit".into());
        }
        if inbox.prefix_checkpoint(self.checkpoint.count)? != self.checkpoint {
            return Err("independently selected inbox checkpoint differs".into());
        }
        // No mapping is asserted for zero or a floor outside the exact
        // observed rows; stream and producer sequences are not equivalent.
        let mapped = rows
            .iter()
            .find(|row| row.stream_sequence == progress.ack_floor_stream_sequence)
            .map(|row| row.producer_sequence);
        Ok(RetainedPrefixObservation {
            policy_sha256: inbox
                .state
                .policy_sha256
                .clone()
                .ok_or("pinned inbox policy required")?,
            checkpoint: self.checkpoint,
            committed_high_water: high_water,
            staging_present: stage,
            progress,
            rows,
            ack_floor_mapped_producer_sequence: mapped,
        })
    }

    pub async fn observe(
        self,
        mut consumer: JetStreamConsumer,
    ) -> Result<AckFloorObservation, String> {
        let mut inbox = self.inbox;
        inbox.verify_consumer(&consumer)?;
        inbox.verify_continuity()?;
        let staging_present = staging_present(&inbox.directory)?;
        let readback = consumer.read_ack_floor().await?;
        let high_water = inbox.high_water()?;
        let (producer, payload_sha256, within) = match readback.retained {
            Some(message) => {
                let index = message
                    .producer_sequence
                    .checked_sub(1)
                    .ok_or("invalid ACK floor producer sequence")?;
                if index >= high_water {
                    return Err("broker ACK floor extends beyond committed local inbox".into());
                }
                if inbox.state.payloads[index as usize].as_bytes() != message.payload {
                    return Err("retained ACK floor differs from exact local payload".into());
                }
                (
                    Some(message.producer_sequence),
                    Some(format!("{:x}", Sha256::digest(&message.payload))),
                    message.producer_sequence <= u64::from(self.checkpoint.count),
                )
            }
            None => (None, None, false),
        };
        if staging_present != self::staging_present(&inbox.directory)? {
            return Err("inbox staging presence changed during ACK floor audit".into());
        }
        if inbox.prefix_checkpoint(self.checkpoint.count)? != self.checkpoint {
            return Err("independently selected inbox checkpoint differs".into());
        }
        Ok(AckFloorObservation {
            policy_sha256: inbox
                .state
                .policy_sha256
                .clone()
                .ok_or("pinned inbox policy required")?,
            checkpoint: self.checkpoint,
            committed_high_water: high_water,
            staging_present,
            progress: readback.progress,
            retained_producer_sequence: producer,
            retained_payload_sha256: payload_sha256,
            retained_floor_bytes_match: producer.is_some(),
            floor_within_independent_checkpoint: within,
        })
    }
}

fn staging_present(directory: &Path) -> Result<bool, String> {
    match fs::symlink_metadata(directory.join(STAGING)) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(format!("inspect inbox staging: {e}")),
    }
}

fn hash_frame(hash: &mut Sha256, bytes: &[u8]) {
    hash.update((bytes.len() as u64).to_be_bytes());
    hash.update(bytes);
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    version: u8,
    scope: String,
    durable: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    policy_sha256: Option<String>,
    // Index + 1 is the producer sequence. Keep exact bytes, not only hashes.
    payloads: Vec<String>,
}

fn decode(scope: &DurableScope, sequence: u64, payload: &[u8]) -> Result<MarketEvent, String> {
    let (actual, event) = scope.decode(&scope.subject(), &scope.message_id(sequence), payload)?;
    if actual != sequence {
        return Err("inbox sequence mismatch".into());
    }
    Ok(event)
}

impl Snapshot {
    fn checkpoint(&self, count: u16) -> Result<PrefixCheckpoint, String> {
        if !(1..=MAX_EVENTS as u16).contains(&count) || usize::from(count) > self.payloads.len() {
            return Err("selected inbox checkpoint prefix is incomplete or out of bounds".into());
        }
        let mut hash = Sha256::new();
        // Fixed domain, length-framed exact bytes, explicit version and
        // pin presence, big-endian selected count. Append-only suffixes
        // are intentionally not included in a retained checkpoint.
        hash_frame(&mut hash, b"apexes-inbox-prefix-checkpoint-v1");
        hash.update([self.version]);
        hash_frame(&mut hash, self.scope.as_bytes());
        hash_frame(&mut hash, self.durable.as_bytes());
        match &self.policy_sha256 {
            Some(pin) => {
                hash.update([1]);
                hash_frame(&mut hash, pin.as_bytes());
            }
            None => hash.update([0]),
        }
        hash.update(count.to_be_bytes());
        for payload in self.payloads.iter().take(usize::from(count)) {
            hash_frame(&mut hash, payload.as_bytes());
        }
        Ok(PrefixCheckpoint {
            count,
            sha256: format!("{:x}", hash.finalize()),
        })
    }

    fn verify_checkpoint(&self, checkpoint: &PrefixCheckpoint) -> Result<(), String> {
        checkpoint.validate()?;
        if self.checkpoint(checkpoint.count)? != *checkpoint {
            return Err("independently selected inbox checkpoint differs".into());
        }
        Ok(())
    }

    fn validate(
        &self,
        scope: &DurableScope,
        durable: &str,
        selected: Option<&str>,
    ) -> Result<(), String> {
        if let Some(pin) = self.policy_sha256.as_deref() {
            validate_policy_sha256(pin)?;
        }
        if self.version != if selected.is_some() { 2 } else { 1 }
            || self.policy_sha256.as_deref() != selected
            || self.scope != scope.identity()?
            || self.durable != durable
            || self.payloads.len() > MAX_EVENTS
        {
            return Err("inbox identity, version or capacity mismatch".into());
        }
        for (i, payload) in self.payloads.iter().enumerate() {
            let _ = decode(scope, i as u64 + 1, payload.as_bytes())?;
        }
        Ok(())
    }
}

fn sync_directory(path: &Path) -> Result<(), String> {
    File::open(path)
        .and_then(|f| f.sync_all())
        .map_err(|e| format!("sync inbox directory: {e}"))
}

fn lock(path: &Path, durable: &str, create: bool) -> Result<JournalLock, String> {
    if !path.is_absolute()
        || !path.is_dir()
        || durable.is_empty()
        || durable.len() > 64
        || !durable
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(
            "inbox requires an existing absolute private directory and valid durable name".into(),
        );
    }
    journal_files::lock(&path.join(LOCK), create)
}

#[cfg(test)]
fn persist(path: &Path, state: &Snapshot) -> Result<(SnapshotStamp, Vec<u8>), String> {
    persist_checked(path, state, || Ok(()))
}

fn persist_checked(
    path: &Path,
    state: &Snapshot,
    before_rename: impl FnOnce() -> Result<(), String>,
) -> Result<(SnapshotStamp, Vec<u8>), String> {
    let bytes = serde_json::to_vec(state).map_err(|_| "encode inbox state")?;
    if bytes.len() as u64 > MAX_BYTES {
        return Err("inbox byte capacity exceeded".into());
    }
    let staging = path.join(STAGING);
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&staging)
        .map_err(|e| format!("create inbox staging: {e}"))?;
    file.write_all(&bytes)
        .and_then(|()| file.sync_all())
        .map_err(|e| format!("write inbox staging: {e}"))?;
    drop(file);
    before_rename()?;
    fs::rename(staging, path.join(STATE)).map_err(|e| format!("commit inbox state: {e}"))?;
    sync_directory(path)?;
    let (committed, stamp) = journal_files::read_stamped_snapshot(&path.join(STATE), MAX_BYTES)?;
    if committed != bytes {
        return Err("journal committed snapshot differs from expected bytes".into());
    }
    Ok((stamp, bytes))
}

/// Only the first durable append is new; exact replays are safe to acknowledge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitOutcome {
    Appended,
    AlreadyCommitted,
}

/// Local journal confirmation and delivery coordinates. These are scoped to
/// the bound producer, stream and consumer, not global identifiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommittedDelivery {
    pub outcome: CommitOutcome,
    pub producer_sequence: u64,
    pub stream_sequence: u64,
    pub delivery_count: i64,
    pub committed_high_water: u64,
}

/// A failed commit-and-ack operation. Only AckUnconfirmed proves that the
/// local journal already contains the exact delivery. Neither ACK failure
/// variant establishes the broker's final acknowledgment state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitAckFailure {
    /// The local commit was refused; no ACK was attempted.
    CommitRefused(String),
    /// Persistence may have changed the disk state; reopen explicitly before use.
    /// No ACK was attempted, even if bytes were committed.
    PersistenceUncertain(String),
    /// The local commit succeeded, but the broker confirmation was not observed.
    /// A policy refusal explicitly means this call did not attempt the ACK.
    AckUnconfirmed {
        committed: CommittedDelivery,
        failure: AckFailure,
    },
}

impl std::fmt::Display for CommitAckFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CommitRefused(reason) | Self::PersistenceUncertain(reason) => f.write_str(reason),
            Self::AckUnconfirmed { failure, .. } => std::fmt::Display::fmt(failure, f),
        }
    }
}

impl std::error::Error for CommitAckFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::AckUnconfirmed { failure, .. } => Some(failure),
            Self::CommitRefused(_) | Self::PersistenceUncertain(_) => None,
        }
    }
}

#[derive(Clone, Copy)]
struct DeliveryCoordinates {
    producer_sequence: u64,
    stream_sequence: u64,
    delivery_count: i64,
}

/// A private, exclusively owned journal starting at producer sequence 1.
/// Requires stable producer, stream and durable identity, local atomic rename,
/// fsync and OS locks. Do not delete, copy or roll back the state or lock.
/// No pruning, automatic retry, distributed ownership or external effects.
pub struct ConsumerInbox {
    directory: PathBuf,
    lock: JournalLock,
    stamp: SnapshotStamp,
    committed_bytes: Vec<u8>,
    scope: DurableScope,
    state: Snapshot,
    poisoned: bool,
}

impl ConsumerInbox {
    /// Create only for a new consumer in an empty private directory. Never
    /// recreate a lost journal for an existing acknowledged subscription.
    pub fn create(directory: &Path, scope: DurableScope, durable: String) -> Result<Self, String> {
        Self::create_inner(directory, scope, durable, None)
    }

    /// Create a version-2 journal for an independently selected policy.
    /// No existing journal is migrated or overwritten.
    pub fn create_pinned(
        directory: &Path,
        scope: DurableScope,
        durable: String,
        policy_sha256: &str,
    ) -> Result<Self, String> {
        validate_policy_sha256(policy_sha256)?;
        Self::create_inner(directory, scope, durable, Some(policy_sha256))
    }

    fn create_inner(
        directory: &Path,
        scope: DurableScope,
        durable: String,
        policy_sha256: Option<&str>,
    ) -> Result<Self, String> {
        let file = lock(directory, &durable, true)?;
        for entry in fs::read_dir(directory).map_err(|e| format!("read inbox directory: {e}"))? {
            if entry
                .map_err(|e| format!("read inbox entry: {e}"))?
                .file_name()
                != LOCK
            {
                return Err("new inbox directory is not empty".into());
            }
        }
        let state = Snapshot {
            version: if policy_sha256.is_some() { 2 } else { 1 },
            scope: scope.identity()?,
            durable,
            policy_sha256: policy_sha256.map(str::to_owned),
            payloads: Vec::new(),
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

    /// Load and validate the full committed prefix before removing staging.
    pub fn open(directory: &Path, scope: DurableScope, durable: String) -> Result<Self, String> {
        Self::open_inner(directory, scope, durable, None, None)
    }

    /// Open only the explicitly selected version-2 journal. Refuse an
    /// omitted, changed or legacy policy before removing staging bytes.
    pub fn open_pinned(
        directory: &Path,
        scope: DurableScope,
        durable: String,
        policy_sha256: &str,
    ) -> Result<Self, String> {
        validate_policy_sha256(policy_sha256)?;
        Self::open_inner(directory, scope, durable, Some(policy_sha256), None)
    }

    /// Reopen only if the independently selected original prefix is
    /// still present, before any cleanup of a potentially uncertain stage.
    pub fn open_checkpointed(
        directory: &Path,
        scope: DurableScope,
        durable: String,
        policy_sha256: Option<&str>,
        checkpoint: &PrefixCheckpoint,
    ) -> Result<Self, String> {
        checkpoint.validate()?;
        Self::open_inner(directory, scope, durable, policy_sha256, Some(checkpoint))
    }

    /// Inspect committed prefix bytes with the cooperating lock held,
    /// without deleting staging, creating a journal or contacting a broker.
    /// If a prior checkpoint is selected it must still match.
    pub fn inspect_prefix(
        directory: &Path,
        scope: DurableScope,
        durable: String,
        policy_sha256: Option<&str>,
        checkpoint: Option<&PrefixCheckpoint>,
        count: u16,
    ) -> Result<PrefixObservation, String> {
        let mut inbox = Self::read_selected(directory, scope, durable, policy_sha256, checkpoint)?;
        let selected = inbox.prefix_checkpoint(count)?;
        let staging_present = staging_present(directory)?;
        let committed_high_water = inbox.high_water()?;
        Ok(PrefixObservation {
            checkpoint: selected,
            committed_high_water,
            staging_present,
        })
    }

    fn open_inner(
        directory: &Path,
        scope: DurableScope,
        durable: String,
        policy_sha256: Option<&str>,
        checkpoint: Option<&PrefixCheckpoint>,
    ) -> Result<Self, String> {
        let inbox = Self::read_selected(directory, scope, durable, policy_sha256, checkpoint)?;
        inbox.check_read()?;
        sync_directory(directory)?;
        match fs::remove_file(directory.join(STAGING)) {
            Ok(()) => sync_directory(directory)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(format!("remove uncommitted inbox staging: {e}")),
        }
        inbox.check_read()?;
        Ok(inbox)
    }

    fn read_selected(
        directory: &Path,
        scope: DurableScope,
        durable: String,
        policy_sha256: Option<&str>,
        checkpoint: Option<&PrefixCheckpoint>,
    ) -> Result<Self, String> {
        if let Some(pin) = policy_sha256 {
            validate_policy_sha256(pin)?;
        }
        if let Some(checkpoint) = checkpoint {
            checkpoint.validate()?;
        }
        let file = lock(directory, &durable, false)?;
        let (bytes, stamp) =
            journal_files::read_stamped_snapshot(&directory.join(STATE), MAX_BYTES)?;
        let state: Snapshot = serde_json::from_slice(&bytes).map_err(|_| "invalid inbox state")?;
        if serde_json::to_vec(&state).map_err(|_| "encode inbox state")? != bytes {
            return Err("noncanonical inbox state".into());
        }
        state.validate(&scope, &durable, policy_sha256)?;
        if let Some(checkpoint) = checkpoint {
            state.verify_checkpoint(checkpoint)?;
        }
        let inbox = Self {
            directory: directory.into(),
            lock: file,
            stamp,
            committed_bytes: bytes,
            scope,
            state,
            poisoned: false,
        };
        inbox.check_read()?;
        Ok(inbox)
    }

    /// Hash exactly the selected retained prefix, with continuity checked
    /// before and after computing the observation.
    pub fn prefix_checkpoint(&mut self, count: u16) -> Result<PrefixCheckpoint, String> {
        self.verify_continuity()?;
        let checkpoint = self.state.checkpoint(count)?;
        self.verify_continuity()?;
        Ok(checkpoint)
    }

    fn check(&self) -> Result<(), String> {
        if self.poisoned {
            return Err("inbox persistence outcome uncertain; reopen before use".into());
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

    pub fn high_water(&self) -> Result<u64, String> {
        self.check_read()?;
        Ok(self.state.payloads.len() as u64)
    }

    /// Read a committed event by producer sequence (one-based).
    pub fn event(&self, sequence: u64) -> Result<Option<MarketEvent>, String> {
        self.check_read()?;
        let index = sequence.checked_sub(1).ok_or("invalid inbox sequence")?;
        if index >= self.state.payloads.len() as u64 {
            return Ok(None);
        }
        decode(
            &self.scope,
            sequence,
            self.state.payloads[index as usize].as_bytes(),
        )
        .map(Some)
    }

    /// Read exactly the selected contiguous prefix, or refuse an incomplete
    /// journal. The two full continuity checks are independent of row count.
    /// No cursor is advanced and no broker operation is performed.
    pub fn read_prefix(&self, count: u16) -> Result<Vec<MarketEvent>, String> {
        self.read_prefix_inner(count, true)
    }

    /// Read at most the selected number of already retained events. An empty
    /// journal returns an empty vector; this does not prove stream completeness.
    pub fn read_prefix_up_to(&self, limit: u16) -> Result<Vec<MarketEvent>, String> {
        self.read_prefix_inner(limit, false)
    }

    fn read_prefix_inner(&self, limit: u16, exact: bool) -> Result<Vec<MarketEvent>, String> {
        if !(1..=MAX_EVENTS as u16).contains(&limit) {
            return Err("invalid inbox prefix bound".into());
        }
        self.check_read()?;
        let limit = usize::from(limit);
        if exact && self.state.payloads.len() < limit {
            return Err("selected inbox prefix is incomplete".into());
        }
        let events = self
            .state
            .payloads
            .iter()
            .take(limit)
            .enumerate()
            .map(|(index, payload)| decode(&self.scope, index as u64 + 1, payload.as_bytes()))
            .collect::<Result<Vec<_>, _>>()?;
        // The result is one local snapshot observation, not a lease that
        // authorizes later effects. Recheck before returning any events.
        self.check_read()?;
        Ok(events)
    }

    /// Check the selected local journal and consumer pairing before any
    /// pull. A pin is an admission selection, not broker provenance.
    pub fn verify_consumer(
        &self,
        consumer: &crate::jetstream_consumer::JetStreamConsumer,
    ) -> Result<(), String> {
        self.check_read()?;
        let (scope, durable) = consumer.identity();
        if scope != &self.scope
            || durable != self.state.durable
            || consumer.selected_policy_sha256() != self.state.policy_sha256.as_deref()
        {
            return Err("inbox consumer identity or independently selected policy mismatch".into());
        }
        Ok(())
    }

    /// Commit a validated delivery without ack. Exact replays do not append.
    /// A gap, conflicting replay or wrong consumer is an error, never an ack.
    pub fn commit(&mut self, delivery: &Delivery<'_>) -> Result<CommitOutcome, String> {
        let (scope, durable) = delivery.identity();
        if scope != &self.scope
            || durable != self.state.durable
            || delivery.selected_policy_sha256() != self.state.policy_sha256.as_deref()
        {
            return Err("inbox delivery identity or independently selected policy mismatch".into());
        }
        self.append(delivery.sequence(), delivery.payload())
    }

    /// Acknowledge only after the journal contains the exact event. Ack error
    /// does not roll back committed state; a redelivery can be committed again.
    pub async fn commit_and_ack(
        &mut self,
        delivery: Delivery<'_>,
    ) -> Result<CommitOutcome, String> {
        self.commit_and_ack_observed(delivery)
            .await
            .map(|committed| committed.outcome)
            .map_err(|failure| failure.to_string())
    }

    /// Return precise local commit coordinates only after the broker confirms
    /// the ACK, or retain them in AckUnconfirmed on an ambiguous ACK failure.
    /// Commit errors never poll the ACK future. Cancellation after committing
    /// can leave an unconfirmed ACK; reopen/reconcile without assuming failure.
    pub async fn commit_and_ack_observed(
        &mut self,
        delivery: Delivery<'_>,
    ) -> Result<CommittedDelivery, CommitAckFailure> {
        let coordinates = DeliveryCoordinates {
            producer_sequence: delivery.sequence(),
            stream_sequence: delivery.stream_sequence(),
            delivery_count: delivery.deliveries(),
        };
        let result = self.commit(&delivery);
        self.finish_ack(coordinates, result, delivery.ack_observed())
            .await
    }

    async fn finish_ack(
        &self,
        coordinates: DeliveryCoordinates,
        result: Result<CommitOutcome, String>,
        ack: impl std::future::Future<Output = Result<(), AckFailure>>,
    ) -> Result<CommittedDelivery, CommitAckFailure> {
        let outcome = result.map_err(|reason| {
            if self.poisoned {
                CommitAckFailure::PersistenceUncertain(reason)
            } else {
                CommitAckFailure::CommitRefused(reason)
            }
        })?;
        let committed = CommittedDelivery {
            outcome,
            producer_sequence: coordinates.producer_sequence,
            stream_sequence: coordinates.stream_sequence,
            delivery_count: coordinates.delivery_count,
            committed_high_water: self.state.payloads.len() as u64,
        };
        ack.await
            .map_err(|failure| CommitAckFailure::AckUnconfirmed { committed, failure })?;
        Ok(committed)
    }

    fn append(&mut self, sequence: u64, payload: &[u8]) -> Result<CommitOutcome, String> {
        self.verify_continuity()?;
        let _ = decode(&self.scope, sequence, payload)?;
        let high_water = self.state.payloads.len() as u64;
        if sequence <= high_water {
            if self.state.payloads[(sequence - 1) as usize].as_bytes() != payload {
                return Err("conflicting inbox replay".into());
            }
            return Ok(CommitOutcome::AlreadyCommitted);
        }
        if sequence != high_water + 1 {
            return Err("inbox producer sequence gap".into());
        }
        if self.state.payloads.len() >= MAX_EVENTS {
            return Err("inbox event capacity exceeded".into());
        }
        let mut next = self.state.clone();
        next.payloads.push(
            std::str::from_utf8(payload)
                .map_err(|_| "invalid inbox payload encoding")?
                .into(),
        );
        let stamp = persist_checked(&self.directory, &next, || self.check_read()).and_then(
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
        self.state = next;
        Ok(CommitOutcome::Appended)
    }
}

/// Pull-driven, bounded extension of a durable prefix. Replays from sequence
/// one for each fresh observer, never from a presumed strategy checkpoint.
/// New events are exposed only after durable commit and confirmed broker ack.
/// Existing committed events may have an uncertain ack; redelivery is verified
/// and acknowledged before any subsequent append. No automatic effect resume.
pub struct InboxTail {
    inbox: ConsumerInbox,
    consumer: crate::jetstream_consumer::JetStreamConsumer,
    next_sequence: u64,
    target: u64,
    max_empty_pulls: u8,
    duplicate_budget: u16,
    finished: bool,
}

impl InboxTail {
    pub fn new(
        inbox: ConsumerInbox,
        consumer: crate::jetstream_consumer::JetStreamConsumer,
        target: u16,
        max_empty_pulls: u8,
    ) -> Result<Self, String> {
        inbox.verify_consumer(&consumer)?;
        if !(1..=1024).contains(&target) || !(1..=10).contains(&max_empty_pulls) {
            return Err("invalid tail identity, bounds or existing prefix".into());
        }
        Ok(Self {
            inbox,
            consumer,
            next_sequence: 1,
            target: target.into(),
            max_empty_pulls,
            duplicate_budget: 1024,
            finished: false,
        })
    }

    pub fn committed_prefix(&self) -> Result<u64, String> {
        self.inbox.high_water()
    }

    /// Preflight retained input without advancing the read cursor.
    pub fn retained_event(&self, sequence: u64) -> Result<Option<MarketEvent>, String> {
        if sequence > self.target {
            return Ok(None);
        }
        self.inbox.event(sequence)
    }

    /// Preflight the available retained prefix in one bounded batch, without
    /// advancing the tail cursor or making a broker request.
    pub fn retained_prefix(&self) -> Result<Vec<MarketEvent>, String> {
        self.inbox.read_prefix_up_to(self.target as u16)
    }

    /// A clean end means the explicitly selected target has been reached,
    /// not that an exchange or stream is complete. Idle budget exhaustion,
    /// storage/transport failure and sequence conflicts are terminal errors.
    /// Drop the whole tail on cancellation; do not repoll a cancelled pull.
    pub async fn next_event(&mut self) -> Result<Option<MarketEvent>, String> {
        if self.next_sequence > self.target {
            return Ok(None);
        }
        if self.finished {
            return Err("tail previously failed or was cancelled; reopen explicitly".into());
        }
        // Mark terminal before awaiting so cancellation cannot silently retry.
        self.finished = true;
        let event = self.read_next().await?;
        self.next_sequence += 1;
        self.finished = false;
        Ok(Some(event))
    }

    async fn read_next(&mut self) -> Result<MarketEvent, String> {
        if let Some(event) = self.inbox.event(self.next_sequence)? {
            return Ok(event);
        }
        let mut empty = 0;
        loop {
            let Some(delivery) = self.consumer.next().await? else {
                empty += 1;
                if empty >= self.max_empty_pulls {
                    return Err("tail idle budget exhausted before target".into());
                }
                continue;
            };
            empty = 0;
            // Never acknowledge beyond the selected target or skip a gap.
            if delivery.sequence() > self.next_sequence {
                return Err("tail producer sequence gap".into());
            }
            let replay = delivery.sequence() < self.next_sequence;
            if replay {
                self.duplicate_budget = self
                    .duplicate_budget
                    .checked_sub(1)
                    .ok_or("tail duplicate budget exhausted")?;
            }
            let outcome = self.inbox.commit_and_ack(delivery).await?;
            if replay {
                if outcome != CommitOutcome::AlreadyCommitted {
                    return Err("unexpected tail replay outcome".into());
                }
                continue;
            }
            if outcome != CommitOutcome::Appended {
                return Err("unexpected tail append outcome".into());
            }
            return self
                .inbox
                .event(self.next_sequence)?
                .ok_or("missing committed tail event".into());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{TradeEvent, Venue};
    use rust_decimal_macros::dec;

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

    #[test]
    fn unsafe_committed_snapshot_preserves_staging() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        drop(ConsumerInbox::create(path, scope(), "worker".into()).unwrap());
        let state = path.join(STATE);
        let original = path.join("original");
        fs::rename(&state, &original).unwrap();
        std::os::unix::fs::symlink(&original, &state).unwrap();
        fs::write(path.join(STAGING), b"uncommitted").unwrap();
        assert!(ConsumerInbox::open(path, scope(), "worker".into()).is_err());
        assert!(path.join(STAGING).exists());
        fs::remove_file(&state).unwrap();
        fs::rename(&original, &state).unwrap();
        assert!(ConsumerInbox::open(path, scope(), "worker".into()).is_ok());
        assert!(!path.join(STAGING).exists());
    }

    #[test]
    fn exact_prefix_recovery_rejects_gaps_and_conflicts() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        let first = scope().prepare(1, event()).unwrap();
        let second = scope().prepare(2, event()).unwrap();
        assert!(ConsumerInbox::open(path, scope(), "worker".into()).is_err());
        let mut inbox = ConsumerInbox::create(path, scope(), "worker".into()).unwrap();
        assert!(ConsumerInbox::open(path, scope(), "worker".into()).is_err());
        assert!(inbox.append(2, second.payload()).is_err());
        assert_eq!(inbox.high_water().unwrap(), 0);
        assert_eq!(
            inbox.append(1, first.payload()).unwrap(),
            CommitOutcome::Appended
        );
        drop(inbox);
        let mut inbox = ConsumerInbox::open(path, scope(), "worker".into()).unwrap();
        assert_eq!(inbox.event(1).unwrap(), Some(event()));
        assert_eq!(inbox.event(2).unwrap(), None);
        assert!(inbox.event(0).is_err());
        assert_eq!(
            inbox.append(1, first.payload()).unwrap(),
            CommitOutcome::AlreadyCommitted
        );
        let mut changed = event();
        if let MarketEvent::Trade(trade) = &mut changed {
            trade.price = dec!(234.56);
        }
        let conflict = scope().prepare(1, changed).unwrap();
        assert!(inbox.append(1, conflict.payload()).is_err());
        assert!(inbox.append(0, first.payload()).is_err());
        assert!(inbox.append(2, first.payload()).is_err());
        assert_eq!(
            inbox.append(2, second.payload()).unwrap(),
            CommitOutcome::Appended
        );
        assert_eq!(
            inbox.append(1, first.payload()).unwrap(),
            CommitOutcome::AlreadyCommitted
        );
        assert_eq!(inbox.high_water().unwrap(), 2);
        drop(inbox);
        assert!(ConsumerInbox::open(path, scope(), "other".into()).is_err());
        assert_eq!(
            ConsumerInbox::open(path, scope(), "worker".into())
                .unwrap()
                .high_water()
                .unwrap(),
            2
        );
    }

    #[test]
    fn persistence_failure_blocks_ack_until_reopen() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        let mut inbox = ConsumerInbox::create(path, scope(), "worker".into()).unwrap();
        let first = scope().prepare(1, event()).unwrap();
        fs::write(path.join(STAGING), b"uncommitted").unwrap();
        assert!(inbox.append(1, first.payload()).is_err());
        assert!(inbox.high_water().is_err());
        assert!(inbox.append(1, first.payload()).is_err());
        drop(inbox);
        let mut inbox = ConsumerInbox::open(path, scope(), "worker".into()).unwrap();
        assert!(!path.join(STAGING).exists());
        assert_eq!(inbox.high_water().unwrap(), 0);
        assert_eq!(
            inbox.append(1, first.payload()).unwrap(),
            CommitOutcome::Appended
        );
        drop(inbox);
        fs::write(path.join(STATE), b"{}").unwrap();
        assert!(ConsumerInbox::open(path, scope(), "worker".into()).is_err());
        fs::remove_file(path.join(STATE)).unwrap();
        assert!(ConsumerInbox::open(path, scope(), "worker".into()).is_err());
        assert!(ConsumerInbox::create(path, scope(), "worker".into()).is_err());
    }

    #[test]
    fn full_prefix_refuses_new_event_but_accepts_exact_replay() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        let inbox = ConsumerInbox::create(path, scope(), "worker".into()).unwrap();
        let mut snapshot = inbox.state.clone();
        for sequence in 1..=MAX_EVENTS as u64 {
            let prepared = scope().prepare(sequence, event()).unwrap();
            snapshot
                .payloads
                .push(std::str::from_utf8(prepared.payload()).unwrap().into());
        }
        persist(path, &snapshot).unwrap();
        drop(inbox);
        let mut inbox = ConsumerInbox::open(path, scope(), "worker".into()).unwrap();
        let first = scope().prepare(1, event()).unwrap();
        let next = scope().prepare(MAX_EVENTS as u64 + 1, event()).unwrap();
        assert!(inbox.append(MAX_EVENTS as u64 + 1, next.payload()).is_err());
        assert_eq!(
            inbox.append(1, first.payload()).unwrap(),
            CommitOutcome::AlreadyCommitted
        );
        assert_eq!(inbox.high_water().unwrap(), MAX_EVENTS as u64);
    }

    fn coords(sequence: u64, delivery_count: i64) -> DeliveryCoordinates {
        DeliveryCoordinates {
            producer_sequence: sequence,
            stream_sequence: sequence + 100,
            delivery_count,
        }
    }

    fn committed(
        sequence: u64,
        deliveries: i64,
        high_water: u64,
        outcome: CommitOutcome,
    ) -> CommittedDelivery {
        CommittedDelivery {
            outcome,
            producer_sequence: sequence,
            stream_sequence: sequence + 100,
            delivery_count: deliveries,
            committed_high_water: high_water,
        }
    }

    #[tokio::test]
    async fn commit_receipt_preserves_coordinates_and_confirms_only_after_ack() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        let mut inbox = ConsumerInbox::create(path, scope(), "worker".into()).unwrap();
        let prepared = scope().prepare(1, event()).unwrap();
        let result = inbox.append(1, prepared.payload());
        let observed = inbox
            .finish_ack(coords(1, 1), result, async {
                // The persisted journal has already advanced when ACK is polled.
                let bytes = fs::read(path.join(STATE)).unwrap();
                let snapshot: Snapshot = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(snapshot.payloads[0].as_bytes(), prepared.payload());
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(observed, committed(1, 1, 1, CommitOutcome::Appended));
        assert_eq!(inbox.high_water().unwrap(), 1);
    }

    #[tokio::test]
    async fn exact_replay_reports_current_high_water_not_replayed_sequence() {
        let root = tempfile::tempdir().unwrap();
        let mut inbox = ConsumerInbox::create(root.path(), scope(), "worker".into()).unwrap();
        let first = scope().prepare(1, event()).unwrap();
        let second = scope().prepare(2, event()).unwrap();
        inbox.append(1, first.payload()).unwrap();
        inbox.append(2, second.payload()).unwrap();
        let bytes = fs::read(root.path().join(STATE)).unwrap();
        let result = inbox.append(1, first.payload());
        let observed = inbox
            .finish_ack(coords(1, 3), result, async { Ok(()) })
            .await
            .unwrap();
        assert_eq!(
            observed,
            committed(1, 3, 2, CommitOutcome::AlreadyCommitted)
        );
        assert_eq!(fs::read(root.path().join(STATE)).unwrap(), bytes);
    }

    #[tokio::test]
    async fn commit_refusal_never_polls_ack_and_preserves_prefix() {
        let root = tempfile::tempdir().unwrap();
        let mut inbox = ConsumerInbox::create(root.path(), scope(), "worker".into()).unwrap();
        let prepared = scope().prepare(2, event()).unwrap();
        let result = inbox.append(2, prepared.payload());
        let error = inbox
            .finish_ack(coords(2, 1), result, async {
                panic!("ACK must not be polled after refusal")
            })
            .await
            .unwrap_err();
        assert!(matches!(&error, CommitAckFailure::CommitRefused(_)));
        assert_eq!(error.to_string(), "inbox producer sequence gap");
        assert_eq!(inbox.high_water().unwrap(), 0);
        let first = scope().prepare(1, event()).unwrap();
        assert_eq!(
            inbox.append(1, first.payload()).unwrap(),
            CommitOutcome::Appended
        );
        let mut changed = event();
        if let MarketEvent::Trade(trade) = &mut changed {
            trade.price = dec!(999);
        }
        let conflict = scope().prepare(1, changed).unwrap();
        let result = inbox.append(1, conflict.payload());
        let error = inbox
            .finish_ack(coords(1, 2), result, async {
                panic!("conflicting replay must not be acknowledged")
            })
            .await
            .unwrap_err();
        assert!(matches!(&error, CommitAckFailure::CommitRefused(_)));
        assert_eq!(error.to_string(), "conflicting inbox replay");
        assert_eq!(inbox.event(1).unwrap(), Some(event()));
    }

    #[tokio::test]
    async fn persistence_uncertainty_never_polls_ack_even_on_later_calls() {
        let root = tempfile::tempdir().unwrap();
        let mut inbox = ConsumerInbox::create(root.path(), scope(), "worker".into()).unwrap();
        let first = scope().prepare(1, event()).unwrap();
        fs::write(root.path().join(STAGING), b"interrupted").unwrap();
        for attempt in 1..=2 {
            let result = inbox.append(1, first.payload());
            let error = inbox
                .finish_ack(coords(1, attempt), result, async {
                    panic!("uncertain persistence must not be acknowledged")
                })
                .await
                .unwrap_err();
            assert!(matches!(error, CommitAckFailure::PersistenceUncertain(_)));
            assert!(inbox.high_water().is_err());
        }
        drop(inbox);
        let mut inbox = ConsumerInbox::open(root.path(), scope(), "worker".into()).unwrap();
        assert_eq!(inbox.high_water().unwrap(), 0);
        let result = inbox.append(1, first.payload());
        assert_eq!(
            inbox
                .finish_ack(coords(1, 3), result, async { Ok(()) })
                .await
                .unwrap(),
            committed(1, 3, 1, CommitOutcome::Appended)
        );
    }

    #[tokio::test]
    async fn ack_failure_retains_durable_receipt_without_rollback_or_retry() {
        for failure in [AckFailure::DeadlineElapsed, AckFailure::BrokerOrTransport] {
            let root = tempfile::tempdir().unwrap();
            let mut inbox = ConsumerInbox::create(root.path(), scope(), "worker".into()).unwrap();
            let first = scope().prepare(1, event()).unwrap();
            let result = inbox.append(1, first.payload());
            let mut calls = 0;
            let error = inbox
                .finish_ack(coords(1, 1), result, async {
                    calls += 1;
                    Err(failure)
                })
                .await
                .unwrap_err();
            assert_eq!(calls, 1);
            assert_eq!(
                error,
                CommitAckFailure::AckUnconfirmed {
                    committed: committed(1, 1, 1, CommitOutcome::Appended),
                    failure,
                }
            );
            assert_eq!(error.to_string(), failure.to_string());
            assert_eq!(inbox.high_water().unwrap(), 1);
            drop(inbox);
            let mut inbox = ConsumerInbox::open(root.path(), scope(), "worker".into()).unwrap();
            assert_eq!(inbox.event(1).unwrap(), Some(event()));
            let result = inbox.append(1, first.payload());
            let observed = inbox
                .finish_ack(coords(1, 2), result, async { Ok(()) })
                .await
                .unwrap();
            assert_eq!(
                observed,
                committed(1, 2, 1, CommitOutcome::AlreadyCommitted)
            );
        }
    }

    #[tokio::test]
    async fn failed_replay_ack_preserves_already_committed_outcome_and_later_prefix() {
        let root = tempfile::tempdir().unwrap();
        let mut inbox = ConsumerInbox::create(root.path(), scope(), "worker".into()).unwrap();
        let first = scope().prepare(1, event()).unwrap();
        let second = scope().prepare(2, event()).unwrap();
        inbox.append(1, first.payload()).unwrap();
        inbox.append(2, second.payload()).unwrap();
        let bytes = fs::read(root.path().join(STATE)).unwrap();
        let result = inbox.append(1, first.payload());
        assert_eq!(
            inbox
                .finish_ack(coords(1, 4), result, async {
                    Err(AckFailure::DeadlineElapsed)
                })
                .await
                .unwrap_err(),
            CommitAckFailure::AckUnconfirmed {
                committed: committed(1, 4, 2, CommitOutcome::AlreadyCommitted),
                failure: AckFailure::DeadlineElapsed,
            }
        );
        assert_eq!(fs::read(root.path().join(STATE)).unwrap(), bytes);
    }

    #[tokio::test]
    async fn cancelling_ack_wait_leaves_committed_prefix_for_explicit_recovery() {
        let root = tempfile::tempdir().unwrap();
        let mut inbox = ConsumerInbox::create(root.path(), scope(), "worker".into()).unwrap();
        let first = scope().prepare(1, event()).unwrap();
        let result = inbox.append(1, first.payload());
        let mut future = Box::pin(inbox.finish_ack(coords(1, 1), result, std::future::pending()));
        assert!(futures::poll!(&mut future).is_pending());
        drop(future);
        assert_eq!(inbox.high_water().unwrap(), 1);
        drop(inbox);
        let mut inbox = ConsumerInbox::open(root.path(), scope(), "worker".into()).unwrap();
        let result = inbox.append(1, first.payload());
        assert_eq!(
            inbox
                .finish_ack(coords(1, 2), result, async { Ok(()) })
                .await
                .unwrap(),
            committed(1, 2, 1, CommitOutcome::AlreadyCommitted)
        );
    }

    #[test]
    fn typed_ack_failure_exposes_only_the_fixed_ack_error_as_source() {
        use std::error::Error;
        let error = CommitAckFailure::AckUnconfirmed {
            committed: committed(1, 2, 2, CommitOutcome::AlreadyCommitted),
            failure: AckFailure::DeadlineElapsed,
        };
        assert_eq!(
            error.source().unwrap().downcast_ref::<AckFailure>(),
            Some(&AckFailure::DeadlineElapsed),
        );
        assert!(
            CommitAckFailure::CommitRefused("gap".into())
                .source()
                .is_none()
        );
        assert!(
            CommitAckFailure::PersistenceUncertain("reopen".into())
                .source()
                .is_none()
        );
    }
}

#[cfg(test)]
#[path = "inbox/continuity_tests.rs"]
mod continuity_tests;

#[cfg(test)]
mod policy_tests;

#[cfg(test)]
mod checkpoint_tests;
