//! F04.05: independently supplied recovery receipts and one-time verified
//! live strategy startup. Not an atomic strategy/OMS recovery protocol.
use apexes_core::MarketEvent;
use apexes_oms::{CheckpointStoreError, OrderManager};
use apexes_strategy::checkpoint::{CheckpointError, CheckpointReceipt, restore};
use apexes_strategy::{IntentId, ParentCallbackCheckpoint, ParentOrderId, ParentPhase, Strategy};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::Path;

pub(super) const MAX_RECEIPT_FILE_BYTES: usize = 64 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum StrategyRecoveryError {
    #[error("invalid recovery receipt file or selected checkpoint metadata")]
    InvalidReceipt,
    #[error("coherent recovery snapshot has no retained observation capture")]
    MissingCapture,
    #[error("coherent observation capture cannot be decoded")]
    CaptureDecode,
    #[error("coherent observation capture cursor differs from selected checkpoint boundary")]
    CaptureCursor,
    #[error("coherent OMS fill rows cannot be rehydrated exactly")]
    FillRows,
    #[error("coherent claim returned a different snapshot than the prepared read-only snapshot")]
    SnapshotChanged,
    #[error("retained risk evidence does not match the independently configured risk registration")]
    RiskRegistration,
    #[error("acknowledged publication does not match the prepared capture")]
    PublicationMismatch,
    #[error("resolved inventory owner does not match the independently selected recovery receipt")]
    InventoryOwnerMismatch,
    #[error("live recovery policy does not match the independently selected receipt")]
    LaunchPolicyMismatch,
    #[error("reviewed warm-up receipt does not match launch scope, policy, or provenance")]
    WarmupReviewMismatch,
    #[error("connected database identity is missing or does not match the selected receipt")]
    DatabaseIdentityMismatch,
    #[error("recovery receipt file I/O failed")]
    ReceiptIo,
    #[error(
        "strategy restoration requires an empty initial position ledger and the same managed kill switch"
    )]
    StartupConfig,
    #[error("strategy restoration requires the exact bound Binance Spot instrument scope")]
    StartupScope,
    #[error("strategy timer schedule is not covered by restored checkpoint startup")]
    UnsupportedTimers,
    #[error("strategy checkpoint startup refused: {0}")]
    Store(#[from] CheckpointStoreError),
    #[error("strategy checkpoint restoration refused: {0}")]
    Restore(#[from] CheckpointError),
    #[error("retained Spot ledger restoration refused: {0}")]
    Ledger(#[from] crate::LedgerContinuityError),
    #[error("retained observation evidence refused: {0}")]
    Observation(#[from] apexes_backtest::observation_receipt::ObservationError),
    #[error("retained risk state restoration refused: {0}")]
    RiskState(#[from] apexes_risk::RiskStateError),
}

type Result<T> = std::result::Result<T, StrategyRecoveryError>;

/// Operator-controlled receipt, stored outside the checkpoint database.
/// The caller must obtain the receipt from an acknowledged publication,
/// independently establish the owner and original load-time overrides,
/// and protect this file against unauthorized modification/rollback.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoverySelection {
    version: u32,
    inventory_owner_sha256: String,
    receipt: CheckpointReceipt,
    initial_params: Vec<(String, Decimal)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    launch_policy_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    connected_database_sha256: Option<String>,
}

pub(super) fn digest_valid(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl RecoverySelection {
    pub fn new(
        inventory_owner_sha256: String,
        receipt: CheckpointReceipt,
        initial_params: HashMap<String, Decimal>,
    ) -> Result<Self> {
        let mut initial_params: Vec<_> = initial_params.into_iter().collect();
        initial_params.sort_by(|a, b| a.0.cmp(&b.0));
        let selection = Self {
            version: 1,
            inventory_owner_sha256,
            receipt,
            initial_params,
            source_sha256: None,
            launch_policy_sha256: None,
            connected_database_sha256: None,
        };
        selection.encode()?;
        Ok(selection)
    }

    /// Retain the original source hash independently alongside the acknowledged
    /// receipt. Do not derive this from a replacement script during recovery.
    pub fn new_source_pinned(
        inventory_owner_sha256: String,
        receipt: CheckpointReceipt,
        initial_params: HashMap<String, Decimal>,
        source_sha256: String,
    ) -> Result<Self> {
        let mut selection = Self::new(inventory_owner_sha256, receipt, initial_params)?;
        selection.version = 2;
        selection.source_sha256 = Some(source_sha256);
        selection.encode()?;
        Ok(selection)
    }

    /// Version 3 adds an independent original live policy fingerprint.
    pub fn new_launch_pinned(
        inventory_owner_sha256: String,
        receipt: CheckpointReceipt,
        initial_params: HashMap<String, Decimal>,
        source_sha256: String,
        launch_policy_sha256: String,
    ) -> Result<Self> {
        let mut selection = Self::new_source_pinned(
            inventory_owner_sha256,
            receipt,
            initial_params,
            source_sha256,
        )?;
        selection.version = 3;
        selection.launch_policy_sha256 = Some(launch_policy_sha256);
        selection.encode()?;
        Ok(selection)
    }

    /// Version 4 retains the original independently qualified connected database.
    pub fn new_database_pinned(
        inventory_owner_sha256: String,
        receipt: CheckpointReceipt,
        initial_params: HashMap<String, Decimal>,
        source_sha256: String,
        launch_policy_sha256: String,
        database: &apexes_oms::ConnectedDatabaseIdentity,
    ) -> Result<Self> {
        let mut selection = Self::new_launch_pinned(
            inventory_owner_sha256,
            receipt,
            initial_params,
            source_sha256,
            launch_policy_sha256,
        )?;
        selection.version = 4;
        selection.connected_database_sha256 = Some(database.sha256().into());
        selection.encode()?;
        Ok(selection)
    }

    pub(super) fn expected_database(
        &self,
    ) -> Result<Option<apexes_oms::ConnectedDatabaseIdentity>> {
        if self.connected_database_sha256.is_some() {
            self.connected_database_identity().map(Some)
        } else {
            Ok(None)
        }
    }

    pub fn connected_database_identity(&self) -> Result<apexes_oms::ConnectedDatabaseIdentity> {
        self.connected_database_sha256
            .as_ref()
            .and_then(|digest| {
                apexes_oms::ConnectedDatabaseIdentity::from_sha256(digest.clone()).ok()
            })
            .ok_or(StrategyRecoveryError::DatabaseIdentityMismatch)
    }

    pub fn verify_launch_policy(&self, expected: &str) -> Result<()> {
        if self.launch_policy_sha256.as_deref() != Some(expected) {
            return Err(StrategyRecoveryError::LaunchPolicyMismatch);
        }
        Ok(())
    }

    pub fn source_sha256(&self) -> Option<&str> {
        self.source_sha256.as_deref()
    }

    pub(super) fn validate(&self) -> Result<()> {
        if !matches!(
            (
                self.version,
                self.source_sha256.as_deref(),
                self.launch_policy_sha256.as_deref(),
                self.connected_database_sha256.as_deref()
            ),
            (1, None, None, None)
                | (2, Some(_), None, None)
                | (3, Some(_), Some(_), None)
                | (4, Some(_), Some(_), Some(_))
        ) || self
            .source_sha256
            .as_deref()
            .is_some_and(|digest| !digest_valid(digest))
            || self
                .launch_policy_sha256
                .as_deref()
                .is_some_and(|digest| !digest_valid(digest))
            || self
                .connected_database_sha256
                .as_deref()
                .is_some_and(|digest| !digest_valid(digest))
            || !digest_valid(&self.inventory_owner_sha256)
            || !digest_valid(&self.receipt.envelope_sha256)
            || !digest_valid(&self.receipt.identity.config_sha256)
            || self.receipt.identity.payload_version == 0
            || self.receipt.cursor.ordinal == 0
            || !self.initial_params.windows(2).all(|w| w[0].0 < w[1].0)
            || self
                .initial_params
                .iter()
                .any(|(k, _)| k.is_empty() || k.len() > 256)
        {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(())
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        let bytes = serde_json::to_vec(self).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if bytes.len() > MAX_RECEIPT_FILE_BYTES {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(bytes)
    }

    /// Write a new independent receipt file, never overwriting a prior one.
    /// A crash/error may leave an incomplete file; loading it fails closed.
    /// The caller chooses a trusted existing directory and separately
    /// selects this exact file for recovery; no latest-file discovery.
    pub fn write_new(&self, path: &Path) -> Result<()> {
        let bytes = self.encode()?;
        write_receipt_file(path, &bytes)
    }

    /// Read only the explicitly selected, bounded regular file.
    pub fn read(path: &Path) -> Result<Self> {
        Self::decode(&read_receipt_file(path)?)
    }

    /// Read the exact independently selected canonical receipt bytes.
    pub fn read_selected(path: &Path, sha256: &str) -> Result<Self> {
        use sha2::{Digest, Sha256};
        if !digest_valid(sha256) {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        let bytes = read_receipt_file(path)?;
        if format!("{:x}", Sha256::digest(&bytes)) != sha256 {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Self::decode(&bytes)
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let selection: Self =
            serde_json::from_slice(bytes).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        // Refuse altered or ambiguous encodings (including duplicate fields).
        if selection.encode()? != bytes {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(selection)
    }

    pub fn initial_params(&self) -> HashMap<String, Decimal> {
        self.initial_params.iter().cloned().collect()
    }

    /// Verify the actual resolved inventory owner before external startup
    /// effects. The bound store independently checks the same fingerprint.
    /// This compares credential/network/scope identity, not remote account
    /// ownership or exchange reconciliation evidence.
    pub fn verify_inventory_owner(&self, owner: &str) -> Result<()> {
        use sha2::{Digest, Sha256};
        if format!("{:x}", Sha256::digest(owner.as_bytes())) != self.inventory_owner_sha256 {
            return Err(StrategyRecoveryError::InventoryOwnerMismatch);
        }
        Ok(())
    }

    pub(super) fn owner_fingerprint(&self) -> &str {
        &self.inventory_owner_sha256
    }

    pub fn receipt(&self) -> &CheckpointReceipt {
        &self.receipt
    }
}

/// Prepared source-pinned capture, not publication or startup authority.
/// The caller independently qualifies the strategy, observation boundary,
/// inventory owner and original constructor overrides. In particular, the
/// overrides are not inferred from runtime hot parameters.
pub struct PreparedSourcePinnedCapture {
    envelope: Vec<u8>,
    selection: RecoverySelection,
}

impl PreparedSourcePinnedCapture {
    pub fn prepare(
        strategy: &dyn Strategy,
        identity: apexes_strategy::checkpoint::StateIdentity,
        cursor: apexes_strategy::checkpoint::StateCursor,
        inventory_owner_sha256: String,
        initial_params: HashMap<String, Decimal>,
    ) -> Result<Self> {
        let source_sha256 = strategy
            .checkpoint_source_sha256()
            .ok_or(CheckpointError::Identity)?;
        if strategy.checkpoint_config_sha256() != Some(identity.config_sha256.as_str()) {
            return Err(CheckpointError::Identity.into());
        }
        let envelope = apexes_strategy::checkpoint::capture(strategy, identity.clone(), cursor)?;
        let receipt = apexes_strategy::checkpoint::verify_checkpoint(&envelope, &identity, cursor)?;
        let selection = RecoverySelection::new_source_pinned(
            inventory_owner_sha256,
            receipt,
            initial_params,
            source_sha256.into(),
        )?;
        Ok(Self {
            envelope,
            selection,
        })
    }

    /// Prepare the launch-pinned variant using the original qualified policy.
    pub fn prepare_launch_pinned(
        strategy: &dyn Strategy,
        identity: apexes_strategy::checkpoint::StateIdentity,
        cursor: apexes_strategy::checkpoint::StateCursor,
        inventory_owner_sha256: String,
        initial_params: HashMap<String, Decimal>,
        launch_policy_sha256: String,
    ) -> Result<Self> {
        let mut prepared = Self::prepare(
            strategy,
            identity,
            cursor,
            inventory_owner_sha256,
            initial_params,
        )?;
        prepared.selection.version = 3;
        prepared.selection.launch_policy_sha256 = Some(launch_policy_sha256);
        prepared.selection.encode()?;
        Ok(prepared)
    }

    /// Prepare the database-pinned variant using independently retained original evidence.
    pub fn prepare_database_pinned(
        strategy: &dyn Strategy,
        identity: apexes_strategy::checkpoint::StateIdentity,
        cursor: apexes_strategy::checkpoint::StateCursor,
        inventory_owner_sha256: String,
        initial_params: HashMap<String, Decimal>,
        launch_policy_sha256: String,
        database: &apexes_oms::ConnectedDatabaseIdentity,
    ) -> Result<Self> {
        let mut prepared = Self::prepare_launch_pinned(
            strategy,
            identity,
            cursor,
            inventory_owner_sha256,
            initial_params,
            launch_policy_sha256,
        )?;
        prepared.selection.version = 4;
        prepared.selection.connected_database_sha256 = Some(database.sha256().into());
        prepared.selection.encode()?;
        Ok(prepared)
    }

    pub fn envelope(&self) -> &[u8] {
        &self.envelope
    }

    /// Expected exact receipt for publication; this is not acknowledgement.
    pub fn expected_receipt(&self) -> &CheckpointReceipt {
        self.selection.receipt()
    }

    /// Retain only after the publisher has actually acknowledged this exact
    /// capture. Receipt equality cannot itself prove a database commit. A file
    /// failure is not rollback of publication; do not blindly republish or
    /// manufacture a new selection. Never overwrite independent evidence.
    pub fn retain_acknowledged(&self, acknowledged: &CheckpointReceipt, path: &Path) -> Result<()> {
        if acknowledged != self.expected_receipt() {
            return Err(StrategyRecoveryError::PublicationMismatch);
        }
        self.selection.write_new(path)
    }
}

pub(super) fn write_receipt_file(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(path)
        .map_err(|_| StrategyRecoveryError::ReceiptIo)?;
    file.write_all(bytes)
        .and_then(|_| file.sync_all())
        .map_err(|_| StrategyRecoveryError::ReceiptIo)?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(|_| StrategyRecoveryError::ReceiptIo)
}

pub(super) fn read_receipt_file(path: &Path) -> Result<Vec<u8>> {
    read_bounded_receipt_file(path, MAX_RECEIPT_FILE_BYTES)
}

pub(super) fn read_bounded_receipt_file(path: &Path, limit: usize) -> Result<Vec<u8>> {
    let meta = std::fs::metadata(path).map_err(|_| StrategyRecoveryError::ReceiptIo)?;
    if !meta.is_file() || meta.len() > limit as u64 {
        return Err(StrategyRecoveryError::InvalidReceipt);
    }
    let file = File::open(path).map_err(|_| StrategyRecoveryError::ReceiptIo)?;
    if !file
        .metadata()
        .map_err(|_| StrategyRecoveryError::ReceiptIo)?
        .is_file()
    {
        return Err(StrategyRecoveryError::InvalidReceipt);
    }
    let mut bytes = Vec::new();
    file.take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| StrategyRecoveryError::ReceiptIo)?;
    if bytes.len() > limit {
        return Err(StrategyRecoveryError::InvalidReceipt);
    }
    Ok(bytes)
}

/// Explicit caller-supplied evidence of the actual launch policy. Register
/// only a digest independently computed from the configuration that will
/// run, never copy it from the selected receipt. This is not an attestation
/// of arbitrary registered risk checkers or remote endpoints.
#[derive(Clone)]
pub struct IndependentLaunchPolicy(String);

impl IndependentLaunchPolicy {
    pub fn new(sha256: String) -> Result<Self> {
        if !digest_valid(&sha256) {
            return Err(StrategyRecoveryError::LaunchPolicyMismatch);
        }
        Ok(Self(sha256))
    }
}

/// A caller constructs the candidate independently using the original
/// qualified scoped strategy configuration, before starting the runner.
/// No mutable state or external side effects may be shared with the active
/// strategy.
pub(crate) struct RecoveredStrategyLifecycle {
    pub(crate) parent_callbacks: Vec<ParentCallbackCheckpoint>,
    pub(crate) last_intent: u64,
    pub(crate) run_scope: uuid::Uuid,
    pub(crate) initial_ledger: Option<apexes_backtest::ledger::PortfolioLedger>,
    pub(crate) risk_candidate: Option<apexes_risk::CompositeRiskChecker>,
    pub(crate) market_condition_monitor: Option<apexes_risk::MarketConditionMonitor>,
}

pub enum StrategyStartup<S> {
    Legacy(S),
    Restore {
        active: S,
        candidate: S,
        selection: Box<RecoverySelection>,
    },
    /// Restore from a selected recovery receipt paired with an independently
    /// reviewed offline warm-up receipt. Scope, policy, and provenance are
    /// verified against launch inputs before the one-time durable claim.
    RestoreWithWarmupReview {
        active: S,
        candidate: S,
        selection: Box<RecoverySelection>,
        warmup_review: Box<crate::warmup_review::WarmupReviewReceipt>,
    },
    /// Restore from a selected coherent OMS/EMS execution boundary. The
    /// manager must already have reconciled exchange state and reconstructed
    /// exact fill/terminal delivery baselines before this one-use claim.
    RestoreCoherent {
        active: S,
        candidate: S,
        selection: Box<crate::CoherentRecoverySelection>,
    },
    /// Restore from a selected coherent OMS/EMS execution boundary paired with
    /// an independently reviewed offline warm-up receipt for its predecessor.
    RestoreCoherentWithWarmupReview {
        active: S,
        candidate: S,
        selection: Box<crate::CoherentRecoverySelection>,
        warmup_review: Box<crate::warmup_review::WarmupReviewReceipt>,
    },
}

impl<S: Strategy> StrategyStartup<S> {
    pub(crate) fn expected_database(
        &self,
    ) -> Result<Option<apexes_oms::ConnectedDatabaseIdentity>> {
        match self {
            Self::Restore { selection, .. } | Self::RestoreWithWarmupReview { selection, .. } => {
                selection.expected_database()
            }
            Self::RestoreCoherent { selection, .. }
            | Self::RestoreCoherentWithWarmupReview { selection, .. } => {
                selection.predecessor().expected_database()
            }
            Self::Legacy(_) => Ok(None),
        }
    }

    fn verify_restore_with_warmup_review(
        active: &S,
        candidate: &S,
        selection: &RecoverySelection,
        warmup_review: &crate::warmup_review::WarmupReviewReceipt,
        instruments: &[apexes_core::Instrument],
        registry: &apexes_core::registry::Registry,
    ) -> Result<()> {
        if active.timer_capacity().is_some() || candidate.timer_capacity().is_some() {
            return Err(StrategyRecoveryError::UnsupportedTimers);
        }
        selection.validate()?;
        if selection.launch_policy_sha256.is_none() {
            return Err(StrategyRecoveryError::LaunchPolicyMismatch);
        }
        let evidence = registry
            .try_one::<IndependentLaunchPolicy>()
            .map_err(|_| StrategyRecoveryError::LaunchPolicyMismatch)?
            .ok_or(StrategyRecoveryError::LaunchPolicyMismatch)?;
        selection.verify_launch_policy(&evidence.0)?;
        warmup_review
            .verify_matches_launch(selection, instruments)
            .map_err(|_| StrategyRecoveryError::WarmupReviewMismatch)?;
        let expected_source = warmup_review.source_sha256.as_str();
        if active.checkpoint_source_sha256() != Some(expected_source)
            || candidate.checkpoint_source_sha256() != Some(expected_source)
        {
            return Err(CheckpointError::Identity.into());
        }
        let receipt = selection.receipt();
        apexes_strategy::checkpoint::verify_strategy_config(active, &receipt.identity)?;
        apexes_strategy::checkpoint::verify_strategy_config(candidate, &receipt.identity)?;
        Ok(())
    }

    fn verify_coherent_with_warmup_review(
        active: &S,
        candidate: &S,
        selection: &crate::CoherentRecoverySelection,
        warmup_review: &crate::warmup_review::WarmupReviewReceipt,
        instruments: &[apexes_core::Instrument],
        registry: &apexes_core::registry::Registry,
    ) -> Result<()> {
        if active.timer_capacity().is_some() || candidate.timer_capacity().is_some() {
            return Err(StrategyRecoveryError::UnsupportedTimers);
        }
        selection
            .encode()
            .map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        let predecessor = selection.predecessor();
        predecessor.validate()?;
        if predecessor.launch_policy_sha256.is_none() {
            return Err(StrategyRecoveryError::LaunchPolicyMismatch);
        }
        let evidence = registry
            .try_one::<IndependentLaunchPolicy>()
            .map_err(|_| StrategyRecoveryError::LaunchPolicyMismatch)?
            .ok_or(StrategyRecoveryError::LaunchPolicyMismatch)?;
        predecessor.verify_launch_policy(&evidence.0)?;
        warmup_review
            .verify_matches_launch(predecessor, instruments)
            .map_err(|_| StrategyRecoveryError::WarmupReviewMismatch)?;
        let expected_source = warmup_review.source_sha256.as_str();
        if active.checkpoint_source_sha256() != Some(expected_source)
            || candidate.checkpoint_source_sha256() != Some(expected_source)
        {
            return Err(CheckpointError::Identity.into());
        }
        let receipt = selection.receipt();
        if receipt.version != 2 || receipt.ems.is_none() {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        apexes_strategy::checkpoint::verify_strategy_config(active, &receipt.checkpoint.identity)?;
        apexes_strategy::checkpoint::verify_strategy_config(
            candidate,
            &receipt.checkpoint.identity,
        )?;
        Ok(())
    }

    /// Offline pre-claim verification of scope, policy, and provenance for
    /// reviewed warm-up startup before any durable claim or database mutation.
    pub fn verify_pre_claim_inputs(
        &self,
        instruments: &[apexes_core::Instrument],
        registry: &apexes_core::registry::Registry,
    ) -> Result<()> {
        match self {
            Self::RestoreWithWarmupReview {
                active,
                candidate,
                selection,
                warmup_review,
            } => Self::verify_restore_with_warmup_review(
                active,
                candidate,
                selection,
                warmup_review,
                instruments,
                registry,
            ),
            Self::RestoreCoherentWithWarmupReview {
                active,
                candidate,
                selection,
                warmup_review,
            } => Self::verify_coherent_with_warmup_review(
                active,
                candidate,
                selection,
                warmup_review,
                instruments,
                registry,
            ),
            Self::Restore { .. } | Self::RestoreCoherent { .. } | Self::Legacy(_) => Ok(()),
        }
    }

    pub(crate) async fn prepare(
        self,
        manager: &mut OrderManager,
        config: &crate::LiveTradingConfig,
        registry: &apexes_core::registry::Registry,
    ) -> Result<(S, Option<DateTime<Utc>>, Option<RecoveredStrategyLifecycle>)> {
        let result = self.prepare_inner(manager, config, registry).await;
        if result.is_err() {
            manager.report_health_fault("live strategy checkpoint restoration refused");
            if let Some(gate) = &config.kill_switch {
                gate.fault("live strategy checkpoint restoration refused");
            }
        }
        result
    }

    async fn prepare_inner(
        self,
        manager: &mut OrderManager,
        config: &crate::LiveTradingConfig,
        registry: &apexes_core::registry::Registry,
    ) -> Result<(S, Option<DateTime<Utc>>, Option<RecoveredStrategyLifecycle>)> {
        match self {
            Self::Legacy(strategy) => {
                manager.check_legacy_strategy_startup().await?;
                Ok((strategy, None, None))
            }
            Self::Restore {
                mut active,
                candidate,
                selection,
            } => {
                // A market-only checkpoint cannot reconstruct pending timers.
                // Refuse before consuming the single-use durable claim.
                if active.timer_capacity().is_some() || candidate.timer_capacity().is_some() {
                    return Err(StrategyRecoveryError::UnsupportedTimers);
                }
                let same_gate = manager
                    .submission_gate()
                    .zip(config.kill_switch.as_ref())
                    .is_some_and(|(a, b)| std::sync::Arc::ptr_eq(&a, b));
                if !same_gate {
                    return Err(StrategyRecoveryError::StartupConfig);
                }
                if !manager.matches_restored_spot_scope(&config.instruments) {
                    return Err(StrategyRecoveryError::StartupScope);
                }
                selection.validate()?;
                if selection.launch_policy_sha256.is_some() {
                    let evidence = registry
                        .try_one::<IndependentLaunchPolicy>()
                        .map_err(|_| StrategyRecoveryError::LaunchPolicyMismatch)?
                        .ok_or(StrategyRecoveryError::LaunchPolicyMismatch)?;
                    selection.verify_launch_policy(&evidence.0)?;
                }
                if selection.connected_database_sha256.is_some() {
                    let expected = selection.connected_database_identity()?;
                    manager
                        .verify_connected_database(&expected)
                        .await
                        .map_err(|_| StrategyRecoveryError::DatabaseIdentityMismatch)?;
                }
                let receipt = selection.receipt();
                if selection.source_sha256().is_some_and(|expected| {
                    active.checkpoint_source_sha256() != Some(expected)
                        || candidate.checkpoint_source_sha256() != Some(expected)
                }) {
                    return Err(CheckpointError::Identity.into());
                }
                apexes_strategy::checkpoint::verify_strategy_config(&active, &receipt.identity)?;
                apexes_strategy::checkpoint::verify_strategy_config(&candidate, &receipt.identity)?;
                let bytes = manager
                    .claim_strategy_startup(
                        receipt,
                        &selection.inventory_owner_sha256,
                        &config.ems_postgres_url,
                    )
                    .await?;
                restore(
                    &mut active,
                    candidate,
                    &bytes,
                    &receipt.identity,
                    receipt.cursor,
                )?;
                Ok((active, Some(receipt.cursor.observed_at), None))
            }
            Self::RestoreWithWarmupReview {
                mut active,
                candidate,
                selection,
                warmup_review,
            } => {
                let same_gate = manager
                    .submission_gate()
                    .zip(config.kill_switch.as_ref())
                    .is_some_and(|(a, b)| std::sync::Arc::ptr_eq(&a, b));
                if !same_gate {
                    return Err(StrategyRecoveryError::StartupConfig);
                }
                if !manager.matches_restored_spot_scope(&config.instruments) {
                    return Err(StrategyRecoveryError::StartupScope);
                }
                Self::verify_restore_with_warmup_review(
                    &active,
                    &candidate,
                    &selection,
                    &warmup_review,
                    &config.instruments,
                    registry,
                )?;
                if selection.connected_database_sha256.is_some() {
                    let expected = selection.connected_database_identity()?;
                    manager
                        .verify_connected_database(&expected)
                        .await
                        .map_err(|_| StrategyRecoveryError::DatabaseIdentityMismatch)?;
                }
                let receipt = selection.receipt();
                let bytes = manager
                    .claim_strategy_startup(
                        receipt,
                        &selection.inventory_owner_sha256,
                        &config.ems_postgres_url,
                    )
                    .await?;
                restore(
                    &mut active,
                    candidate,
                    &bytes,
                    &receipt.identity,
                    receipt.cursor,
                )?;
                Ok((active, Some(receipt.cursor.observed_at), None))
            }
            Self::RestoreCoherent {
                active,
                candidate,
                selection,
            } => {
                Self::prepare_coherent(
                    active, candidate, selection, None, manager, config, registry,
                )
                .await
            }
            Self::RestoreCoherentWithWarmupReview {
                active,
                candidate,
                selection,
                warmup_review,
            } => {
                Self::prepare_coherent(
                    active,
                    candidate,
                    selection,
                    Some(warmup_review),
                    manager,
                    config,
                    registry,
                )
                .await
            }
        }
    }

    async fn prepare_coherent(
        mut active: S,
        candidate: S,
        selection: Box<crate::CoherentRecoverySelection>,
        warmup_review: Option<Box<crate::warmup_review::WarmupReviewReceipt>>,
        manager: &mut OrderManager,
        config: &crate::LiveTradingConfig,
        registry: &apexes_core::registry::Registry,
    ) -> Result<(S, Option<DateTime<Utc>>, Option<RecoveredStrategyLifecycle>)> {
        if active.timer_capacity().is_some() || candidate.timer_capacity().is_some() {
            return Err(StrategyRecoveryError::UnsupportedTimers);
        }
        let same_gate = manager
            .submission_gate()
            .zip(config.kill_switch.as_ref())
            .is_some_and(|(a, b)| std::sync::Arc::ptr_eq(&a, b));
        if !same_gate {
            return Err(StrategyRecoveryError::StartupConfig);
        }
        if !manager.matches_restored_spot_scope(&config.instruments) {
            return Err(StrategyRecoveryError::StartupScope);
        }
        if let Some(warmup_review) = warmup_review.as_ref() {
            Self::verify_coherent_with_warmup_review(
                &active,
                &candidate,
                &selection,
                warmup_review,
                &config.instruments,
                registry,
            )?;
        }
        selection
            .encode()
            .map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        let predecessor = selection.predecessor();
        predecessor.validate()?;
        if predecessor.launch_policy_sha256.is_some() {
            let evidence = registry
                .try_one::<IndependentLaunchPolicy>()
                .map_err(|_| StrategyRecoveryError::LaunchPolicyMismatch)?
                .ok_or(StrategyRecoveryError::LaunchPolicyMismatch)?;
            predecessor.verify_launch_policy(&evidence.0)?;
        }
        if let Some(expected) = predecessor.expected_database()? {
            manager
                .verify_connected_database(&expected)
                .await
                .map_err(|_| StrategyRecoveryError::DatabaseIdentityMismatch)?;
        }
        let receipt = selection.receipt();
        if receipt.version != 2 || receipt.ems.is_none() {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        if predecessor.source_sha256().is_some_and(|expected| {
            active.checkpoint_source_sha256() != Some(expected)
                || candidate.checkpoint_source_sha256() != Some(expected)
        }) {
            return Err(CheckpointError::Identity.into());
        }
        apexes_strategy::checkpoint::verify_strategy_config(&active, &receipt.checkpoint.identity)?;
        apexes_strategy::checkpoint::verify_strategy_config(
            &candidate,
            &receipt.checkpoint.identity,
        )?;
        // Read and prepare every in-memory recovery component before
        // consuming the one-time durable claim. The claim transaction
        // below revalidates this exact selected snapshot.
        let inspected = manager
            .inspect_coherent_strategy_startup(
                predecessor.receipt(),
                receipt,
                predecessor.owner_fingerprint(),
                &config.ems_postgres_url,
            )
            .await?;
        let capture_bytes = inspected
            .capture
            .as_deref()
            .ok_or(StrategyRecoveryError::MissingCapture)?;
        let capture = apexes_backtest::observation_receipt::CapturedObservations::decode_durable(
            capture_bytes,
            predecessor.receipt().cursor,
            receipt.checkpoint.cursor,
        )
        .map_err(|error| match error {
            apexes_backtest::observation_receipt::ObservationError::Cursor => {
                StrategyRecoveryError::CaptureCursor
            }
            _ => StrategyRecoveryError::CaptureDecode,
        })?;
        capture.validate_for_recovery()?;

        // Reconstruct both stateful risk components in isolation. The
        // selected capture must agree with independently configured
        // pristine registrations before any live candidate is replaced.
        let configured_risk = registry
            .try_one::<std::sync::Arc<apexes_risk::CompositeRiskChecker>>()
            .map_err(|_| StrategyRecoveryError::RiskRegistration)?;
        let pristine_registered = configured_risk
            .as_ref()
            .map(|checker| checker.inspect_registered_state())
            .transpose()?;
        let risk_candidate = match (
            capture.registered_risk.as_ref(),
            pristine_registered.as_ref(),
        ) {
            (Some(retained), Some(pristine)) => Some(retained.restore_candidate(pristine)?),
            (None, None) => None,
            _ => return Err(StrategyRecoveryError::RiskRegistration),
        };
        let pristine_market = config
            .market_condition_config
            .as_ref()
            .map(|market_config| {
                apexes_risk::MarketConditionMonitor::new(market_config.clone()).inspect_checkpoint()
            })
            .transpose()?;
        let market_condition_monitor =
            match (capture.market_monitor.as_ref(), pristine_market.as_ref()) {
                (Some(retained), Some(pristine)) => Some(retained.restore_candidate(pristine)?),
                (None, None) => None,
                _ => return Err(StrategyRecoveryError::RiskRegistration),
            };

        let all_fills = inspected
            .fills
            .iter()
            .cloned()
            .map(apexes_core::Fill::try_from)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| StrategyRecoveryError::FillRows)?;
        let fills = crate::recovery_ledger::select_capture_fills(&capture, &all_fills)?;
        let initial_ledger = crate::recovery_ledger::restore_captured_ledger_candidate(
            &capture,
            &config.instruments,
            &fills,
        )?;
        let ledger_evidence = initial_ledger
            .inspect_evidence()
            .map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        let mut expected_scope = config
            .instruments
            .iter()
            .map(|instrument| (instrument.venue, instrument.symbol.clone()))
            .collect::<Vec<_>>();
        expected_scope.sort_by(|left, right| left.1.cmp(&right.1));
        let balances_match = initial_ledger.balances().iter().all(|(asset, amount)| {
            config
                .initial_balances
                .get(asset)
                .copied()
                .unwrap_or(Decimal::ZERO)
                == *amount
        }) && config.initial_balances.iter().all(|(asset, amount)| {
            initial_ledger
                .balances()
                .get(asset)
                .copied()
                .unwrap_or(Decimal::ZERO)
                == *amount
        });
        if ledger_evidence.scope != expected_scope
            || !balances_match
            || initial_ledger.positions() != &config.initial_positions
        {
            return Err(StrategyRecoveryError::StartupConfig);
        }
        if let Some(ems) = inspected.ems.as_ref() {
            let lifecycle = ems.lifecycle()?;
            lifecycle.validate_orders(&inspected.orders)?;
            lifecycle.child_execution_views(&inspected.orders, &inspected.fills)?;
        } else if receipt.version == 2 {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        let parent_callbacks = if let Some(ems) = inspected.ems.as_ref() {
            ems.lifecycle()?
                .callbacks
                .into_iter()
                .map(|callback| {
                    let phase = match callback.phase.as_str() {
                        "completed" => ParentPhase::Completed,
                        "cancelled" => ParentPhase::Cancelled,
                        "failed" => ParentPhase::Failed,
                        _ => return Err(StrategyRecoveryError::InvalidReceipt),
                    };
                    Ok(ParentCallbackCheckpoint {
                        parent_id: ParentOrderId(callback.parent_id),
                        intent_id: IntentId(callback.intent_ordinal),
                        phase,
                    })
                })
                .collect::<Result<Vec<_>>>()?
        } else {
            Vec::new()
        };
        restore(
            &mut active,
            candidate,
            &inspected.envelope,
            &receipt.checkpoint.identity,
            receipt.checkpoint.cursor,
        )?;
        if apexes_strategy::checkpoint::capture(
            &active,
            receipt.checkpoint.identity.clone(),
            receipt.checkpoint.cursor,
        )? != inspected.envelope
        {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        let snapshot = manager
            .claim_coherent_strategy_startup(
                predecessor.receipt(),
                receipt,
                predecessor.owner_fingerprint(),
                &config.ems_postgres_url,
            )
            .await?;
        let claimed_all_fills = snapshot
            .fills
            .iter()
            .cloned()
            .map(apexes_core::Fill::try_from)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| StrategyRecoveryError::FillRows)?;
        let claimed_fills =
            crate::recovery_ledger::select_capture_fills(&capture, &claimed_all_fills)?;
        if snapshot.envelope != inspected.envelope
            || snapshot.capture != inspected.capture
            || snapshot.orders != inspected.orders
            || claimed_fills != fills
            || snapshot.accepted_intents != inspected.accepted_intents
            || snapshot.fill_delivery_order != inspected.fill_delivery_order
            || snapshot.terminal_delivery_order != inspected.terminal_delivery_order
            || snapshot.ems != inspected.ems
        {
            return Err(StrategyRecoveryError::SnapshotChanged);
        }
        Ok((
            active,
            Some(receipt.checkpoint.cursor.observed_at),
            Some(RecoveredStrategyLifecycle {
                parent_callbacks,
                last_intent: receipt.last_intent,
                run_scope: receipt.run_scope,
                initial_ledger: Some(initial_ledger),
                risk_candidate,
                market_condition_monitor,
            }),
        ))
    }
}

impl RecoverySelection {
    /// Fresh timer initialization is deliberately not restoration. Exact
    /// independently selected seed bytes must match the already constructed
    /// strategy before the empty-history one-time claim is consumed.
    pub(crate) async fn prepare_fresh_timer<S: Strategy>(
        &self,
        active: &S,
        manager: &mut OrderManager,
        config: &crate::LiveTradingConfig,
        registry: &apexes_core::registry::Registry,
    ) -> Result<()> {
        if active.timer_capacity().is_none() {
            return Err(StrategyRecoveryError::UnsupportedTimers);
        }
        let same_gate = manager
            .submission_gate()
            .zip(config.kill_switch.as_ref())
            .is_some_and(|(a, b)| std::sync::Arc::ptr_eq(&a, b));
        if !same_gate
            || !config.initial_positions.is_empty()
            || config.control.is_some()
            || config.auto_derisk_live
        {
            return Err(StrategyRecoveryError::StartupConfig);
        }
        if !manager.matches_restored_spot_scope(&config.instruments) {
            return Err(StrategyRecoveryError::StartupScope);
        }
        self.validate()?;
        if self.launch_policy_sha256.is_some() {
            let evidence = registry
                .try_one::<IndependentLaunchPolicy>()
                .map_err(|_| StrategyRecoveryError::LaunchPolicyMismatch)?
                .ok_or(StrategyRecoveryError::LaunchPolicyMismatch)?;
            self.verify_launch_policy(&evidence.0)?;
        }
        if self.connected_database_sha256.is_some() {
            manager
                .verify_connected_database(&self.connected_database_identity()?)
                .await
                .map_err(|_| StrategyRecoveryError::DatabaseIdentityMismatch)?;
        }
        if self
            .source_sha256()
            .is_some_and(|expected| active.checkpoint_source_sha256() != Some(expected))
        {
            return Err(CheckpointError::Identity.into());
        }
        let seed = apexes_strategy::checkpoint::capture(
            active,
            self.receipt.identity.clone(),
            self.receipt.cursor,
        )?;
        if apexes_strategy::checkpoint::verify_checkpoint(
            &seed,
            &self.receipt.identity,
            self.receipt.cursor,
        )? != self.receipt
        {
            return Err(StrategyRecoveryError::PublicationMismatch);
        }
        let bytes = manager
            .claim_strategy_startup(
                &self.receipt,
                &self.inventory_owner_sha256,
                &config.ems_postgres_url,
            )
            .await?;
        if seed != bytes {
            return Err(StrategyRecoveryError::PublicationMismatch);
        }
        Ok(())
    }

    pub(crate) fn fresh_timer_database(
        &self,
    ) -> Result<Option<apexes_oms::ConnectedDatabaseIdentity>> {
        self.connected_database_sha256
            .as_ref()
            .map(|_| self.connected_database_identity())
            .transpose()
    }
}

/// Exclude source events at or before the restored observation boundary;
/// a closed bar is available at its close, not at its open. This is only
/// a conservative lower-bound filter, not proof of gap-free warm-up.
pub(crate) fn event_after_checkpoint(event: &MarketEvent, through: DateTime<Utc>) -> bool {
    let at = match event {
        MarketEvent::Tick(e) => e.timestamp,
        MarketEvent::Depth(e) => e.timestamp,
        MarketEvent::Trade(e) => e.timestamp,
        MarketEvent::MarkPrice(e) => e.timestamp,
        MarketEvent::Bar(e) => e.close_time,
    };
    at > through
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{Bar, BarInterval, Venue};
    use apexes_strategy::checkpoint::{StateCursor, StateIdentity};

    fn selection() -> RecoverySelection {
        RecoverySelection::new(
            "a".repeat(64),
            CheckpointReceipt {
                identity: StateIdentity {
                    strategy: "counter".into(),
                    revision: "1".into(),
                    config_sha256: "b".repeat(64),
                    scope: "live:owner:BTCUSDT".into(),
                    payload_version: 1,
                },
                cursor: StateCursor {
                    ordinal: 1,
                    observed_at: DateTime::from_timestamp(1_800_000_000, 123).unwrap(),
                },
                envelope_sha256: "c".repeat(64),
            },
            HashMap::from([("size".into(), Decimal::new(123, 2))]),
        )
        .unwrap()
    }

    #[test]
    fn independent_receipt_is_durable_bounded_canonical_and_never_overwritten() {
        let directory =
            std::env::temp_dir().join(format!("apexes-recovery-receipt-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&directory).unwrap();
        let path = directory.join("selected.json");
        let selection = selection();
        selection.write_new(&path).unwrap();
        let before = std::fs::read(&path).unwrap();
        assert_eq!(
            RecoverySelection::read(&path).unwrap().receipt(),
            selection.receipt()
        );
        assert_eq!(
            RecoverySelection::read(&path).unwrap().initial_params(),
            selection.initial_params()
        );
        assert!(selection.write_new(&path).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        for invalid in [
            before[..before.len() - 1].to_vec(),
            [before, b" ".to_vec()].concat(),
            vec![b'x'; MAX_RECEIPT_FILE_BYTES + 1],
        ] {
            std::fs::write(&path, invalid).unwrap();
            assert!(RecoverySelection::read(&path).is_err());
        }
        assert!(RecoverySelection::read(&directory).is_err());
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn source_pinned_receipt_version_requires_exact_canonical_digest() {
        let old = selection();
        assert!(old.source_sha256().is_none());
        let old_bytes = old.encode().unwrap();
        assert!(!String::from_utf8_lossy(&old_bytes).contains("source_sha256"));
        let pinned = RecoverySelection::new_source_pinned(
            old.inventory_owner_sha256.clone(),
            old.receipt.clone(),
            old.initial_params(),
            "d".repeat(64),
        )
        .unwrap();
        let bytes = pinned.encode().unwrap();
        let read: RecoverySelection = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(read.encode().unwrap(), bytes);
        assert_eq!(read.source_sha256(), Some("d".repeat(64).as_str()));
        let mut missing = pinned.clone();
        missing.source_sha256 = None;
        assert!(missing.encode().is_err());
        let mut wrong_version = pinned.clone();
        wrong_version.version = 1;
        assert!(wrong_version.encode().is_err());
        assert!(
            RecoverySelection::new_source_pinned(
                old.inventory_owner_sha256.clone(),
                old.receipt.clone(),
                old.initial_params(),
                "D".repeat(64)
            )
            .is_err()
        );
    }

    #[test]
    fn launch_pinned_receipt_requires_both_digests() {
        let old = selection();
        let pinned = RecoverySelection::new_launch_pinned(
            old.inventory_owner_sha256.clone(),
            old.receipt.clone(),
            old.initial_params(),
            "d".repeat(64),
            "e".repeat(64),
        )
        .unwrap();
        let bytes = pinned.encode().unwrap();
        let read: RecoverySelection = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(read.encode().unwrap(), bytes);
        assert!(read.verify_launch_policy(&"e".repeat(64)).is_ok());
        assert!(matches!(
            read.verify_launch_policy(&"a".repeat(64)),
            Err(StrategyRecoveryError::LaunchPolicyMismatch)
        ));
        assert!(old.verify_launch_policy(&"e".repeat(64)).is_err());
        let mut missing = pinned.clone();
        missing.launch_policy_sha256 = None;
        assert!(missing.encode().is_err());
        let mut missing_source = pinned.clone();
        missing_source.source_sha256 = None;
        assert!(missing_source.encode().is_err());
        let mut wrong_version = pinned.clone();
        wrong_version.version = 2;
        assert!(wrong_version.encode().is_err());
        assert!(
            RecoverySelection::new_launch_pinned(
                old.inventory_owner_sha256,
                old.receipt,
                HashMap::new(),
                "d".repeat(64),
                "E".repeat(64)
            )
            .is_err()
        );
    }

    #[test]
    fn database_pinned_receipt_requires_all_three_digests() {
        let old = selection();
        let database = apexes_oms::ConnectedDatabaseIdentity::from_sha256("c".repeat(64)).unwrap();
        let pinned = RecoverySelection::new_database_pinned(
            old.inventory_owner_sha256.clone(),
            old.receipt.clone(),
            old.initial_params(),
            "d".repeat(64),
            "e".repeat(64),
            &database,
        )
        .unwrap();
        let bytes = pinned.encode().unwrap();
        let read: RecoverySelection = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(read.encode().unwrap(), bytes);
        assert_eq!(read.connected_database_identity().unwrap(), database);
        assert!(old.connected_database_identity().is_err());
        let mut missing = pinned.clone();
        missing.connected_database_sha256 = None;
        assert!(missing.encode().is_err());
        let mut malformed = pinned.clone();
        malformed.connected_database_sha256 = Some("C".repeat(64));
        assert!(malformed.encode().is_err());
        let mut wrong_version = pinned;
        wrong_version.version = 3;
        assert!(wrong_version.encode().is_err());
    }

    #[test]
    fn restored_boundary_is_strict_and_uses_bar_close() {
        let through = selection().receipt().cursor.observed_at;
        let mut bar = Bar {
            venue: Venue::Binance,
            symbol: "BTCUSDT".into(),
            interval: BarInterval::OneSecond,
            open: Decimal::ONE,
            high: Decimal::ONE,
            low: Decimal::ONE,
            close: Decimal::ONE,
            volume: Decimal::ONE,
            open_time: through - chrono::TimeDelta::seconds(1),
            close_time: through,
        };
        assert!(!event_after_checkpoint(
            &MarketEvent::Bar(bar.clone()),
            through
        ));
        bar.close_time += chrono::TimeDelta::nanoseconds(1);
        assert!(event_after_checkpoint(&MarketEvent::Bar(bar), through));
    }

    #[test]
    fn coherent_warmup_review_pre_claim_inputs_refuse_scope_policy_and_provenance_mismatch() {
        use crate::WarmupReviewReceipt;
        use crate::warmup_review::encode_instruments;
        use apexes_core::{AssetClass, Instrument, MarketType, registry::Registry};
        use apexes_oms::{
            CoherentCheckpointReceipt, EmsCheckpointReceipt, EmsParentCallbackReceipt,
        };
        use apexes_strategy::{OrderIntent, StrategyContext};
        use sha2::{Digest, Sha256};

        struct DummyStrategy {
            config_sha256: String,
            source_sha256: String,
        }
        impl Strategy for DummyStrategy {
            fn on_market_event(
                &mut self,
                _: &MarketEvent,
                _: &StrategyContext,
            ) -> Vec<OrderIntent> {
                vec![]
            }
            fn checkpoint_schema_version(&self) -> Option<u32> {
                Some(1)
            }
            fn checkpoint_config_sha256(&self) -> Option<&str> {
                Some(&self.config_sha256)
            }
            fn checkpoint_source_sha256(&self) -> Option<&str> {
                Some(&self.source_sha256)
            }
        }

        let base = selection();
        let source_sha256 = "d".repeat(64);
        let policy_sha256 = "e".repeat(64);
        let predecessor = RecoverySelection::new_launch_pinned(
            base.inventory_owner_sha256.clone(),
            base.receipt.clone(),
            base.initial_params(),
            source_sha256.clone(),
            policy_sha256.clone(),
        )
        .unwrap();
        let mut next_receipt = base.receipt.clone();
        next_receipt.cursor.ordinal += 1;
        next_receipt.cursor.observed_at += chrono::TimeDelta::seconds(1);
        let boundary = CoherentCheckpointReceipt {
            version: 2,
            checkpoint: next_receipt,
            order_count: 1,
            fill_count: 1,
            fill_sequence: 2,
            terminal_sequence: 3,
            last_intent: 1,
            run_scope: uuid::Uuid::new_v4(),
            journal_sha256: "f".repeat(64),
            capture_sha256: None,
            ems: Some(EmsCheckpointReceipt {
                parent_count: 1,
                child_count: 1,
                allocation_count: 1,
                journal_sha256: "3".repeat(64),
                parent_callbacks: vec![EmsParentCallbackReceipt {
                    parent_id: uuid::Uuid::new_v4(),
                    intent_ordinal: 1,
                    phase: "completed".into(),
                }],
            }),
        };
        let coherent =
            crate::CoherentRecoverySelection::new(predecessor.clone(), boundary).unwrap();
        let instrument = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            Decimal::new(1, 2),
            Decimal::new(1, 3),
            Decimal::ONE,
        )
        .unwrap();
        let instruments = vec![instrument.clone()];
        let selection_sha256 = format!("{:x}", Sha256::digest(predecessor.encode().unwrap()));
        let instruments_sha256 = format!(
            "{:x}",
            Sha256::digest(encode_instruments(&instruments).unwrap())
        );
        let warmup_review = WarmupReviewReceipt {
            schema_version: 1,
            kind: "offline_source_pinned_warmup_review".into(),
            selection_sha256,
            opening_sha256: "4".repeat(64),
            instruments_sha256,
            observations_sha256: "5".repeat(64),
            source_sha256: source_sha256.clone(),
            checkpoint: predecessor.receipt().clone(),
            instrument_count: 1,
            replayed_observations: 1,
            checkpoint_matches: true,
            source_completeness_verified: false,
            source_authenticity_verified: false,
            actual_runtime_continuity_verified: false,
            database_replayed: false,
            startup_authorized: false,
            execution_authorized: false,
        };

        let make_dummy = |src: &str| DummyStrategy {
            config_sha256: base.receipt.identity.config_sha256.clone(),
            source_sha256: src.to_string(),
        };
        let registry = Registry::new();
        registry
            .register::<IndependentLaunchPolicy, ()>(
                (),
                IndependentLaunchPolicy::new(policy_sha256).unwrap(),
            )
            .unwrap();

        let startup = StrategyStartup::RestoreCoherentWithWarmupReview {
            active: make_dummy(&source_sha256),
            candidate: make_dummy(&source_sha256),
            selection: Box::new(coherent.clone()),
            warmup_review: Box::new(warmup_review.clone()),
        };
        startup
            .verify_pre_claim_inputs(&instruments, &registry)
            .unwrap();

        // Scope mismatch refuses
        let mut wrong_inst = instrument;
        wrong_inst.tick_size = Decimal::ONE;
        assert!(matches!(
            startup.verify_pre_claim_inputs(&[wrong_inst], &registry),
            Err(StrategyRecoveryError::WarmupReviewMismatch)
        ));

        // Policy missing or mismatch refuses
        let empty_registry = Registry::new();
        assert!(matches!(
            startup.verify_pre_claim_inputs(&instruments, &empty_registry),
            Err(StrategyRecoveryError::LaunchPolicyMismatch)
        ));
        let wrong_registry = Registry::new();
        wrong_registry
            .register::<IndependentLaunchPolicy, ()>(
                (),
                IndependentLaunchPolicy::new("9".repeat(64)).unwrap(),
            )
            .unwrap();
        assert!(matches!(
            startup.verify_pre_claim_inputs(&instruments, &wrong_registry),
            Err(StrategyRecoveryError::LaunchPolicyMismatch)
        ));

        // Provenance mismatch refuses
        let mut bad_review = warmup_review.clone();
        bad_review.selection_sha256 = "0".repeat(64);
        assert!(matches!(
            StrategyStartup::RestoreCoherentWithWarmupReview {
                active: make_dummy(&source_sha256),
                candidate: make_dummy(&source_sha256),
                selection: Box::new(coherent.clone()),
                warmup_review: Box::new(bad_review),
            }
            .verify_pre_claim_inputs(&instruments, &registry),
            Err(StrategyRecoveryError::WarmupReviewMismatch)
        ));

        // Source mismatch refuses
        assert!(matches!(
            StrategyStartup::RestoreCoherentWithWarmupReview {
                active: make_dummy(&"0".repeat(64)),
                candidate: make_dummy(&source_sha256),
                selection: Box::new(coherent),
                warmup_review: Box::new(warmup_review),
            }
            .verify_pre_claim_inputs(&instruments, &registry),
            Err(StrategyRecoveryError::Restore(CheckpointError::Identity))
        ));
    }
}
