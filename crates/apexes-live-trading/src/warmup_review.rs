//! Operator-facing, read-only warm-up evidence review.
//! No database, account, executor, checkpoint restore or startup claim.
use std::path::Path;

use apexes_backtest::observation_receipt::ObservationReceipt;
use apexes_core::Instrument;
use apexes_strategy::checkpoint::CheckpointReceipt;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    OpeningObservationEvidence, RecoverySelection, WarmupInspectionError,
    inspect_retained_source_pinned_warmup,
    strategy_recovery::{
        MAX_RECEIPT_FILE_BYTES, StrategyRecoveryError, digest_valid, read_bounded_receipt_file,
    },
};

const MAX_SCOPE_BYTES: usize = 256 * 1024;
const MAX_SOURCE_BYTES: u64 = 4 * 1024 * 1024;
const WARMUP_REVIEW_KIND: &str = "offline_source_pinned_warmup_review";

#[derive(Debug, thiserror::Error)]
pub enum ReviewError {
    #[error("selected warm-up input is not a bounded regular file")]
    File,
    #[error("invalid independently selected input digest")]
    Digest,
    #[error("selected instrument scope is invalid or noncanonical")]
    Scope,
    #[error("invalid or noncanonical warm-up review receipt")]
    Receipt,
    #[error("warm-up review receipt does not match launch scope or provenance")]
    LaunchMismatch,
    #[error("selected recovery receipt refused: {0}")]
    Selection(#[from] StrategyRecoveryError),
    #[error("selected warm-up replay refused: {0}")]
    Replay(#[from] WarmupInspectionError),
}

/// Paths are explicitly selected by the operator; no discovery or latest-file
/// fallback. Pins come from independent custody, not from the current files.
#[derive(Clone, Copy)]
pub struct SelectedFile<'a> {
    pub path: &'a Path,
    pub sha256: &'a str,
}

pub struct SelectedWarmup<'a> {
    pub recovery: SelectedFile<'a>,
    pub opening: SelectedFile<'a>,
    pub instruments: SelectedFile<'a>,
    pub observations: SelectedFile<'a>,
    /// Its original source digest is already bound by the recovery selection.
    pub script: &'a Path,
}

/// Deterministic evidence of exact replay parity, not a portable startup
/// selection or proof of external observation completeness.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WarmupReviewReceipt {
    pub schema_version: u32,
    pub kind: String,
    pub selection_sha256: String,
    pub opening_sha256: String,
    pub instruments_sha256: String,
    pub observations_sha256: String,
    pub source_sha256: String,
    pub checkpoint: CheckpointReceipt,
    pub instrument_count: usize,
    pub replayed_observations: usize,
    pub checkpoint_matches: bool,
    pub source_completeness_verified: bool,
    pub source_authenticity_verified: bool,
    pub actual_runtime_continuity_verified: bool,
    pub database_replayed: bool,
    pub startup_authorized: bool,
    pub execution_authorized: bool,
}

impl WarmupReviewReceipt {
    pub fn validate(&self) -> Result<(), ReviewError> {
        if self.schema_version != 1
            || self.kind != WARMUP_REVIEW_KIND
            || !self.checkpoint_matches
            || self.source_completeness_verified
            || self.source_authenticity_verified
            || self.actual_runtime_continuity_verified
            || self.database_replayed
            || self.startup_authorized
            || self.execution_authorized
            || !digest_valid(&self.selection_sha256)
            || !digest_valid(&self.opening_sha256)
            || !digest_valid(&self.instruments_sha256)
            || !digest_valid(&self.observations_sha256)
            || !digest_valid(&self.source_sha256)
            || !digest_valid(&self.checkpoint.envelope_sha256)
            || !digest_valid(&self.checkpoint.identity.config_sha256)
            || !matches!(self.checkpoint.identity.payload_version, 1 | 2)
            || self.checkpoint.cursor.ordinal == 0
            || self.instrument_count == 0
            || self.instrument_count > 128
        {
            return Err(ReviewError::Receipt);
        }
        Ok(())
    }

    fn decode(bytes: &[u8]) -> Result<Self, ReviewError> {
        let receipt: Self = serde_json::from_slice(bytes).map_err(|_| ReviewError::Receipt)?;
        receipt.validate()?;
        let canonical = serde_json::to_vec(&receipt).map_err(|_| ReviewError::Receipt)?;
        if canonical != bytes {
            return Err(ReviewError::Receipt);
        }
        Ok(receipt)
    }

    /// Read and canonically validate an explicitly selected warm-up review
    /// receipt file. Refuses missing, symlink, oversized, or noncanonical files.
    pub fn read(path: &Path) -> Result<Self, ReviewError> {
        regular(path)?;
        let bytes = read_bounded_receipt_file(path, MAX_RECEIPT_FILE_BYTES)
            .map_err(|_| ReviewError::Receipt)?;
        Self::decode(&bytes)
    }

    /// Read and validate an explicitly selected warm-up review receipt whose
    /// exact SHA-256 digest is pinned by the caller.
    pub fn read_selected(path: &Path, sha256: &str) -> Result<Self, ReviewError> {
        if !digest_valid(sha256) {
            return Err(ReviewError::Digest);
        }
        regular(path)?;
        let bytes = read_bounded_receipt_file(path, MAX_RECEIPT_FILE_BYTES)
            .map_err(|_| ReviewError::Receipt)?;
        if format!("{:x}", Sha256::digest(&bytes)) != sha256 {
            return Err(ReviewError::Digest);
        }
        Self::decode(&bytes)
    }

    /// Verify that this reviewed warm-up receipt matches the exact recovery
    /// selection, original source digest, checkpoint, and launch instrument scope.
    pub fn verify_matches_launch(
        &self,
        selection: &RecoverySelection,
        instruments: &[Instrument],
    ) -> Result<(), ReviewError> {
        self.validate()?;
        let selection_bytes = selection.encode()?;
        if format!("{:x}", Sha256::digest(&selection_bytes)) != self.selection_sha256 {
            return Err(ReviewError::LaunchMismatch);
        }
        if selection.source_sha256() != Some(self.source_sha256.as_str()) {
            return Err(ReviewError::LaunchMismatch);
        }
        if selection.receipt() != &self.checkpoint {
            return Err(ReviewError::LaunchMismatch);
        }
        let scope_bytes = encode_instruments(instruments)?;
        if format!("{:x}", Sha256::digest(&scope_bytes)) != self.instruments_sha256
            || instruments.len() != self.instrument_count
        {
            return Err(ReviewError::LaunchMismatch);
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct InstrumentSelection {
    schema_version: u32,
    instruments: Vec<Instrument>,
}

fn scope_valid(instruments: &[Instrument]) -> bool {
    let scope = instruments
        .iter()
        .map(|i| (i.venue, i.symbol.clone()))
        .collect::<Vec<_>>();
    ObservationReceipt::validate_scope(&scope).is_ok()
        && instruments.iter().all(|i| {
            i.venue.market_type() == i.market_type
                && i.tick_size > Decimal::ZERO
                && i.lot_size > Decimal::ZERO
                && i.multiplier > Decimal::ZERO
                && [i.base_currency.as_deref(), i.quote_currency.as_deref()]
                    .into_iter()
                    .flatten()
                    .all(|s| !s.is_empty() && s.len() <= 128 && !s.chars().any(char::is_control))
        })
}

/// Canonical scope bytes for independent retention alongside original
/// constructor inputs. Preserve the configured order, not a sorted or
/// inferred set of symbols. Do not reconstruct a missing scope from today.
pub fn encode_instruments(instruments: &[Instrument]) -> Result<Vec<u8>, ReviewError> {
    if !scope_valid(instruments) {
        return Err(ReviewError::Scope);
    }
    let bytes = serde_json::to_vec(&InstrumentSelection {
        schema_version: 1,
        instruments: instruments.to_vec(),
    })
    .map_err(|_| ReviewError::Scope)?;
    if bytes.len() > MAX_SCOPE_BYTES {
        return Err(ReviewError::Scope);
    }
    Ok(bytes)
}

fn decode_instruments(bytes: &[u8]) -> Result<Vec<Instrument>, ReviewError> {
    if bytes.is_empty() || bytes.len() > MAX_SCOPE_BYTES {
        return Err(ReviewError::Scope);
    }
    let value: InstrumentSelection =
        serde_json::from_slice(bytes).map_err(|_| ReviewError::Scope)?;
    // Exact canonical bytes also refuse unknown nested Instrument fields,
    // duplicated keys, alternate numeric encodings and trailing whitespace.
    if value.schema_version != 1 || encode_instruments(&value.instruments)? != bytes {
        return Err(ReviewError::Scope);
    }
    Ok(value.instruments)
}

fn regular(path: &Path) -> Result<u64, ReviewError> {
    // The caller controls the input directory and ancestors. This is not
    // hostile filesystem isolation; exact pins protect the admitted bytes.
    let metadata = std::fs::symlink_metadata(path).map_err(|_| ReviewError::File)?;
    if !metadata.is_file() || metadata.len() == 0 {
        return Err(ReviewError::File);
    }
    Ok(metadata.len())
}

/// Review all selected original inputs, then reconstruct a fresh isolated
/// interpreter. Call outside block_on with an entered Tokio runtime. The
/// original trusted script must be appropriate for no-order warm-up.
pub fn review_selected_warmup(
    selected: SelectedWarmup<'_>,
) -> Result<WarmupReviewReceipt, ReviewError> {
    for file in [
        selected.recovery,
        selected.opening,
        selected.instruments,
        selected.observations,
    ] {
        if !digest_valid(file.sha256) {
            return Err(ReviewError::Digest);
        }
        regular(file.path)?;
    }
    let selection =
        RecoverySelection::read_selected(selected.recovery.path, selected.recovery.sha256)?;
    let source = selection
        .source_sha256()
        .ok_or(WarmupInspectionError::SourceNotPinned)?;
    let opening = OpeningObservationEvidence::read_selected_envelope(
        selected.opening.path,
        selected.opening.sha256,
    )?;
    let scope_bytes = read_bounded_receipt_file(selected.instruments.path, MAX_SCOPE_BYTES)?;
    if format!("{:x}", Sha256::digest(&scope_bytes)) != selected.instruments.sha256 {
        return Err(ReviewError::Digest);
    }
    let instruments = decode_instruments(&scope_bytes)?;
    if regular(selected.script)? > MAX_SOURCE_BYTES {
        return Err(ReviewError::File);
    }
    let count = inspect_retained_source_pinned_warmup(
        &selection,
        selected.script,
        &instruments,
        &opening,
        selected.observations.path,
        selected.observations.sha256,
    )?;
    Ok(WarmupReviewReceipt {
        schema_version: 1,
        kind: WARMUP_REVIEW_KIND.into(),
        selection_sha256: selected.recovery.sha256.into(),
        opening_sha256: selected.opening.sha256.into(),
        instruments_sha256: selected.instruments.sha256.into(),
        observations_sha256: selected.observations.sha256.into(),
        source_sha256: source.into(),
        checkpoint: selection.receipt().clone(),
        instrument_count: instruments.len(),
        replayed_observations: count,
        checkpoint_matches: true,
        source_completeness_verified: false,
        source_authenticity_verified: false,
        actual_runtime_continuity_verified: false,
        database_replayed: false,
        startup_authorized: false,
        execution_authorized: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{AssetClass, MarketType, Venue};
    fn pair() -> Instrument {
        Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            Decimal::ONE,
            Decimal::ONE,
            Decimal::ONE,
        )
        .unwrap()
    }

    #[test]
    fn canonical_scope_refuses_invalid_and_ambiguous_inputs() {
        let pair = pair();
        let raw = encode_instruments(std::slice::from_ref(&pair)).unwrap();
        assert_eq!(decode_instruments(&raw).unwrap(), vec![pair.clone()]);
        for invalid in [
            vec![],
            vec![pair.clone(), pair.clone()],
            vec![pair.clone(); 129],
        ] {
            assert!(encode_instruments(&invalid).is_err());
        }
        let mut wrong = pair.clone();
        wrong.tick_size = Decimal::ZERO;
        assert!(encode_instruments(&[wrong]).is_err());
        let mut wrong = pair.clone();
        wrong.market_type = MarketType::AShare;
        assert!(encode_instruments(&[wrong]).is_err());
        let mut value: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        value["instruments"][0]["extra"] = serde_json::json!(true);
        assert!(decode_instruments(&serde_json::to_vec(&value).unwrap()).is_err());
        let mut value: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        value["schema_version"] = serde_json::json!(2);
        assert!(decode_instruments(&serde_json::to_vec(&value).unwrap()).is_err());
        let mut whitespace = raw.clone();
        whitespace.push(b'\n');
        assert!(decode_instruments(&whitespace).is_err());
    }
}
