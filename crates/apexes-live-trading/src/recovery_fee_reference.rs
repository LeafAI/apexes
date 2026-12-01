//! Independently selected offline conversion observations for F04.05.
//! The digest commits supplied observations, not their authenticity or
//! completeness at an external exchange. No execution or restore methods.
use crate::{
    recovery_collection_receipt::digest,
    recovery_ledger::LedgerContinuityError as E,
    strategy_recovery::{digest_valid, read_bounded_receipt_file, write_receipt_file},
};
use apexes_core::Venue;
use apexes_oms::CoherentCheckpointReceipt;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::path::Path;

const MAX_ROWS: usize = 16384;
const MAX_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeeReferenceObservation {
    pub venue: Venue,
    pub asset: String,
    pub quote: String,
    /// Consumer availability, not merely an exchange event timestamp.
    pub available_at: DateTime<Utc>,
    pub rate: Decimal,
}

fn asset_valid(asset: &str) -> bool {
    !asset.is_empty()
        && asset.len() <= 24
        && asset
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

fn key(r: &FeeReferenceObservation) -> (&str, &str, DateTime<Utc>) {
    (&r.asset, &r.quote, r.available_at)
}

/// Exact reference input selected independently of captured ledger state.
/// Source digest identifies a separately retained input artifact; it does
/// not authenticate an exchange or prove a complete market history.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeeReferenceReceipt {
    version: u32,
    boundary: CoherentCheckpointReceipt,
    owner_sha256: String,
    source_sha256: String,
    rows: Vec<FeeReferenceObservation>,
    sha256: String,
}

impl FeeReferenceReceipt {
    pub fn build(
        boundary: &CoherentCheckpointReceipt,
        owner_sha256: &str,
        source_sha256: &str,
        rows: Vec<FeeReferenceObservation>,
    ) -> Result<Self, E> {
        let mut receipt = Self {
            version: 1,
            boundary: boundary.clone(),
            owner_sha256: owner_sha256.into(),
            source_sha256: source_sha256.into(),
            rows,
            sha256: String::new(),
        };
        receipt.validate_shape()?;
        receipt.sha256 = receipt.calculate_digest()?;
        Ok(receipt)
    }

    fn validate_shape(&self) -> Result<(), E> {
        if self.version != 1
            || self.boundary.version != 1
            || self.boundary.run_scope.is_nil()
            || self.boundary.checkpoint.cursor.ordinal == 0
            || !digest_valid(&self.boundary.checkpoint.envelope_sha256)
            || !digest_valid(&self.boundary.journal_sha256)
            || !self
                .boundary
                .capture_sha256
                .as_deref()
                .is_some_and(digest_valid)
            || !digest_valid(&self.owner_sha256)
            || !digest_valid(&self.source_sha256)
            || self.rows.len() > MAX_ROWS
            || !self.rows.windows(2).all(|w| key(&w[0]) < key(&w[1]))
            || self.rows.iter().any(|r| {
                r.venue != Venue::Binance
                    || !asset_valid(&r.asset)
                    || !asset_valid(&r.quote)
                    || r.asset == r.quote
                    || r.rate <= Decimal::ZERO
                    || r.available_at > self.boundary.checkpoint.cursor.observed_at
            })
        {
            return Err(E::FeeMismatch);
        }
        Ok(())
    }

    fn calculate_digest(&self) -> Result<String, E> {
        digest(
            b"apexes-fee-reference-v1:",
            &(
                self.version,
                &self.boundary,
                &self.owner_sha256,
                &self.source_sha256,
                &self.rows,
            ),
        )
        .map_err(|_| E::FeeMismatch)
    }

    pub fn sha256(&self) -> &str {
        &self.sha256
    }

    pub fn verify(
        &self,
        boundary: &CoherentCheckpointReceipt,
        owner: &str,
        source: &str,
        expected: &str,
    ) -> Result<(), E> {
        self.validate_shape()?;
        if &self.boundary != boundary
            || self.owner_sha256 != owner
            || self.source_sha256 != source
            || self.sha256 != expected
            || self.sha256 != self.calculate_digest()?
        {
            return Err(E::Identity);
        }
        Ok(())
    }

    fn encode(&self) -> Result<Vec<u8>, E> {
        self.verify(
            &self.boundary,
            &self.owner_sha256,
            &self.source_sha256,
            &self.sha256,
        )?;
        let bytes = serde_json::to_vec(self).map_err(|_| E::FeeMismatch)?;
        if bytes.len() > MAX_BYTES {
            return Err(E::FeeMismatch);
        }
        Ok(bytes)
    }

    pub fn write_new(&self, path: &Path) -> Result<(), E> {
        write_receipt_file(path, &self.encode()?).map_err(|_| E::FeeMismatch)
    }

    pub fn read_verified(
        path: &Path,
        boundary: &CoherentCheckpointReceipt,
        owner: &str,
        source: &str,
        expected: &str,
    ) -> Result<Self, E> {
        let bytes = read_bounded_receipt_file(path, MAX_BYTES).map_err(|_| E::FeeMismatch)?;
        Self::decode_verified(&bytes, boundary, owner, source, expected)
    }

    pub fn decode_verified(
        bytes: &[u8],
        boundary: &CoherentCheckpointReceipt,
        owner: &str,
        source: &str,
        expected: &str,
    ) -> Result<Self, E> {
        if bytes.is_empty() || bytes.len() > MAX_BYTES {
            return Err(E::FeeMismatch);
        }
        let receipt: Self = serde_json::from_slice(bytes).map_err(|_| E::FeeMismatch)?;
        receipt.verify(boundary, owner, source, expected)?;
        if receipt.encode()? != bytes {
            return Err(E::FeeMismatch);
        }
        Ok(receipt)
    }
}
