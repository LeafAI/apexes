//! Strict, optional raw Spot trade ID interval consistency. The supplied
//! adjacent brackets are assertions, not authenticated exchange responses.
use super::{E, FeeTradeSource, FeeTradeSourceSelection, label, valid_trade};
use crate::strategy_recovery::{digest_valid, read_bounded_receipt_file, write_receipt_file};
use apexes_core::{AssetClass, Instrument, TradeEvent, Venue};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::Path};

const MAX_BYTES: usize = 512 * 1024;

/// Brackets must be the adjacent individual Spot trades surrounding the
/// selected source-time interval (predecessor, closing boundary].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawTradeBracket {
    pub before: TradeEvent,
    pub after: TradeEvent,
}

/// Separate selection commits all scoped symbols, including quiet ones.
/// Never interpret aggregate trade IDs as raw IDs or infer authenticity.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawTradeSequenceCoverage {
    pub version: u32,
    pub source_sha256: String,
    pub source_id: String,
    pub brackets: Vec<RawTradeBracket>,
}

#[derive(Clone, Copy)]
pub struct RawTradeSequenceSelection<'a> {
    pub bytes: &'a [u8],
    pub sha256: &'a str,
}

fn raw_id(t: &TradeEvent) -> Result<u64, E> {
    let s = t.trade_id.as_deref().ok_or(E::FeeMismatch)?;
    let n = s.parse::<u64>().map_err(|_| E::FeeMismatch)?;
    if !valid_trade(t) || n.to_string() != s || t.side.is_none() {
        return Err(E::FeeMismatch);
    }
    Ok(n)
}

impl RawTradeSequenceCoverage {
    fn validate(&self) -> Result<(), E> {
        if self.version != 1
            || !digest_valid(&self.source_sha256)
            || !label(&self.source_id)
            || self.brackets.is_empty()
            || self.brackets.len() > 128
            || !self
                .brackets
                .windows(2)
                .all(|w| w[0].before.symbol < w[1].before.symbol)
        {
            return Err(E::FeeMismatch);
        }
        for b in &self.brackets {
            if b.before.symbol != b.after.symbol
                || raw_id(&b.before)? >= raw_id(&b.after)?
                || b.before.timestamp > b.after.timestamp
            {
                return Err(E::FeeMismatch);
            }
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<Vec<u8>, E> {
        self.validate()?;
        let bytes = serde_json::to_vec(self).map_err(|_| E::FeeMismatch)?;
        if bytes.len() > MAX_BYTES {
            return Err(E::FeeMismatch);
        }
        Ok(bytes)
    }

    pub fn write_new(&self, path: &Path) -> Result<(), E> {
        write_receipt_file(path, &self.encode()?).map_err(|_| E::FeeMismatch)
    }

    pub fn read_verified(path: &Path, sha256: &str) -> Result<Self, E> {
        let bytes = read_bounded_receipt_file(path, MAX_BYTES).map_err(|_| E::FeeMismatch)?;
        RawTradeSequenceSelection {
            bytes: &bytes,
            sha256,
        }
        .decode()
    }

    /// Validate the selected source bytes and full scope, then require exact
    /// adjacent raw IDs and monotonic source times between both brackets.
    /// This is only structural consistency of independently supplied data.
    pub fn compare(
        &self,
        selected: FeeTradeSourceSelection<'_>,
        instruments: &[Instrument],
        inspected_at: DateTime<Utc>,
    ) -> Result<(), E> {
        let source = selected.decode()?;
        self.compare_source(&source, selected.sha256, instruments, inspected_at)
    }

    pub(crate) fn compare_source(
        &self,
        source: &FeeTradeSource,
        source_sha256: &str,
        instruments: &[Instrument],
        inspected_at: DateTime<Utc>,
    ) -> Result<(), E> {
        self.validate()?;
        if self.source_sha256 != source_sha256 || self.source_id != source.source_id {
            return Err(E::Identity);
        }
        if instruments.is_empty() || instruments.len() > 128 {
            return Err(E::Execution);
        }
        let mut streams = BTreeMap::new();
        for i in instruments {
            if i.venue != Venue::Binance
                || i.asset_class != AssetClass::Spot
                || streams.insert(i.symbol.as_str(), Vec::new()).is_some()
            {
                return Err(E::Execution);
            }
        }
        for t in &source.trades {
            let rows = streams.get_mut(t.symbol.as_str()).ok_or(E::Execution)?;
            rows.push((raw_id(t)?, t.timestamp));
        }
        if streams.len() != self.brackets.len() {
            return Err(E::FeeMismatch);
        }
        for b in &self.brackets {
            let mut rows = streams
                .remove(b.before.symbol.as_str())
                .ok_or(E::FeeMismatch)?;
            if b.before.timestamp > source.predecessor.cursor.observed_at
                || b.after.timestamp <= source.boundary.checkpoint.cursor.observed_at
                || b.after.timestamp > inspected_at
            {
                return Err(E::Interval);
            }
            rows.sort_unstable_by_key(|r| r.0);
            let mut prev = (raw_id(&b.before)?, b.before.timestamp);
            for row in rows
                .into_iter()
                .chain(std::iter::once((raw_id(&b.after)?, b.after.timestamp)))
            {
                if prev.0.checked_add(1) != Some(row.0) || row.1 < prev.1 {
                    return Err(E::FeeMismatch);
                }
                prev = row;
            }
        }
        Ok(())
    }
}

impl RawTradeSequenceSelection<'_> {
    /// Verify both independent artifact selections before inspecting the same
    /// immutable source bytes with the read-only fee journal inspector.
    pub fn verify_source(
        &self,
        source: FeeTradeSourceSelection<'_>,
        instruments: &[Instrument],
        inspected_at: DateTime<Utc>,
    ) -> Result<(), E> {
        self.decode()?.compare(source, instruments, inspected_at)
    }

    pub fn decode(&self) -> Result<RawTradeSequenceCoverage, E> {
        if self.bytes.is_empty()
            || self.bytes.len() > MAX_BYTES
            || !digest_valid(self.sha256)
            || format!("{:x}", Sha256::digest(self.bytes)) != self.sha256
        {
            return Err(E::Identity);
        }
        let coverage: RawTradeSequenceCoverage =
            serde_json::from_slice(self.bytes).map_err(|_| E::FeeMismatch)?;
        if coverage.encode()? != self.bytes {
            return Err(E::FeeMismatch);
        }
        Ok(coverage)
    }
}

/// Both byte selections are required for the strict, read-only diagnostic.
/// The reference history and wallet evidence remain separate inputs.
#[derive(Clone, Copy)]
pub struct SequenceQualifiedTradeSelection<'a> {
    pub source: FeeTradeSourceSelection<'a>,
    pub coverage: RawTradeSequenceSelection<'a>,
}

impl SequenceQualifiedTradeSelection<'_> {
    /// Requalify both selected artifacts and compare every selected payload
    /// with independently retained original individual trade messages.
    pub fn verify_wire(
        &self,
        wire: super::wire::RawSpotWireSelection<'_>,
        instruments: &[Instrument],
        inspected_at: DateTime<Utc>,
    ) -> Result<(), E> {
        let source = self.source.decode()?;
        let coverage = self.coverage.decode()?;
        coverage.compare_source(&source, self.source.sha256, instruments, inspected_at)?;
        super::wire::compare_wire(
            &source,
            &coverage.brackets,
            &wire.decode_through(inspected_at)?,
        )
    }

    pub fn verify(&self, instruments: &[Instrument], inspected_at: DateTime<Utc>) -> Result<(), E> {
        self.coverage
            .verify_source(self.source, instruments, inspected_at)
    }
}
