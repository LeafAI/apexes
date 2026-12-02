//! Independently selected normalized trade payloads, not authenticated wire
//! messages or evidence of upstream completeness. Consumer timing is checked
//! separately by the selected observation and fee-reference receipts.
use super::E;
use crate::strategy_recovery::{digest_valid, read_bounded_receipt_file, write_receipt_file};
use apexes_backtest::observation_receipt::CompletedObservation;
use apexes_core::{MarketEvent, TradeEvent, Venue};
use apexes_oms::CoherentCheckpointReceipt;
use apexes_strategy::checkpoint::CheckpointReceipt;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::Path};

pub mod collector;
pub mod sequence;
pub mod wire;

const MAX_ROWS: usize = 8192;
const MAX_BYTES: usize = 8 * 1024 * 1024;

/// Canonical normalized payloads for all trades in the selected consumer
/// capture. Order is by symbol and opaque native trade ID, not by arrival.
/// The producer must select the interval independently; no source label
/// or self-consistent digest proves the producer's identity or completeness.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeeTradeSource {
    pub version: u32,
    pub source_id: String,
    pub owner_sha256: String,
    pub predecessor: CheckpointReceipt,
    pub boundary: CoherentCheckpointReceipt,
    pub trades: Vec<TradeEvent>,
}

/// The source digest and identity must be supplied from independent metadata.
#[derive(Clone, Copy)]
pub struct FeeTradeSourceSelection<'a> {
    pub bytes: &'a [u8],
    pub sha256: &'a str,
    pub source_id: &'a str,
}

fn label(s: &str) -> bool {
    !s.is_empty() && s.len() <= 128 && s.bytes().all(|b| b.is_ascii_graphic())
}
fn trade_key(t: &TradeEvent) -> (&str, &str) {
    (&t.symbol, t.trade_id.as_deref().unwrap_or_default())
}
fn valid_trade(t: &TradeEvent) -> bool {
    t.venue == Venue::Binance
        && label(&t.symbol)
        && t.trade_id.as_deref().is_some_and(label)
        && t.price > Decimal::ZERO
        && t.quantity > Decimal::ZERO
}

impl FeeTradeSource {
    fn validate(&self) -> Result<(), E> {
        let identity = &self.predecessor.identity;
        if self.version != 1
            || !label(&self.source_id)
            || !digest_valid(&self.owner_sha256)
            || !digest_valid(&self.predecessor.envelope_sha256)
            || !digest_valid(&self.boundary.checkpoint.envelope_sha256)
            || !digest_valid(&self.boundary.journal_sha256)
            || !self
                .boundary
                .capture_sha256
                .as_deref()
                .is_some_and(digest_valid)
            || !digest_valid(&identity.config_sha256)
            || [&identity.strategy, &identity.revision, &identity.scope]
                .iter()
                .any(|s| s.is_empty() || s.len() > 4096 || s.chars().any(char::is_control))
            || identity.payload_version == 0
            || self.boundary.version != 1
            || self.boundary.run_scope.is_nil()
            || &self.boundary.checkpoint.identity != identity
            || self.predecessor.cursor.ordinal == 0
            || self.boundary.checkpoint.cursor.ordinal <= self.predecessor.cursor.ordinal
            || self.boundary.checkpoint.cursor.observed_at < self.predecessor.cursor.observed_at
            || self.trades.len() > MAX_ROWS
            || !self
                .trades
                .windows(2)
                .all(|w| trade_key(&w[0]) < trade_key(&w[1]))
            || self.trades.iter().any(|t| {
                !valid_trade(t)
                    || t.timestamp <= self.predecessor.cursor.observed_at
                    || t.timestamp > self.boundary.checkpoint.cursor.observed_at
            })
        {
            return Err(E::FeeMismatch);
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

    pub fn read_verified(path: &Path, sha256: &str, source_id: &str) -> Result<Self, E> {
        let bytes = read_bounded_receipt_file(path, MAX_BYTES).map_err(|_| E::FeeMismatch)?;
        FeeTradeSourceSelection {
            bytes: &bytes,
            sha256,
            source_id,
        }
        .decode()
    }

    pub(crate) fn compare_capture(
        &self,
        owner: &str,
        predecessor: &CheckpointReceipt,
        boundary: &CoherentCheckpointReceipt,
        records: &[CompletedObservation],
    ) -> Result<(), E> {
        if self.owner_sha256 != owner
            || &self.predecessor != predecessor
            || &self.boundary != boundary
        {
            return Err(E::Identity);
        }
        if records.len() > MAX_ROWS {
            return Err(E::FeeMismatch);
        }
        let mut captured = BTreeMap::new();
        for r in records {
            if let MarketEvent::Trade(t) = &r.event
                && (!valid_trade(t) || captured.insert(trade_key(t), t).is_some())
            {
                return Err(E::FeeMismatch);
            }
        }
        if captured.len() != self.trades.len() {
            return Err(E::FeeMismatch);
        }
        for t in &self.trades {
            let actual = captured.remove(&trade_key(t)).ok_or(E::FeeMismatch)?;
            // Exact canonical payload, including decimal representation,
            // quantity, aggressor side, native ID and exchange timestamp.
            if serde_json::to_vec(actual).map_err(|_| E::FeeMismatch)?
                != serde_json::to_vec(t).map_err(|_| E::FeeMismatch)?
            {
                return Err(E::FeeMismatch);
            }
        }
        Ok(())
    }
}

impl FeeTradeSourceSelection<'_> {
    pub fn decode(&self) -> Result<FeeTradeSource, E> {
        if self.bytes.is_empty()
            || self.bytes.len() > MAX_BYTES
            || !digest_valid(self.sha256)
            || format!("{:x}", Sha256::digest(self.bytes)) != self.sha256
        {
            return Err(E::Identity);
        }
        let source: FeeTradeSource =
            serde_json::from_slice(self.bytes).map_err(|_| E::FeeMismatch)?;
        if source.source_id != self.source_id {
            return Err(E::Identity);
        }
        if source.encode()? != self.bytes {
            return Err(E::FeeMismatch);
        }
        Ok(source)
    }
}
