//! Read-only verification of independently selected collector output. A
//! completion record is not a signature or proof of network provenance.
use super::{E, sequence::SequenceQualifiedTradeSelection, wire::RawSpotWireSelection};
use crate::strategy_recovery::{digest_valid, read_bounded_receipt_file};
use apexes_core::{Instrument, binance_network::BinanceNetwork};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::Path;

const MAX_COMPLETION: usize = 4096;
const MAX_WIRE: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollectorCompletion {
    pub version: u32,
    pub network: BinanceNetwork,
    pub symbol: String,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub started_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
    pub wire_sha256: String,
    pub wire_bytes: usize,
    pub upstream_completeness_verified: bool,
}

/// Independently selected expected network, scope, interval and receipt hash.
#[derive(Clone, Copy)]
pub struct CollectorSelection<'a> {
    pub receipt_sha256: &'a str,
    pub network: BinanceNetwork,
    pub symbol: &'a str,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub inspected_at: DateTime<Utc>,
}

pub struct VerifiedCollectorOutput {
    completion: CollectorCompletion,
    wire: Vec<u8>,
}

impl CollectorSelection<'_> {
    pub fn verify(&self, receipt: &[u8], wire: Vec<u8>) -> Result<VerifiedCollectorOutput, E> {
        if receipt.is_empty()
            || receipt.len() > MAX_COMPLETION
            || !digest_valid(self.receipt_sha256)
            || format!("{:x}", Sha256::digest(receipt)) != self.receipt_sha256
        {
            return Err(E::Identity);
        }
        let c: CollectorCompletion = serde_json::from_slice(receipt).map_err(|_| E::FeeMismatch)?;
        if serde_json::to_vec(&c).map_err(|_| E::FeeMismatch)? != receipt
            || c.version != 1
            || c.upstream_completeness_verified
            || !digest_valid(&c.wire_sha256)
            || c.symbol.is_empty()
            || c.symbol.len() > 32
            || !c
                .symbol
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            || c.network != self.network
            || c.symbol != self.symbol
            || c.start != self.start
            || c.end != self.end
            || c.started_at >= c.start
            || c.start >= c.end
            || c.end >= c.finished_at
            || c.finished_at > self.inspected_at
            || c.end - c.start > chrono::TimeDelta::minutes(5)
            || c.finished_at - c.started_at > chrono::TimeDelta::seconds(600)
            || wire.is_empty()
            || wire.len() > MAX_WIRE
            || wire.len() != c.wire_bytes
        {
            return Err(E::FeeMismatch);
        }
        let rows = RawSpotWireSelection {
            bytes: &wire,
            sha256: &c.wire_sha256,
        }
        .decode_through(c.finished_at)?;
        if rows.len() < 2
            || rows.iter().any(|r| r.symbol != c.symbol)
            || rows[0].timestamp > c.start
            || rows[rows.len() - 1].timestamp <= c.end
            || rows[1..rows.len() - 1]
                .iter()
                .any(|r| r.timestamp <= c.start || r.timestamp > c.end)
            || !rows.windows(2).all(|w| {
                let id = |t: &apexes_core::TradeEvent| {
                    t.trade_id.as_deref().and_then(|s| s.parse::<u64>().ok())
                };
                id(&w[0]).and_then(|n| n.checked_add(1)) == id(&w[1])
                    && w[0].timestamp <= w[1].timestamp
            })
        {
            return Err(E::FeeMismatch);
        }
        Ok(VerifiedCollectorOutput {
            completion: c,
            wire,
        })
    }

    /// Trusted directory required; bounded readback never discovers an
    /// authoritative receipt from the directory itself.
    pub fn read(&self, directory: &Path) -> Result<VerifiedCollectorOutput, E> {
        let receipt = read_bounded_receipt_file(&directory.join("completion.json"), MAX_COMPLETION)
            .map_err(|_| E::FeeMismatch)?;
        let wire = read_bounded_receipt_file(&directory.join("trades.json"), MAX_WIRE)
            .map_err(|_| E::FeeMismatch)?;
        self.verify(&receipt, wire)
    }
}

impl VerifiedCollectorOutput {
    pub fn completion(&self) -> &CollectorCompletion {
        &self.completion
    }
    pub fn wire_selection(&self) -> RawSpotWireSelection<'_> {
        RawSpotWireSelection {
            bytes: &self.wire,
            sha256: &self.completion.wire_sha256,
        }
    }
    /// Single-symbol collector output only; the selected recovery interval
    /// and source must independently agree with the completed acquisition.
    pub fn verify_sequence(
        &self,
        trades: SequenceQualifiedTradeSelection<'_>,
        instruments: &[Instrument],
        inspected_at: DateTime<Utc>,
    ) -> Result<(), E> {
        let source = trades.source.decode()?;
        if instruments.len() != 1
            || instruments[0].symbol != self.completion.symbol
            || source.predecessor.cursor.observed_at != self.completion.start
            || source.boundary.checkpoint.cursor.observed_at != self.completion.end
            || self.completion.finished_at > inspected_at
        {
            return Err(E::Identity);
        }
        trades.verify_wire(self.wire_selection(), instruments, inspected_at)
    }
}
