//! Read-only verification of independently selected collector output. A
//! completion record is not a signature or proof of network provenance.
use super::{E, sequence::SequenceQualifiedTradeSelection, wire::RawSpotWireSelection};
use crate::strategy_recovery::{digest_valid, read_bounded_receipt_file};
use apexes_core::{Instrument, binance_network::BinanceNetwork};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, path::Path};

pub mod manifest;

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
    interior_count: usize,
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
            || rows.len() - 2 > super::MAX_ROWS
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
            interior_count: rows.len() - 2,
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
    /// Require the collector interval to agree with the independently selected recovery interval.
    pub fn verify_sequence(
        &self,
        trades: SequenceQualifiedTradeSelection<'_>,
        instruments: &[Instrument],
        inspected_at: DateTime<Utc>,
    ) -> Result<(), E> {
        verify_collector_set(
            &[self],
            self.completion.network,
            trades,
            instruments,
            inspected_at,
        )
    }
}

/// Require one independently verified collector output per selected symbol,
/// one explicit network and the exact same independently selected interval.
/// The aggregate is bounded before decoding and is not a network attestation.
pub fn verify_collector_set(
    outputs: &[&VerifiedCollectorOutput],
    network: BinanceNetwork,
    trades: SequenceQualifiedTradeSelection<'_>,
    instruments: &[Instrument],
    inspected_at: DateTime<Utc>,
) -> Result<(), E> {
    let source = trades.source.decode()?;
    let coverage = trades.coverage.decode()?;
    if outputs.is_empty() || outputs.len() > 128 || outputs.len() != instruments.len() {
        return Err(E::Identity);
    }
    let expected: BTreeSet<_> = instruments.iter().map(|i| i.symbol.as_str()).collect();
    if expected.len() != instruments.len() {
        return Err(E::Identity);
    }
    let mut seen = BTreeSet::new();
    let mut total_bytes = 0usize;
    let mut interior = 0usize;
    let mut rows = Vec::new();
    for output in outputs {
        let c = &output.completion;
        if c.network != network
            || !expected.contains(c.symbol.as_str())
            || !seen.insert(c.symbol.as_str())
            || c.start != source.predecessor.cursor.observed_at
            || c.end != source.boundary.checkpoint.cursor.observed_at
            || c.finished_at > inspected_at
        {
            return Err(E::Identity);
        }
        total_bytes = total_bytes
            .checked_add(output.wire.len())
            .ok_or(E::FeeMismatch)?;
        if total_bytes > MAX_WIRE {
            return Err(E::FeeMismatch);
        }
        interior = interior
            .checked_add(output.interior_count)
            .filter(|n| *n <= super::MAX_ROWS)
            .ok_or(E::FeeMismatch)?;
        rows.extend(output.wire_selection().decode_through(c.finished_at)?);
        if rows.len() > 8192 + 256 {
            return Err(E::FeeMismatch);
        }
    }
    coverage.compare_source(&source, trades.source.sha256, instruments, inspected_at)?;
    super::wire::compare_wire(&source, &coverage.brackets, &rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    fn at(ms: i64) -> DateTime<Utc> {
        DateTime::from_timestamp_millis(ms).unwrap()
    }
    fn row(id: u64, time: i64) -> serde_json::Value {
        json!({"e":"trade","E":time,"s":"BTCUSDT","t":id,"p":"100.01","q":"0.01","T":time,"m":false})
    }
    fn fixture() -> (CollectorCompletion, Vec<u8>) {
        let wire = serde_json::to_vec(&vec![row(10, 100), row(11, 150), row(12, 201)]).unwrap();
        let c = CollectorCompletion {
            version: 1,
            network: BinanceNetwork::Testnet,
            symbol: "BTCUSDT".into(),
            start: at(100),
            end: at(200),
            started_at: at(50),
            finished_at: at(250),
            wire_sha256: format!("{:x}", Sha256::digest(&wire)),
            wire_bytes: wire.len(),
            upstream_completeness_verified: false,
        };
        (c, wire)
    }
    fn selection(hash: &str) -> CollectorSelection<'_> {
        CollectorSelection {
            receipt_sha256: hash,
            network: BinanceNetwork::Testnet,
            symbol: "BTCUSDT",
            start: at(100),
            end: at(200),
            inspected_at: at(300),
        }
    }
    fn verify(c: &CollectorCompletion, wire: Vec<u8>) -> Result<VerifiedCollectorOutput, E> {
        let receipt = serde_json::to_vec(c).unwrap();
        let hash = format!("{:x}", Sha256::digest(&receipt));
        selection(&hash).verify(&receipt, wire)
    }
    #[test]
    fn selected_completion_refuses_wrong_scope_and_claims() {
        let (c, wire) = fixture();
        assert!(verify(&c, wire.clone()).is_ok());
        for changed in [
            CollectorCompletion {
                network: BinanceNetwork::Mainnet,
                ..c.clone()
            },
            CollectorCompletion {
                upstream_completeness_verified: true,
                ..c.clone()
            },
            CollectorCompletion {
                started_at: c.start,
                ..c.clone()
            },
            CollectorCompletion {
                finished_at: at(301),
                ..c.clone()
            },
            CollectorCompletion {
                wire_bytes: 1,
                ..c.clone()
            },
        ] {
            assert!(verify(&changed, wire.clone()).is_err());
        }
        let receipt = serde_json::to_vec(&c).unwrap();
        assert!(selection(&"0".repeat(64)).verify(&receipt, wire).is_err());
    }
    #[test]
    fn rehashed_malformed_or_incomplete_wire_refuses() {
        let (c, _) = fixture();
        for rows in [
            vec![row(10, 100), row(12, 201)],
            vec![row(11, 150), row(12, 201)],
            vec![row(10, 100), row(11, 200)],
            vec![row(10, 100), row(11, 301)],
            vec![row(10, 100), row(11, 99), row(12, 201)],
        ] {
            let wire = serde_json::to_vec(&rows).unwrap();
            let changed = CollectorCompletion {
                wire_sha256: format!("{:x}", Sha256::digest(&wire)),
                wire_bytes: wire.len(),
                ..c.clone()
            };
            assert!(verify(&changed, wire).is_err());
        }
    }
    #[test]
    fn bounded_directory_readback_checks_independent_digest() {
        let (c, wire) = fixture();
        let dir =
            std::env::temp_dir().join(format!("apexes-collector-read-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let receipt = serde_json::to_vec(&c).unwrap();
        let hash = format!("{:x}", Sha256::digest(&receipt));
        std::fs::write(dir.join("trades.json"), &wire).unwrap();
        assert!(selection(&hash).read(&dir).is_err());
        std::fs::write(dir.join("completion.json"), &receipt).unwrap();
        assert_eq!(
            selection(&hash).read(&dir).unwrap().wire_selection().bytes,
            wire
        );
        std::fs::write(dir.join("trades.json"), b"[]").unwrap();
        assert!(selection(&hash).read(&dir).is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn multi_symbol_set_requires_exact_scope_and_network() {
        use super::super::{
            FeeTradeSource, FeeTradeSourceSelection,
            sequence::{RawTradeBracket, RawTradeSequenceCoverage, RawTradeSequenceSelection},
        };
        use apexes_core::{AssetClass, MarketType, Venue};
        use rust_decimal_macros::dec;
        let (c, wire) = fixture();
        let btc = verify(&c, wire).unwrap();
        let quiet = |network| {
            let mut before = row(20, 100);
            before["s"] = json!("ETHUSDT");
            let mut after = row(21, 201);
            after["s"] = json!("ETHUSDT");
            let wire = serde_json::to_vec(&[before, after]).unwrap();
            let c = CollectorCompletion {
                network,
                symbol: "ETHUSDT".into(),
                wire_sha256: format!("{:x}", Sha256::digest(&wire)),
                wire_bytes: wire.len(),
                ..c.clone()
            };
            let receipt = serde_json::to_vec(&c).unwrap();
            let hash = format!("{:x}", Sha256::digest(&receipt));
            CollectorSelection {
                network,
                symbol: "ETHUSDT",
                ..selection(&hash)
            }
            .verify(&receipt, wire)
            .unwrap()
        };
        let eth = quiet(BinanceNetwork::Testnet);
        let other = quiet(BinanceNetwork::Mainnet);
        let btc_rows = btc.wire_selection().decode().unwrap();
        let eth_rows = eth.wire_selection().decode().unwrap();
        let mut boundary = super::super::super::tests::boundary();
        boundary.checkpoint.cursor.observed_at = at(200);
        let mut predecessor = boundary.checkpoint.clone();
        predecessor.cursor.ordinal = 1;
        predecessor.cursor.observed_at = at(100);
        let source = FeeTradeSource {
            version: 1,
            source_id: "collector-fixture".into(),
            owner_sha256: "e".repeat(64),
            predecessor,
            boundary,
            trades: vec![btc_rows[1].clone()],
        };
        let source_bytes = source.encode().unwrap();
        let source_hash = format!("{:x}", Sha256::digest(&source_bytes));
        let coverage = RawTradeSequenceCoverage {
            version: 1,
            source_sha256: source_hash.clone(),
            source_id: source.source_id.clone(),
            brackets: vec![
                RawTradeBracket {
                    before: btc_rows[0].clone(),
                    after: btc_rows[2].clone(),
                },
                RawTradeBracket {
                    before: eth_rows[0].clone(),
                    after: eth_rows[1].clone(),
                },
            ],
        };
        let coverage_bytes = coverage.encode().unwrap();
        let coverage_hash = format!("{:x}", Sha256::digest(&coverage_bytes));
        let pair = SequenceQualifiedTradeSelection {
            source: FeeTradeSourceSelection {
                bytes: &source_bytes,
                sha256: &source_hash,
                source_id: &source.source_id,
            },
            coverage: RawTradeSequenceSelection {
                bytes: &coverage_bytes,
                sha256: &coverage_hash,
            },
        };
        let instrument = |symbol, base: &str| {
            Instrument::new(
                symbol,
                MarketType::Crypto,
                Venue::Binance,
                AssetClass::Spot,
                Some(base.into()),
                Some("USDT".into()),
                dec!(0.01),
                dec!(0.001),
                dec!(1),
            )
            .unwrap()
        };
        let scope = [instrument("BTCUSDT", "BTC"), instrument("ETHUSDT", "ETH")];
        let check = |outputs: &[&VerifiedCollectorOutput]| {
            verify_collector_set(outputs, BinanceNetwork::Testnet, pair, &scope, at(300))
        };
        check(&[&eth, &btc]).unwrap();
        assert!(check(&[&btc]).is_err());
        assert!(check(&[&btc, &btc]).is_err());
        assert!(check(&[&btc, &other]).is_err());
        assert!(
            verify_collector_set(
                &[&btc, &eth],
                BinanceNetwork::Testnet,
                pair,
                &scope,
                at(249)
            )
            .is_err()
        );
    }
}
