//! Independent selection of a terminal multi-symbol collector manifest.
use super::{CollectorSelection, E, MAX_COMPLETION, MAX_WIRE, VerifiedCollectorOutput};
use crate::strategy_recovery::{digest_valid, read_bounded_receipt_file};
use apexes_core::binance_network::BinanceNetwork;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, path::Path};

const MAX_MANIFEST: usize = 8192;
const MAX_SYMBOLS: usize = 8;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    symbol: String,
    completion_sha256: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u32,
    network: BinanceNetwork,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    entries: Vec<Entry>,
    upstream_completeness_verified: bool,
}

/// Caller selects the terminal hash and complete expected scope separately
/// from the directory being inspected. Trusted local directory required.
pub struct CollectorManifestSelection<'a> {
    pub sha256: &'a str,
    pub network: BinanceNetwork,
    pub symbols: &'a [String],
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub inspected_at: DateTime<Utc>,
}

fn valid_symbol(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 32
        && s.bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

impl CollectorManifestSelection<'_> {
    fn decode(&self, bytes: &[u8]) -> Result<Manifest, E> {
        if bytes.is_empty()
            || bytes.len() > MAX_MANIFEST
            || !digest_valid(self.sha256)
            || format!("{:x}", Sha256::digest(bytes)) != self.sha256
        {
            return Err(E::Identity);
        }
        let m: Manifest = serde_json::from_slice(bytes).map_err(|_| E::FeeMismatch)?;
        if serde_json::to_vec(&m).map_err(|_| E::FeeMismatch)? != bytes
            || m.version != 1
            || m.upstream_completeness_verified
            || m.network != self.network
            || m.start != self.start
            || m.end != self.end
            || m.start >= m.end
            || m.end >= self.inspected_at
            || m.end - m.start > chrono::TimeDelta::minutes(5)
            || !(2..=MAX_SYMBOLS).contains(&self.symbols.len())
            || m.entries.len() != self.symbols.len()
        {
            return Err(E::Identity);
        }
        let expected: BTreeSet<_> = self.symbols.iter().map(String::as_str).collect();
        let actual: BTreeSet<_> = m.entries.iter().map(|e| e.symbol.as_str()).collect();
        if expected.len() != self.symbols.len()
            || actual.len() != m.entries.len()
            || expected != actual
            || m.entries
                .iter()
                .any(|e| !valid_symbol(&e.symbol) || !digest_valid(&e.completion_sha256))
        {
            return Err(E::Identity);
        }
        Ok(m)
    }

    /// No success without the exact selected terminal record and all of its
    /// verified child receipts. Never discover another set or fall back.
    pub fn read(&self, directory: &Path) -> Result<Vec<VerifiedCollectorOutput>, E> {
        let bytes = read_bounded_receipt_file(&directory.join("set-completion.json"), MAX_MANIFEST)
            .map_err(|_| E::FeeMismatch)?;
        let m = self.decode(&bytes)?;
        let mut remaining = MAX_WIRE;
        let mut remaining_interior = super::super::MAX_ROWS;
        let mut outputs = Vec::with_capacity(m.entries.len());
        for entry in &m.entries {
            let child = directory.join(&entry.symbol);
            let receipt = read_bounded_receipt_file(&child.join("completion.json"), MAX_COMPLETION)
                .map_err(|_| E::FeeMismatch)?;
            let wire = read_bounded_receipt_file(&child.join("trades.json"), remaining)
                .map_err(|_| E::FeeMismatch)?;
            remaining = remaining.checked_sub(wire.len()).ok_or(E::FeeMismatch)?;
            let output = CollectorSelection {
                receipt_sha256: &entry.completion_sha256,
                network: self.network,
                symbol: &entry.symbol,
                start: self.start,
                end: self.end,
                inspected_at: self.inspected_at,
            }
            .verify(&receipt, wire)?;
            remaining_interior = remaining_interior
                .checked_sub(output.interior_count)
                .ok_or(E::FeeMismatch)?;
            outputs.push(output);
        }
        Ok(outputs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::recovery_fee_reference::trade_source::collector::CollectorCompletion;
    use serde_json::json;

    fn at(ms: i64) -> DateTime<Utc> {
        DateTime::from_timestamp_millis(ms).unwrap()
    }
    fn fixture(dir: &Path) -> Manifest {
        fixture_counts(dir, [0, 0])
    }
    fn fixture_counts(dir: &Path, counts: [usize; 2]) -> Manifest {
        let mut entries = Vec::new();
        for (symbol, count) in ["BTCUSDT", "ETHUSDT"].into_iter().zip(counts) {
            let child = dir.join(symbol);
            std::fs::create_dir(&child).unwrap();
            let times = std::iter::once(100)
                .chain(std::iter::repeat_n(150, count))
                .chain(std::iter::once(201));
            let wire = serde_json::to_vec(&times.enumerate().map(|(i, t)| json!({"e":"trade","E":t,"s":symbol,"t":i+1,"p":"1","q":"1","T":t,"m":false})).collect::<Vec<_>>()).unwrap();
            let c = CollectorCompletion {
                version: 1,
                network: BinanceNetwork::Testnet,
                symbol: symbol.into(),
                start: at(100),
                end: at(200),
                started_at: at(50),
                finished_at: at(250),
                wire_sha256: format!("{:x}", Sha256::digest(&wire)),
                wire_bytes: wire.len(),
                upstream_completeness_verified: false,
            };
            let receipt = serde_json::to_vec(&c).unwrap();
            std::fs::write(child.join("completion.json"), &receipt).unwrap();
            std::fs::write(child.join("trades.json"), wire).unwrap();
            entries.push(Entry {
                symbol: symbol.into(),
                completion_sha256: format!("{:x}", Sha256::digest(&receipt)),
            });
        }
        Manifest {
            version: 1,
            network: BinanceNetwork::Testnet,
            start: at(100),
            end: at(200),
            entries,
            upstream_completeness_verified: false,
        }
    }
    fn selection<'a>(hash: &'a str, symbols: &'a [String]) -> CollectorManifestSelection<'a> {
        CollectorManifestSelection {
            sha256: hash,
            network: BinanceNetwork::Testnet,
            symbols,
            start: at(100),
            end: at(200),
            inspected_at: at(300),
        }
    }
    #[test]
    fn complete_manifest_refuses_excess_interior_trades() {
        for (counts, accepted) in [
            ([4096, 4096], true),
            ([4096, 4097], false),
            ([8193, 0], false),
        ] {
            let dir = std::env::temp_dir()
                .join(format!("apexes-manifest-capacity-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir(&dir).unwrap();
            let manifest = fixture_counts(&dir, counts);
            let bytes = serde_json::to_vec(&manifest).unwrap();
            let hash = format!("{:x}", Sha256::digest(&bytes));
            std::fs::write(dir.join("set-completion.json"), bytes).unwrap();
            let scope = vec!["BTCUSDT".into(), "ETHUSDT".into()];
            let result = selection(&hash, &scope).read(&dir);
            std::fs::remove_dir_all(&dir).unwrap();
            assert_eq!(result.is_ok(), accepted, "{counts:?}");
        }
    }

    #[test]
    fn requires_selected_terminal_manifest_and_every_exact_child() {
        let dir =
            std::env::temp_dir().join(format!("apexes-trade-manifest-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let manifest = fixture(&dir);
        let bytes = serde_json::to_vec(&manifest).unwrap();
        let hash = format!("{:x}", Sha256::digest(&bytes));
        let scope = vec!["ETHUSDT".into(), "BTCUSDT".into()];
        let selected = selection(&hash, &scope);
        assert!(selected.read(&dir).is_err());
        std::fs::write(dir.join("set-completion.json"), &bytes).unwrap();
        assert_eq!(selected.read(&dir).unwrap().len(), 2);
        assert!(selection(&"0".repeat(64), &scope).read(&dir).is_err());
        assert!(selection(&hash, &scope[..1]).read(&dir).is_err());
        std::fs::write(dir.join("BTCUSDT/trades.json"), b"[]").unwrap();
        assert!(selected.read(&dir).is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn rehashed_manifest_refuses_unsafe_or_duplicate_symbols_and_false_claims() {
        let scope = vec!["BTCUSDT".into(), "ETHUSDT".into()];
        let m = json!({"version":1,"network":"testnet","start":at(100),"end":at(200),"entries":[{"symbol":"BTCUSDT","completion_sha256":"a".repeat(64)},{"symbol":"ETHUSDT","completion_sha256":"b".repeat(64)}],"upstream_completeness_verified":false});
        let verify = |v: serde_json::Value| {
            let manifest: Manifest = serde_json::from_value(v).unwrap();
            let bytes = serde_json::to_vec(&manifest).unwrap();
            let hash = format!("{:x}", Sha256::digest(&bytes));
            selection(&hash, &scope).decode(&bytes)
        };
        assert!(verify(m.clone()).is_ok());
        for symbol in ["../ETHUSDT", "BTCUSDT", "BNBUSDT"] {
            let mut bad = m.clone();
            bad["entries"][1]["symbol"] = json!(symbol);
            assert!(verify(bad).is_err());
        }
        let mut bad = m.clone();
        bad["upstream_completeness_verified"] = json!(true);
        assert!(verify(bad).is_err());
        let mut bad = m;
        bad["network"] = json!("mainnet");
        assert!(verify(bad).is_err());
    }
}
