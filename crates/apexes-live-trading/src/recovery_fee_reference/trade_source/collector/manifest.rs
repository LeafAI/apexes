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
        let mut outputs = Vec::with_capacity(m.entries.len());
        for entry in &m.entries {
            let child = directory.join(&entry.symbol);
            let receipt = read_bounded_receipt_file(&child.join("completion.json"), MAX_COMPLETION)
                .map_err(|_| E::FeeMismatch)?;
            let wire = read_bounded_receipt_file(&child.join("trades.json"), remaining)
                .map_err(|_| E::FeeMismatch)?;
            remaining = remaining.checked_sub(wire.len()).ok_or(E::FeeMismatch)?;
            outputs.push(
                CollectorSelection {
                    receipt_sha256: &entry.completion_sha256,
                    network: self.network,
                    symbol: &entry.symbol,
                    start: self.start,
                    end: self.end,
                    inspected_at: self.inspected_at,
                }
                .verify(&receipt, wire)?,
            );
        }
        Ok(outputs)
    }
}
