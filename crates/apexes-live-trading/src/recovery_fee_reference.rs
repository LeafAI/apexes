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

mod consumer;
pub mod trade_source;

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

/// Canonical offline input format. Source time and rate are assertions by
/// its producer; the digest alone does not authenticate that producer.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeeReferenceSource {
    pub version: u32,
    pub rows: Vec<FeeReferenceObservation>,
}

impl FeeReferenceSource {
    fn decode(bytes: &[u8], expected_sha256: &str) -> Result<Self, E> {
        use sha2::{Digest, Sha256};
        if bytes.is_empty()
            || bytes.len() > MAX_BYTES
            || !digest_valid(expected_sha256)
            || format!("{:x}", Sha256::digest(bytes)) != expected_sha256
        {
            return Err(E::Identity);
        }
        let source: Self = serde_json::from_slice(bytes).map_err(|_| E::FeeMismatch)?;
        if source.version != 1
            || source.rows.len() > MAX_ROWS
            || serde_json::to_vec(&source).map_err(|_| E::FeeMismatch)? != bytes
        {
            return Err(E::FeeMismatch);
        }
        Ok(source)
    }
}

impl FeeReferenceReceipt {
    /// Derive the reference from actual independently selected source bytes,
    /// not a caller-supplied digest paired with unrelated observations.
    pub fn from_source_bytes(
        boundary: &CoherentCheckpointReceipt,
        owner_sha256: &str,
        expected_source_sha256: &str,
        bytes: &[u8],
    ) -> Result<Self, E> {
        let source = FeeReferenceSource::decode(bytes, expected_source_sha256)?;
        Self::build(boundary, owner_sha256, expected_source_sha256, source.rows)
    }

    /// Verify exact source-byte selection and every retained observation.
    pub fn verify_source_bytes(
        &self,
        selected: &FeeReferenceSelection<'_>,
        bytes: &[u8],
    ) -> Result<(), E> {
        selected.verify(self)?;
        let source = FeeReferenceSource::decode(bytes, selected.source_sha256)?;
        if source.rows != self.rows {
            return Err(E::FeeMismatch);
        }
        Ok(())
    }

    pub fn verify_source_file(
        &self,
        selected: &FeeReferenceSelection<'_>,
        path: &Path,
    ) -> Result<(), E> {
        let bytes = read_bounded_receipt_file(path, MAX_BYTES).map_err(|_| E::FeeMismatch)?;
        self.verify_source_bytes(selected, &bytes)
    }
}

/// Inputs independently selected at the reference collection boundary.
pub struct FeeReferenceSelection<'a> {
    pub boundary: &'a CoherentCheckpointReceipt,
    pub owner_sha256: &'a str,
    pub source_sha256: &'a str,
    pub receipt_sha256: &'a str,
}

impl FeeReferenceSelection<'_> {
    fn verify(&self, receipt: &FeeReferenceReceipt) -> Result<(), E> {
        receipt.verify(
            self.boundary,
            self.owner_sha256,
            self.source_sha256,
            self.receipt_sha256,
        )
    }
}

impl FeeReferenceReceipt {
    /// Select the latest available direct conversion within the bounded
    /// reference set. Never interpolate, look ahead or use inverse pairs.
    fn latest(
        &self,
        asset: &str,
        quote: &str,
        through: DateTime<Utc>,
    ) -> Result<&FeeReferenceObservation, E> {
        let end = self
            .rows
            .partition_point(|r| key(r) <= (asset, quote, through));
        let row = end
            .checked_sub(1)
            .and_then(|i| self.rows.get(i))
            .ok_or(E::FeeMismatch)?;
        if row.asset != asset
            || row.quote != quote
            || through.signed_duration_since(row.available_at) > chrono::TimeDelta::minutes(5)
        {
            return Err(E::FeeMismatch);
        }
        Ok(row)
    }

    /// Construct exact per-fill third-asset reference rates from an
    /// independently selected set and the caller's complete journal.
    pub fn execution_rates(
        &self,
        selected: &FeeReferenceSelection<'_>,
        instruments: &[apexes_core::Instrument],
        fills: &[apexes_core::Fill],
    ) -> Result<crate::ThirdAssetFeeEvidence, E> {
        use apexes_core::AssetClass;
        use std::collections::{HashMap, HashSet};
        selected.verify(self)?;
        if instruments.is_empty()
            || instruments.len() > 128
            || fills.len() > 8192
            || i64::try_from(fills.len()).ok() != Some(selected.boundary.fill_count)
        {
            return Err(E::Execution);
        }
        let mut scope = HashMap::new();
        for i in instruments {
            let base = i
                .base_currency
                .as_deref()
                .filter(|a| asset_valid(a))
                .ok_or(E::Execution)?;
            let quote = i
                .quote_currency
                .as_deref()
                .filter(|a| asset_valid(a))
                .ok_or(E::Execution)?;
            if i.venue != Venue::Binance
                || i.asset_class != AssetClass::Spot
                || base == quote
                || i.symbol.is_empty()
                || i.symbol.len() > 128
                || scope.insert(i.symbol.as_str(), (base, quote)).is_some()
            {
                return Err(E::Execution);
            }
        }
        let mut seen = HashSet::new();
        let mut rates = Vec::new();
        for fill in fills {
            let (base, quote) = scope
                .get(fill.symbol.as_str())
                .copied()
                .ok_or(E::Execution)?;
            if fill.id.0.is_nil()
                || !seen.insert(fill.id)
                || fill.venue != Venue::Binance
                || fill.leverage.is_some()
                || fill.margin_mode.is_some()
                || fill.price <= Decimal::ZERO
                || fill.quantity <= Decimal::ZERO
                || fill.fee < Decimal::ZERO
                || fill.filled_at > selected.boundary.checkpoint.cursor.observed_at
            {
                return Err(E::Execution);
            }
            if fill.fee.is_zero() {
                continue;
            }
            let asset = fill
                .fee_currency
                .as_deref()
                .filter(|a| asset_valid(a))
                .ok_or(E::Execution)?;
            if asset == base || asset == quote {
                continue;
            }
            let r = self.latest(asset, quote, fill.filled_at)?;
            rates.push(crate::ThirdAssetFeeRate {
                fill_id: fill.id,
                venue: fill.venue,
                symbol: fill.symbol.clone(),
                asset: asset.into(),
                quote: quote.into(),
                observed_at: r.available_at,
                rate: r.rate,
            });
        }
        rates.sort_by_key(|r| r.fill_id.0);
        Ok(crate::ThirdAssetFeeEvidence {
            version: 1,
            boundary: selected.boundary.clone(),
            owner_fingerprint: selected.owner_sha256.into(),
            rates,
        })
    }

    /// Compare external fee classification with independent opening
    /// allocation and complete account cash flows before comparing rates.
    pub fn compare_execution_with_ownership(
        &self,
        selected: &FeeReferenceSelection<'_>,
        captured: &apexes_backtest::ledger_evidence::LedgerEvidence,
        instruments: &[apexes_core::Instrument],
        fills: &[apexes_core::Fill],
        ownership: &crate::FeeOwnershipSelection<'_>,
    ) -> Result<(), E> {
        let rates = self.execution_rates(selected, instruments, fills)?;
        ownership.compare_account(selected.boundary, selected.owner_sha256, instruments, fills)?;
        rates.compare_with_ownership(
            selected.boundary,
            selected.owner_sha256,
            captured,
            instruments,
            fills,
            (ownership.allocation, ownership.opening, ownership.closing),
        )
    }

    /// Read-only comparison against exact retained fill decisions, without
    /// accepting externally classified fees in this restricted method.
    pub fn compare_execution(
        &self,
        selected: &FeeReferenceSelection<'_>,
        captured: &apexes_backtest::ledger_evidence::LedgerEvidence,
        instruments: &[apexes_core::Instrument],
        fills: &[apexes_core::Fill],
    ) -> Result<(), E> {
        self.execution_rates(selected, instruments, fills)?
            .compare_decisions(
                selected.boundary,
                selected.owner_sha256,
                captured,
                instruments,
                fills,
            )
    }
}

impl FeeReferenceReceipt {
    /// Compare independently derived execution decisions, and then derive
    /// exact closing fee marks from the same selected causal price history.
    /// This is a valuation comparison, not a claim of source provenance.
    pub fn compare_execution_and_closing(
        &self,
        selected: &FeeReferenceSelection<'_>,
        captured: &apexes_backtest::ledger_evidence::LedgerEvidence,
        instruments: &[apexes_core::Instrument],
        fills: &[apexes_core::Fill],
    ) -> Result<crate::ClosingFeeMarkEvidence, E> {
        self.compare_execution(selected, captured, instruments, fills)?;
        self.compare_closing(selected, captured, instruments)
    }

    /// Qualify a source-bound offline valuation against the selected
    /// chronological fills, complete wallets, local fee attribution, gross
    /// realized P&L and closing marks. Does not establish external
    /// authenticity, journal completeness, or actual recovery authority.
    pub fn compare_source_with_ownership_and_closing(
        &self,
        selected: &FeeReferenceSelection<'_>,
        source_bytes: &[u8],
        captured: &apexes_backtest::ledger_evidence::LedgerEvidence,
        instruments: &[apexes_core::Instrument],
        fills: &[apexes_core::Fill],
        ownership: &crate::FeeOwnershipSelection<'_>,
    ) -> Result<crate::ClosingFeeMarkEvidence, E> {
        self.verify_source_bytes(selected, source_bytes)?;
        self.compare_execution_with_ownership(selected, captured, instruments, fills, ownership)?;
        crate::recovery_pnl::compare_fee_bearing_pnl(captured, instruments, fills)?;
        self.compare_closing(selected, captured, instruments)
    }

    fn compare_closing(
        &self,
        selected: &FeeReferenceSelection<'_>,
        captured: &apexes_backtest::ledger_evidence::LedgerEvidence,
        instruments: &[apexes_core::Instrument],
    ) -> Result<crate::ClosingFeeMarkEvidence, E> {
        self.compare_closing_with_source_time(selected, captured, instruments, |row| {
            Ok(row.available_at)
        })
    }

    fn compare_closing_with_source_time(
        &self,
        selected: &FeeReferenceSelection<'_>,
        captured: &apexes_backtest::ledger_evidence::LedgerEvidence,
        instruments: &[apexes_core::Instrument],
        source_time: impl Fn(&FeeReferenceObservation) -> Result<DateTime<Utc>, E>,
    ) -> Result<crate::ClosingFeeMarkEvidence, E> {
        use crate::recovery_ledger::{exact_add, exact_mul};
        use std::collections::BTreeMap;
        let fees = captured.fee_valuation.as_ref().ok_or(E::FeeMismatch)?;
        let through = selected.boundary.checkpoint.cursor.observed_at;
        let mut rates = BTreeMap::new();
        let mut symbols = Vec::with_capacity(fees.accounts.len());
        for account in &fees.accounts {
            let mut marked = Decimal::ZERO;
            for (asset, quantity) in &account.fees {
                if quantity.is_zero() {
                    continue;
                }
                let rate = if asset == &account.quote {
                    Decimal::ONE
                } else {
                    let row = self.latest(asset, &account.quote, through)?;
                    rates.insert(
                        (asset.clone(), account.quote.clone()),
                        crate::ClosingFeeMarkRate {
                            venue: row.venue,
                            asset: asset.clone(),
                            quote: account.quote.clone(),
                            observed_at: source_time(row)?,
                            rate: row.rate,
                        },
                    );
                    if rates.len() > 128 {
                        return Err(E::FeeMismatch);
                    }
                    row.rate
                };
                marked = exact_add(marked, exact_mul(*quantity, rate)?)?;
            }
            symbols.push(crate::ClosingFeeRevaluation {
                symbol: account.symbol.clone(),
                fee_at_execution: account.historical_fee,
                fee_at_mark: marked,
                fee_revaluation: exact_add(marked, -account.historical_fee)?,
            });
        }
        let result = crate::ClosingFeeMarkEvidence {
            version: 1,
            boundary: selected.boundary.clone(),
            owner_fingerprint: selected.owner_sha256.into(),
            rates: rates.into_values().collect(),
            symbols,
        };
        result.compare(
            selected.boundary,
            selected.owner_sha256,
            captured,
            instruments,
        )?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_backtest::ledger::PortfolioLedger;
    use apexes_core::{AssetClass, Fill, FillId, Instrument, MarketType, OrderId, Side};
    use apexes_strategy::checkpoint::{CheckpointReceipt, StateCursor, StateIdentity};
    use rust_decimal_macros::dec;
    use uuid::Uuid;

    fn at(t: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000 + t, 0).unwrap()
    }
    fn row(asset: &str, t: i64, rate: Decimal) -> FeeReferenceObservation {
        FeeReferenceObservation {
            venue: Venue::Binance,
            asset: asset.into(),
            quote: "USDT".into(),
            available_at: at(t),
            rate,
        }
    }
    pub(super) fn boundary() -> CoherentCheckpointReceipt {
        CoherentCheckpointReceipt {
            version: 1,
            checkpoint: CheckpointReceipt {
                identity: StateIdentity {
                    strategy: "fixture".into(),
                    revision: "1".into(),
                    config_sha256: "a".repeat(64),
                    scope: "fixture".into(),
                    payload_version: 1,
                },
                cursor: StateCursor {
                    ordinal: 5,
                    observed_at: at(15),
                },
                envelope_sha256: "b".repeat(64),
            },
            run_scope: Uuid::new_v4(),
            last_intent: 3,
            fill_sequence: 3,
            terminal_sequence: 3,
            order_count: 3,
            fill_count: 3,
            journal_sha256: "c".repeat(64),
            capture_sha256: Some("d".repeat(64)),
            ems: None,
        }
    }
    fn rows() -> Vec<FeeReferenceObservation> {
        vec![
            row("BNB", 0, dec!(299)),
            row("BNB", 1, dec!(300)),
            row("BNB", 14, dec!(400)),
            row("BTC", 13, dec!(150)),
        ]
    }

    #[test]
    fn reference_retention_and_selection_are_exact() {
        let boundary = boundary();
        let owner = "e".repeat(64);
        let source = "f".repeat(64);
        let receipt = FeeReferenceReceipt::build(&boundary, &owner, &source, rows()).unwrap();
        let dir = std::env::temp_dir().join(format!("apexes-fee-reference-{}", Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("reference");
        receipt.write_new(&path).unwrap();
        assert!(receipt.write_new(&path).is_err());
        let read =
            FeeReferenceReceipt::read_verified(&path, &boundary, &owner, &source, receipt.sha256())
                .unwrap();
        assert_eq!(read.sha256(), receipt.sha256());
        assert!(
            FeeReferenceReceipt::read_verified(
                &path,
                &boundary,
                &owner,
                &"0".repeat(64),
                receipt.sha256()
            )
            .is_err()
        );
        let mut bytes = std::fs::read(&path).unwrap();
        bytes.push(b' ');
        assert!(
            FeeReferenceReceipt::decode_verified(
                &bytes,
                &boundary,
                &owner,
                &source,
                receipt.sha256()
            )
            .is_err()
        );
        let mut duplicate = rows();
        duplicate.insert(1, duplicate[0].clone());
        assert!(FeeReferenceReceipt::build(&boundary, &owner, &source, duplicate).is_err());
        let mut future = rows();
        future.push(row("BTC", 16, dec!(1)));
        assert!(FeeReferenceReceipt::build(&boundary, &owner, &source, future).is_err());
        assert!(receipt.latest("BNB", "USDT", at(301)).is_ok());
        assert!(receipt.latest("BNB", "USDT", at(315)).is_err());
        assert!(receipt.latest("BNB", "USDT", at(-1)).is_err());
        assert!(receipt.latest("USDT", "BNB", at(15)).is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn causal_execution_and_closing_reference_comparison() {
        let boundary = boundary();
        let owner = "e".repeat(64);
        let source = "f".repeat(64);
        let instruments = ["BNB", "BTC"]
            .into_iter()
            .map(|base| {
                Instrument::new(
                    format!("{base}USDT"),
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
            })
            .collect::<Vec<_>>();
        let mut ledger = PortfolioLedger::new(
            instruments
                .iter()
                .map(|i| (i.symbol.clone(), i.clone()))
                .collect(),
            [("USDT".into(), dec!(1000)), ("BNB".into(), dec!(1))]
                .into_iter()
                .collect(),
        );
        ledger.observe_spot_price("BNBUSDT", at(1), dec!(300));
        let fills = [
            ("BTC", dec!(0.01), 2),
            ("USDT", dec!(1), 3),
            ("BNB", dec!(0.01), 4),
        ]
        .into_iter()
        .map(|(asset, fee, t)| Fill {
            id: FillId(Uuid::new_v4()),
            order_id: OrderId(Uuid::new_v4()),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            side: Side::Buy,
            price: dec!(100),
            quantity: dec!(1),
            fee,
            fee_currency: Some(asset.into()),
            filled_at: at(t),
            leverage: None,
            margin_mode: None,
        })
        .collect::<Vec<_>>();
        for fill in &fills {
            ledger.apply_fill(fill).unwrap();
        }
        ledger.observe_spot_price("BTCUSDT", at(13), dec!(150));
        ledger.observe_spot_price("BNBUSDT", at(14), dec!(400));
        let captured = ledger.inspect_evidence().unwrap();
        let reference = FeeReferenceReceipt::build(&boundary, &owner, &source, rows()).unwrap();
        let selection = |r: &FeeReferenceReceipt| r.sha256().to_owned();
        let expected = selection(&reference);
        let selected = FeeReferenceSelection {
            boundary: &boundary,
            owner_sha256: &owner,
            source_sha256: &source,
            receipt_sha256: &expected,
        };
        let execution = reference
            .execution_rates(&selected, &instruments, &fills)
            .unwrap();
        assert_eq!(execution.rates.len(), 1);
        assert_eq!(execution.rates[0].fill_id, fills[2].id);
        assert_eq!(execution.rates[0].observed_at, at(1));
        assert_eq!(execution.rates[0].rate, dec!(300));
        let closing = reference
            .compare_execution_and_closing(&selected, &captured, &instruments, &fills)
            .unwrap();
        assert_eq!(closing.symbols[0].fee_at_execution, dec!(5));
        assert_eq!(closing.symbols[0].fee_at_mark, dec!(6.5));
        assert_eq!(closing.symbols[0].fee_revaluation, dec!(1.5));
        assert!(
            reference
                .execution_rates(&selected, &instruments, &fills[..2])
                .is_err()
        );
        let mut duplicate = fills.clone();
        duplicate[1].id = duplicate[0].id;
        assert!(
            reference
                .execution_rates(&selected, &instruments, &duplicate)
                .is_err()
        );
        let mut changed = rows();
        changed[1].rate = dec!(301);
        let wrong = FeeReferenceReceipt::build(&boundary, &owner, &source, changed).unwrap();
        let wrong_selected = FeeReferenceSelection {
            receipt_sha256: wrong.sha256(),
            ..selected
        };
        assert!(
            wrong
                .compare_execution(&wrong_selected, &captured, &instruments, &fills)
                .is_err()
        );
        let mut changed = rows();
        changed[2].rate = dec!(401);
        let wrong = FeeReferenceReceipt::build(&boundary, &owner, &source, changed).unwrap();
        let wrong_selected = FeeReferenceSelection {
            receipt_sha256: wrong.sha256(),
            ..selected
        };
        wrong
            .compare_execution(&wrong_selected, &captured, &instruments, &fills)
            .unwrap();
        assert!(
            wrong
                .compare_execution_and_closing(&wrong_selected, &captured, &instruments, &fills)
                .is_err()
        );
    }
}
