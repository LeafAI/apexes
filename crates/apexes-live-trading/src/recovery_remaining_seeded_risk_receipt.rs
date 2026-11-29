//! Durable actual callback qualification alongside the counterfactual
//! aggregate. No cold causal equity, admission or restoration authority.
use crate::{
    CoherentInspectionError, CoherentRecoverySelection, CombinedSeededRiskReceipt,
    RemainingSeededRiskQualification, RemainingSeededRiskSelection, SeededMarketRiskEvidence,
    StrategyRecoveryError, UnprojectedRiskKind,
    recovery_collection_receipt::digest,
    strategy_recovery::{read_bounded_receipt_file, write_receipt_file},
};
use apexes_backtest::observation_receipt::AcceptedRiskOrder;
use apexes_core::{AssetClass, Venue};
use apexes_oms::OrderStore;
use apexes_risk::RegisteredRiskState as R;
use apexes_strategy::{Strategy, checkpoint::StateCursor};
use chrono::Timelike;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    path::Path,
};

const DOMAIN: &[u8] = b"apexes-remaining-seeded-risk-receipt-v1:";
const MAX_BYTES: usize = 16 * 1024 * 1024;
const MAX_RECORDS: usize = 8192;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Prefix {
    cursor: StateCursor,
    equity_applied_fills: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Body {
    version: u32,
    combined: CombinedSeededRiskReceipt,
    observations: Vec<Prefix>,
    qualification: RemainingSeededRiskQualification,
}

/// The nested aggregate is integrity-checked, not independently selected
/// merely by reopening this receipt.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemainingSeededRiskReceipt {
    body: Body,
    sha256: String,
}

#[derive(Clone, Copy)]
pub struct RemainingSeededRiskReceiptSelection<'a> {
    pub receipt: &'a RemainingSeededRiskReceipt,
    pub sha256: &'a str,
}

fn valid_callbacks(b: &Body) -> bool {
    let p = b.combined.projection();
    let q = &b.qualification;
    let prefixes = b.combined.fill_prefixes();
    if b.observations.is_empty()
        || b.observations.len() > MAX_RECORDS
        || q.margin_ticks.len() != b.observations.len()
        || usize::try_from(p.boundary.order_count).ok() != Some(q.acceptances.len())
        || q.acceptances.len() > MAX_RECORDS
        || b.observations.last().map(|o| o.cursor) != Some(q.through)
    {
        return false;
    }
    let mut previous = p.predecessor.cursor;
    let mut prior_equity = 0;
    let mut prior_tick = 0;
    for (i, (o, t)) in b.observations.iter().zip(&q.margin_ticks).enumerate() {
        let ordinal = i + 1;
        let lower = prefixes.partition_point(|f| f.observations < ordinal);
        let upper = prefixes.partition_point(|f| f.observations <= ordinal);
        let time = o.cursor.observed_at;
        let funding = time
            .date_naive()
            .and_hms_opt((time.hour() / 8) * 8, 0, 0)
            .map(|v| v.and_utc());
        if previous.ordinal.checked_add(1) != Some(o.cursor.ordinal)
            || time < previous.observed_at
            || o.equity_applied_fills < prior_equity.max(lower)
            || o.equity_applied_fills > upper
            || t.observation != ordinal
            || t.applied_fills < prior_tick.max(lower)
            || t.applied_fills > o.equity_applied_fills
            || Some(t.funding_boundary) != funding
            || !t.statuses.is_empty()
        {
            return false;
        }
        previous = o.cursor;
        prior_equity = o.equity_applied_fills;
        prior_tick = t.applied_fills;
    }
    // The actual registered fill callbacks share the retained observation
    // prefix chronology; the source itself is checked during requalification.
    for c in &p.circuit.callbacks {
        if c.retained
            .observations
            .checked_sub(1)
            .and_then(|i| b.observations.get(i))
            .map(|o| o.cursor)
            != Some(c.cursor)
        {
            return false;
        }
    }
    let mut prior = (0, 0, 0);
    let mut seen = HashSet::new();
    for a in &q.acceptances {
        let Some(o) = a
            .observation
            .checked_sub(1)
            .and_then(|i| b.observations.get(i))
        else {
            return false;
        };
        let upper = prefixes.partition_point(|f| f.observations <= a.observation);
        let AcceptedRiskOrder::Direct(id) = a.returned else {
            return false;
        };
        if id.0.is_nil()
            || !seen.insert(id)
            || a.observation < prior.0
            || a.applied_fills < prior.1.max(o.equity_applied_fills)
            || a.applied_fills > upper
            || a.intent_ordinal <= prior.2
            || a.intent_ordinal > p.boundary.last_intent
            || a.at != o.cursor.observed_at
            || a.venue != Venue::Binance
            || a.asset_class != AssetClass::Spot
            || a.symbol.is_empty()
            || a.symbol.len() > 128
            || a.symbol.chars().any(char::is_control)
            || a.quantity <= Decimal::ZERO
            || a.quantity > Decimal::from(1_000_000_000_u64)
            || a.quantity.normalize().scale() > 12
        {
            return false;
        }
        prior = (a.observation, a.applied_fills, a.intent_ordinal);
    }
    true
}

fn valid_slots(b: &Body) -> bool {
    let p = b.combined.projection();
    let q = &b.qualification;
    if !q
        .actual_slots
        .iter()
        .map(|s| &s.registration)
        .eq(p.unprojected_slots.iter())
    {
        return false;
    }
    let mut aliases = HashMap::new();
    for s in &q.actual_slots {
        match (&s.registration.kind, &s.opening, &s.closing) {
            (UnprojectedRiskKind::Limits, R::Limits(a), R::Limits(z)) => {
                if a.validate().is_err()
                    || z.validate().is_err()
                    || a.limits != z.limits
                    || a.traded_volume > Decimal::from(1_000_000_000_000_u64)
                    || a.traded_volume.normalize().scale() > 12
                {
                    return false;
                }
                let mut expected = a.clone();
                for accepted in &q.acceptances {
                    let day = accepted.at.date_naive();
                    if expected.day.is_some_and(|d| d > day) {
                        return false;
                    }
                    if expected.day != Some(day) {
                        expected.day = Some(day);
                        expected.trade_count = 0;
                        expected.traded_volume = Decimal::ZERO;
                    }
                    expected.trade_count = expected.trade_count.saturating_add(1);
                    let Some(volume) = expected.traded_volume.checked_add(accepted.quantity) else {
                        return false;
                    };
                    expected.traded_volume = volume;
                }
                if expected != *z {
                    return false;
                }
            }
            // Empty Spot ticks cannot change a retained margin trip.
            (UnprojectedRiskKind::Margin, R::Margin(a), R::Margin(z)) => {
                if a.validate().is_err() || a != z {
                    return false;
                }
            }
            (
                UnprojectedRiskKind::SymbolVenueList,
                R::SymbolVenueList(a),
                R::SymbolVenueList(z),
            ) => {
                if a.validate().is_err() || a != z {
                    return false;
                }
            }
            (
                UnprojectedRiskKind::SelfTradePreventer,
                R::SelfTradePreventer { version: 1 },
                R::SelfTradePreventer { version: 1 },
            ) => (),
            _ => return false,
        }
        if let Some(id) = s.registration.alias
            && let Some((a, z)) = aliases.insert(id, (&s.opening, &s.closing))
            && (a != &s.opening || z != &s.closing)
        {
            return false;
        }
    }
    true
}

impl RemainingSeededRiskReceipt {
    fn issue(body: Body) -> Result<Self, StrategyRecoveryError> {
        let sha256 = digest(DOMAIN, &body)?;
        let receipt = Self { body, sha256 };
        receipt.encode()?;
        Ok(receipt)
    }

    fn encode(&self) -> Result<Vec<u8>, StrategyRecoveryError> {
        let b = &self.body;
        b.combined.encode()?;
        let p = b.combined.projection();
        let q = &b.qualification;
        if b.version != 1
            || q.combined_sha256 != b.combined.sha256()
            || q.execution_sha256 != p.circuit.execution_sha256
            || q.opening_risk_sha256 != p.circuit.opening_risk_sha256
            || q.closing_risk_sha256 != p.circuit.closing_risk_sha256
            || q.through != p.boundary.checkpoint.cursor
            || !valid_callbacks(b)
            || !valid_slots(b)
            || self.sha256 != digest(DOMAIN, b)?
        {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        let bytes = serde_json::to_vec(self).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if bytes.len() > MAX_BYTES {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(bytes)
    }

    pub fn sha256(&self) -> &str {
        &self.sha256
    }
    pub fn qualification(&self) -> &RemainingSeededRiskQualification {
        &self.body.qualification
    }
    pub fn write_new(&self, path: &Path) -> Result<(), StrategyRecoveryError> {
        write_receipt_file(path, &self.encode()?)
    }
    pub fn read(path: &Path, selected_sha256: &str) -> Result<Self, StrategyRecoveryError> {
        let bytes = read_bounded_receipt_file(path, MAX_BYTES)?;
        let receipt: Self =
            serde_json::from_slice(&bytes).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if receipt.sha256 != selected_sha256 || receipt.encode()? != bytes {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(receipt)
    }
}

impl CoherentRecoverySelection {
    pub async fn inspect_remaining_seeded_risk_receipt<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: ((S, S), (S, S)),
        evidence: SeededMarketRiskEvidence<'_>,
        selected: RemainingSeededRiskSelection<'_>,
    ) -> Result<RemainingSeededRiskReceipt, CoherentInspectionError> {
        let execution = evidence.execution.receipt;
        let qualification = self
            .inspect_remaining_seeded_risk(store, ems_postgres_url, strategies, evidence, selected)
            .await?;
        let observations = execution
            .history()
            .samples
            .iter()
            .map(|s| Prefix {
                cursor: s.cursor,
                equity_applied_fills: s.retained.applied_fills,
            })
            .collect();
        Ok(RemainingSeededRiskReceipt::issue(Body {
            version: 1,
            combined: selected.combined.receipt.clone(),
            observations,
            qualification,
        })?)
    }

    pub async fn requalify_remaining_seeded_risk_receipt<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: ((S, S), (S, S)),
        evidence: SeededMarketRiskEvidence<'_>,
        selected: RemainingSeededRiskSelection<'_>,
        retained: RemainingSeededRiskReceiptSelection<'_>,
    ) -> Result<(), CoherentInspectionError> {
        retained.receipt.encode()?;
        if retained.sha256 != retained.receipt.sha256()
            || *retained.receipt
                != self
                    .inspect_remaining_seeded_risk_receipt(
                        store,
                        ems_postgres_url,
                        strategies,
                        evidence,
                        selected,
                    )
                    .await?
        {
            return Err(StrategyRecoveryError::InvalidReceipt.into());
        }
        Ok(())
    }
}
