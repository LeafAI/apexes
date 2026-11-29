//! Durable historical counterfactual circuit evidence. Reading is integrity
//! checking, not provenance qualification, restoration or reset authority.
use crate::{
    CoherentInspectionError, CoherentRecoverySelection, SeededCircuitCallback,
    SeededCircuitRiskProjection, SeededMarketRiskEvidence, StrategyRecoveryError,
    recovery_collection_receipt::digest,
    recovery_ledger::{exact_add, exact_mul},
    strategy_recovery::{digest_valid, read_bounded_receipt_file, write_receipt_file},
};
use apexes_backtest::observation_receipt::FillObservationPrefix;
use apexes_oms::{CoherentCheckpointReceipt, OrderStore};
use apexes_risk::RegisteredCircuitSlot;
use apexes_strategy::{Strategy, checkpoint::CheckpointReceipt};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    path::Path,
};

const DOMAIN: &[u8] = b"apexes-seeded-circuit-risk-receipt-v1:";
const MAX_BYTES: usize = 16 * 1024 * 1024;
const MAX_RECORDS: usize = 8192;
const MAX_ROLE_SLOTS: usize = 128;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Body {
    version: u32,
    owner_fingerprint: String,
    predecessor: CheckpointReceipt,
    boundary: CoherentCheckpointReceipt,
    opening_mark_sha256: String,
    collected_at: DateTime<Utc>,
    quote: String,
    fill_prefixes: Vec<FillObservationPrefix>,
    projection: SeededCircuitRiskProjection,
}

/// Canonical historical witness with a separately selected digest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeededCircuitRiskReceipt {
    body: Body,
    sha256: String,
}

#[derive(Clone, Copy)]
pub struct SeededCircuitRiskReceiptSelection<'a> {
    pub receipt: &'a SeededCircuitRiskReceipt,
    pub sha256: &'a str,
}

fn valid_name(s: &str) -> bool {
    !s.is_empty() && s.len() <= 128 && !s.chars().any(char::is_control)
}

fn bounded(v: Decimal) -> bool {
    v.abs() <= Decimal::from(1_000_000_000_u64) && v.normalize().scale() <= 12
}

fn valid_rows(rows: &[(String, Decimal)]) -> bool {
    rows.len() <= 128
        && rows.windows(2).all(|w| w[0].0 < w[1].0)
        && rows.iter().all(|(s, v)| valid_name(s) && bounded(*v))
}

fn valid_callback(c: &SeededCircuitCallback, quote: &str) -> bool {
    let r = &c.retained;
    if !valid_name(&c.symbol)
        || !valid_rows(&r.positions)
        || !valid_rows(&r.balances)
        || c.quantity
            != r.positions
                .iter()
                .find(|(s, _)| s == &c.symbol)
                .map_or(Decimal::ZERO, |(_, q)| *q)
        || r.balances
            .iter()
            .try_fold(Decimal::ZERO, |sum, (_, v)| sum.checked_add(*v))
            != Some(c.actual_unpriced_balance)
        || c.inputs.len() > 128
        || c.mark_sources.len() > 128
        || !c.inputs.iter().map(|r| (&r.asset, r.balance)).eq(r
            .balances
            .iter()
            .filter(|(_, v)| !v.is_zero())
            .map(|(s, v)| (s, *v)))
        || c.inputs.iter().any(|r| {
            if r.asset == quote {
                r.mark.is_some()
            } else {
                !r.mark.is_some_and(|m| m > Decimal::ZERO && bounded(m))
            }
        })
        || !c
            .inputs
            .iter()
            .filter(|r| r.mark.is_some())
            .map(|r| &r.asset)
            .eq(c.mark_sources.iter().map(|(s, _)| s))
        || c.mark_sources.iter().any(|(_, t)| {
            *t > c.cursor.observed_at || c.cursor.observed_at - *t > TimeDelta::minutes(5)
        })
    {
        return false;
    }
    c.inputs
        .iter()
        .try_fold(Decimal::ZERO, |sum, r| {
            exact_add(sum, exact_mul(r.balance, r.mark.unwrap_or(Decimal::ONE))?)
        })
        .ok()
        == Some(c.seeded_equity)
        && c.seeded_equity.abs() <= Decimal::from(128_000_000_000_u64)
}

fn valid_slots(projected: &[RegisteredCircuitSlot], actual: &[RegisteredCircuitSlot]) -> bool {
    if projected.len() != actual.len()
        || projected.len() > 256
        || !projected.iter().any(|s| !s.pre_trade)
    {
        return false;
    }
    let mut previous = None;
    let mut aliases = HashMap::new();
    for (p, a) in projected.iter().zip(actual) {
        let identity = (!p.pre_trade, p.index);
        if previous.is_some_and(|old| old >= identity)
            || p.index >= MAX_ROLE_SLOTS
            || p.alias
                .is_some_and(|id| usize::from(id) >= 4 * MAX_ROLE_SLOTS)
            || (p.pre_trade, p.index, p.alias) != (a.pre_trade, a.index, a.alias)
            || p.state.validate().is_err()
            || a.state.validate().is_err()
            || p.state.limits != a.state.limits
            || p.state.tripped_symbols != a.state.tripped_symbols
            || (p.pre_trade
                && !p.alias.is_some_and(|id| {
                    projected
                        .iter()
                        .any(|s| !s.pre_trade && s.alias == Some(id))
                })
                && p.state != a.state)
            || (p.state.limits.min_account_equity.is_none()
                && p.state.account_tripped != a.state.account_tripped)
        {
            return false;
        }
        previous = Some(identity);
        if let Some(id) = p.alias
            && let Some((old_p, old_a)) = aliases.insert(id, (&p.state, &a.state))
            && (old_p != &p.state || old_a != &a.state)
        {
            return false;
        }
    }
    true
}

impl SeededCircuitRiskReceipt {
    fn issue(body: Body) -> Result<Self, StrategyRecoveryError> {
        let sha256 = digest(DOMAIN, &body)?;
        let receipt = Self { body, sha256 };
        receipt.encode()?;
        Ok(receipt)
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>, StrategyRecoveryError> {
        let b = &self.body;
        let p = &b.projection;
        let prefixes = &b.fill_prefixes;
        let invalid = StrategyRecoveryError::InvalidReceipt;
        let observations = p
            .through
            .ordinal
            .checked_sub(b.predecessor.cursor.ordinal)
            .and_then(|n| usize::try_from(n).ok())
            .ok_or(StrategyRecoveryError::InvalidReceipt)?;
        if b.version != 1
            || b.boundary.version != 1
            || b.boundary.run_scope.is_nil()
            || b.predecessor.cursor.ordinal == 0
            || b.predecessor.identity != b.boundary.checkpoint.identity
            || observations == 0
            || observations > MAX_RECORDS
            || b.collected_at < b.predecessor.cursor.observed_at
            || b.collected_at >= p.through.observed_at
            || p.through != b.boundary.checkpoint.cursor
            || b.boundary.order_count <= 0
            || b.boundary.fill_count <= 0
            || usize::try_from(b.boundary.fill_count).ok() != Some(prefixes.len())
            || prefixes.len() > MAX_RECORDS
            || prefixes.len() != p.callbacks.len()
            || prefixes
                .windows(2)
                .any(|w| w[0].observations > w[1].observations)
            || prefixes.iter().any(|f| {
                f.fill_id.0.is_nil() || f.observations == 0 || f.observations > observations
            })
            || prefixes
                .iter()
                .map(|f| f.fill_id)
                .collect::<HashSet<_>>()
                .len()
                != prefixes.len()
            || !digest_valid(&b.predecessor.envelope_sha256)
            || !digest_valid(&b.boundary.checkpoint.envelope_sha256)
            || !digest_valid(&b.boundary.journal_sha256)
            || !b
                .boundary
                .capture_sha256
                .as_deref()
                .is_some_and(digest_valid)
            || !digest_valid(&b.owner_fingerprint)
            || !digest_valid(&b.opening_mark_sha256)
            || !digest_valid(&p.execution_sha256)
            || !digest_valid(&p.transition_sha256)
            || !digest_valid(&p.opening_risk_sha256)
            || !digest_valid(&p.closing_risk_sha256)
            || !valid_name(&b.quote)
            || !valid_slots(&p.projected, &p.actual_closing)
        {
            return Err(invalid);
        }
        let mut previous = b.predecessor.cursor;
        let mut applied = 0;
        for (i, (c, f)) in p.callbacks.iter().zip(prefixes).enumerate() {
            let r = &c.retained;
            let last = prefixes.partition_point(|x| x.observations <= r.observations);
            if r.fill_id != f.fill_id
                || r.observations != f.observations
                || r.applied_fills <= i
                || r.applied_fills < applied
                || r.applied_fills > last
                || b.predecessor
                    .cursor
                    .ordinal
                    .checked_add(r.observations as u64)
                    != Some(c.cursor.ordinal)
                || c.cursor.observed_at <= b.collected_at
                || c.cursor.observed_at < previous.observed_at
                || c.cursor.observed_at > p.through.observed_at
                || (c.cursor.ordinal == previous.ordinal && c.cursor != previous)
                || (c.cursor.ordinal == p.through.ordinal && c.cursor != p.through)
                || !valid_callback(c, &b.quote)
            {
                return Err(StrategyRecoveryError::InvalidReceipt);
            }
            previous = c.cursor;
            applied = r.applied_fills;
        }
        if self.sha256 != digest(DOMAIN, b)? {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        let bytes = serde_json::to_vec(self).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if bytes.len() > MAX_BYTES {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(bytes)
    }

    pub(crate) fn context(&self) -> (&str, &CheckpointReceipt, &CoherentCheckpointReceipt, &str) {
        (
            &self.body.owner_fingerprint,
            &self.body.predecessor,
            &self.body.boundary,
            &self.body.opening_mark_sha256,
        )
    }

    pub fn sha256(&self) -> &str {
        &self.sha256
    }
    pub fn projection(&self) -> &SeededCircuitRiskProjection {
        &self.body.projection
    }
    pub fn fill_prefixes(&self) -> &[FillObservationPrefix] {
        &self.body.fill_prefixes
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
    /// Issue only after fresh independent circuit inspection.
    pub async fn inspect_seeded_circuit_risk_receipt<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        evidence: SeededMarketRiskEvidence<'_>,
    ) -> Result<SeededCircuitRiskReceipt, CoherentInspectionError> {
        let opening_mark_sha256 = evidence.seed.receipt_sha256.to_owned();
        let collected_at = evidence.seed.receipt.collected_at();
        let quote = evidence
            .transition
            .instruments
            .first()
            .and_then(|i| i.quote_currency.clone())
            .ok_or(StrategyRecoveryError::InvalidReceipt)?;
        let fill_prefixes = evidence.execution.receipt.fill_prefixes().to_vec();
        let projection = self
            .inspect_seeded_circuit_risk(store, ems_postgres_url, strategies, evidence)
            .await?;
        Ok(SeededCircuitRiskReceipt::issue(Body {
            version: 1,
            owner_fingerprint: self.predecessor.owner_fingerprint().into(),
            predecessor: self.predecessor.receipt().clone(),
            boundary: self.receipt().clone(),
            opening_mark_sha256,
            collected_at,
            quote,
            fill_prefixes,
            projection,
        })?)
    }

    /// Compare complete receipt only after independent fresh inspection.
    pub async fn requalify_seeded_circuit_risk_receipt<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        evidence: SeededMarketRiskEvidence<'_>,
        selected: SeededCircuitRiskReceiptSelection<'_>,
    ) -> Result<(), CoherentInspectionError> {
        selected.receipt.encode()?;
        if selected.sha256 != selected.receipt.sha256()
            || *selected.receipt
                != self
                    .inspect_seeded_circuit_risk_receipt(
                        store,
                        ems_postgres_url,
                        strategies,
                        evidence,
                    )
                    .await?
        {
            return Err(StrategyRecoveryError::InvalidReceipt.into());
        }
        Ok(())
    }
}
