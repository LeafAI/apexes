//! Historical counterfactual execution equity only. Integrity is not
//! qualification and neither is a runtime restoration permit.
use crate::{
    CoherentInspectionError, CoherentRecoverySelection, ReceiptTransitionEvidence,
    SeededEquityHistory, SeededFirstEquitySelection, StrategyRecoveryError,
    recovery_collection_receipt::digest,
    recovery_ledger::{exact_add, exact_mul},
    strategy_recovery::{digest_valid, read_bounded_receipt_file, write_receipt_file},
};
use apexes_backtest::observation_receipt::{EquityBalanceInput, FillObservationPrefix};
use apexes_core::Venue;
use apexes_oms::{CoherentCheckpointReceipt, OrderStore};
use apexes_strategy::{Strategy, checkpoint::CheckpointReceipt};
use chrono::{DateTime, TimeDelta, Timelike, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, path::Path};

const DOMAIN: &[u8] = b"apexes-seeded-execution-equity-receipt-v1:";
const MAX_BYTES: usize = 16 * 1024 * 1024;
const MAX_RECORDS: usize = 8192;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Body {
    version: u32,
    owner_fingerprint: String,
    predecessor: CheckpointReceipt,
    boundary: CoherentCheckpointReceipt,
    collected_at: DateTime<Utc>,
    quote: String,
    fill_prefixes: Vec<FillObservationPrefix>,
    history: SeededEquityHistory,
}

/// Bounded canonical inspection receipt; the caller retains its digest
/// independently. Reopening only verifies integrity and structure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeededExecutionReceipt {
    body: Body,
    sha256: String,
}

/// Independently selected witness and digest, not a trusted caller projection.
#[derive(Clone, Copy)]
pub struct SeededExecutionReceiptSelection<'a> {
    pub receipt: &'a SeededExecutionReceipt,
    pub sha256: &'a str,
}

fn valid_name(s: &str) -> bool {
    !s.is_empty() && s.len() <= 128 && !s.chars().any(char::is_control)
}

fn valid_inputs(rows: &[EquityBalanceInput]) -> bool {
    rows.len() <= 128
        && rows.windows(2).all(|w| w[0].asset < w[1].asset)
        && rows
            .iter()
            .all(|r| valid_name(&r.asset) && !r.balance.is_zero())
}

fn exact_equity(rows: &[EquityBalanceInput]) -> Option<Decimal> {
    rows.iter()
        .try_fold(Decimal::ZERO, |sum, row| {
            exact_add(
                sum,
                exact_mul(row.balance, row.mark.unwrap_or(Decimal::ONE))?,
            )
        })
        .ok()
}

impl SeededExecutionReceipt {
    fn issue(body: Body) -> Result<Self, StrategyRecoveryError> {
        let sha256 = digest(DOMAIN, &body)?;
        let receipt = Self { body, sha256 };
        receipt.encode()?;
        Ok(receipt)
    }

    fn encode(&self) -> Result<Vec<u8>, StrategyRecoveryError> {
        let b = &self.body;
        let h = &b.history;
        let p = &b.fill_prefixes;
        let invalid = StrategyRecoveryError::InvalidReceipt;
        if b.version != 1
            || b.boundary.version != 1
            || b.boundary.run_scope.is_nil()
            || b.predecessor.cursor.ordinal == 0
            || b.predecessor.identity != b.boundary.checkpoint.identity
            || !digest_valid(&b.predecessor.envelope_sha256)
            || !digest_valid(&b.boundary.checkpoint.envelope_sha256)
            || !digest_valid(&b.boundary.journal_sha256)
            || !b
                .boundary
                .capture_sha256
                .as_deref()
                .is_some_and(digest_valid)
            || !digest_valid(&b.owner_fingerprint)
            || !digest_valid(&h.opening_mark_sha256)
            || !digest_valid(&h.transition_sha256)
            || !valid_name(&b.quote)
            || b.collected_at < b.predecessor.cursor.observed_at
            || b.boundary.order_count <= 0
            || b.boundary.fill_count <= 0
            || usize::try_from(b.boundary.fill_count).ok() != Some(p.len())
            || p.len() > MAX_RECORDS
            || h.samples.is_empty()
            || h.samples.len() > MAX_RECORDS
            || p.windows(2).any(|w| w[0].observations > w[1].observations)
            || p.iter()
                .any(|f| f.observations > h.samples.len() || f.fill_id.0.is_nil())
            || p.iter().map(|f| f.fill_id).collect::<HashSet<_>>().len() != p.len()
        {
            return Err(invalid);
        }
        let mut cursor = b.predecessor.cursor;
        let mut applied = 0;
        for (i, sample) in h.samples.iter().enumerate() {
            let actual = &sample.retained;
            let ordinal = i + 1;
            let earliest = p.partition_point(|f| f.observations < ordinal);
            let latest = p.partition_point(|f| f.observations <= ordinal);
            let funding = sample
                .cursor
                .observed_at
                .date_naive()
                .and_hms_opt(sample.cursor.observed_at.hour() / 8 * 8, 0, 0)
                .ok_or(StrategyRecoveryError::InvalidReceipt)?
                .and_utc();
            if cursor.ordinal.checked_add(1) != Some(sample.cursor.ordinal)
                || sample.cursor.observed_at < cursor.observed_at
                || sample.cursor.observed_at <= b.collected_at
                || actual.observation != ordinal
                || actual.applied_fills < earliest.max(applied)
                || actual.applied_fills > latest
                || actual.funding_boundary != funding
                || !valid_inputs(&sample.inputs)
                || !valid_inputs(&actual.inputs)
                || !sample
                    .inputs
                    .iter()
                    .map(|r| (&r.asset, r.balance))
                    .eq(actual.inputs.iter().map(|r| (&r.asset, r.balance)))
                || sample.inputs.iter().any(|r| {
                    if r.asset == b.quote {
                        r.mark.is_some()
                    } else {
                        !r.mark.is_some_and(|m| m > Decimal::ZERO)
                    }
                })
                || sample.marks.len() > 128
                || !sample.marks.windows(2).all(|w| w[0].asset < w[1].asset)
                || sample.marks.iter().any(|m| {
                    !valid_name(&m.symbol)
                        || m.venue != Venue::Binance
                        || m.source_at > sample.cursor.observed_at
                        || sample.cursor.observed_at - m.source_at > TimeDelta::minutes(5)
                })
                || !sample
                    .inputs
                    .iter()
                    .filter_map(|r| r.mark.map(|v| (&r.asset, v)))
                    .eq(sample.marks.iter().map(|m| (&m.asset, m.price)))
                || exact_equity(&sample.inputs) != Some(sample.equity)
                || actual.dispatched != actual.valuation.unwrap_or(Decimal::ZERO)
                || actual.valuation.is_some()
                    && actual.inputs.iter().try_fold(Decimal::ZERO, |sum, r| {
                        sum.checked_add(r.balance.checked_mul(r.mark.unwrap_or(Decimal::ONE))?)
                    }) != actual.valuation
            {
                return Err(StrategyRecoveryError::InvalidReceipt);
            }
            cursor = sample.cursor;
            applied = actual.applied_fills;
        }
        if cursor != b.boundary.checkpoint.cursor || self.sha256 != digest(DOMAIN, b)? {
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
    pub fn history(&self) -> &SeededEquityHistory {
        &self.body.history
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
    /// Issue only from a newly qualified actual transition and seeded replay.
    pub async fn inspect_seeded_execution_receipt<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        evidence: &ReceiptTransitionEvidence<'_>,
        seed: SeededFirstEquitySelection<'_>,
    ) -> Result<SeededExecutionReceipt, CoherentInspectionError> {
        let (history, fill_prefixes) = self
            .qualify_seeded_execution_equity(store, ems_postgres_url, strategies, evidence, seed)
            .await?;
        let quote = evidence
            .instruments
            .first()
            .and_then(|i| i.quote_currency.as_ref())
            .ok_or(StrategyRecoveryError::InvalidReceipt)?;
        Ok(SeededExecutionReceipt::issue(Body {
            version: 1,
            owner_fingerprint: self.predecessor.owner_fingerprint().into(),
            predecessor: self.predecessor.receipt().clone(),
            boundary: self.receipt().clone(),
            collected_at: seed.receipt.collected_at(),
            quote: quote.clone(),
            fill_prefixes,
            history,
        })?)
    }

    /// Reopen and compare against fresh independent qualification of the same
    /// actual boundary and seed. A self-consistent receipt is insufficient.
    pub async fn requalify_seeded_execution_receipt<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        evidence: &ReceiptTransitionEvidence<'_>,
        seed: SeededFirstEquitySelection<'_>,
        selected: SeededExecutionReceiptSelection<'_>,
    ) -> Result<(), CoherentInspectionError> {
        selected.receipt.encode()?;
        if selected.sha256 != selected.receipt.sha256()
            || *selected.receipt
                != self
                    .inspect_seeded_execution_receipt(
                        store,
                        ems_postgres_url,
                        strategies,
                        evidence,
                        seed,
                    )
                    .await?
        {
            return Err(StrategyRecoveryError::InvalidReceipt.into());
        }
        Ok(())
    }
}
