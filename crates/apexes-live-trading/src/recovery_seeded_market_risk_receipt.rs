//! Historical market-risk projection only. Integrity is not qualification,
//! and neither grants runtime restoration or de-risking authority.
use crate::{
    CoherentInspectionError, CoherentRecoverySelection, SeededMarketRiskEvidence,
    SeededMarketRiskProjection, StrategyRecoveryError,
    recovery_collection_receipt::digest,
    strategy_recovery::{digest_valid, read_bounded_receipt_file, write_receipt_file},
};
use apexes_oms::{CoherentCheckpointReceipt, OrderStore};
use apexes_risk::{MarketConditionSnapshot, RegisteredMarketSlot};
use apexes_strategy::{Strategy, checkpoint::CheckpointReceipt};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, path::Path};

const DOMAIN: &[u8] = b"apexes-seeded-market-risk-receipt-v1:";
const MAX_BYTES: usize = 16 * 1024 * 1024;
// At most 128 pre-trade and 128 market event slots. Alias IDs are
// global across the four bounded registration roles, not dense here.
const MAX_ROLE_SLOTS: usize = 128;
const MAX_ALIASES: usize = 4 * MAX_ROLE_SLOTS;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Body {
    version: u32,
    owner_fingerprint: String,
    predecessor: CheckpointReceipt,
    boundary: CoherentCheckpointReceipt,
    opening_mark_sha256: String,
    projection: SeededMarketRiskProjection,
}

/// A bounded canonical read-only receipt. Reading establishes integrity
/// and structural consistency, not independent historical provenance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeededMarketRiskReceipt {
    body: Body,
    sha256: String,
}

/// Independently selected digest and receipt. Neither is a startup permit.
#[derive(Clone, Copy)]
pub struct SeededMarketRiskReceiptSelection<'a> {
    pub receipt: &'a SeededMarketRiskReceipt,
    pub sha256: &'a str,
}

fn consistent_pair(projected: &MarketConditionSnapshot, actual: &MarketConditionSnapshot) -> bool {
    projected.validate().is_ok()
        && actual.validate().is_ok()
        && projected.config == actual.config
        // The same market events were processed; only equity differs.
        && projected.symbols == actual.symbols
        && projected.equity_volatility.as_ref().map(|v| v.sample_count())
            == actual.equity_volatility.as_ref().map(|v| v.sample_count())
}

fn valid_registered_pairs(
    projected: &[RegisteredMarketSlot],
    actual: &[RegisteredMarketSlot],
) -> bool {
    if projected.len() != actual.len() || projected.len() > 2 * MAX_ROLE_SLOTS {
        return false;
    }
    let mut previous = None;
    let mut aliases = HashMap::new();
    for (p, a) in projected.iter().zip(actual) {
        let identity = (!p.pre_trade, p.index);
        if previous.is_some_and(|old| old >= identity)
            || p.index >= MAX_ROLE_SLOTS
            || usize::from(p.alias) >= MAX_ALIASES
            || (p.pre_trade, p.index, p.alias) != (a.pre_trade, a.index, a.alias)
            || !consistent_pair(&p.state, &a.state)
        {
            return false;
        }
        previous = Some(identity);
        if let Some((old_p, old_a)) = aliases.insert(p.alias, (&p.state, &a.state))
            && (old_p != &p.state || old_a != &a.state)
        {
            return false;
        }
    }
    true
}

impl SeededMarketRiskReceipt {
    fn issue(body: Body) -> Result<Self, StrategyRecoveryError> {
        let sha256 = digest(DOMAIN, &body)?;
        let receipt = Self { body, sha256 };
        receipt.encode()?;
        Ok(receipt)
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>, StrategyRecoveryError> {
        let b = &self.body;
        let p = &b.projection;
        if b.version != 1
            || b.boundary.version != 1
            || b.boundary.run_scope.is_nil()
            || b.predecessor.cursor.ordinal == 0
            || b.predecessor.identity != b.boundary.checkpoint.identity
            || b.predecessor.cursor.ordinal >= p.through.ordinal
            || b.predecessor.cursor.observed_at >= p.through.observed_at
            || p.through != b.boundary.checkpoint.cursor
            || b.boundary.order_count <= 0
            || b.boundary.fill_count <= 0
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
            || !valid_registered_pairs(&p.projected, &p.actual_closing)
            || (!p.projected.iter().any(|slot| !slot.pre_trade) && p.projected_local.is_none())
        {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        match (&p.projected_local, &p.actual_closing_local) {
            (Some(a), Some(b)) if consistent_pair(a, b) => (),
            (None, None) => (),
            _ => return Err(StrategyRecoveryError::InvalidReceipt),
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
    pub fn projection(&self) -> &SeededMarketRiskProjection {
        &self.body.projection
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
    /// Seal only a fresh inspection of independently selected execution,
    /// opening mark and actual risk handoff evidence.
    pub async fn inspect_seeded_market_risk_receipt<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        evidence: SeededMarketRiskEvidence<'_>,
    ) -> Result<SeededMarketRiskReceipt, CoherentInspectionError> {
        let opening_mark_sha256 = evidence.seed.receipt_sha256.to_owned();
        let projection = self
            .inspect_seeded_market_risk(store, ems_postgres_url, strategies, evidence)
            .await?;
        Ok(SeededMarketRiskReceipt::issue(Body {
            version: 1,
            owner_fingerprint: self.predecessor.owner_fingerprint().into(),
            predecessor: self.predecessor.receipt().clone(),
            boundary: self.receipt().clone(),
            opening_mark_sha256,
            projection,
        })?)
    }

    /// Re-run complete qualification and compare the entire receipt.
    /// Even a structurally valid resealed substitution is not sufficient.
    pub async fn requalify_seeded_market_risk_receipt<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        evidence: SeededMarketRiskEvidence<'_>,
        selected: SeededMarketRiskReceiptSelection<'_>,
    ) -> Result<(), CoherentInspectionError> {
        selected.receipt.encode()?;
        if selected.sha256 != selected.receipt.sha256()
            || *selected.receipt
                != self
                    .inspect_seeded_market_risk_receipt(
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
