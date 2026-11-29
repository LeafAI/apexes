//! Durable combined historical risk witness. Integrity and structural
//! consistency never imply independent qualification or startup authority.
use crate::{
    CoherentInspectionError, CoherentRecoverySelection, CombinedSeededRiskProjection,
    CombinedSeededRiskSelection, RiskSlotRole, SeededCircuitRiskReceipt, SeededMarketRiskEvidence,
    SeededMarketRiskReceipt, StrategyRecoveryError, UnprojectedRiskKind, UnprojectedRiskSlot,
    recovery_collection_receipt::digest,
    strategy_recovery::{read_bounded_receipt_file, write_receipt_file},
};
use apexes_oms::OrderStore;
use apexes_strategy::Strategy;
use serde::{Deserialize, Serialize};
use std::path::Path;

const DOMAIN: &[u8] = b"apexes-combined-seeded-risk-receipt-v1:";
const MAX_BYTES: usize = 16 * 1024 * 1024;
const MAX_ROLE_SLOTS: usize = 128;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Body {
    version: u32,
    // Embed both complete component receipts once, rather than duplicating
    // their projections. Both original digests and contexts are retained.
    market: SeededMarketRiskReceipt,
    circuit: SeededCircuitRiskReceipt,
    registration_counts: [usize; 4],
    unprojected_slots: Vec<UnprojectedRiskSlot>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CombinedSeededRiskReceipt {
    body: Body,
    sha256: String,
}

#[derive(Clone, Copy)]
pub struct CombinedSeededRiskReceiptSelection<'a> {
    pub receipt: &'a CombinedSeededRiskReceipt,
    pub sha256: &'a str,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AliasKind {
    Market,
    Circuit,
    Margin,
}

#[derive(Clone, Copy)]
enum CoverageSlot {
    Unfilled,
    NoAlias,
    Aliased(u16, AliasKind),
}

fn role_index(role: RiskSlotRole) -> usize {
    match role {
        RiskSlotRole::PreTrade => 0,
        RiskSlotRole::InTrade => 1,
        RiskSlotRole::Position => 2,
        RiskSlotRole::MarketCondition => 3,
    }
}

fn valid_coverage(b: &Body) -> bool {
    if b.registration_counts.iter().any(|&n| n > MAX_ROLE_SLOTS)
        || b.unprojected_slots.len() > 4 * MAX_ROLE_SLOTS
        || !b
            .unprojected_slots
            .windows(2)
            .all(|w| (role_index(w[0].role), w[0].index) < (role_index(w[1].role), w[1].index))
    {
        return false;
    }
    let mut slots: Vec<Vec<CoverageSlot>> = b
        .registration_counts
        .iter()
        .map(|&n| vec![CoverageSlot::Unfilled; n])
        .collect();
    let mut insert = |role: usize, index: usize, alias: Option<(u16, AliasKind)>| {
        slots
            .get_mut(role)
            .and_then(|r| r.get_mut(index))
            .is_some_and(|s| {
                if !matches!(s, CoverageSlot::Unfilled) {
                    false
                } else {
                    *s = alias.map_or(CoverageSlot::NoAlias, |(id, kind)| {
                        CoverageSlot::Aliased(id, kind)
                    });
                    true
                }
            })
    };
    // Component encoders already validate their respective projected and
    // actual slot correspondence, alias state and supported roles.
    for s in &b.market.projection().actual_closing {
        if !insert(
            if s.pre_trade { 0 } else { 3 },
            s.index,
            Some((s.alias, AliasKind::Market)),
        ) {
            return false;
        }
    }
    for s in &b.circuit.projection().actual_closing {
        if !insert(
            if s.pre_trade { 0 } else { 1 },
            s.index,
            s.alias.map(|id| (id, AliasKind::Circuit)),
        ) {
            return false;
        }
    }
    for s in &b.unprojected_slots {
        let role = role_index(s.role);
        let alias = match s.kind {
            UnprojectedRiskKind::Margin if role == 0 || role == 2 => {
                let Some(id) = s.alias else {
                    return false;
                };
                Some((id, AliasKind::Margin))
            }
            UnprojectedRiskKind::Limits
            | UnprojectedRiskKind::SymbolVenueList
            | UnprojectedRiskKind::SelfTradePreventer
                if role == 0 && s.alias.is_none() =>
            {
                None
            }
            _ => return false,
        };
        if !insert(role, s.index, alias) {
            return false;
        }
    }
    let mut aliases = Vec::new();
    // Complete coverage in original registration order, including
    // canonical first-encounter aliases and no cross-kind collisions.
    for slot in slots.into_iter().flatten() {
        match slot {
            CoverageSlot::Unfilled => return false,
            CoverageSlot::NoAlias => (),
            CoverageSlot::Aliased(id, kind) => {
                let index = usize::from(id);
                if index == aliases.len() {
                    aliases.push(kind);
                } else if aliases.get(index) != Some(&kind) {
                    return false;
                }
            }
        }
    }
    true
}

impl CombinedSeededRiskReceipt {
    fn issue(body: Body) -> Result<Self, StrategyRecoveryError> {
        let sha256 = digest(DOMAIN, &body)?;
        let receipt = Self { body, sha256 };
        receipt.encode()?;
        Ok(receipt)
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>, StrategyRecoveryError> {
        let b = &self.body;
        b.market.encode()?;
        b.circuit.encode()?;
        let m = b.market.projection();
        let c = b.circuit.projection();
        if b.version != 1
            || b.market.context() != b.circuit.context()
            || m.execution_sha256 != c.execution_sha256
            || m.transition_sha256 != c.transition_sha256
            || m.opening_risk_sha256 != c.opening_risk_sha256
            || m.closing_risk_sha256 != c.closing_risk_sha256
            || m.through != c.through
            || !valid_coverage(b)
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

    pub(crate) fn fill_prefixes(
        &self,
    ) -> &[apexes_backtest::observation_receipt::FillObservationPrefix] {
        self.body.circuit.fill_prefixes()
    }

    pub fn sha256(&self) -> &str {
        &self.sha256
    }

    /// Reconstruct a detached inspection view; not qualified merely by reading.
    pub fn projection(&self) -> CombinedSeededRiskProjection {
        let b = &self.body;
        let (owner, predecessor, boundary, opening_mark) = b.market.context();
        CombinedSeededRiskProjection {
            owner_fingerprint: owner.into(),
            predecessor: predecessor.clone(),
            boundary: boundary.clone(),
            opening_mark_sha256: opening_mark.into(),
            market_sha256: b.market.sha256().into(),
            circuit_sha256: b.circuit.sha256().into(),
            market: b.market.projection().clone(),
            circuit: b.circuit.projection().clone(),
            registration_counts: b.registration_counts,
            unprojected_slots: b.unprojected_slots.clone(),
        }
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
    /// Seal only fresh combined qualification of both independently selected components.
    pub async fn inspect_combined_seeded_risk_receipt<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: ((S, S), (S, S)),
        evidence: SeededMarketRiskEvidence<'_>,
        components: CombinedSeededRiskSelection<'_>,
    ) -> Result<CombinedSeededRiskReceipt, CoherentInspectionError> {
        let projection = self
            .inspect_combined_seeded_risk(store, ems_postgres_url, strategies, evidence, components)
            .await?;
        let receipt = CombinedSeededRiskReceipt::issue(Body {
            version: 1,
            market: components.market.receipt.clone(),
            circuit: components.circuit.receipt.clone(),
            registration_counts: projection.registration_counts,
            unprojected_slots: projection.unprojected_slots.clone(),
        })?;
        if receipt.projection() != projection {
            return Err(StrategyRecoveryError::InvalidReceipt.into());
        }
        Ok(receipt)
    }

    /// Independently select the aggregate and both original components.
    /// Embedded receipts cannot replace independent selection.
    pub async fn requalify_combined_seeded_risk_receipt<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: ((S, S), (S, S)),
        evidence: SeededMarketRiskEvidence<'_>,
        components: CombinedSeededRiskSelection<'_>,
        selected: CombinedSeededRiskReceiptSelection<'_>,
    ) -> Result<(), CoherentInspectionError> {
        selected.receipt.encode()?;
        if selected.sha256 != selected.receipt.sha256()
            || *selected.receipt
                != self
                    .inspect_combined_seeded_risk_receipt(
                        store,
                        ems_postgres_url,
                        strategies,
                        evidence,
                        components,
                    )
                    .await?
        {
            return Err(StrategyRecoveryError::InvalidReceipt.into());
        }
        Ok(())
    }
}
