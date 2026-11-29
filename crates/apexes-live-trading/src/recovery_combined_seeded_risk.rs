//! Combined inspection, not full risk progression or restoration authority.
use crate::{
    CoherentInspectionError, CoherentRecoverySelection, SeededCircuitRiskProjection,
    SeededCircuitRiskReceiptSelection, SeededMarketRiskEvidence, SeededMarketRiskProjection,
    SeededMarketRiskReceiptSelection, StrategyRecoveryError,
};
use apexes_oms::{CoherentCheckpointReceipt, OrderStore};
use apexes_risk::{RegisteredRiskSnapshot, RegisteredRiskState};
use apexes_strategy::{Strategy, checkpoint::CheckpointReceipt};

/// Independently retained market and circuit witnesses. Both must qualify
/// under the single common execution and actual risk handoff selection.
#[derive(Clone, Copy)]
pub struct CombinedSeededRiskSelection<'a> {
    pub market: SeededMarketRiskReceiptSelection<'a>,
    pub circuit: SeededCircuitRiskReceiptSelection<'a>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RiskSlotRole {
    PreTrade,
    InTrade,
    Position,
    MarketCondition,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum UnprojectedRiskKind {
    Limits,
    Margin,
    SymbolVenueList,
    SelfTradePreventer,
}

/// Registration coverage only, not a qualified non-market snapshot.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnprojectedRiskSlot {
    pub role: RiskSlotRole,
    pub index: usize,
    pub alias: Option<u16>,
    pub kind: UnprojectedRiskKind,
}

/// Coherent read-only pair of independently qualified projections.
/// Limit and margin progression, hypothetical order admission and
/// execution, and actual causal equity are not qualified by this API.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CombinedSeededRiskProjection {
    pub owner_fingerprint: String,
    pub predecessor: CheckpointReceipt,
    pub boundary: CoherentCheckpointReceipt,
    pub opening_mark_sha256: String,
    pub market_sha256: String,
    pub circuit_sha256: String,
    pub market: SeededMarketRiskProjection,
    pub circuit: SeededCircuitRiskProjection,
    /// Counts in pre-trade, in-trade, position, market-condition order.
    pub registration_counts: [usize; 4],
    pub unprojected_slots: Vec<UnprojectedRiskSlot>,
}

fn coverage(
    registered: &RegisteredRiskSnapshot,
    market: &SeededMarketRiskProjection,
    circuit: &SeededCircuitRiskProjection,
) -> Result<Vec<UnprojectedRiskSlot>, StrategyRecoveryError> {
    use RegisteredRiskState as R;
    registered
        .validate()
        .map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
    if registered.has_unsupported_slots()
        || registered
            .inspect_market_slots()
            .map_err(|_| StrategyRecoveryError::InvalidReceipt)?
            != market.actual_closing
        || registered
            .inspect_circuit_slots()
            .map_err(|_| StrategyRecoveryError::InvalidReceipt)?
            != circuit.actual_closing
    {
        return Err(StrategyRecoveryError::InvalidReceipt);
    }
    let aliases = registered
        .aliases
        .as_ref()
        .ok_or(StrategyRecoveryError::InvalidReceipt)?;
    let roles = [
        (
            RiskSlotRole::PreTrade,
            registered.pre_trade.as_slice(),
            aliases.pre_trade.as_slice(),
        ),
        (
            RiskSlotRole::InTrade,
            registered.in_trade.as_slice(),
            aliases.in_trade.as_slice(),
        ),
        (
            RiskSlotRole::Position,
            registered.position.as_deref().unwrap_or_default(),
            aliases.position.as_slice(),
        ),
        (
            RiskSlotRole::MarketCondition,
            registered.market_condition.as_deref().unwrap_or_default(),
            aliases.market_condition.as_slice(),
        ),
    ];
    let mut result = Vec::new();
    for (role, slots, ids) in roles {
        for (index, (slot, alias)) in slots.iter().zip(ids).enumerate() {
            let kind = match slot {
                R::Limits(_) => UnprojectedRiskKind::Limits,
                R::Margin(_) => UnprojectedRiskKind::Margin,
                R::SymbolVenueList(_) => UnprojectedRiskKind::SymbolVenueList,
                R::SelfTradePreventer { .. } => UnprojectedRiskKind::SelfTradePreventer,
                R::Circuit(_) | R::MarketCondition(_) => continue,
                R::Unsupported => return Err(StrategyRecoveryError::InvalidReceipt),
            };
            result.push(UnprojectedRiskSlot {
                role,
                index,
                alias: *alias,
                kind,
            });
        }
    }
    Ok(result)
}

impl CoherentRecoverySelection {
    /// Requalify both complete receipts, using independent strategy
    /// instances and exactly one common historical evidence selection.
    /// Nothing is returned if either requalification fails.
    pub async fn inspect_combined_seeded_risk<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: ((S, S), (S, S)),
        evidence: SeededMarketRiskEvidence<'_>,
        selected: CombinedSeededRiskSelection<'_>,
    ) -> Result<CombinedSeededRiskProjection, CoherentInspectionError> {
        let market = selected.market.receipt.projection();
        let circuit = selected.circuit.receipt.projection();
        // Early refusal of mismatched external selections is not
        // qualification; both complete witnesses are requalified below.
        if selected.market.sha256 != selected.market.receipt.sha256()
            || selected.circuit.sha256 != selected.circuit.receipt.sha256()
            || market.execution_sha256 != circuit.execution_sha256
            || market.execution_sha256 != evidence.execution.sha256
            || market.transition_sha256 != circuit.transition_sha256
            || market.transition_sha256 != evidence.execution.receipt.history().transition_sha256
            || market.opening_risk_sha256 != circuit.opening_risk_sha256
            || market.opening_risk_sha256 != evidence.handoffs.opening.sha256
            || market.closing_risk_sha256 != circuit.closing_risk_sha256
            || market.closing_risk_sha256 != evidence.handoffs.closing.sha256
            || market.through != circuit.through
            || market.through != self.receipt().checkpoint.cursor
            || selected.circuit.receipt.fill_prefixes()
                != evidence.execution.receipt.fill_prefixes()
        {
            return Err(StrategyRecoveryError::InvalidReceipt.into());
        }
        let opening_mark_sha256 = evidence.seed.receipt_sha256.to_owned();
        let circuit_evidence = SeededMarketRiskEvidence {
            transition: evidence.transition,
            seed: evidence.seed,
            execution: evidence.execution,
            handoffs: crate::RiskProgressionHandoffSelection {
                opening: crate::OpeningRiskReceiptSelection {
                    receipt: evidence.handoffs.opening.receipt,
                    sha256: evidence.handoffs.opening.sha256,
                },
                closing: crate::ClosingRiskReceiptSelection {
                    receipt: evidence.handoffs.closing.receipt,
                    sha256: evidence.handoffs.closing.sha256,
                },
            },
        };
        let closing = self
            .inspect_closing_risk_receipt(
                store,
                ems_postgres_url,
                evidence.handoffs.closing.receipt,
                evidence.handoffs.closing.sha256,
            )
            .await?;
        self.requalify_seeded_market_risk_receipt(
            store,
            ems_postgres_url,
            strategies.0,
            evidence,
            selected.market,
        )
        .await?;
        self.requalify_seeded_circuit_risk_receipt(
            store,
            ems_postgres_url,
            strategies.1,
            circuit_evidence,
            selected.circuit,
        )
        .await?;
        // Cross-check both kinds against one actual complete registration.
        // Aliases cannot collide between market and circuit state kinds:
        // validation of the complete registration enforces that invariant.
        let registered = closing
            .registered_risk
            .as_ref()
            .ok_or(StrategyRecoveryError::InvalidReceipt)?;
        if closing.market_monitor != market.actual_closing_local {
            return Err(StrategyRecoveryError::InvalidReceipt.into());
        }
        let unprojected_slots = coverage(registered, market, circuit)?;
        Ok(CombinedSeededRiskProjection {
            owner_fingerprint: self.predecessor.owner_fingerprint().into(),
            predecessor: self.predecessor.receipt().clone(),
            boundary: self.receipt().clone(),
            opening_mark_sha256,
            market_sha256: selected.market.sha256.into(),
            circuit_sha256: selected.circuit.sha256.into(),
            market: market.clone(),
            circuit: circuit.clone(),
            registration_counts: [
                registered.pre_trade.len(),
                registered.in_trade.len(),
                registered.position_monitor_count,
                registered.market_condition_monitor_count,
            ],
            unprojected_slots,
        })
    }
}
