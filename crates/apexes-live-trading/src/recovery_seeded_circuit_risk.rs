//! Isolated hypothetical marked-equity circuit floor, not actual risk state.
use crate::{
    CoherentInspectionError, CoherentRecoverySelection, SeededMarketRiskEvidence,
    recovery_ledger_application::project_execution,
};
use apexes_backtest::observation_receipt::{
    CapturedObservations, EquityBalanceInput, ObservationError::Mismatch, RiskFillObservation,
};
use apexes_core::Fill;
use apexes_oms::OrderStore;
use apexes_risk::{CircuitFillInput, RegisteredCircuitSlot};
use apexes_strategy::{Strategy, checkpoint::StateCursor};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use std::collections::HashMap;

/// Exact actual callback and counterfactual floor at its logical market
/// prefix. The cursor is not a measured wall-clock callback timestamp.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeededCircuitCallback {
    pub retained: RiskFillObservation,
    pub cursor: StateCursor,
    pub symbol: String,
    pub quantity: Decimal,
    pub actual_unpriced_balance: Decimal,
    pub inputs: Vec<EquityBalanceInput>,
    pub mark_sources: Vec<(String, DateTime<Utc>)>,
    pub seeded_equity: Decimal,
}

/// The hypothetical circuit state if the account floor consumed marked
/// equity at the same actual fill callbacks. No hypothetical fills or
/// order admission are inferred; actual circuit state is separate.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeededCircuitRiskProjection {
    pub execution_sha256: String,
    pub transition_sha256: String,
    pub opening_risk_sha256: String,
    pub closing_risk_sha256: String,
    pub through: StateCursor,
    pub callbacks: Vec<SeededCircuitCallback>,
    pub projected: Vec<RegisteredCircuitSlot>,
    pub actual_closing: Vec<RegisteredCircuitSlot>,
}

impl CoherentRecoverySelection {
    /// Independently qualify the selected execution history and actual
    /// risk handoffs; replay exact fill callback prefixes twice, with
    /// actual unpriced balances and hypothetical marked equity.
    pub async fn inspect_seeded_circuit_risk<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        evidence: SeededMarketRiskEvidence<'_>,
    ) -> Result<SeededCircuitRiskProjection, CoherentInspectionError> {
        use crate::ObservationEvidenceError::History;
        self.requalify_seeded_execution_receipt(
            store,
            ems_postgres_url,
            strategies,
            evidence.transition,
            evidence.seed,
            evidence.execution,
        )
        .await?;
        let opening = self
            .inspect_opening_risk_receipt(
                store,
                ems_postgres_url,
                evidence.handoffs.opening.receipt,
                evidence.handoffs.opening.sha256,
            )
            .await?;
        let closing = self
            .inspect_closing_risk_receipt(
                store,
                ems_postgres_url,
                evidence.handoffs.closing.receipt,
                evidence.handoffs.closing.sha256,
            )
            .await?;
        let (qualified, projection) =
            self.qualify_selected_seed(evidence.transition, evidence.seed)?;
        let boundary = self.receipt();
        let snapshot = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        let capture = CapturedObservations::decode_durable(
            snapshot.capture.as_deref().ok_or(History(Mismatch))?,
            self.predecessor.receipt().cursor,
            boundary.checkpoint.cursor,
        )
        .map_err(History)?;
        if capture.opening_risk.as_ref() != Some(&opening)
            || capture.registered_risk != closing.registered_risk
            || capture.closing_risk_captured_at != Some(closing.captured_at)
            || opening.captured_at < qualified.collected_at()
            || opening.captured_at > closing.captured_at
            || closing.captured_at > evidence.handoffs.closing.receipt.retained_at()
            || capture.market_monitor_unqualified
            || capture.margin_monitor_unqualified
        {
            return Err(History(Mismatch).into());
        }
        let start = opening.registered_risk.as_ref().ok_or(History(Mismatch))?;
        let end = closing.registered_risk.as_ref().ok_or(History(Mismatch))?;
        let pristine = evidence
            .transition
            .registered_risk
            .ok_or(History(Mismatch))?;
        let fills = snapshot
            .fills
            .into_iter()
            .map(Fill::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| CoherentInspectionError::Fill)?;
        let (previews, rows) = project_execution(
            projection,
            qualified.collected_at(),
            &capture,
            &fills,
            (boundary.order_count, boundary.fill_count),
            true,
        )?;
        let history = evidence.execution.receipt.history();
        if capture.fill_observation_prefixes.as_deref()
            != Some(evidence.execution.receipt.fill_prefixes())
            || previews.len() != history.samples.len()
            || !previews
                .iter()
                .zip(&history.samples)
                .zip(&capture.records)
                .all(|((p, s), r)| {
                    p.first_equity == s.equity
                        && p.first_inputs == s.inputs
                        && p.retained_first == s.retained
                        && r.cursor == s.cursor
                        && p.first_mark_sources
                            .iter()
                            .map(|(a, t)| (a, t))
                            .eq(s.marks.iter().map(|m| (&m.asset, &m.source_at)))
                })
        {
            return Err(History(Mismatch).into());
        }
        let by_id: HashMap<_, _> = fills.iter().map(|f| (f.id, f)).collect();
        let callbacks = rows
            .into_iter()
            .map(|row| {
                let fill = by_id.get(&row.retained.fill_id).ok_or(History(Mismatch))?;
                let quantity = row
                    .retained
                    .positions
                    .iter()
                    .find(|(s, _)| s == &fill.symbol)
                    .map_or(Decimal::ZERO, |(_, q)| *q);
                let actual_unpriced_balance = row
                    .retained
                    .balances
                    .iter()
                    .try_fold(Decimal::ZERO, |sum, (_, v)| sum.checked_add(*v))
                    .ok_or(History(Mismatch))?;
                Ok::<_, crate::ObservationEvidenceError>(SeededCircuitCallback {
                    retained: row.retained,
                    cursor: row.cursor,
                    symbol: fill.symbol.clone(),
                    quantity,
                    actual_unpriced_balance,
                    inputs: row.inputs,
                    mark_sources: row.sources,
                    seeded_equity: row.equity,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let actual = callbacks
            .iter()
            .map(|c| CircuitFillInput {
                symbol: c.symbol.clone(),
                quantity: c.quantity,
                total_balance: c.actual_unpriced_balance,
            })
            .collect::<Vec<_>>();
        start
            .qualify_circuit_replay(end, pristine, &actual)
            .map_err(|_| History(Mismatch))?;
        let hypothetical = callbacks
            .iter()
            .map(|c| CircuitFillInput {
                symbol: c.symbol.clone(),
                quantity: c.quantity,
                total_balance: c.seeded_equity,
            })
            .collect::<Vec<_>>();
        let projected = start
            .project_circuit_replay(pristine, &hypothetical)
            .map_err(|_| History(Mismatch))?;
        if !projected.iter().any(|s| !s.pre_trade) {
            return Err(History(Mismatch).into());
        }
        Ok(SeededCircuitRiskProjection {
            execution_sha256: evidence.execution.sha256.into(),
            transition_sha256: history.transition_sha256.clone(),
            opening_risk_sha256: evidence.handoffs.opening.sha256.into(),
            closing_risk_sha256: evidence.handoffs.closing.sha256.into(),
            through: boundary.checkpoint.cursor,
            callbacks,
            projected,
            actual_closing: end.inspect_circuit_slots().map_err(|_| History(Mismatch))?,
        })
    }
}
