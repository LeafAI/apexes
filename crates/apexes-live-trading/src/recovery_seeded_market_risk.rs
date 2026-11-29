//! Counterfactual market-slot inspection, not actual risk progression.
use crate::{
    CoherentInspectionError, CoherentRecoverySelection, ReceiptTransitionEvidence,
    RiskProgressionHandoffSelection, SeededExecutionReceiptSelection, SeededFirstEquitySelection,
};
use apexes_backtest::observation_receipt::ObservationError::Mismatch;
use apexes_oms::OrderStore;
use apexes_risk::{MarketConditionSnapshot, RegisteredMarketSlot};
use apexes_strategy::{Strategy, checkpoint::StateCursor};

/// Independent selections for the historical execution and actual risk handoffs.
#[derive(Clone, Copy)]
pub struct SeededMarketRiskEvidence<'a> {
    pub transition: &'a ReceiptTransitionEvidence<'a>,
    pub seed: SeededFirstEquitySelection<'a>,
    pub execution: SeededExecutionReceiptSelection<'a>,
    pub handoffs: RiskProgressionHandoffSelection<'a>,
}

/// Registered and separate loop-local market slots are projected only.
/// Actual closing snapshots remain separate from counterfactual state.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeededMarketRiskProjection {
    pub execution_sha256: String,
    pub transition_sha256: String,
    pub opening_risk_sha256: String,
    pub closing_risk_sha256: String,
    pub through: StateCursor,
    pub projected: Vec<RegisteredMarketSlot>,
    pub actual_closing: Vec<RegisteredMarketSlot>,
    pub projected_local: Option<MarketConditionSnapshot>,
    pub actual_closing_local: Option<MarketConditionSnapshot>,
}

impl CoherentRecoverySelection {
    /// Freshly requalify execution evidence and independent risk handoffs;
    /// replay only retained market and counterfactual equity callbacks.
    /// Independently qualify both registered and loop-local configurations.
    pub async fn inspect_seeded_market_risk<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        evidence: SeededMarketRiskEvidence<'_>,
    ) -> Result<SeededMarketRiskProjection, CoherentInspectionError> {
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
        let capture = self
            .inspect_durable_capture(store, ems_postgres_url)
            .await?;
        if capture.market_monitor_unqualified
            || capture.margin_monitor_unqualified
            || capture.opening_risk.as_ref() != Some(&opening)
            || capture.registered_risk != closing.registered_risk
            || capture.market_monitor != closing.market_monitor
        {
            return Err(History(Mismatch).into());
        }
        let history = evidence.execution.receipt.history();
        if history.samples.len() != capture.records.len()
            || capture
                .equity_observations
                .as_deref()
                .is_none_or(|samples| {
                    samples.len() != history.samples.len()
                        || !samples
                            .iter()
                            .zip(&history.samples)
                            .all(|(a, s)| a == &s.retained)
                })
            || !capture
                .records
                .iter()
                .zip(&history.samples)
                .all(|(r, s)| r.cursor == s.cursor)
        {
            return Err(History(Mismatch).into());
        }
        // Compare actual market callbacks using the retained dispatched
        // values, without claiming that those values are causal valuations.
        let actual = capture
            .records
            .iter()
            .zip(&history.samples)
            .map(|(r, s)| (&r.event, s.retained.dispatched))
            .collect::<Vec<_>>();
        let events = capture
            .records
            .iter()
            .zip(&history.samples)
            .map(|(r, s)| (&r.event, s.equity))
            .collect::<Vec<_>>();
        let (projected, actual_closing) = match (
            &opening.registered_risk,
            &closing.registered_risk,
            evidence.transition.registered_risk,
        ) {
            (Some(start), Some(end), Some(pristine)) => {
                start
                    .qualify_market_replay(end, pristine, &actual)
                    .map_err(|_| History(Mismatch))?;
                (
                    start
                        .project_market_replay(pristine, &events)
                        .map_err(|_| History(Mismatch))?,
                    end.inspect_market_slots().map_err(|_| History(Mismatch))?,
                )
            }
            (None, None, None) => (vec![], vec![]),
            _ => return Err(History(Mismatch).into()),
        };
        let (projected_local, actual_closing_local) = match (
            &opening.market_monitor,
            &closing.market_monitor,
            evidence.transition.market_monitor,
        ) {
            (Some(start), Some(end), Some(pristine)) => {
                start
                    .qualify_market_replay(end, pristine, &actual)
                    .map_err(|_| History(Mismatch))?;
                (
                    Some(
                        start
                            .project_market_replay(pristine, &events)
                            .map_err(|_| History(Mismatch))?,
                    ),
                    Some(end.clone()),
                )
            }
            (None, None, None) => (None, None),
            _ => return Err(History(Mismatch).into()),
        };
        if !projected.iter().any(|slot| !slot.pre_trade) && projected_local.is_none() {
            return Err(History(Mismatch).into());
        }
        Ok(SeededMarketRiskProjection {
            execution_sha256: evidence.execution.sha256.into(),
            transition_sha256: history.transition_sha256.clone(),
            opening_risk_sha256: evidence.handoffs.opening.sha256.into(),
            closing_risk_sha256: evidence.handoffs.closing.sha256.into(),
            through: self.receipt().checkpoint.cursor,
            projected,
            actual_closing,
            projected_local,
            actual_closing_local,
        })
    }
}
