//! Actual remaining registered callback evidence alongside a separately
//! qualified counterfactual witness. Never cold causal equity or live authority.
use crate::{
    CoherentInspectionError, CoherentRecoverySelection, CombinedSeededRiskReceiptSelection,
    CombinedSeededRiskSelection, RiskSlotRole, SeededMarketRiskEvidence, UnprojectedRiskKind,
    UnprojectedRiskSlot,
};
use apexes_backtest::observation_receipt::{
    CapturedObservations, MarginTickObservation, ObservationError::Mismatch,
    OrderAcceptanceObservation,
};
use apexes_core::Fill;
use apexes_oms::OrderStore;
use apexes_risk::{RegisteredRiskSnapshot, RegisteredRiskState};
use apexes_strategy::{Strategy, checkpoint::StateCursor};

/// External selection of the aggregate and both original components.
#[derive(Clone, Copy)]
pub struct RemainingSeededRiskSelection<'a> {
    pub combined: CombinedSeededRiskReceiptSelection<'a>,
    pub components: CombinedSeededRiskSelection<'a>,
}

/// Actual slot progression, not a hypothetical admission decision.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActualRemainingRiskSlot {
    pub registration: UnprojectedRiskSlot,
    pub opening: RegisteredRiskState,
    pub closing: RegisteredRiskState,
}

/// Actual remaining slots and independently compared callback rows. The
/// selected aggregate retains distinct actual and hypothetical market and
/// circuit states; this result neither changes them nor qualifies cold equity.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemainingSeededRiskQualification {
    pub combined_sha256: String,
    pub execution_sha256: String,
    pub opening_risk_sha256: String,
    pub closing_risk_sha256: String,
    pub through: StateCursor,
    pub acceptances: Vec<OrderAcceptanceObservation>,
    pub margin_ticks: Vec<MarginTickObservation>,
    pub actual_slots: Vec<ActualRemainingRiskSlot>,
}

fn slot_at<'a>(
    snapshot: &'a RegisteredRiskSnapshot,
    row: &UnprojectedRiskSlot,
) -> Option<&'a RegisteredRiskState> {
    let aliases = snapshot.aliases.as_ref()?;
    let (slots, ids) = match row.role {
        RiskSlotRole::PreTrade => (snapshot.pre_trade.as_slice(), &aliases.pre_trade),
        RiskSlotRole::InTrade => (snapshot.in_trade.as_slice(), &aliases.in_trade),
        RiskSlotRole::Position => (snapshot.position.as_deref()?, &aliases.position),
        RiskSlotRole::MarketCondition => (
            snapshot.market_condition.as_deref()?,
            &aliases.market_condition,
        ),
    };
    if *ids.get(row.index)? != row.alias {
        return None;
    }
    let state = slots.get(row.index)?;
    use RegisteredRiskState as R;
    match (row.kind, state) {
        (UnprojectedRiskKind::Limits, R::Limits(_))
        | (UnprojectedRiskKind::Margin, R::Margin(_))
        | (UnprojectedRiskKind::SymbolVenueList, R::SymbolVenueList(_))
        | (UnprojectedRiskKind::SelfTradePreventer, R::SelfTradePreventer { .. }) => Some(state),
        _ => None,
    }
}

fn compare_remaining_slots(
    opening: &RegisteredRiskSnapshot,
    closing: &RegisteredRiskSnapshot,
    pristine: &RegisteredRiskSnapshot,
    rows: &[UnprojectedRiskSlot],
) -> Result<Vec<ActualRemainingRiskSlot>, crate::ObservationEvidenceError> {
    use crate::ObservationEvidenceError::History;
    // Both independently configured candidates must match all roles,
    // static configurations and actual alias topology.
    opening
        .qualify_isolated_restoration(pristine)
        .map_err(|_| History(Mismatch))?;
    closing
        .qualify_isolated_restoration(pristine)
        .map_err(|_| History(Mismatch))?;
    rows.iter()
        .map(|row| {
            let start = slot_at(opening, row).ok_or(History(Mismatch))?;
            let end = slot_at(closing, row).ok_or(History(Mismatch))?;
            if matches!(
                row.kind,
                UnprojectedRiskKind::SymbolVenueList | UnprojectedRiskKind::SelfTradePreventer
            ) && start != end
            {
                return Err(History(Mismatch));
            }
            Ok(ActualRemainingRiskSlot {
                registration: row.clone(),
                opening: start.clone(),
                closing: end.clone(),
            })
        })
        .collect()
}

impl CoherentRecoverySelection {
    /// Freshly requalify the entire aggregate and its independently selected
    /// components. Independently compare remaining actual callback progression
    /// without using unsupported cold causal equity. No restoration authority.
    pub async fn inspect_remaining_seeded_risk<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: ((S, S), (S, S)),
        evidence: SeededMarketRiskEvidence<'_>,
        selected: RemainingSeededRiskSelection<'_>,
    ) -> Result<RemainingSeededRiskQualification, CoherentInspectionError> {
        use crate::ObservationEvidenceError::History;
        let transition = evidence.transition;
        let (opening_wallet, closing_wallet) = self
            .inspect_opening_closing_pair(
                store,
                ems_postgres_url,
                transition.instruments,
                transition.collections,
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
        let retained_at = evidence.handoffs.closing.receipt.retained_at();
        if closing.market_monitor_unqualified
            || closing.margin_monitor_unqualified
            || opening.captured_at < opening_wallet.inspected_at
            || opening.captured_at > closing.captured_at
            || closing.captured_at > retained_at
            || retained_at > closing_wallet.window.terminal_window.started_at
        {
            return Err(History(Mismatch).into());
        }
        self.requalify_combined_seeded_risk_receipt(
            store,
            ems_postgres_url,
            strategies,
            evidence,
            selected.components,
            selected.combined,
        )
        .await?;
        let combined = selected.combined.receipt.projection();
        let journal = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                self.receipt(),
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        let capture = CapturedObservations::decode_durable(
            journal.capture.as_deref().ok_or(History(Mismatch))?,
            self.predecessor.receipt().cursor,
            self.receipt().checkpoint.cursor,
        )
        .map_err(History)?;
        if capture.opening_risk.as_ref() != Some(&opening)
            || capture.registered_risk != closing.registered_risk
            || capture.closing_risk_captured_at != Some(closing.captured_at)
            || capture.market_monitor != closing.market_monitor
            || capture.margin_tiers != closing.margin_tiers
            || capture.margin_tiers.as_deref() != transition.margin_tiers
            || capture.market_monitor_unqualified
            || capture.margin_monitor_unqualified
        {
            return Err(History(Mismatch).into());
        }
        let start = opening.registered_risk.as_ref().ok_or(History(Mismatch))?;
        let end = closing.registered_risk.as_ref().ok_or(History(Mismatch))?;
        let pristine = transition.registered_risk.ok_or(History(Mismatch))?;
        let actual_slots =
            compare_remaining_slots(start, end, pristine, &combined.unprojected_slots)?;
        crate::recovery_limit_replay::compare_limit_callbacks(&capture, &journal, start, pristine)
            .map_err(History)?;
        let fills = journal
            .fills
            .into_iter()
            .map(Fill::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| CoherentInspectionError::Fill)?;
        // The combined receipt has already independently qualified exact
        // retained fill callbacks; independently replay margin tick prefixes
        // on the actual Spot ledger, not the hypothetical equity valuation.
        crate::recovery_ledger_application::compare_replayed_margin_ticks(
            &capture,
            transition.instruments,
            &opening_wallet.opening,
            &opening_wallet.allocation,
            &fills,
        )?;
        let margin_ticks = capture.margin_ticks.ok_or(History(Mismatch))?;
        let ticks = margin_ticks
            .iter()
            .map(|t| t.statuses.clone())
            .collect::<Vec<_>>();
        start
            .qualify_margin_replay(end, pristine, &ticks)
            .map_err(|_| History(Mismatch))?;
        Ok(RemainingSeededRiskQualification {
            combined_sha256: selected.combined.sha256.into(),
            execution_sha256: combined.circuit.execution_sha256,
            opening_risk_sha256: combined.circuit.opening_risk_sha256,
            closing_risk_sha256: combined.circuit.closing_risk_sha256,
            through: combined.boundary.checkpoint.cursor,
            acceptances: capture.order_acceptances.ok_or(History(Mismatch))?,
            margin_ticks,
            actual_slots,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_risk::{
        CompositeRiskChecker, ListMode, MarginMonitor, SelfTradePreventer, SymbolVenueList,
    };
    use rust_decimal_macros::dec;

    #[test]
    fn static_and_margin_registration_requires_exact_configuration_and_aliases() {
        let make = |symbol: &str| {
            let (pre, position) = MarginMonitor::new(dec!(1.5)).split();
            CompositeRiskChecker::new()
                .with_pre_trade_check(Box::new(SymbolVenueList::new(
                    ListMode::Whitelist([symbol.to_owned()].into_iter().collect()),
                    ListMode::Disabled,
                )))
                .with_pre_trade_check(Box::new(SelfTradePreventer))
                .with_pre_trade_check(Box::new(pre))
                .with_position_monitor(Box::new(position))
                .inspect_registered_state()
                .unwrap()
        };
        let pristine = make("BTCUSDT");
        let rows = [
            UnprojectedRiskSlot {
                role: RiskSlotRole::PreTrade,
                index: 0,
                alias: None,
                kind: UnprojectedRiskKind::SymbolVenueList,
            },
            UnprojectedRiskSlot {
                role: RiskSlotRole::PreTrade,
                index: 1,
                alias: None,
                kind: UnprojectedRiskKind::SelfTradePreventer,
            },
            UnprojectedRiskSlot {
                role: RiskSlotRole::PreTrade,
                index: 2,
                alias: Some(0),
                kind: UnprojectedRiskKind::Margin,
            },
            UnprojectedRiskSlot {
                role: RiskSlotRole::Position,
                index: 0,
                alias: Some(0),
                kind: UnprojectedRiskKind::Margin,
            },
        ];
        let qualified = compare_remaining_slots(&pristine, &pristine, &pristine, &rows).unwrap();
        assert_eq!(qualified.len(), 4);
        assert!(qualified.iter().all(|row| row.opening == row.closing));
        assert_eq!(qualified[2].closing, qualified[3].closing);
        let changed = make("ETHUSDT");
        assert!(compare_remaining_slots(&pristine, &changed, &pristine, &rows).is_err());
        assert!(compare_remaining_slots(&changed, &changed, &pristine, &rows).is_err());
        let mut wrong = rows.clone();
        wrong[3].alias = Some(1);
        assert!(compare_remaining_slots(&pristine, &pristine, &pristine, &wrong).is_err());
        let mut wrong = rows;
        wrong[0].kind = UnprojectedRiskKind::SelfTradePreventer;
        assert!(compare_remaining_slots(&pristine, &pristine, &pristine, &wrong).is_err());
    }
}
