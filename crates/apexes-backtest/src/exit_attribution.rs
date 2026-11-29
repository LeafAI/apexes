//! F03.05: closing slices with independent execution origin and explicit strategy motive.
pub use apexes_core::order::ExitMotive;
use apexes_core::{Fill, FillId};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExitReason {
    Strategy,
    Resting,
    Ems,
    Liquidation,
    Derisk,
}

impl ExitReason {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Strategy => "strategy",
            Self::Resting => "resting",
            Self::Ems => "ems",
            Self::Liquidation => "liquidation",
            Self::Derisk => "derisk",
        }
    }
}

/// `ExitReason` is retained as the legacy name for execution origin.
pub type ExecutionOrigin = ExitReason;

#[derive(Debug, Clone, Copy)]
pub(crate) struct FillAttribution {
    pub origin: ExecutionOrigin,
    pub motive: ExitMotive,
}

impl FillAttribution {
    pub(crate) fn for_fill(
        fill: &Fill,
        origin: ExecutionOrigin,
        correlation: &crate::lifecycle_correlation::LifecycleCorrelation,
    ) -> Self {
        let motive = match origin {
            ExitReason::Strategy | ExitReason::Resting | ExitReason::Ems => {
                correlation.exit_motive(fill.order_id)
            }
            ExitReason::Liquidation | ExitReason::Derisk => ExitMotive::Unknown,
        };
        Self { origin, motive }
    }
}

impl From<ExitReason> for FillAttribution {
    fn from(origin: ExitReason) -> Self {
        Self {
            origin,
            motive: ExitMotive::Unknown,
        }
    }
}

/// A reducing portion, not necessarily a full position exit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClosingExecution {
    pub fill_id: FillId,
    pub filled_at: DateTime<Utc>,
    /// Execution origin; wire name retained for existing report consumers.
    pub reason: ExitReason,
    #[serde(default)]
    pub motive: ExitMotive,
    pub closed_quantity: Decimal,
    pub allocated_entry_fee: Decimal,
    pub allocated_exit_fee: Decimal,
    pub gross_realized: Decimal,
    pub net_realized: Decimal,
}

pub(crate) struct ClosingSlice {
    pub quantity: Decimal,
    pub entry_fee: Decimal,
    pub exit_fee: Decimal,
    pub gross: Decimal,
    pub net: Decimal,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExitTotals {
    pub closing_count: u64,
    pub closed_quantity: Decimal,
    pub allocated_entry_fees: Decimal,
    pub allocated_exit_fees: Decimal,
    pub gross_realized: Decimal,
    pub net_realized: Decimal,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExitAttribution {
    pub closes: Vec<ClosingExecution>,
    pub by_reason: BTreeMap<ExitReason, ExitTotals>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub by_motive: BTreeMap<ExitMotive, ExitTotals>,
}

impl ExitAttribution {
    pub(crate) fn record(
        &mut self,
        fill: &Fill,
        attribution: FillAttribution,
        slice: ClosingSlice,
    ) -> Option<()> {
        let reason = attribution.origin;
        let motive = attribution.motive;
        let origin_totals = self
            .by_reason
            .get(&reason)
            .cloned()
            .unwrap_or_default()
            .with_slice(&slice)?;
        let motive_totals = self
            .by_motive
            .get(&motive)
            .cloned()
            .unwrap_or_default()
            .with_slice(&slice)?;
        self.by_reason.insert(reason, origin_totals);
        self.by_motive.insert(motive, motive_totals);
        self.closes.push(ClosingExecution {
            fill_id: fill.id,
            filled_at: fill.filled_at,
            reason,
            motive,
            closed_quantity: slice.quantity,
            allocated_entry_fee: slice.entry_fee,
            allocated_exit_fee: slice.exit_fee,
            gross_realized: slice.gross,
            net_realized: slice.net,
        });
        Some(())
    }
}

impl ExitTotals {
    fn with_slice(&self, slice: &ClosingSlice) -> Option<Self> {
        Some(Self {
            closing_count: self.closing_count.checked_add(1)?,
            closed_quantity: self.closed_quantity.checked_add(slice.quantity)?,
            allocated_entry_fees: self.allocated_entry_fees.checked_add(slice.entry_fee)?,
            allocated_exit_fees: self.allocated_exit_fees.checked_add(slice.exit_fee)?,
            gross_realized: self.gross_realized.checked_add(slice.gross)?,
            net_realized: self.net_realized.checked_add(slice.net)?,
        })
    }
}

pub(crate) fn capture_intents(
    intents: Vec<apexes_strategy::OrderIntent>,
    correlation: &mut crate::lifecycle_correlation::LifecycleCorrelation,
    strategy: &impl apexes_strategy::Strategy,
    attributed: bool,
) -> Vec<(
    apexes_strategy::OrderIntent,
    Option<apexes_strategy::IntentId>,
)> {
    intents
        .into_iter()
        .map(|intent| {
            let id = correlation.allocate();
            if attributed {
                correlation.capture_exit_motive(id, strategy.exit_motive(&intent));
            }
            (intent, id)
        })
        .collect()
}

/// Applies accepted fills to the shared ledger and performance trackers,
/// retaining actual execution origin and explicitly linked strategy motive.
#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_fills(
    diagnostics: crate::diagnostics::Diagnostics,
    source: ExitReason,
    fill_origins: Option<(
        &mut Vec<FillAttribution>,
        &crate::lifecycle_correlation::LifecycleCorrelation,
    )>,
    ledger: &mut crate::ledger::PortfolioLedger,
    overall_tracker: &mut crate::performance::PerformanceTracker,
    per_symbol_trackers: &mut std::collections::HashMap<
        String,
        crate::performance::PerformanceTracker,
    >,
    per_venue_trackers: &mut std::collections::HashMap<
        String,
        crate::performance::PerformanceTracker,
    >,
    all_fills: &mut Vec<Fill>,
    fills: &[Fill],
    risk_free_return: Decimal,
) -> Result<(), apexes_core::ApexesError> {
    for fill in fills {
        let result = ledger.apply_fill(fill);
        diagnostics.fill(fill, source.label(), result.as_ref().err());
        result?;
        overall_tracker.record_fill(fill);
        record_fill_in_split_trackers(
            per_symbol_trackers,
            per_venue_trackers,
            fill,
            risk_free_return,
        );
    }
    if let Some((origins, correlation)) = fill_origins {
        origins.extend(
            fills
                .iter()
                .map(|fill| FillAttribution::for_fill(fill, source, correlation)),
        );
    }
    all_fills.extend_from_slice(fills);
    Ok(())
}

/// Shared by attributed and supplemental fill application paths.
pub(crate) fn record_fill_in_split_trackers(
    per_symbol_trackers: &mut std::collections::HashMap<
        String,
        crate::performance::PerformanceTracker,
    >,
    per_venue_trackers: &mut std::collections::HashMap<
        String,
        crate::performance::PerformanceTracker,
    >,
    fill: &Fill,
    risk_free_return: Decimal,
) {
    per_symbol_trackers
        .entry(fill.symbol.clone())
        .or_insert_with(|| crate::performance::PerformanceTracker::new(risk_free_return))
        .record_fill(fill);
    per_venue_trackers
        .entry(format!("{:?}", fill.venue))
        .or_insert_with(|| crate::performance::PerformanceTracker::new(risk_free_return))
        .record_fill(fill);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn origin_diagnostic_and_wire_labels_remain_unchanged() {
        for (origin, label) in [
            (ExitReason::Strategy, "strategy"),
            (ExitReason::Resting, "resting"),
            (ExitReason::Ems, "ems"),
            (ExitReason::Liquidation, "liquidation"),
            (ExitReason::Derisk, "derisk"),
        ] {
            assert_eq!(origin.label(), label);
            assert_eq!(serde_json::to_value(origin).unwrap(), label);
        }
    }
}
