//! Read-only time-window projection of a complete current OMS snapshot.
use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionWindow {
    pub start_inclusive: DateTime<Utc>,
    pub end_exclusive: DateTime<Utc>,
}

impl ExecutionWindow {
    pub fn new(
        start_inclusive: DateTime<Utc>,
        end_exclusive: DateTime<Utc>,
    ) -> Result<Self, OmsError> {
        let window = Self {
            start_inclusive,
            end_exclusive,
        };
        window.validate()?;
        Ok(window)
    }

    pub(super) fn validate(self) -> Result<(), OmsError> {
        if self.start_inclusive >= self.end_exclusive {
            return Err(invalid("execution window start must precede end"));
        }
        Ok(())
    }

    fn contains(self, timestamp: DateTime<Utc>) -> bool {
        self.start_inclusive <= timestamp && timestamp < self.end_exclusive
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct WindowInstrumentSide {
    pub venue: String,
    pub asset_class: String,
    pub symbol: String,
    pub side: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WindowExecutionQuantity {
    pub instrument: WindowInstrumentSide,
    pub fill_count: u64,
    pub quantity: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WindowExecutionAmounts {
    /// Sorted array, preserving full instrument identity in JSON.
    pub quantities: Vec<WindowExecutionQuantity>,
    /// Native fee assets, never converted or inferred.
    pub fees_by_asset: BTreeMap<String, Decimal>,
}

/// Recorded activity in a half-open UTC interval, bound to a complete
/// current local journal. This is not historical account state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PostTradeExecutionWindowReport {
    pub schema_version: u32,
    pub scope: String,
    pub database: String,
    pub schema: String,
    pub window: ExecutionWindow,
    pub snapshot_journal_sha256: String,
    pub snapshot_reconciled: bool,
    pub snapshot_order_count: u64,
    pub snapshot_fill_count: u64,
    pub snapshot_refusal_count: u64,
    /// Current exceptions, NOT breach events timed to this window.
    pub snapshot_exceptions: Vec<ExecutionJournalException>,
    pub snapshot_reservation_breaches: Vec<ReservationBreachEvidence>,
    pub created_order_ids: Vec<Uuid>,
    pub fill_ids: Vec<Uuid>,
    pub filled_order_ids: Vec<Uuid>,
    pub risk_refusals: Vec<PreTradeRiskRefusalEvidence>,
    /// Count distinct refused intents containing each code.
    pub risk_refusal_counts_by_code: BTreeMap<String, u64>,
    /// Suppressed on structural/accounting inconsistencies anywhere in the
    /// snapshot. Reservation breach and unresolved submission warnings alone
    /// do not suppress observed native quantities and fees.
    pub amounts: Option<WindowExecutionAmounts>,
}

pub(super) fn build_window_report(
    window: ExecutionWindow,
    full: PostTradeExecutionReport,
    orders: &[OrderJournalRow],
    fills: &[FillJournalRow],
) -> Result<PostTradeExecutionWindowReport, OmsError> {
    window.validate()?;
    let amounts_available = full.exceptions.iter().all(|exception| {
        matches!(
            exception.code.as_str(),
            "persisted_reservation_breach"
                | "submission_outcome_unresolved"
                | "working_order_without_exchange_identity"
        )
    });
    let order_by_id: BTreeMap<_, _> = orders.iter().map(|order| (order.id, order)).collect();
    let mut created_order_ids: Vec<_> = orders
        .iter()
        .filter(|order| window.contains(order.created_at))
        .map(|order| order.id)
        .collect();
    created_order_ids.sort_unstable();
    let mut fill_ids = Vec::new();
    let mut filled_order_ids = std::collections::BTreeSet::new();
    let mut quantities = BTreeMap::<WindowInstrumentSide, (u64, Decimal)>::new();
    let mut fees_by_asset = BTreeMap::<String, Decimal>::new();
    for fill in fills.iter().filter(|fill| window.contains(fill.filled_at)) {
        fill_ids.push(fill.id);
        filled_order_ids.insert(fill.order_id);
        if !amounts_available {
            continue;
        }
        let order = order_by_id
            .get(&fill.order_id)
            .ok_or_else(|| invalid("window fill has no matching snapshot order"))?;
        let key = WindowInstrumentSide {
            venue: fill.venue.clone(),
            asset_class: order.asset_class.clone(),
            symbol: fill.symbol.clone(),
            side: fill.side.clone(),
        };
        let (count, quantity) = quantities.entry(key).or_default();
        *count += 1;
        checked_add(quantity, fill.quantity)?;
        if fill.fee > Decimal::ZERO {
            let asset = fill
                .fee_currency
                .as_ref()
                .filter(|asset| !asset.is_empty())
                .ok_or_else(|| invalid("window fill fee has no native asset"))?;
            checked_add(fees_by_asset.entry(asset.clone()).or_default(), fill.fee)?;
        }
    }
    fill_ids.sort_unstable();
    let risk_refusals: Vec<_> = full
        .pre_trade_risk_refusals
        .into_iter()
        .filter(|refusal| window.contains(refusal.occurred_at))
        .collect();
    let mut risk_refusal_counts_by_code = BTreeMap::new();
    for refusal in &risk_refusals {
        let codes: std::collections::BTreeSet<_> = refusal
            .violations
            .iter()
            .map(|violation| violation.code.as_str())
            .collect();
        for code in codes {
            add_count(&mut risk_refusal_counts_by_code, code);
        }
    }
    let amounts = amounts_available.then(|| WindowExecutionAmounts {
        quantities: quantities
            .into_iter()
            .map(
                |(instrument, (fill_count, quantity))| WindowExecutionQuantity {
                    instrument,
                    fill_count,
                    quantity,
                },
            )
            .collect(),
        fees_by_asset,
    });
    Ok(PostTradeExecutionWindowReport {
        schema_version: 1,
        scope: "recorded_oms_activity_in_connected_schema_window".into(),
        database: full.database,
        schema: full.schema,
        window,
        snapshot_journal_sha256: full.journal_sha256,
        snapshot_reconciled: full.reconciled,
        snapshot_order_count: full.order_count,
        snapshot_fill_count: full.fill_count,
        snapshot_refusal_count: full.pre_trade_risk_refusal_count,
        snapshot_exceptions: full.exceptions,
        snapshot_reservation_breaches: full.reservation_breaches,
        created_order_ids,
        fill_ids,
        filled_order_ids: filled_order_ids.into_iter().collect(),
        risk_refusals,
        risk_refusal_counts_by_code,
        amounts,
    })
}
