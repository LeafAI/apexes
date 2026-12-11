//! Authenticated, quiescent recovery audit of a crashed owned session.
//! The held database lock covers the entire REST seam. No writes, no
//! listen-key changes, no cancellation or session reopening.

use super::reconciliation::{DemoReconciledOrder, DemoReconciliationError, audit_known_order};
use super::settled::{DemoSettledAccount, SettledError, risk_for_scope, snapshot_for_scope};
use super::*;
use apexes_core::{OrderId, OrderStatus, Side};
use apexes_oms::futures_demo_ownership::recovery::{
    RecoveryAuditLock, RecoveryEvidence, RecoveryPhase,
};
use uuid::Uuid;

const MAX_REMOTE_ORDERS: usize = 20;
const MAX_REMOTE_FILLS: usize = 10_000;
const AUDIT_DEADLINE: Duration = Duration::from_secs(120);

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RecoveryAuditError {
    #[error("Futures recovery owner or unresolved session identity mismatch")]
    Scope,
    #[error("Futures recovery audit exceeds bounded history")]
    Bound,
    #[error("Futures recovery durable lock or history changed")]
    Durable,
    #[error("Futures recovery remote order evidence refused: {0}")]
    Order(DemoReconciliationError),
    #[error("Futures recovery remote account evidence refused: {0}")]
    Account(DemoAccountError),
    #[error("Futures recovery settled position evidence refused: {0}")]
    Settled(SettledError),
    #[error("Futures recovery remote history is not terminal or contradicts owned inventory")]
    History,
    #[error("Futures recovery remote observations changed")]
    Changed,
    #[error("Futures recovery wallet contradicts original startup baseline and trade history")]
    Wallet,
    #[error("Futures recovery audit timed out")]
    Timeout,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryTradeProjection {
    pub signed_quantity: Decimal,
    pub realized_pnl_usdt: Decimal,
    pub fees_usdt: Decimal,
    pub missing_fill_count: usize,
}

/// Evidence only. A wallet value is an observed remote balance, not
/// reconciliation against an unavailable durable startup baseline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthenticatedRecoveryReport {
    pub epoch: i64,
    pub session_id: Uuid,
    pub orders: Vec<DemoReconciledOrder>,
    pub projection: RecoveryTradeProjection,
    pub observed_account: DemoSettledAccount,
    pub pending_client_order: Option<OrderId>,
    /// Arithmetic agreement only, not independently complete income history.
    pub wallet_baseline_verified: bool,
    pub expected_wallet_usdt: Option<Decimal>,
    pub resume_authorized: bool,
}

fn project_remote(
    local: &RecoveryEvidence,
    remote: &[DemoReconciledOrder],
) -> Result<RecoveryTradeProjection, RecoveryAuditError> {
    use RecoveryAuditError::History;
    if local.orders.len() != remote.len() || remote.len() > MAX_REMOTE_ORDERS {
        return Err(History);
    }
    let mut position = Decimal::ZERO;
    let mut pnl = Decimal::ZERO;
    let mut fees = Decimal::ZERO;
    let mut last_id = None;
    let mut last_time = None;
    let mut exchanges = HashSet::new();
    let mut count = 0usize;
    let mut missing = 0usize;
    for (known, observed) in local.orders.iter().zip(remote) {
        let order = &known.order;
        if order.id != observed.order_id
            || observed.exchange_id <= 0
            || !exchanges.insert(observed.exchange_id)
            || order
                .exchange_order_id
                .as_ref()
                .is_some_and(|id| id != &observed.exchange_id.to_string())
            || !matches!(
                observed.status,
                OrderStatus::Filled | OrderStatus::Cancelled
            )
            || observed.executed_quantity < order.filled_quantity
            || observed.executed_quantity > order.quantity
            || (observed.status == OrderStatus::Filled
                && observed.executed_quantity != order.quantity)
            || (observed.status == OrderStatus::Cancelled
                && observed.executed_quantity >= order.quantity)
            || (matches!(order.status, OrderStatus::Filled | OrderStatus::Cancelled)
                && (order.status != observed.status || !observed.new_trades.is_empty()))
        {
            return Err(History);
        }
        let opposite = (position > Decimal::ZERO && order.side == Side::Sell)
            || (position < Decimal::ZERO && order.side == Side::Buy);
        if (order.reduce_only && (!opposite || order.quantity > position.abs()))
            || (!order.reduce_only && opposite)
        {
            return Err(History);
        }
        let mut total = Decimal::ZERO;
        let prefix = known.fills.iter().map(|f| {
            Ok((
                f.exchange_trade_id,
                f.fill.quantity,
                f.fill.fee,
                f.realized_pnl_usdt.ok_or(History)?,
                f.fill.filled_at.timestamp_millis(),
            ))
        });
        let suffix = observed
            .new_trades
            .iter()
            .map(|f| Ok((f.trade_id, f.quantity, f.fee, f.realized_pnl, f.time_ms)));
        for trade in prefix.chain(suffix) {
            let (id, qty, fee, realized, time) = trade?;
            count += 1;
            if count > MAX_REMOTE_FILLS
                || id <= 0
                || qty <= Decimal::ZERO
                || fee < Decimal::ZERO
                || last_id.is_some_and(|n| id <= n)
                || last_time.is_some_and(|t| time < t)
                || time > observed.update_time_ms
                || (!order.reduce_only && !realized.is_zero())
                || (order.reduce_only && qty > position.abs())
            {
                return Err(History);
            }
            let signed = if order.side == Side::Buy { qty } else { -qty };
            position = position.checked_add(signed).ok_or(History)?;
            total = total.checked_add(qty).ok_or(History)?;
            pnl = pnl.checked_add(realized).ok_or(History)?;
            fees = fees.checked_add(fee).ok_or(History)?;
            last_id = Some(id);
            last_time = Some(time);
        }
        if total != observed.executed_quantity {
            return Err(History);
        }
        missing += observed.new_trades.len();
    }
    Ok(RecoveryTradeProjection {
        signed_quantity: position,
        realized_pnl_usdt: pnl,
        fees_usdt: fees,
        missing_fill_count: missing,
    })
}

fn expected_wallet(
    local: &RecoveryEvidence,
    projection: &RecoveryTradeProjection,
) -> Result<Option<Decimal>, RecoveryAuditError> {
    let Some(baseline) = &local.startup_baseline else {
        return Ok(None);
    };
    if baseline.epoch != local.epoch
        || Some(baseline.session_id) != local.session_id
        || local
            .orders
            .iter()
            .any(|o| o.order.created_at.timestamp_millis() < baseline.observed_at_ms)
    {
        return Err(RecoveryAuditError::Wallet);
    }
    let expected = baseline
        .wallet_usdt
        .checked_add(projection.realized_pnl_usdt)
        .and_then(|w| w.checked_sub(projection.fees_usdt))
        .filter(|w| *w >= Decimal::ZERO)
        .ok_or(RecoveryAuditError::Wallet)?;
    Ok(Some(expected))
}

fn compare_wallet(expected: Option<Decimal>, actual: Decimal) -> Result<bool, RecoveryAuditError> {
    match expected {
        Some(w) if w == actual => Ok(true),
        Some(_) => Err(RecoveryAuditError::Wallet),
        None => Ok(false),
    }
}

impl BinanceFuturesDemoAccount {
    pub(super) async fn recovery_sample(
        &self,
        policy: &DemoStartupPolicy,
        quantity: Decimal,
    ) -> Result<(DemoSettledAccount, Decimal, DemoSymbolRules), RecoveryAuditError> {
        validate_mode(
            self.read(Read::AccountConfig, policy)
                .await
                .map_err(RecoveryAuditError::Account)?,
        )
        .map_err(RecoveryAuditError::Account)?;
        let max = validate_symbol(
            self.read(Read::SymbolConfig, policy)
                .await
                .map_err(RecoveryAuditError::Account)?,
            policy,
        )
        .map_err(RecoveryAuditError::Account)?;
        let info: ExchangeInfo = self
            .get("/fapi/v1/exchangeInfo", None)
            .await
            .map_err(RecoveryAuditError::Account)?;
        let rules =
            DemoSymbolRules::select(info, &policy.symbol).map_err(|_| RecoveryAuditError::Scope)?;
        let snapshot = snapshot_for_scope(
            self.read(Read::Account, policy)
                .await
                .map_err(RecoveryAuditError::Account)?,
            &policy.symbol,
            policy.margin_mode,
            quantity,
            None,
        )
        .map_err(RecoveryAuditError::Settled)?;
        risk_for_scope(
            self.read(Read::Positions, policy)
                .await
                .map_err(RecoveryAuditError::Account)?,
            &policy.symbol,
            policy.margin_mode,
            &snapshot,
        )
        .map_err(RecoveryAuditError::Settled)?;
        empty_orders(
            self.read(Read::Orders, policy)
                .await
                .map_err(RecoveryAuditError::Account)?,
        )
        .map_err(RecoveryAuditError::Account)?;
        empty_orders(
            self.read(Read::AlgoOrders, policy)
                .await
                .map_err(RecoveryAuditError::Account)?,
        )
        .map_err(RecoveryAuditError::Account)?;
        Ok((snapshot, max, rules))
    }

    /// Audit only a quiescent, terminal remote boundary. An unresolved
    /// or still-working remote order, failed lookup or unknown history
    /// is a refusal, never interpreted as absent. A successful report
    /// does not commit any suffix or authorize recovery/finalization.
    pub async fn audit_unresolved_recovery(
        &self,
        policy: &DemoStartupPolicy,
        configuration_sha256: &str,
        guard: &mut RecoveryAuditLock,
    ) -> Result<AuthenticatedRecoveryReport, RecoveryAuditError> {
        self.audit_recovery_projection(policy, configuration_sha256, guard, false)
            .await
    }

    // Only the sibling funding audit may inspect a mismatched wallet.
    // Its result must be reconciled with complete bounded income before
    // returning anything. Existing finalization gates keep strict behavior.
    pub(super) async fn audit_recovery_projection(
        &self,
        policy: &DemoStartupPolicy,
        configuration_sha256: &str,
        guard: &mut RecoveryAuditLock,
        funding_candidate: bool,
    ) -> Result<AuthenticatedRecoveryReport, RecoveryAuditError> {
        let expected = self
            .ownership_identity(policy, configuration_sha256)
            .map_err(RecoveryAuditError::Account)?;
        if guard.owner() != &expected
            || guard.evidence().phase != RecoveryPhase::ExecutionUnresolved
        {
            return Err(RecoveryAuditError::Scope);
        }
        if !funding_candidate && !guard.evidence().v7_funding.is_empty() {
            return Err(RecoveryAuditError::Wallet);
        }
        if guard.evidence().orders.len() > MAX_REMOTE_ORDERS {
            return Err(RecoveryAuditError::Bound);
        }
        tokio::time::timeout(AUDIT_DEADLINE, async {
            guard
                .verify_unchanged()
                .await
                .map_err(|_| RecoveryAuditError::Durable)?;
            let durable = guard.evidence().clone();
            let mut remote = Vec::with_capacity(durable.orders.len());
            for order in &durable.orders {
                remote.push(
                    audit_known_order(self, policy, order)
                        .await
                        .map_err(RecoveryAuditError::Order)?,
                );
            }
            let projection = project_remote(&durable, &remote)?;
            let expected_wallet_usdt = expected_wallet(&durable, &projection)?;
            let (first, max, rules) = self
                .recovery_sample(policy, projection.signed_quantity)
                .await?;
            let (second, max2, rules2) = self
                .recovery_sample(policy, projection.signed_quantity)
                .await?;
            if first.wallet_usdt != second.wallet_usdt
                || first.position_quantity != second.position_quantity
                || first.isolated_wallet != second.isolated_wallet
                || max != max2
                || rules != rules2
            {
                return Err(RecoveryAuditError::Changed);
            }
            let wallet_baseline_verified = if funding_candidate {
                expected_wallet_usdt == Some(second.wallet_usdt)
            } else {
                compare_wallet(expected_wallet_usdt, second.wallet_usdt)?
            };
            guard
                .verify_unchanged()
                .await
                .map_err(|_| RecoveryAuditError::Durable)?;
            Ok(AuthenticatedRecoveryReport {
                epoch: durable.epoch,
                session_id: durable.session_id.ok_or(RecoveryAuditError::Scope)?,
                orders: remote,
                projection,
                observed_account: DemoSettledAccount {
                    available_usdt: first.available_usdt.min(second.available_usdt),
                    ..second
                },
                pending_client_order: durable.pending_order,
                wallet_baseline_verified,
                expected_wallet_usdt,
                resume_authorized: false,
            })
        })
        .await
        .map_err(|_| RecoveryAuditError::Timeout)?
    }
}

#[cfg(test)]
mod tests {
    use super::super::reconciliation::DemoReconciledTrade;
    use super::*;
    use apexes_core::{AssetClass, Fill, FillId, Order, OrderType, Venue};
    use apexes_oms::{
        SubmissionState,
        store::futures_demo_order_evidence::{FuturesDemoDurableFill, FuturesDemoOrderEvidence},
    };
    use chrono::TimeZone;
    use rust_decimal_macros::dec;
    const NOW: i64 = 1_800_000_000_000;

    fn evidence(
        side: Side,
        reduce_only: bool,
        qty: Decimal,
        filled: Decimal,
        trade_id: i64,
    ) -> FuturesDemoOrderEvidence {
        let at = Utc.timestamp_millis_opt(NOW).single().unwrap();
        let order = Order {
            id: OrderId(Uuid::new_v4()),
            exchange_order_id: Some(trade_id.to_string()),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Perpetual,
            side,
            order_type: OrderType::Market,
            quantity: qty,
            price: None,
            stop_price: None,
            leverage: Some(dec!(2)),
            margin_mode: Some(MarginMode::Isolated),
            reduce_only,
            filled_quantity: filled,
            status: if filled == qty {
                OrderStatus::Filled
            } else {
                OrderStatus::PartiallyFilled
            },
            created_at: at,
            updated_at: at,
        };
        let fills = if filled.is_zero() {
            vec![]
        } else {
            vec![FuturesDemoDurableFill {
                exchange_trade_id: trade_id,
                fill: Fill {
                    id: FillId(Uuid::new_v4()),
                    order_id: order.id,
                    symbol: order.symbol.clone(),
                    venue: order.venue,
                    side,
                    price: dec!(100),
                    quantity: filled,
                    fee: dec!(0.01),
                    fee_currency: Some("USDT".into()),
                    filled_at: at,
                    leverage: order.leverage,
                    margin_mode: order.margin_mode,
                },
                realized_pnl_usdt: Some(if reduce_only { dec!(1) } else { Decimal::ZERO }),
            }]
        };
        FuturesDemoOrderEvidence {
            order,
            submission: SubmissionState::Accepted,
            fills,
        }
    }

    fn report(orders: Vec<FuturesDemoOrderEvidence>) -> RecoveryEvidence {
        RecoveryEvidence {
            phase: RecoveryPhase::ExecutionUnresolved,
            startup_baseline: None,
            epoch: 1,
            session_id: Some(Uuid::new_v4()),
            pending_order: orders
                .last()
                .filter(|e| e.order.status == OrderStatus::PartiallyFilled)
                .map(|e| e.order.id),
            orders,
            signed_quantity: Decimal::ZERO,
            realized_pnl_usdt: Decimal::ZERO,
            fees_usdt: Decimal::ZERO,
            v7_funding: Vec::new(),
        }
    }
    fn terminal(e: &FuturesDemoOrderEvidence) -> DemoReconciledOrder {
        DemoReconciledOrder {
            order_id: e.order.id,
            exchange_id: e.order.exchange_order_id.as_ref().unwrap().parse().unwrap(),
            status: e.order.status,
            executed_quantity: e.order.filled_quantity,
            new_trades: vec![],
            update_time_ms: NOW,
        }
    }

    fn baseline(
        l: &RecoveryEvidence,
    ) -> apexes_oms::futures_demo_ownership::baseline::StartupBaseline {
        apexes_oms::futures_demo_ownership::baseline::StartupBaseline {
            owner_sha256: "a".repeat(64),
            epoch: l.epoch,
            session_id: l.session_id.unwrap(),
            wallet_usdt: dec!(200),
            available_usdt: dec!(200),
            observed_at_ms: NOW - 1,
        }
    }

    #[test]
    fn wallet_comparison_uses_exact_pnl_and_fees_and_never_guesses_legacy() {
        let mut l = report(vec![
            evidence(Side::Buy, false, dec!(2), dec!(2), 1),
            evidence(Side::Sell, true, dec!(2), dec!(2), 2),
        ]);
        let remote = l.orders.iter().map(terminal).collect::<Vec<_>>();
        let projection = project_remote(&l, &remote).unwrap();
        assert_eq!(expected_wallet(&l, &projection), Ok(None));
        assert_eq!(compare_wallet(None, dec!(1)), Ok(false));
        l.startup_baseline = Some(baseline(&l));
        let expected = expected_wallet(&l, &projection).unwrap();
        assert_eq!(expected, Some(dec!(200.98)));
        assert_eq!(compare_wallet(expected, dec!(200.98)), Ok(true));
        assert_eq!(
            compare_wallet(expected, dec!(200.99)),
            Err(RecoveryAuditError::Wallet)
        );
    }

    #[test]
    fn wallet_baseline_refuses_foreign_epoch_session_or_late_observation() {
        let mut l = report(vec![evidence(Side::Buy, false, dec!(1), dec!(1), 1)]);
        let projection = project_remote(&l, &[terminal(&l.orders[0])]).unwrap();
        let b = baseline(&l);
        let mut invalid = b.clone();
        invalid.epoch += 1;
        l.startup_baseline = Some(invalid);
        assert_eq!(
            expected_wallet(&l, &projection),
            Err(RecoveryAuditError::Wallet)
        );
        let mut invalid = b.clone();
        invalid.session_id = Uuid::new_v4();
        l.startup_baseline = Some(invalid);
        assert_eq!(
            expected_wallet(&l, &projection),
            Err(RecoveryAuditError::Wallet)
        );
        let mut invalid = b;
        invalid.observed_at_ms = NOW + 1;
        l.startup_baseline = Some(invalid);
        assert_eq!(
            expected_wallet(&l, &projection),
            Err(RecoveryAuditError::Wallet)
        );
    }

    #[test]
    fn remote_suffix_is_projected_without_mutating_durable_prefix() {
        let l = report(vec![evidence(Side::Buy, false, dec!(2), dec!(1), 1)]);
        let mut remote = terminal(&l.orders[0]);
        remote.status = OrderStatus::Filled;
        remote.executed_quantity = dec!(2);
        remote.update_time_ms = NOW + 1;
        remote.new_trades.push(DemoReconciledTrade {
            trade_id: 2,
            quantity: dec!(1),
            price: dec!(100),
            fee: dec!(0.02),
            realized_pnl: Decimal::ZERO,
            time_ms: NOW + 1,
        });
        let p = project_remote(&l, &[remote]).unwrap();
        assert_eq!(p.signed_quantity, dec!(2));
        assert_eq!(p.fees_usdt, dec!(0.03));
        assert_eq!(p.missing_fill_count, 1);
        assert_eq!(l.orders[0].order.filled_quantity, dec!(1));
    }

    #[test]
    fn terminal_round_trip_retains_realized_pnl_and_fees() {
        let l = report(vec![
            evidence(Side::Buy, false, dec!(2), dec!(2), 1),
            evidence(Side::Sell, true, dec!(2), dec!(2), 2),
        ]);
        let remote = l.orders.iter().map(terminal).collect::<Vec<_>>();
        let p = project_remote(&l, &remote).unwrap();
        assert_eq!(p.signed_quantity, Decimal::ZERO);
        assert_eq!(p.realized_pnl_usdt, dec!(1));
        assert_eq!(p.fees_usdt, dec!(0.02));
        assert_eq!(p.missing_fill_count, 0);
    }

    #[test]
    fn still_working_or_incomplete_remote_history_is_refused() {
        let l = report(vec![evidence(Side::Buy, false, dec!(2), dec!(1), 1)]);
        let mut r = terminal(&l.orders[0]);
        assert_eq!(
            project_remote(&l, &[r.clone()]),
            Err(RecoveryAuditError::History)
        );
        r.status = OrderStatus::Filled;
        r.executed_quantity = dec!(2);
        assert_eq!(project_remote(&l, &[r]), Err(RecoveryAuditError::History));
        assert_eq!(project_remote(&l, &[]), Err(RecoveryAuditError::History));
    }

    #[test]
    fn foreign_identity_and_duplicate_trade_are_refused() {
        let l = report(vec![
            evidence(Side::Buy, false, dec!(1), dec!(1), 1),
            evidence(Side::Buy, false, dec!(1), dec!(1), 2),
        ]);
        let mut r = l.orders.iter().map(terminal).collect::<Vec<_>>();
        r[1].exchange_id = 1;
        assert_eq!(project_remote(&l, &r), Err(RecoveryAuditError::History));
        r[1] = terminal(&l.orders[1]);
        r[1].order_id = OrderId(Uuid::new_v4());
        assert_eq!(project_remote(&l, &r), Err(RecoveryAuditError::History));
        let mut l = l;
        l.orders[1].fills[0].exchange_trade_id = 1;
        let r = l.orders.iter().map(terminal).collect::<Vec<_>>();
        assert_eq!(project_remote(&l, &r), Err(RecoveryAuditError::History));
    }

    #[test]
    fn missing_pnl_and_implicit_reversal_are_refused() {
        let mut l = report(vec![
            evidence(Side::Buy, false, dec!(1), dec!(1), 1),
            evidence(Side::Sell, false, dec!(1), dec!(1), 2),
        ]);
        let r = l.orders.iter().map(terminal).collect::<Vec<_>>();
        assert_eq!(project_remote(&l, &r), Err(RecoveryAuditError::History));
        l.orders.pop();
        l.orders[0].fills[0].realized_pnl_usdt = None;
        assert_eq!(
            project_remote(&l, &r[..1]),
            Err(RecoveryAuditError::History)
        );
    }
}
