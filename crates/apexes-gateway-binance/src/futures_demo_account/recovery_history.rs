//! Bounded recent order and trade history reconciliation for #825.
//! A repeated observation is not complete exchange history or a release permit.

use super::{
    BinanceFuturesDemoAccount, DemoAccountError, DemoStartupPolicy, Utc,
    reconciliation::{OrderWire, TradeWire, compare_prefix, remote_order, remote_trades},
    recovery_audit::{AuthenticatedRecoveryReport, RecoveryAuditError},
    recovery_income::{
        AuthenticatedIncomeReport, FundingRecoveryReport, RecoveryIncomeError, baseline_start,
        expected_trades,
    },
};
use apexes_core::{OrderId, OrderStatus};
use apexes_oms::futures_demo_ownership::{
    FuturesDemoOwnershipError,
    execution::{FuturesDemoExecution, FuturesDemoTrade},
    recovery::{
        RecoveryAuditLock, RecoveryEvidence, TerminalRecoveryError, TerminalRecoveryLock,
        TerminalRecoveryProjection, TerminalRecoveryReceipt,
    },
};
use rust_decimal::Decimal;
use std::{collections::BTreeMap, time::Duration};
use uuid::Uuid;

const LIMIT: usize = 1000;
// Unfilled cancelled/expired orders can disappear after three days.
// Leave a full day of margin for the separately observed time boundary.
const WINDOW_MS: i64 = 48 * 60 * 60 * 1000;
const DEADLINE: Duration = Duration::from_secs(240);

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RecoveryHistoryError {
    #[error("Futures history window or response capacity outside the qualified bound")]
    Bound,
    #[error("Futures history contains missing, foreign or inconsistent orders/trades")]
    History,
    #[error("Futures history contains unsupported conditional orders")]
    Algo,
    #[error("Futures history or account changed during observation")]
    Changed,
    #[error("Futures history durable lock or journal changed")]
    Durable,
    #[error("Futures history account read refused: {0}")]
    Account(DemoAccountError),
    #[error("Futures history income reconciliation refused: {0}")]
    Income(RecoveryIncomeError),
    #[error("Futures history settled account refused: {0}")]
    Known(RecoveryAuditError),
    #[error("Futures history audit timed out")]
    Timeout,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryOrder {
    pub order_id: OrderId,
    pub exchange_order_id: i64,
    pub status: OrderStatus,
    pub executed_quantity: Decimal,
    pub created_ms: i64,
    pub updated_ms: i64,
    pub trade_ids: Vec<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryHistoryReport {
    pub income: AuthenticatedIncomeReport,
    pub start_ms: i64,
    pub first_end_ms: i64,
    pub second_end_ms: i64,
    pub orders: Vec<HistoryOrder>,
}

/// Bounded read-only account-history qualification. No assertion about
/// history outside the selected window or permission to resume.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct V7HistoryQualification {
    pub start_ms: i64,
    pub first_end_ms: i64,
    pub second_end_ms: i64,
    pub order_count: usize,
    pub trade_count: usize,
    pub funding_count: usize,
}

pub(super) fn window(start: i64, end: i64) -> Result<(), RecoveryHistoryError> {
    if start <= 0 || end < start || end.saturating_sub(start) >= WINDOW_MS {
        Err(RecoveryHistoryError::Bound)
    } else {
        Ok(())
    }
}

fn history_query(symbol: Option<&str>, start: i64, end: i64, ts: i64) -> String {
    let bounds =
        format!("startTime={start}&endTime={end}&limit={LIMIT}&timestamp={ts}&recvWindow=5000");
    match symbol {
        Some(s) => format!("symbol={s}&{bounds}"),
        None => bounds,
    }
}

fn validate(
    local: &RecoveryEvidence,
    known: &AuthenticatedRecoveryReport,
    orders: Vec<OrderWire>,
    trades: Vec<TradeWire>,
    start: i64,
    end: i64,
) -> Result<Vec<HistoryOrder>, RecoveryHistoryError> {
    use RecoveryHistoryError::{Bound, History};
    window(start, end)?;
    if orders.len() >= LIMIT || trades.len() >= LIMIT {
        return Err(Bound);
    }
    if local.orders.len() != known.orders.len() || orders.len() != local.orders.len() {
        return Err(History);
    }
    let mut by_client = BTreeMap::new();
    for wire in orders {
        let id = Uuid::parse_str(&wire.client_order_id).map_err(|_| History)?;
        if id.is_nil() || by_client.insert(id, wire).is_some() {
            return Err(History);
        }
    }
    let mut by_exchange: BTreeMap<i64, Vec<TradeWire>> = BTreeMap::new();
    for trade in trades {
        by_exchange.entry(trade.order_id).or_default().push(trade);
    }
    let mut result = Vec::with_capacity(local.orders.len());
    for (durable, expected) in local.orders.iter().zip(&known.orders) {
        let id = durable.order.id;
        let wire = by_client.remove(&id.0).ok_or(History)?;
        let remote = remote_order(wire, &durable.order, end).map_err(|_| History)?;
        if expected.order_id != id
            || remote.exchange_id != expected.exchange_id
            || remote.status != expected.status
            || !matches!(remote.status, OrderStatus::Filled | OrderStatus::Cancelled)
            || remote.executed != expected.executed_quantity
            || remote.updated_ms != expected.update_time_ms
            || remote.created_ms < start
            || remote.updated_ms > end
        {
            return Err(History);
        }
        let rows = by_exchange.remove(&remote.exchange_id).unwrap_or_default();
        let decoded = remote_trades(rows, &durable.order, &remote).map_err(|_| History)?;
        let prefix = compare_prefix(durable, &decoded).map_err(|_| History)?;
        if decoded[prefix..] != expected.new_trades {
            return Err(History);
        }
        result.push(HistoryOrder {
            order_id: id,
            exchange_order_id: remote.exchange_id,
            status: remote.status,
            executed_quantity: remote.executed,
            created_ms: remote.created_ms,
            updated_ms: remote.updated_ms,
            trade_ids: decoded.into_iter().map(|trade| trade.trade_id).collect(),
        });
    }
    if !by_client.is_empty() || !by_exchange.is_empty() {
        return Err(History);
    }
    Ok(result)
}

/// Journal reconciliation is a distinct explicit operation. It cannot
/// release the owner, submit/cancel exchange orders, or restart a strategy.
#[derive(Debug, thiserror::Error)]
pub enum TerminalHistoryRecoveryError {
    #[error("terminal recovery owner admission refused: {0}")]
    Owner(#[from] FuturesDemoOwnershipError),
    #[error("fresh terminal history audit refused: {0}")]
    History(#[from] RecoveryHistoryError),
    #[error("fresh history does not match the original pending journal")]
    Projection,
    #[error("fresh authenticated terminal selection differs from independently confirmed evidence")]
    Selection,
    #[error("{0}")]
    Commit(#[from] TerminalRecoveryError),
}

#[derive(Debug, Clone, PartialEq)]
pub struct TerminalHistoryRecoveryReceipt {
    pub authenticated_history: RecoveryHistoryReport,
    pub journal: TerminalRecoveryReceipt,
}

fn terminal_batch(
    local: &RecoveryEvidence,
    history: &RecoveryHistoryReport,
) -> Result<(FuturesDemoExecution, TerminalRecoveryProjection), TerminalHistoryRecoveryError> {
    use TerminalHistoryRecoveryError::Projection;
    let known = &history.income.known;
    let pending = local.pending_order.ok_or(Projection)?;
    if known.epoch != local.epoch
        || Some(known.session_id) != local.session_id
        || known.pending_client_order != Some(pending)
        || known.resume_authorized
        || !known.wallet_baseline_verified
        || known.expected_wallet_usdt != Some(known.observed_account.wallet_usdt)
        || known.observed_account.position_quantity != known.projection.signed_quantity
        || known.orders.len() != local.orders.len()
        || known.orders.len() != history.orders.len()
    {
        return Err(Projection);
    }
    let order = known.orders.last().ok_or(Projection)?;
    let observed = history.orders.last().ok_or(Projection)?;
    if order.order_id != pending
        || observed.order_id != pending
        || !matches!(order.status, OrderStatus::Filled | OrderStatus::Cancelled)
        || observed.status != order.status
        || observed.exchange_order_id != order.exchange_id
        || observed.executed_quantity != order.executed_quantity
        || observed.updated_ms != order.update_time_ms
        || order.new_trades.len() != known.projection.missing_fill_count
        || known.orders[..known.orders.len() - 1]
            .iter()
            .any(|order| !order.new_trades.is_empty())
    {
        return Err(Projection);
    }
    Ok((
        FuturesDemoExecution {
            order_id: order.order_id,
            exchange_id: order.exchange_id,
            status: order.status,
            executed_quantity: order.executed_quantity,
            update_time_ms: order.update_time_ms,
            new_trades: order
                .new_trades
                .iter()
                .map(|trade| FuturesDemoTrade {
                    trade_id: trade.trade_id,
                    quantity: trade.quantity,
                    price: trade.price,
                    fee_usdt: trade.fee,
                    realized_pnl_usdt: trade.realized_pnl,
                    time_ms: trade.time_ms,
                })
                .collect(),
        },
        TerminalRecoveryProjection {
            signed_quantity: known.projection.signed_quantity,
            realized_pnl_usdt: known.projection.realized_pnl_usdt,
            fees_usdt: known.projection.fees_usdt,
            missing_fill_count: known.projection.missing_fill_count,
            observed_wallet_usdt: known.observed_account.wallet_usdt,
        },
    ))
}

impl BinanceFuturesDemoAccount {
    /// Explicit confirmed journal reconciliation under a single
    /// original-owner lock. Never invoked automatically.
    /// The supplied lock must have been acquired for the independently
    /// selected original epoch/session. Offline receipts are not inputs.
    pub async fn reconcile_unresolved_terminal<F>(
        &self,
        policy: &DemoStartupPolicy,
        configuration_sha256: &str,
        mut lock: TerminalRecoveryLock,
        confirm: F,
    ) -> Result<TerminalHistoryRecoveryReceipt, TerminalHistoryRecoveryError>
    where
        F: FnOnce(&RecoveryEvidence, &RecoveryHistoryReport) -> bool,
    {
        let history = self
            .audit_unresolved_history(policy, configuration_sha256, lock.audit_guard())
            .await?;
        let (batch, projection) = terminal_batch(lock.audit_guard().evidence(), &history)?;
        // The operator must compare the independently selected evidence
        // with this *fresh* audit before any durable write.
        if !confirm(lock.audit_guard().evidence(), &history) {
            return Err(TerminalHistoryRecoveryError::Selection);
        }
        let journal = lock.commit_terminal(&batch, &projection).await?;
        Ok(TerminalHistoryRecoveryReceipt {
            authenticated_history: history,
            journal,
        })
    }

    pub(super) async fn history_observation(
        &self,
        policy: &DemoStartupPolicy,
        local: &RecoveryEvidence,
        known: &AuthenticatedRecoveryReport,
        start: i64,
        end: i64,
    ) -> Result<Vec<HistoryOrder>, RecoveryHistoryError> {
        window(start, end)?;
        // No symbol filter for regular order history: refuse a foreign
        // account order even if it had no fills or income.
        let orders: Vec<OrderWire> = self
            .read_signed_query("/fapi/v1/allOrders", |ts| {
                history_query(None, start, end, ts)
            })
            .await
            .map_err(RecoveryHistoryError::Account)?;
        // These two endpoints require a symbol; they are not an account-wide
        // assertion about conditional orders or trades on other symbols.
        let trades: Vec<TradeWire> = self
            .read_signed_query("/fapi/v1/userTrades", |ts| {
                history_query(Some(&policy.symbol), start, end, ts)
            })
            .await
            .map_err(RecoveryHistoryError::Account)?;
        let algo: Vec<serde_json::Value> = self
            .read_signed_query("/fapi/v1/allAlgoOrders", |ts| {
                history_query(Some(&policy.symbol), start, end, ts)
            })
            .await
            .map_err(RecoveryHistoryError::Account)?;
        if !algo.is_empty() {
            return Err(RecoveryHistoryError::Algo);
        }
        validate(local, known, orders, trades, start, end)
    }

    /// Extend a fresh funding-aware audit with two bounded observations
    /// of unfiltered regular orders, selected trades and conditional
    /// orders, exact income prefix and repeated reconciled balances.
    /// Refuse unknown or missing durable suffixes. Nothing is written.
    pub async fn verify_v7_runtime_history(
        &self,
        policy: &DemoStartupPolicy,
        guard: &mut RecoveryAuditLock,
        audit: &FundingRecoveryReport,
    ) -> Result<V7HistoryQualification, RecoveryHistoryError> {
        use apexes_oms::futures_demo_ownership::v7_funding::project_funding;
        tokio::time::timeout(DEADLINE, async {
            let local = guard.evidence();
            let start = baseline_start(local).map_err(RecoveryHistoryError::Income)?;
            let projection = project_funding(local).map_err(|_| RecoveryHistoryError::Durable)?;
            if local.pending_order.is_some()
                || audit.known.epoch != local.epoch
                || Some(audit.known.session_id) != local.session_id
                || audit.known.projection.missing_fill_count != 0
                || audit.funding.len() != local.v7_funding.len()
                || audit.wallet_after_funding_usdt != projection.wallet_usdt
                || audit.reconciled_account.position_quantity != projection.signed_position
                || audit.income.start_ms != start
            {
                return Err(RecoveryHistoryError::Changed);
            }
            let first_end = self
                .income_clock()
                .await
                .map_err(RecoveryHistoryError::Income)?;
            if first_end < audit.income.second_end_ms {
                return Err(RecoveryHistoryError::Changed);
            }
            let first = self
                .history_observation(policy, local, &audit.known, start, first_end)
                .await?;
            let funding = self
                .running_funding_rows(local, &policy.symbol)
                .await
                .map_err(RecoveryHistoryError::Income)?;
            let (sample, cap, rules) = self
                .recovery_sample(policy, projection.signed_position)
                .await
                .map_err(RecoveryHistoryError::Known)?;
            let second_end = self
                .income_clock()
                .await
                .map_err(RecoveryHistoryError::Income)?;
            if second_end < first_end {
                return Err(RecoveryHistoryError::Changed);
            }
            let second = self
                .history_observation(policy, local, &audit.known, start, second_end)
                .await?;
            let later_funding = self
                .running_funding_rows(local, &policy.symbol)
                .await
                .map_err(RecoveryHistoryError::Income)?;
            let (last, cap2, rules2) = self
                .recovery_sample(policy, projection.signed_position)
                .await
                .map_err(RecoveryHistoryError::Known)?;
            if first != second
                || funding != audit.funding
                || later_funding != funding
                || cap != cap2
                || rules != rules2
                || sample.wallet_usdt != projection.wallet_usdt
                || last.wallet_usdt != sample.wallet_usdt
                || sample.position_quantity != projection.signed_position
                || last.position_quantity != sample.position_quantity
                || sample.isolated_wallet != audit.reconciled_account.isolated_wallet
                || last.isolated_wallet != sample.isolated_wallet
            {
                return Err(RecoveryHistoryError::Changed);
            }
            let result = V7HistoryQualification {
                start_ms: start,
                first_end_ms: first_end,
                second_end_ms: second_end,
                order_count: second.len(),
                trade_count: second.iter().map(|o| o.trade_ids.len()).sum(),
                funding_count: funding.len(),
            };
            guard
                .verify_unchanged()
                .await
                .map_err(|_| RecoveryHistoryError::Durable)?;
            Ok(result)
        })
        .await
        .map_err(|_| RecoveryHistoryError::Timeout)?
    }

    async fn same_income_at(
        &self,
        policy: &DemoStartupPolicy,
        local: &RecoveryEvidence,
        income: &AuthenticatedIncomeReport,
        start: i64,
        end: i64,
    ) -> Result<(), RecoveryHistoryError> {
        let expected = expected_trades(local, &income.known, start, end)
            .map_err(RecoveryHistoryError::Income)?;
        let rows = self
            .income_rows(start, end, &expected, &policy.symbol)
            .await
            .map_err(RecoveryHistoryError::Income)?;
        if rows != income.income.rows {
            return Err(RecoveryHistoryError::Changed);
        }
        Ok(())
    }

    /// Requires the original baseline and income audit, followed by two
    /// matching bounded order/trade observations. Never changes the owner.
    pub async fn audit_unresolved_history(
        &self,
        policy: &DemoStartupPolicy,
        configuration_sha256: &str,
        guard: &mut RecoveryAuditLock,
    ) -> Result<RecoveryHistoryReport, RecoveryHistoryError> {
        let start = baseline_start(guard.evidence()).map_err(RecoveryHistoryError::Income)?;
        window(start, Utc::now().timestamp_millis())?;
        tokio::time::timeout(DEADLINE, async {
            let income = self
                .audit_unresolved_income(policy, configuration_sha256, guard)
                .await
                .map_err(RecoveryHistoryError::Income)?;
            let first_end = self
                .income_clock()
                .await
                .map_err(RecoveryHistoryError::Income)?;
            if first_end < income.income.second_end_ms {
                return Err(RecoveryHistoryError::Changed);
            }
            let first = self
                .history_observation(policy, guard.evidence(), &income.known, start, first_end)
                .await?;
            self.same_income_at(policy, guard.evidence(), &income, start, first_end)
                .await?;
            let (sample, _, _) = self
                .recovery_sample(policy, income.known.projection.signed_quantity)
                .await
                .map_err(RecoveryHistoryError::Known)?;
            let original = &income.known.observed_account;
            if sample.wallet_usdt != original.wallet_usdt
                || sample.position_quantity != original.position_quantity
                || sample.isolated_wallet != original.isolated_wallet
            {
                return Err(RecoveryHistoryError::Changed);
            }
            let second_end = self
                .income_clock()
                .await
                .map_err(RecoveryHistoryError::Income)?;
            if second_end < first_end {
                return Err(RecoveryHistoryError::Changed);
            }
            let second = self
                .history_observation(policy, guard.evidence(), &income.known, start, second_end)
                .await?;
            self.same_income_at(policy, guard.evidence(), &income, start, second_end)
                .await?;
            if first != second {
                return Err(RecoveryHistoryError::Changed);
            }
            guard
                .verify_unchanged()
                .await
                .map_err(|_| RecoveryHistoryError::Durable)?;
            Ok(RecoveryHistoryReport {
                income,
                start_ms: start,
                first_end_ms: first_end,
                second_end_ms: second_end,
                orders: second,
            })
        })
        .await
        .map_err(|_| RecoveryHistoryError::Timeout)?
    }
}

#[cfg(test)]
mod tests {
    use super::super::{
        reconciliation::DemoReconciledOrder, recovery_audit::RecoveryTradeProjection,
        settled::DemoSettledAccount,
    };
    use super::*;
    use apexes_core::{AssetClass, MarginMode, Order, OrderType, Side, Venue};
    use apexes_oms::{
        SubmissionState, futures_demo_ownership::recovery::RecoveryPhase,
        store::futures_demo_order_evidence::FuturesDemoOrderEvidence,
    };
    use rust_decimal_macros::dec;
    use serde_json::{Value, json};

    const START: i64 = 1_800_000_000_000;
    const END: i64 = START + 1000;
    fn fixture() -> (RecoveryEvidence, AuthenticatedRecoveryReport, Value) {
        let id = OrderId(Uuid::new_v4());
        let session = Uuid::new_v4();
        let at = chrono::DateTime::from_timestamp_millis(START + 1).unwrap();
        let local = RecoveryEvidence {
            phase: RecoveryPhase::ExecutionUnresolved,
            startup_baseline: None,
            epoch: 1,
            session_id: Some(session),
            pending_order: Some(id),
            signed_quantity: Decimal::ZERO,
            realized_pnl_usdt: Decimal::ZERO,
            fees_usdt: Decimal::ZERO,
            v7_funding: Vec::new(),
            orders: vec![FuturesDemoOrderEvidence {
                order: Order {
                    id,
                    exchange_order_id: Some("42".into()),
                    symbol: "BTCUSDT".into(),
                    venue: Venue::Binance,
                    asset_class: AssetClass::Perpetual,
                    side: Side::Buy,
                    order_type: OrderType::Market,
                    quantity: dec!(0.1),
                    price: None,
                    stop_price: None,
                    leverage: Some(dec!(2)),
                    margin_mode: Some(MarginMode::Isolated),
                    reduce_only: false,
                    filled_quantity: Decimal::ZERO,
                    status: OrderStatus::New,
                    created_at: at,
                    updated_at: at,
                },
                submission: SubmissionState::Accepted,
                fills: vec![],
            }],
        };
        let known = AuthenticatedRecoveryReport {
            epoch: 1,
            session_id: session,
            pending_client_order: Some(id),
            projection: RecoveryTradeProjection {
                signed_quantity: Decimal::ZERO,
                realized_pnl_usdt: Decimal::ZERO,
                fees_usdt: Decimal::ZERO,
                missing_fill_count: 0,
            },
            observed_account: DemoSettledAccount {
                wallet_usdt: dec!(200),
                available_usdt: dec!(200),
                position_quantity: Decimal::ZERO,
                isolated_wallet: Decimal::ZERO,
            },
            wallet_baseline_verified: true,
            expected_wallet_usdt: Some(dec!(200)),
            resume_authorized: false,
            orders: vec![DemoReconciledOrder {
                order_id: id,
                exchange_id: 42,
                status: OrderStatus::Cancelled,
                executed_quantity: Decimal::ZERO,
                new_trades: vec![],
                update_time_ms: START + 2,
            }],
        };
        let wire = json!({"symbol":"BTCUSDT","orderId":42,"clientOrderId":id.0,
            "side":"BUY","type":"MARKET","origType":"MARKET","positionSide":"BOTH",
            "reduceOnly":false,"closePosition":false,"origQty":"0.1","price":"0",
            "stopPrice":"0","executedQty":"0","status":"CANCELED","time":START+1,"updateTime":START+2});
        (local, known, wire)
    }
    fn rows(wires: Vec<Value>) -> Vec<OrderWire> {
        wires
            .into_iter()
            .map(|row| serde_json::from_value(row).unwrap())
            .collect()
    }
    #[test]
    fn query_scope_and_retention_bound() {
        assert!(!history_query(None, START, END, END).contains("symbol="));
        assert!(history_query(Some("BTCUSDT"), START, END, END).starts_with("symbol=BTCUSDT&"));
        assert!(window(START, START + WINDOW_MS - 1).is_ok());
        assert_eq!(
            window(START, START + WINDOW_MS),
            Err(RecoveryHistoryError::Bound)
        );
        assert_eq!(window(END, START), Err(RecoveryHistoryError::Bound));
    }
    #[test]
    fn exact_cancelled_order_with_no_trade_is_retained() {
        let (local, known, row) = fixture();
        let report = validate(&local, &known, rows(vec![row]), vec![], START, END).unwrap();
        assert_eq!(report[0].status, OrderStatus::Cancelled);
        assert!(report[0].trade_ids.is_empty());
        assert_eq!(report[0].exchange_order_id, 42);
    }
    #[test]
    fn missing_foreign_and_duplicate_orders_refuse() {
        let (local, known, row) = fixture();
        assert_eq!(
            validate(&local, &known, vec![], vec![], START, END),
            Err(RecoveryHistoryError::History)
        );
        let mut foreign = row.clone();
        foreign["clientOrderId"] = json!(Uuid::new_v4());
        assert_eq!(
            validate(&local, &known, rows(vec![foreign]), vec![], START, END),
            Err(RecoveryHistoryError::History)
        );
        assert_eq!(
            validate(
                &local,
                &known,
                rows(vec![row.clone(), row]),
                vec![],
                START,
                END
            ),
            Err(RecoveryHistoryError::History)
        );
    }
    #[test]
    fn changed_state_symbol_or_time_refuses() {
        let (local, known, row) = fixture();
        for (field, changed) in [
            ("status", json!("NEW")),
            ("symbol", json!("ETHUSDT")),
            ("updateTime", json!(START + 3)),
            ("time", json!(START - 1)),
            ("orderId", json!(43)),
        ] {
            let mut wire = row.clone();
            wire[field] = changed;
            assert_eq!(
                validate(&local, &known, rows(vec![wire]), vec![], START, END),
                Err(RecoveryHistoryError::History)
            );
        }
    }
    #[test]
    fn unrelated_trade_and_full_page_refuse() {
        let (local, known, row) = fixture();
        let foreign: TradeWire = serde_json::from_value(json!({"id":9,"orderId":999,
            "symbol":"BTCUSDT","side":"BUY","positionSide":"BOTH","qty":"0.1",
            "price":"1000","commission":"0","commissionAsset":"USDT","realizedPnl":"0",
            "time":START+2}))
        .unwrap();
        assert_eq!(
            validate(
                &local,
                &known,
                rows(vec![row.clone()]),
                vec![foreign],
                START,
                END
            ),
            Err(RecoveryHistoryError::History)
        );
        assert_eq!(
            validate(&local, &known, rows(vec![row; LIMIT]), vec![], START, END),
            Err(RecoveryHistoryError::Bound)
        );
    }

    fn terminal_history_fixture() -> (RecoveryEvidence, RecoveryHistoryReport) {
        use super::super::recovery_income::RecoveryIncomeEvidence;
        let (local, known, wire) = fixture();
        let orders = validate(&local, &known, rows(vec![wire]), vec![], START, END).unwrap();
        (
            local,
            RecoveryHistoryReport {
                income: AuthenticatedIncomeReport {
                    known,
                    income: RecoveryIncomeEvidence {
                        start_ms: START,
                        first_end_ms: END,
                        second_end_ms: END,
                        rows: vec![],
                        commission_usdt: Decimal::ZERO,
                        realized_pnl_usdt: Decimal::ZERO,
                    },
                },
                start_ms: START,
                first_end_ms: END,
                second_end_ms: END,
                orders,
            },
        )
    }

    #[test]
    fn terminal_batch_preserves_exact_zero_fill_cancellation() {
        let (local, history) = terminal_history_fixture();
        let (batch, projection) = terminal_batch(&local, &history).unwrap();
        assert_eq!(Some(batch.order_id), local.pending_order);
        assert_eq!(batch.exchange_id, 42);
        assert_eq!(batch.status, OrderStatus::Cancelled);
        assert_eq!(batch.executed_quantity, Decimal::ZERO);
        assert_eq!(batch.update_time_ms, START + 2);
        assert!(batch.new_trades.is_empty());
        assert_eq!(projection.signed_quantity, Decimal::ZERO);
        assert_eq!(projection.observed_wallet_usdt, dec!(200));
        assert_eq!(projection.missing_fill_count, 0);
    }

    #[test]
    fn terminal_batch_refuses_changed_marker_scope_and_projection() {
        let (local, history) = terminal_history_fixture();
        for change in 0..9 {
            let mut altered = history.clone();
            let known = &mut altered.income.known;
            match change {
                0 => known.epoch += 1,
                1 => known.session_id = Uuid::new_v4(),
                2 => known.pending_client_order = None,
                3 => known.resume_authorized = true,
                4 => known.wallet_baseline_verified = false,
                5 => known.expected_wallet_usdt = Some(dec!(201)),
                6 => known.projection.missing_fill_count = 1,
                7 => altered.orders[0].exchange_order_id = 43,
                8 => altered.orders[0].updated_ms += 1,
                _ => unreachable!(),
            }
            assert!(matches!(
                terminal_batch(&local, &altered),
                Err(TerminalHistoryRecoveryError::Projection)
            ));
        }
    }
}
