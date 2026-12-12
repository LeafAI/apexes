//! Quiescent account reconciliation after complete, durably committed
//! order histories. This is a read-only check, never submission authority.
//! Funding, transfers, open orders and overlapping order histories are
//! outside this initial narrow boundary.

use super::*;
use crate::futures_demo_user_stream::{
    DemoAccountReason, DemoPrivateEvent, DemoPrivateObservation,
};
use apexes_core::{Order, OrderId, OrderStatus, Side};

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SettledError {
    #[error("durable Futures demo ownership or execution evidence refused")]
    Durable,
    #[error("settled Futures demo identity mismatch")]
    Scope,
    #[error("incomplete or duplicate settled order history")]
    History,
    #[error("settled Futures demo position direction conflicts")]
    Direction,
    #[error("settled Futures demo balance arithmetic failed")]
    Arithmetic,
    #[error("settled Futures demo account differs from committed history")]
    Mismatch,
    #[error("unreconciled account change or pending orders")]
    Pending,
    #[error("settled account changed during observation")]
    Changed,
    #[error("settled account REST read failed: {0}")]
    Remote(DemoAccountError),
    #[error("settled account observation timed out")]
    Timeout,
}

/// A trade from the complete authenticated, committed history of a
/// terminal order. A private push alone is not sufficient evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettledTrade {
    pub trade_id: i64,
    pub quantity: Decimal,
    pub price: Decimal,
    pub fee_usdt: Decimal,
    pub realized_pnl_usdt: Decimal,
    pub time_ms: i64,
}

#[derive(Debug, Clone)]
pub struct DemoSettledProjection {
    initial: DemoFlatInventory,
    wallet: Decimal,
    position: Decimal,
    orders: HashSet<OrderId>,
    exchange_orders: HashSet<i64>,
    last_trade: Option<(i64, i64)>,
}

fn add(a: Decimal, b: Decimal) -> Result<Decimal, SettledError> {
    a.checked_add(b).ok_or(SettledError::Arithmetic)
}

fn sub(a: Decimal, b: Decimal) -> Result<Decimal, SettledError> {
    a.checked_sub(b).ok_or(SettledError::Arithmetic)
}

fn positive_id(id: &str) -> Option<i64> {
    id.parse::<i64>()
        .ok()
        .filter(|n| *n > 0 && n.to_string() == id)
}

impl DemoSettledProjection {
    pub fn from_flat(inventory: DemoFlatInventory) -> Result<Self, SettledError> {
        if inventory.wallet_usdt < Decimal::ZERO
            || inventory.available_usdt < Decimal::ZERO
            || inventory.available_usdt > inventory.wallet_usdt
            || !(1..=5).contains(&inventory.leverage)
            || !valid_symbol(&inventory.symbol)
            || inventory.exchange_max_notional <= Decimal::ZERO
            || inventory
                .symbol_rules
                .instrument()
                .map_err(|_| SettledError::Scope)?
                .symbol
                != inventory.symbol
        {
            return Err(SettledError::Scope);
        }
        Ok(Self {
            wallet: inventory.wallet_usdt,
            initial: inventory,
            position: Decimal::ZERO,
            orders: HashSet::new(),
            exchange_orders: HashSet::new(),
            last_trade: None,
        })
    }

    pub(super) fn restore_v7_flat(
        inventory: DemoFlatInventory,
        evidence: &apexes_oms::futures_demo_ownership::recovery::RecoveryEvidence,
    ) -> Result<Self, SettledError> {
        use apexes_oms::futures_demo_ownership::v7_funding::project_funding;
        let expected = project_funding(evidence).map_err(|_| SettledError::Durable)?;
        if evidence.pending_order.is_some() || !expected.signed_position.is_zero() {
            return Err(SettledError::Pending);
        }
        let mut projection = Self::from_flat(inventory)?;
        let mut count = 0i64;
        let mut funding = evidence.v7_funding.iter().peekable();
        for order in &evidence.orders {
            let trades = order
                .fills
                .iter()
                .map(|f| {
                    Ok(SettledTrade {
                        trade_id: f.exchange_trade_id,
                        quantity: f.fill.quantity,
                        price: f.fill.price,
                        fee_usdt: f.fill.fee,
                        realized_pnl_usdt: f.realized_pnl_usdt.ok_or(SettledError::Durable)?,
                        time_ms: f.fill.filled_at.timestamp_millis(),
                    })
                })
                .collect::<Result<Vec<_>, SettledError>>()?;
            projection.apply_terminal_order(&order.order, &trades)?;
            count += trades.len() as i64;
            while funding.peek().is_some_and(|p| p.fill_count == count) {
                projection.apply_funding_record(funding.next().ok_or(SettledError::Durable)?)?;
            }
        }
        if funding.next().is_some()
            || projection.wallet != expected.wallet_usdt
            || !projection.position.is_zero()
        {
            return Err(SettledError::Mismatch);
        }
        Ok(projection)
    }

    pub fn wallet_usdt(&self) -> Decimal {
        self.wallet
    }
    pub fn position_quantity(&self) -> Decimal {
        self.position
    }

    pub(super) fn apply_funding_record(
        &mut self,
        record: &apexes_oms::futures_demo_ownership::v7_funding::FundingRecord,
    ) -> Result<(), SettledError> {
        if self.position.is_zero()
            || self.position != record.signed_position
            || self.wallet != record.wallet_before_usdt
            || self.wallet.checked_add(record.amount_usdt) != Some(record.wallet_after_usdt)
            || record.wallet_after_usdt < Decimal::ZERO
        {
            return Err(SettledError::Mismatch);
        }
        self.wallet = record.wallet_after_usdt;
        Ok(())
    }

    /// Apply one full terminal order exactly once. Caller must supply
    /// authenticated and committed evidence, not a stream fill or an
    /// arbitrary estimate. Zero fills on a canceled order are valid.
    /// Partial changes are never published on a failed validation.
    pub fn apply_terminal_order(
        &mut self,
        order: &Order,
        trades: &[SettledTrade],
    ) -> Result<(), SettledError> {
        if order.symbol != self.initial.symbol
            || order.leverage != Some(Decimal::from(self.initial.leverage))
            || order.margin_mode != Some(self.initial.margin_mode)
            || !apexes_core::order::reduce_only_scope(
                order.asset_class,
                order.venue,
                &order.symbol,
                order.order_type,
                order.quantity,
                order.price,
                order.stop_price,
            )
        {
            return Err(SettledError::Scope);
        }
        let exchange_id = order
            .exchange_order_id
            .as_deref()
            .and_then(positive_id)
            .ok_or(SettledError::History)?;
        if order.id.0.is_nil()
            || self.orders.contains(&order.id)
            || self.exchange_orders.contains(&exchange_id)
            || order.updated_at < order.created_at
            || trades.len() >= 1000
            || self.orders.len() >= 100_000
            || !match order.status {
                OrderStatus::Filled => order.filled_quantity == order.quantity,
                OrderStatus::Cancelled => {
                    order.filled_quantity >= Decimal::ZERO && order.filled_quantity < order.quantity
                }
                _ => false,
            }
        {
            return Err(SettledError::History);
        }
        let mut quantity = Decimal::ZERO;
        let mut wallet = self.wallet;
        let mut position = self.position;
        let mut last = self.last_trade;
        for trade in trades {
            if trade.trade_id <= 0
                || trade.quantity <= Decimal::ZERO
                || trade.price <= Decimal::ZERO
                || trade.fee_usdt < Decimal::ZERO
                || trade.time_ms < order.created_at.timestamp_millis().saturating_sub(2000)
                || trade.time_ms > order.updated_at.timestamp_millis().saturating_add(2000)
                || last.is_some_and(|(time, id)| trade.time_ms < time || trade.trade_id <= id)
                || order.price.is_some_and(|limit| match order.side {
                    Side::Buy => trade.price > limit,
                    Side::Sell => trade.price < limit,
                })
            {
                return Err(SettledError::History);
            }
            let signed = match order.side {
                Side::Buy => trade.quantity,
                Side::Sell => -trade.quantity,
            };
            let opposite = (position > Decimal::ZERO && signed < Decimal::ZERO)
                || (position < Decimal::ZERO && signed > Decimal::ZERO);
            if order.reduce_only {
                if !opposite || trade.quantity > position.abs() {
                    return Err(SettledError::Direction);
                }
            } else if opposite || !trade.realized_pnl_usdt.is_zero() {
                // No implicit reduction/reversal or inferred realized PnL.
                return Err(SettledError::Direction);
            }
            quantity = add(quantity, trade.quantity)?;
            position = add(position, signed)?;
            wallet = sub(add(wallet, trade.realized_pnl_usdt)?, trade.fee_usdt)?;
            if wallet < Decimal::ZERO {
                return Err(SettledError::Arithmetic);
            }
            last = Some((trade.time_ms, trade.trade_id));
        }
        if quantity != order.filled_quantity {
            return Err(SettledError::History);
        }
        self.wallet = wallet;
        self.position = position;
        self.last_trade = last;
        self.orders.insert(order.id);
        self.exchange_orders.insert(exchange_id);
        Ok(())
    }

    /// Compare a delta at a caller-established reconciled seam only.
    /// Omitted fields are not zero. Funding or any other event requires
    /// separate authoritative income/order reconciliation before reuse.
    pub fn compare_account_delta(
        &self,
        observation: &DemoPrivateObservation,
    ) -> Result<(), SettledError> {
        let DemoPrivateEvent::Account(delta) = &observation.event else {
            return Err(SettledError::Pending);
        };
        self.compare_account_fields(delta)
    }

    pub(super) fn compare_account_fields(
        &self,
        delta: &crate::futures_demo_user_stream::DemoAccountDelta,
    ) -> Result<(), SettledError> {
        if delta.reason != DemoAccountReason::Order
            || (delta.balance.is_none() && delta.position.is_none())
        {
            return Err(SettledError::Pending);
        }
        if delta
            .balance
            .as_ref()
            .is_some_and(|b| b.wallet_usdt != self.wallet)
            || delta.position.as_ref().is_some_and(|p| {
                p.symbol != self.initial.symbol
                    || p.margin_mode != self.initial.margin_mode
                    || p.quantity != self.position
            })
        {
            return Err(SettledError::Mismatch);
        }
        Ok(())
    }
}

/// The stable subset checked across two authenticated observations.
/// Mark-sensitive available collateral, notional and unrealized PnL
/// are not inferred from fills or assumed stable between endpoints.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DemoSettledAccount {
    pub wallet_usdt: Decimal,
    pub position_quantity: Decimal,
    pub isolated_wallet: Decimal,
    pub available_usdt: Decimal,
}

fn amount(s: &str) -> Result<Decimal, SettledError> {
    exact(s).map_err(SettledError::Remote)
}
fn zero(values: &[&str]) -> Result<(), SettledError> {
    zero_all(values).map_err(|_| SettledError::Pending)
}

fn position_row(
    quantity: &str,
    notional: &str,
    isolated: &str,
    initial: &str,
    maintenance: &str,
    unrealized: &str,
    mode: MarginMode,
) -> Result<(Decimal, Decimal), SettledError> {
    let q = amount(quantity)?;
    let n = amount(notional)?;
    let wallet = amount(isolated)?;
    let initial = amount(initial)?;
    let maintenance = amount(maintenance)?;
    let pnl = amount(unrealized)?;
    if wallet < Decimal::ZERO
        || initial < Decimal::ZERO
        || maintenance < Decimal::ZERO
        || (mode == MarginMode::Cross && !wallet.is_zero())
        || (q.is_zero()
            && (!n.is_zero()
                || !wallet.is_zero()
                || !initial.is_zero()
                || !maintenance.is_zero()
                || !pnl.is_zero()))
        || (q > Decimal::ZERO && n <= Decimal::ZERO)
        || (q < Decimal::ZERO && n >= Decimal::ZERO)
    {
        return Err(SettledError::Mismatch);
    }
    Ok((q, wallet))
}

fn account_snapshot(
    account: Account,
    expected: &DemoSettledProjection,
) -> Result<DemoSettledAccount, SettledError> {
    snapshot_for_scope(
        account,
        &expected.initial.symbol,
        expected.initial.margin_mode,
        expected.position,
        Some(expected.wallet),
    )
}

pub(super) fn snapshot_for_scope(
    account: Account,
    symbol: &str,
    mode: MarginMode,
    quantity: Decimal,
    expected_wallet: Option<Decimal>,
) -> Result<DemoSettledAccount, SettledError> {
    zero(&[&account.total_open_order_initial_margin])?;
    let mut seen = HashSet::new();
    let mut selected = None;
    for row in account.positions {
        position_identity(&mut seen, row.symbol.clone(), &row.position_side)
            .map_err(SettledError::Remote)?;
        if row.symbol == symbol {
            selected = Some(position_row(
                &row.position_amt,
                &row.notional,
                &row.isolated_wallet,
                &row.initial_margin,
                &row.maint_margin,
                &row.unrealized_profit,
                mode,
            )?);
            if amount(&row.isolated_margin)? < Decimal::ZERO {
                return Err(SettledError::Mismatch);
            }
        } else {
            zero(&[
                &row.position_amt,
                &row.notional,
                &row.isolated_wallet,
                &row.isolated_margin,
                &row.initial_margin,
                &row.maint_margin,
                &row.unrealized_profit,
            ])?;
        }
    }
    let (position, isolated) = selected.unwrap_or_default();
    let mut assets = HashSet::new();
    let mut usdt = None;
    for row in account.assets {
        if row.asset.is_empty() || !assets.insert(row.asset.clone()) {
            return Err(SettledError::Mismatch);
        }
        zero(&[&row.open_order_initial_margin])?;
        let wallet = amount(&row.wallet_balance)?;
        let margin = amount(&row.margin_balance)?;
        let available = amount(&row.available_balance)?;
        if wallet < Decimal::ZERO
            || available < Decimal::ZERO
            || margin != add(wallet, amount(&row.unrealized_profit)?)?
            || amount(&row.initial_margin)? < Decimal::ZERO
            || amount(&row.maint_margin)? < Decimal::ZERO
            || amount(&row.position_initial_margin)? < Decimal::ZERO
        {
            return Err(SettledError::Mismatch);
        }
        if row.asset == "USDT" {
            usdt = Some((wallet, margin, available));
        } else {
            zero(&[
                &row.initial_margin,
                &row.maint_margin,
                &row.position_initial_margin,
                &row.unrealized_profit,
                &row.cross_un_pnl,
            ])?;
        }
    }
    let (wallet, margin, available) = usdt.ok_or(SettledError::Mismatch)?;
    if expected_wallet.is_some_and(|w| wallet != w)
        || position != quantity
        || wallet != amount(&account.total_wallet_balance)?
        || margin != amount(&account.total_margin_balance)?
        || available != amount(&account.available_balance)?
        || margin != add(wallet, amount(&account.total_unrealized_profit)?)?
        || amount(&account.total_initial_margin)? < Decimal::ZERO
        || amount(&account.total_maint_margin)? < Decimal::ZERO
        || amount(&account.total_position_initial_margin)? < Decimal::ZERO
    {
        return Err(SettledError::Mismatch);
    }
    Ok(DemoSettledAccount {
        wallet_usdt: wallet,
        position_quantity: position,
        isolated_wallet: isolated,
        available_usdt: available,
    })
}

fn verify_risk(
    rows: Vec<PositionRisk>,
    expected: &DemoSettledProjection,
    snapshot: &DemoSettledAccount,
) -> Result<(), SettledError> {
    risk_for_scope(
        rows,
        &expected.initial.symbol,
        expected.initial.margin_mode,
        snapshot,
    )
}

pub(super) fn risk_for_scope(
    rows: Vec<PositionRisk>,
    symbol: &str,
    mode: MarginMode,
    snapshot: &DemoSettledAccount,
) -> Result<(), SettledError> {
    let mut seen = HashSet::new();
    let mut selected = None;
    for row in rows {
        position_identity(&mut seen, row.symbol.clone(), &row.position_side)
            .map_err(SettledError::Remote)?;
        zero(&[&row.open_order_initial_margin])?;
        if row.symbol == symbol {
            selected = Some(position_row(
                &row.position_amt,
                &row.notional,
                &row.isolated_wallet,
                &row.initial_margin,
                &row.maint_margin,
                &row.unrealized_profit,
                mode,
            )?);
            if amount(&row.isolated_margin)? < Decimal::ZERO
                || amount(&row.position_initial_margin)? < Decimal::ZERO
            {
                return Err(SettledError::Mismatch);
            }
        } else {
            zero(&[
                &row.position_amt,
                &row.notional,
                &row.isolated_wallet,
                &row.isolated_margin,
                &row.initial_margin,
                &row.maint_margin,
                &row.position_initial_margin,
                &row.unrealized_profit,
            ])?;
        }
    }
    if selected.unwrap_or_default() != (snapshot.position_quantity, snapshot.isolated_wallet) {
        return Err(SettledError::Mismatch);
    }
    Ok(())
}

impl BinanceFuturesDemoAccount {
    fn check_owned_projection(
        &self,
        policy: &DemoStartupPolicy,
        configuration_sha256: &str,
        lease: &FuturesDemoOwnershipLease,
        projection: &DemoSettledProjection,
    ) -> Result<(), SettledError> {
        let owner = self
            .ownership_identity(policy, configuration_sha256)
            .map_err(|_| SettledError::Scope)?;
        let initial = &projection.initial;
        if lease.owner() != &owner
            || lease.phase() != FuturesDemoOwnershipPhase::ExecutionUnresolved
            || initial.credential_fingerprint != self.fingerprint
            || initial.symbol != policy.symbol
            || initial.leverage != policy.leverage
            || initial.margin_mode != policy.margin_mode
        {
            return Err(SettledError::Scope);
        }
        Ok(())
    }

    /// Apply complete committed terminal history from the actual writer
    /// lease, not caller-constructed fills. The projection is published
    /// only after both durable reads agree and the lease still verifies.
    pub async fn apply_owned_terminal_order(
        &self,
        policy: &DemoStartupPolicy,
        configuration_sha256: &str,
        lease: &mut FuturesDemoOwnershipLease,
        projection: &mut DemoSettledProjection,
        id: OrderId,
    ) -> Result<
        apexes_oms::store::futures_demo_order_evidence::FuturesDemoOrderEvidence,
        SettledError,
    > {
        self.check_owned_projection(policy, configuration_sha256, lease, projection)?;
        let before = lease
            .read_oms_order_evidence(id)
            .await
            .map_err(|_| SettledError::Durable)?
            .ok_or(SettledError::Durable)?;
        let trades = lease
            .read_committed_trades(id)
            .await
            .map_err(|_| SettledError::Durable)?
            .into_iter()
            .map(|t| SettledTrade {
                trade_id: t.trade_id,
                quantity: t.quantity,
                price: t.price,
                fee_usdt: t.fee_usdt,
                realized_pnl_usdt: t.realized_pnl_usdt,
                time_ms: t.time_ms,
            })
            .collect::<Vec<_>>();
        let after = lease
            .read_oms_order_evidence(id)
            .await
            .map_err(|_| SettledError::Durable)?
            .ok_or(SettledError::Durable)?;
        // The middle trade read must correspond exactly to the two full
        // durable snapshots, including realized PnL and original fill IDs.
        if before != after
            || before.fills.len() != trades.len()
            || before.fills.iter().zip(&trades).any(|(f, t)| {
                f.exchange_trade_id != t.trade_id
                    || f.fill.quantity != t.quantity
                    || f.fill.price != t.price
                    || f.fill.fee != t.fee_usdt
                    || f.realized_pnl_usdt != Some(t.realized_pnl_usdt)
                    || f.fill.filled_at.timestamp_millis() != t.time_ms
            })
        {
            return Err(SettledError::Changed);
        }
        let mut candidate = projection.clone();
        candidate.apply_terminal_order(&before.order, &trades)?;
        lease.verify().await.map_err(|_| SettledError::Durable)?;
        *projection = candidate;
        Ok(before)
    }

    /// Verify the same product owner around both REST samples. The
    /// caller still owns the continuous stream seam and must not treat
    /// this non-atomic read as permission to submit.
    pub async fn observe_settled_account_owned(
        &self,
        policy: &DemoStartupPolicy,
        configuration_sha256: &str,
        lease: &mut FuturesDemoOwnershipLease,
        projection: &DemoSettledProjection,
    ) -> Result<DemoSettledAccount, SettledError> {
        self.check_owned_projection(policy, configuration_sha256, lease, projection)?;
        lease.verify().await.map_err(|_| SettledError::Durable)?;
        let account = self.observe_settled_account(policy, projection).await?;
        lease.verify().await.map_err(|_| SettledError::Durable)?;
        Ok(account)
    }

    async fn settled_sample(
        &self,
        policy: &DemoStartupPolicy,
        expected: &DemoSettledProjection,
    ) -> Result<DemoSettledAccount, SettledError> {
        validate_mode(
            self.read(Read::AccountConfig, policy)
                .await
                .map_err(SettledError::Remote)?,
        )
        .map_err(SettledError::Remote)?;
        let max = validate_symbol(
            self.read(Read::SymbolConfig, policy)
                .await
                .map_err(SettledError::Remote)?,
            policy,
        )
        .map_err(SettledError::Remote)?;
        let info: ExchangeInfo = self
            .get("/fapi/v1/exchangeInfo", None)
            .await
            .map_err(SettledError::Remote)?;
        let rules =
            DemoSymbolRules::select(info, &policy.symbol).map_err(|_| SettledError::Scope)?;
        if max != expected.initial.exchange_max_notional || rules != expected.initial.symbol_rules {
            return Err(SettledError::Changed);
        }
        let snapshot = account_snapshot(
            self.read(Read::Account, policy)
                .await
                .map_err(SettledError::Remote)?,
            expected,
        )?;
        verify_risk(
            self.read(Read::Positions, policy)
                .await
                .map_err(SettledError::Remote)?,
            expected,
            &snapshot,
        )?;
        empty_orders(
            self.read(Read::Orders, policy)
                .await
                .map_err(SettledError::Remote)?,
        )
        .map_err(SettledError::Remote)?;
        empty_orders(
            self.read(Read::AlgoOrders, policy)
                .await
                .map_err(SettledError::Remote)?,
        )
        .map_err(SettledError::Remote)?;
        Ok(snapshot)
    }

    /// Compare a complete terminal-order projection with two independent
    /// quiescent REST observations. The caller must keep exclusive
    /// ownership and continuous user-stream reconciliation across the seam.
    /// No working/conditional orders, funding inference, position adoption,
    /// permission to submit, or atomic account snapshot is claimed.
    pub async fn observe_settled_account(
        &self,
        policy: &DemoStartupPolicy,
        expected: &DemoSettledProjection,
    ) -> Result<DemoSettledAccount, SettledError> {
        let initial = &expected.initial;
        if self.fingerprint != initial.credential_fingerprint
            || policy.symbol != initial.symbol
            || policy.leverage != initial.leverage
            || policy.margin_mode != initial.margin_mode
        {
            return Err(SettledError::Scope);
        }
        tokio::time::timeout(STARTUP_TIMEOUT, async {
            let first = self.settled_sample(policy, expected).await?;
            let second = self.settled_sample(policy, expected).await?;
            if first.wallet_usdt != second.wallet_usdt
                || first.position_quantity != second.position_quantity
                || first.isolated_wallet != second.isolated_wallet
            {
                return Err(SettledError::Changed);
            }
            // Use the smaller observed available balance, never assume
            // mark-dependent collateral is stable across REST endpoints.
            Ok(DemoSettledAccount {
                available_usdt: first.available_usdt.min(second.available_usdt),
                ..second
            })
        })
        .await
        .map_err(|_| SettledError::Timeout)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{AssetClass, OrderType, Venue};
    use chrono::TimeZone;
    use rust_decimal_macros::dec;
    use serde_json::{Value, json};
    use uuid::Uuid;
    const NOW: i64 = 1_800_000_000_000;

    fn rules() -> DemoSymbolRules {
        let value = json!({"symbols":[{
            "symbol":"BTCUSDT","pair":"BTCUSDT","contractType":"PERPETUAL","status":"TRADING",
            "baseAsset":"BTC","quoteAsset":"USDT","marginAsset":"USDT",
            "orderTypes":["LIMIT","MARKET"],"timeInForce":["GTC"],"marketTakeBound":"0.30",
            "filters":[
                {"filterType":"PRICE_FILTER","minPrice":"0.1","maxPrice":"1000000","tickSize":"0.1"},
                {"filterType":"LOT_SIZE","minQty":"0.001","maxQty":"100","stepSize":"0.001"},
                {"filterType":"MARKET_LOT_SIZE","minQty":"0.001","maxQty":"10","stepSize":"0.001"},
                {"filterType":"MIN_NOTIONAL","notional":"5"},
                {"filterType":"PERCENT_PRICE","multiplierUp":"1.10","multiplierDown":"0.90"},
                {"filterType":"MAX_NUM_ORDERS","limit":100}
            ]
        }]});
        DemoSymbolRules::select(serde_json::from_value(value).unwrap(), "BTCUSDT").unwrap()
    }

    fn projection() -> DemoSettledProjection {
        DemoSettledProjection::from_flat(DemoFlatInventory {
            symbol: "BTCUSDT".into(),
            leverage: 2,
            margin_mode: MarginMode::Isolated,
            wallet_usdt: dec!(200),
            available_usdt: dec!(200),
            exchange_max_notional: dec!(10000),
            credential_fingerprint: "fixture".into(),
            symbol_rules: rules(),
        })
        .unwrap()
    }

    fn order(id: i64, side: Side, reduce_only: bool, quantity: Decimal) -> Order {
        Order {
            id: OrderId(Uuid::new_v4()),
            exchange_order_id: Some(id.to_string()),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Perpetual,
            side,
            order_type: OrderType::Market,
            quantity,
            price: None,
            stop_price: None,
            leverage: Some(dec!(2)),
            margin_mode: Some(MarginMode::Isolated),
            reduce_only,
            filled_quantity: quantity,
            status: OrderStatus::Filled,
            created_at: Utc.timestamp_millis_opt(NOW - 1000).unwrap(),
            updated_at: Utc.timestamp_millis_opt(NOW + 1000).unwrap(),
        }
    }
    fn trade(id: i64, quantity: Decimal, pnl: Decimal) -> SettledTrade {
        SettledTrade {
            trade_id: id,
            quantity,
            price: dec!(100),
            fee_usdt: dec!(0.01),
            realized_pnl_usdt: pnl,
            time_ms: NOW + id,
        }
    }

    #[test]
    fn complete_long_and_short_round_trips_preserve_wallet_and_signed_quantity() {
        for (open, close, sign) in [
            (Side::Buy, Side::Sell, dec!(1)),
            (Side::Sell, Side::Buy, dec!(-1)),
        ] {
            let mut p = projection();
            p.apply_terminal_order(
                &order(1, open, false, dec!(2)),
                &[
                    trade(1, dec!(1), Decimal::ZERO),
                    trade(2, dec!(1), Decimal::ZERO),
                ],
            )
            .unwrap();
            assert_eq!(p.position_quantity(), sign * dec!(2));
            assert_eq!(p.wallet_usdt(), dec!(199.98));
            p.apply_terminal_order(
                &order(2, close, true, dec!(1)),
                &[trade(3, dec!(1), dec!(2))],
            )
            .unwrap();
            assert_eq!(p.position_quantity(), sign);
            p.apply_terminal_order(
                &order(3, close, true, dec!(1)),
                &[trade(4, dec!(1), dec!(-1))],
            )
            .unwrap();
            assert_eq!(p.position_quantity(), Decimal::ZERO);
            assert_eq!(p.wallet_usdt(), dec!(200.96));
        }
    }

    #[test]
    fn rejected_batch_is_atomic_and_cannot_flip() {
        let mut p = projection();
        p.apply_terminal_order(
            &order(1, Side::Buy, false, dec!(1)),
            &[trade(1, dec!(1), Decimal::ZERO)],
        )
        .unwrap();
        let close = order(2, Side::Sell, true, dec!(2));
        assert_eq!(
            p.apply_terminal_order(
                &close,
                &[trade(2, dec!(1), dec!(1)), trade(3, dec!(1), dec!(1))]
            ),
            Err(SettledError::Direction)
        );
        assert_eq!(p.position_quantity(), dec!(1));
        assert_eq!(p.wallet_usdt(), dec!(199.99));
        assert_eq!(
            p.apply_terminal_order(
                &order(3, Side::Sell, false, dec!(1)),
                &[trade(2, dec!(1), Decimal::ZERO)]
            ),
            Err(SettledError::Direction)
        );
        p.apply_terminal_order(
            &order(4, Side::Sell, true, dec!(1)),
            &[trade(2, dec!(1), dec!(1))],
        )
        .unwrap();
    }

    #[test]
    fn duplicate_orders_trades_and_incomplete_prefix_refused() {
        let mut p = projection();
        let o = order(1, Side::Buy, false, dec!(1));
        assert_eq!(p.apply_terminal_order(&o, &[]), Err(SettledError::History));
        p.apply_terminal_order(&o, &[trade(1, dec!(1), Decimal::ZERO)])
            .unwrap();
        assert_eq!(
            p.apply_terminal_order(&o, &[trade(2, dec!(1), Decimal::ZERO)]),
            Err(SettledError::History)
        );
        assert_eq!(
            p.apply_terminal_order(
                &order(1, Side::Buy, false, dec!(1)),
                &[trade(2, dec!(1), Decimal::ZERO)]
            ),
            Err(SettledError::History)
        );
        assert_eq!(
            p.apply_terminal_order(
                &order(2, Side::Buy, false, dec!(1)),
                &[trade(1, dec!(1), Decimal::ZERO)]
            ),
            Err(SettledError::History)
        );
    }

    #[test]
    fn terminal_cancel_with_no_fills_is_not_a_position() {
        let mut p = projection();
        let mut o = order(1, Side::Buy, false, dec!(1));
        o.status = OrderStatus::Cancelled;
        o.filled_quantity = Decimal::ZERO;
        p.apply_terminal_order(&o, &[]).unwrap();
        assert_eq!(p.wallet_usdt(), dec!(200));
        assert_eq!(p.position_quantity(), Decimal::ZERO);
        assert_eq!(p.apply_terminal_order(&o, &[]), Err(SettledError::History));
    }

    #[test]
    fn refuses_inconsistent_scope_price_fee_and_opening_realized_pnl() {
        let mut p = projection();
        let mut o = order(1, Side::Buy, false, dec!(1));
        o.leverage = Some(dec!(3));
        assert_eq!(
            p.apply_terminal_order(&o, &[trade(1, dec!(1), Decimal::ZERO)]),
            Err(SettledError::Scope)
        );
        o.leverage = Some(dec!(2));
        o.order_type = OrderType::Limit;
        o.price = Some(dec!(99));
        assert_eq!(
            p.apply_terminal_order(&o, &[trade(1, dec!(1), Decimal::ZERO)]),
            Err(SettledError::History)
        );
        o.price = Some(dec!(100));
        let mut t = trade(1, dec!(1), Decimal::ZERO);
        t.fee_usdt = dec!(-1);
        assert_eq!(p.apply_terminal_order(&o, &[t]), Err(SettledError::History));
        assert_eq!(
            p.apply_terminal_order(&o, &[trade(1, dec!(1), dec!(1))]),
            Err(SettledError::Direction)
        );
    }

    fn nonflat() -> DemoSettledProjection {
        let mut p = projection();
        p.apply_terminal_order(
            &order(1, Side::Sell, false, dec!(1)),
            &[trade(1, dec!(1), Decimal::ZERO)],
        )
        .unwrap();
        p
    }

    fn account() -> Value {
        json!({"totalWalletBalance":"199.99","totalMarginBalance":"201.99","availableBalance":"150",
            "totalInitialMargin":"50","totalMaintMargin":"1","totalPositionInitialMargin":"50",
            "totalOpenOrderInitialMargin":"0","totalUnrealizedProfit":"2","totalCrossUnPnl":"0",
            "assets":[{"asset":"USDT","walletBalance":"199.99","marginBalance":"201.99",
                "availableBalance":"150","unrealizedProfit":"2","initialMargin":"50","maintMargin":"1",
                "positionInitialMargin":"50","openOrderInitialMargin":"0","crossUnPnl":"0"}],
            "positions":[{"symbol":"BTCUSDT","positionSide":"BOTH","positionAmt":"-1",
                "isolatedMargin":"52","isolatedWallet":"50","initialMargin":"50","maintMargin":"1",
                "notional":"-98","unrealizedProfit":"2"}]})
    }

    fn risk() -> Value {
        json!([{"symbol":"BTCUSDT","positionSide":"BOTH","positionAmt":"-1","notional":"-97",
            "isolatedWallet":"50","isolatedMargin":"53","initialMargin":"49","maintMargin":"1",
            "positionInitialMargin":"49","openOrderInitialMargin":"0","unRealizedProfit":"3"}])
    }
    fn snapshot(raw: Value, p: &DemoSettledProjection) -> Result<DemoSettledAccount, SettledError> {
        account_snapshot(serde_json::from_value(raw).unwrap(), p)
    }

    #[test]
    fn authoritative_account_and_risk_reconcile_even_with_dynamic_mark_changes() {
        let p = nonflat();
        let s = snapshot(account(), &p).unwrap();
        assert_eq!(s.position_quantity, dec!(-1));
        assert_eq!(s.isolated_wallet, dec!(50));
        verify_risk(serde_json::from_value(risk()).unwrap(), &p, &s).unwrap();
    }

    #[test]
    fn wallet_position_and_margin_inconsistencies_are_not_adopted() {
        let p = nonflat();
        for (field, value) in [
            ("totalWalletBalance", "200"),
            ("totalMarginBalance", "202"),
            ("availableBalance", "151"),
            ("totalOpenOrderInitialMargin", "1"),
        ] {
            let mut raw = account();
            raw[field] = json!(value);
            assert!(snapshot(raw, &p).is_err(), "{field}");
        }
        let mut raw = account();
        raw["positions"] = json!([]);
        assert!(snapshot(raw, &p).is_err());
        let s = snapshot(account(), &p).unwrap();
        for (field, value) in [
            ("positionAmt", "-2"),
            ("isolatedWallet", "51"),
            ("notional", "98"),
            ("openOrderInitialMargin", "1"),
        ] {
            let mut raw = risk();
            raw[0][field] = json!(value);
            assert!(
                verify_risk(serde_json::from_value(raw).unwrap(), &p, &s).is_err(),
                "{field}"
            );
        }
    }

    #[test]
    fn foreign_exposure_and_duplicate_positions_fail_closed() {
        let p = nonflat();
        let mut raw = account();
        let mut other = raw["positions"][0].clone();
        other["symbol"] = json!("ETHUSDT");
        raw["positions"].as_array_mut().unwrap().push(other);
        assert!(snapshot(raw, &p).is_err());
        let mut raw = risk();
        let duplicate = raw[0].clone();
        raw.as_array_mut().unwrap().push(duplicate);
        assert!(
            verify_risk(
                serde_json::from_value(raw).unwrap(),
                &p,
                &snapshot(account(), &p).unwrap()
            )
            .is_err()
        );
    }

    #[test]
    fn private_delta_omission_is_not_zero_and_funding_requires_separate_evidence() {
        use crate::futures_demo_user_stream::{DemoAccountDelta, DemoBalanceDelta};
        let p = nonflat();
        let mut obs = DemoPrivateObservation {
            event_ms: NOW,
            transaction_ms: NOW,
            event: DemoPrivateEvent::Account(DemoAccountDelta {
                reason: DemoAccountReason::Order,
                balance: Some(DemoBalanceDelta {
                    wallet_usdt: dec!(199.99),
                    cross_wallet_usdt: dec!(149.99),
                    balance_change: Decimal::ZERO,
                }),
                position: None,
            }),
        };
        assert_eq!(p.compare_account_delta(&obs), Ok(()));
        if let DemoPrivateEvent::Account(delta) = &mut obs.event {
            delta.reason = DemoAccountReason::Funding;
        }
        assert_eq!(p.compare_account_delta(&obs), Err(SettledError::Pending));
    }

    #[tokio::test]
    async fn credentials_or_policy_mismatch_refused_before_network() {
        let p = nonflat();
        let client = BinanceFuturesDemoAccount::new("A".repeat(64), "B".repeat(64)).unwrap();
        let policy = DemoStartupPolicy::new("BTCUSDT", 2, MarginMode::Isolated, dec!(10)).unwrap();
        assert_eq!(
            client.observe_settled_account(&policy, &p).await,
            Err(SettledError::Scope)
        );
    }
}
