//! Read-only account-wide USD-M demo income reconciliation for #825.
//! A bounded, repeated history observation is not an exchange attestation
//! and never changes the original unresolved owner, commits fills or resumes.

use super::{
    BinanceFuturesDemoAccount, Clock, DemoAccountError, DemoStartupPolicy, Utc, check_clock, exact,
    recovery_audit::{AuthenticatedRecoveryReport, RecoveryAuditError},
};
use apexes_oms::futures_demo_ownership::recovery::{
    RecoveryAuditLock, RecoveryEvidence, RecoveryPhase,
};
use rust_decimal::Decimal;
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};

const PATH: &str = "/fapi/v1/income";
const LIMIT: usize = 1000;
const WINDOW_MS: i64 = 7 * 24 * 60 * 60 * 1000;
const DEADLINE: Duration = Duration::from_secs(180);

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RecoveryIncomeError {
    #[error("original unresolved owner or durable startup baseline required")]
    Baseline,
    #[error("income history window or capacity outside the qualified bound")]
    Bound,
    #[error("income history response contradicts the owned trade history")]
    History,
    #[error("income history contains an unsupported flow, asset or symbol")]
    Flow,
    #[error("income history or account changed during observation")]
    Changed,
    #[error("Futures income audit durable history changed")]
    Durable,
    #[error("Futures income audit account read refused: {0}")]
    Account(DemoAccountError),
    #[error("Futures income audit known-order reconciliation refused: {0}")]
    Known(RecoveryAuditError),
    #[error("Futures income audit timed out")]
    Timeout,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum IncomeKind {
    Commission,
    RealizedPnl,
}

impl IncomeKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Commission => "COMMISSION",
            Self::RealizedPnl => "REALIZED_PNL",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryIncomeRow {
    pub kind: IncomeKind,
    pub transaction_id: i64,
    pub trade_id: i64,
    pub amount_usdt: Decimal,
    pub time_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryIncomeEvidence {
    pub start_ms: i64,
    pub first_end_ms: i64,
    pub second_end_ms: i64,
    pub rows: Vec<RecoveryIncomeRow>,
    pub commission_usdt: Decimal,
    pub realized_pnl_usdt: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthenticatedIncomeReport {
    pub known: AuthenticatedRecoveryReport,
    pub income: RecoveryIncomeEvidence,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireIncome {
    symbol: String,
    income_type: String,
    income: String,
    asset: String,
    time: i64,
    tran_id: i64,
    trade_id: String,
}

type TradeKey = (i64, IncomeKind);
pub(super) type Expected = BTreeMap<TradeKey, Decimal>;

fn window(start: i64, end: i64) -> Result<(), RecoveryIncomeError> {
    if start <= 0 || end < start || end.saturating_sub(start) >= WINDOW_MS {
        return Err(RecoveryIncomeError::Bound);
    }
    Ok(())
}

fn query(start: i64, end: i64, timestamp: i64) -> String {
    // Deliberately no symbol or incomeType filter: transfers, external
    // symbols and every unsupported flow must be visible to the validator.
    format!("startTime={start}&endTime={end}&limit={LIMIT}&timestamp={timestamp}&recvWindow=5000")
}

pub(super) fn baseline_start(local: &RecoveryEvidence) -> Result<i64, RecoveryIncomeError> {
    let baseline = local
        .startup_baseline
        .as_ref()
        .ok_or(RecoveryIncomeError::Baseline)?;
    if local.phase != RecoveryPhase::ExecutionUnresolved
        || baseline.epoch != local.epoch
        || Some(baseline.session_id) != local.session_id
        || baseline.observed_at_ms <= 0
    {
        return Err(RecoveryIncomeError::Baseline);
    }
    Ok(baseline.observed_at_ms)
}

fn insert_trade(
    expected: &mut Expected,
    id: i64,
    fee: Decimal,
    realized: Decimal,
    time: i64,
    start: i64,
    end: i64,
) -> Result<(), RecoveryIncomeError> {
    if id <= 0 || fee < Decimal::ZERO || time < start || time > end {
        return Err(RecoveryIncomeError::History);
    }
    // Zero-valued income rows may be omitted by the venue. Track each
    // trade and kind even when zero, so unknown zero rows still refuse.
    for (kind, value) in [
        (IncomeKind::Commission, -fee),
        (IncomeKind::RealizedPnl, realized),
    ] {
        if expected.insert((id, kind), value).is_some() {
            return Err(RecoveryIncomeError::History);
        }
    }
    Ok(())
}

pub(super) fn expected_trades(
    local: &RecoveryEvidence,
    known: &AuthenticatedRecoveryReport,
    start: i64,
    end: i64,
) -> Result<Expected, RecoveryIncomeError> {
    if local.orders.len() != known.orders.len() {
        return Err(RecoveryIncomeError::History);
    }
    let mut expected = BTreeMap::new();
    for (local, remote) in local.orders.iter().zip(&known.orders) {
        if local.order.id != remote.order_id {
            return Err(RecoveryIncomeError::History);
        }
        for fill in &local.fills {
            insert_trade(
                &mut expected,
                fill.exchange_trade_id,
                fill.fill.fee,
                fill.realized_pnl_usdt.ok_or(RecoveryIncomeError::History)?,
                fill.fill.filled_at.timestamp_millis(),
                start,
                end,
            )?;
        }
        for fill in &remote.new_trades {
            insert_trade(
                &mut expected,
                fill.trade_id,
                fill.fee,
                fill.realized_pnl,
                fill.time_ms,
                start,
                end,
            )?;
        }
    }
    Ok(expected)
}

fn parse_row(
    row: WireIncome,
    symbol: &str,
    start: i64,
    end: i64,
) -> Result<RecoveryIncomeRow, RecoveryIncomeError> {
    let kind = match row.income_type.as_str() {
        "COMMISSION" => IncomeKind::Commission,
        "REALIZED_PNL" => IncomeKind::RealizedPnl,
        _ => return Err(RecoveryIncomeError::Flow),
    };
    if row.symbol != symbol || row.asset != "USDT" {
        return Err(RecoveryIncomeError::Flow);
    }
    let id = row
        .trade_id
        .parse::<i64>()
        .map_err(|_| RecoveryIncomeError::History)?;
    if id <= 0
        || row.trade_id != id.to_string()
        || row.tran_id <= 0
        || row.time < start
        || row.time > end
    {
        return Err(RecoveryIncomeError::History);
    }
    let amount = exact(&row.income).map_err(RecoveryIncomeError::Account)?;
    if kind == IncomeKind::Commission && amount > Decimal::ZERO {
        return Err(RecoveryIncomeError::History);
    }
    Ok(RecoveryIncomeRow {
        kind,
        transaction_id: row.tran_id,
        trade_id: id,
        amount_usdt: amount,
        time_ms: row.time,
    })
}

fn validate_rows(
    rows: Vec<WireIncome>,
    expected: &Expected,
    symbol: &str,
    start: i64,
    end: i64,
) -> Result<Vec<RecoveryIncomeRow>, RecoveryIncomeError> {
    window(start, end)?;
    // There is no demonstrated complete cursor in demo. A full page is
    // ambiguous; never treat truncation as coverage or guess pagination.
    if rows.len() >= LIMIT {
        return Err(RecoveryIncomeError::Bound);
    }
    let mut seen = BTreeSet::new();
    let mut matched = BTreeSet::new();
    let mut result = Vec::with_capacity(rows.len());
    for wire in rows {
        let row = parse_row(wire, symbol, start, end)?;
        let key = (row.trade_id, row.kind);
        if !seen.insert((row.kind, row.transaction_id))
            || !matched.insert(key)
            || expected.get(&key) != Some(&row.amount_usdt)
        {
            return Err(RecoveryIncomeError::History);
        }
        result.push(row);
    }
    if expected
        .iter()
        .any(|(key, value)| !value.is_zero() && !matched.contains(key))
    {
        return Err(RecoveryIncomeError::History);
    }
    result.sort_by_key(|row| (row.kind, row.transaction_id));
    Ok(result)
}

/// Funding is deliberately separate from the legacy income/finalization
/// receipt. A public funding rate is never used in this calculation.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct FundingPayment {
    pub transaction_id: i64,
    pub time_ms: i64,
    pub amount_usdt: Decimal,
    pub signed_position: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FundingRecoveryReport {
    pub known: AuthenticatedRecoveryReport,
    pub income: RecoveryIncomeEvidence,
    pub funding: Vec<FundingPayment>,
    pub funding_net_usdt: Decimal,
    pub wallet_after_funding_usdt: Decimal,
    pub reconciled_account: super::settled::DemoSettledAccount,
}

#[derive(Debug, Clone, Copy)]
struct ExposureChange {
    time: i64,
    quantity: Decimal,
}

fn exposure_changes(
    local: &RecoveryEvidence,
    known: &AuthenticatedRecoveryReport,
) -> Result<Vec<ExposureChange>, RecoveryIncomeError> {
    use apexes_core::Side;
    let mut changes = Vec::new();
    for (order, remote) in local.orders.iter().zip(&known.orders) {
        if order.order.id != remote.order_id {
            return Err(RecoveryIncomeError::History);
        }
        let sign = if order.order.side == Side::Buy {
            Decimal::ONE
        } else {
            -Decimal::ONE
        };
        for (time, quantity) in order
            .fills
            .iter()
            .map(|f| (f.fill.filled_at.timestamp_millis(), f.fill.quantity))
            .chain(remote.new_trades.iter().map(|f| (f.time_ms, f.quantity)))
        {
            if changes
                .last()
                .is_some_and(|p: &ExposureChange| time < p.time)
            {
                return Err(RecoveryIncomeError::History);
            }
            changes.push(ExposureChange {
                time,
                quantity: sign * quantity,
            });
        }
    }
    Ok(changes)
}

fn exact_sum(a: Decimal, b: Decimal) -> Result<Decimal, RecoveryIncomeError> {
    a.checked_add(b)
        .filter(|v| v.checked_sub(a) == Some(b) && v.checked_sub(b) == Some(a))
        .ok_or(RecoveryIncomeError::History)
}

fn validate_funding_rows(
    rows: Vec<WireIncome>,
    expected: &Expected,
    symbol: &str,
    changes: &[ExposureChange],
    start: i64,
    end: i64,
) -> Result<(Vec<RecoveryIncomeRow>, Vec<FundingPayment>), RecoveryIncomeError> {
    window(start, end)?;
    if rows.len() >= LIMIT {
        return Err(RecoveryIncomeError::Bound);
    }
    let mut trade_rows = Vec::new();
    let mut funding = Vec::new();
    let mut ids = BTreeSet::new();
    let mut boundaries = BTreeSet::new();
    for row in rows {
        if row.income_type != "FUNDING_FEE" {
            trade_rows.push(row);
            continue;
        }
        // Conservative fixed BTCUSDT 8-hour schedule. Ambiguous venue
        // timestamp, trade-linked row, duplicate boundary or fill near
        // settlement is a refusal, not a guessed payment attribution.
        const PERIOD: i64 = 28_800_000;
        if row.symbol != symbol
            || row.asset != "USDT"
            || !row.trade_id.is_empty()
            || row.tran_id <= 0
            || row.time < start
            || row.time > end
            || row.time > i64::MAX - PERIOD
            || !ids.insert(row.tran_id)
        {
            return Err(RecoveryIncomeError::Flow);
        }
        let boundary = ((row.time + PERIOD / 2) / PERIOD) * PERIOD;
        if boundary.abs_diff(row.time) > 2000
            || !boundaries.insert(boundary)
            || boundary < start
            || boundary > end
            || changes.iter().any(|c| c.time.abs_diff(boundary) <= 2000)
        {
            return Err(RecoveryIncomeError::History);
        }
        let position = changes
            .iter()
            .filter(|c| c.time < boundary)
            .try_fold(Decimal::ZERO, |q, c| exact_sum(q, c.quantity))?;
        if position.is_zero() {
            return Err(RecoveryIncomeError::History);
        }
        funding.push(FundingPayment {
            transaction_id: row.tran_id,
            time_ms: row.time,
            amount_usdt: exact(&row.income).map_err(RecoveryIncomeError::Account)?,
            signed_position: position,
        });
    }
    const PERIOD: i64 = 28_800_000;
    let first = start
        .checked_add(PERIOD - 1)
        .ok_or(RecoveryIncomeError::Bound)?
        / PERIOD
        * PERIOD;
    for boundary in (first..=end).step_by(PERIOD as usize) {
        if changes.iter().any(|c| c.time.abs_diff(boundary) <= 2000) {
            return Err(RecoveryIncomeError::History);
        }
        let position = changes
            .iter()
            .filter(|c| c.time < boundary)
            .try_fold(Decimal::ZERO, |q, c| exact_sum(q, c.quantity))?;
        if !position.is_zero() && !boundaries.contains(&boundary) {
            return Err(RecoveryIncomeError::History);
        }
    }
    funding.sort_by_key(|f| (f.time_ms, f.transaction_id));
    Ok((
        validate_rows(trade_rows, expected, symbol, start, end)?,
        funding,
    ))
}

fn funding_wallet(
    trade_only: Decimal,
    funding: &[FundingPayment],
    observed: Decimal,
) -> Result<(Decimal, Decimal), RecoveryIncomeError> {
    let net = funding
        .iter()
        .try_fold(Decimal::ZERO, |sum, f| exact_sum(sum, f.amount_usdt))?;
    let wallet = exact_sum(trade_only, net)?;
    if wallet < Decimal::ZERO || wallet != observed {
        return Err(RecoveryIncomeError::Changed);
    }
    Ok((net, wallet))
}

fn totals(rows: &[RecoveryIncomeRow]) -> Result<(Decimal, Decimal), RecoveryIncomeError> {
    let mut commission = Decimal::ZERO;
    let mut realized = Decimal::ZERO;
    for row in rows {
        let total = match row.kind {
            IncomeKind::Commission => &mut commission,
            IncomeKind::RealizedPnl => &mut realized,
        };
        *total = total
            .checked_add(row.amount_usdt)
            .ok_or(RecoveryIncomeError::History)?;
    }
    Ok((-commission, realized))
}

impl BinanceFuturesDemoAccount {
    pub(super) async fn income_clock(&self) -> Result<i64, RecoveryIncomeError> {
        let start = Instant::now();
        let before = Utc::now().timestamp_millis();
        let clock: Clock = self
            .get("/fapi/v1/time", None)
            .await
            .map_err(RecoveryIncomeError::Account)?;
        check_clock(
            clock.server_time,
            before,
            Utc::now().timestamp_millis(),
            start.elapsed(),
        )
        .map_err(RecoveryIncomeError::Account)?;
        Ok(clock.server_time)
    }

    pub(super) async fn income_rows(
        &self,
        start: i64,
        end: i64,
        expected: &Expected,
        symbol: &str,
    ) -> Result<Vec<RecoveryIncomeRow>, RecoveryIncomeError> {
        window(start, end)?;
        let rows: Vec<WireIncome> = self
            .read_signed_query(PATH, |timestamp| query(start, end, timestamp))
            .await
            .map_err(RecoveryIncomeError::Account)?;
        validate_rows(rows, expected, symbol, start, end)
    }

    /// The complete unfiltered income window for the running, quiescent
    /// original owner. No remote order suffix is admitted.
    pub(super) async fn running_funding_rows(
        &self,
        local: &RecoveryEvidence,
        symbol: &str,
    ) -> Result<Vec<FundingPayment>, RecoveryIncomeError> {
        use apexes_core::Side;
        let start = baseline_start(local)?;
        if local.pending_order.is_some() {
            return Err(RecoveryIncomeError::History);
        }
        let end = self.income_clock().await?;
        window(start, end)?;
        let mut expected = Expected::new();
        let mut changes = Vec::new();
        for order in &local.orders {
            let sign = if order.order.side == Side::Buy {
                Decimal::ONE
            } else {
                -Decimal::ONE
            };
            for durable in &order.fills {
                let fill = &durable.fill;
                let time = fill.filled_at.timestamp_millis();
                insert_trade(
                    &mut expected,
                    durable.exchange_trade_id,
                    fill.fee,
                    durable
                        .realized_pnl_usdt
                        .ok_or(RecoveryIncomeError::History)?,
                    time,
                    start,
                    end,
                )?;
                changes.push(ExposureChange {
                    time,
                    quantity: sign * fill.quantity,
                });
            }
        }
        let rows: Vec<WireIncome> = self
            .read_signed_query(PATH, |timestamp| query(start, end, timestamp))
            .await
            .map_err(RecoveryIncomeError::Account)?;
        let (trade, funding) =
            validate_funding_rows(rows, &expected, symbol, &changes, start, end)?;
        if totals(&trade)? != (local.fees_usdt, local.realized_pnl_usdt) {
            return Err(RecoveryIncomeError::History);
        }
        Ok(funding)
    }

    /// Read-only funding-aware audit of the original unresolved owner.
    /// The strict legacy audit/finalization APIs are not relaxed.
    /// Never commit missing fills, income, or resume a session here.
    pub async fn audit_unresolved_v7_funding(
        &self,
        policy: &DemoStartupPolicy,
        configuration_sha256: &str,
        guard: &mut RecoveryAuditLock,
    ) -> Result<FundingRecoveryReport, RecoveryIncomeError> {
        if policy.symbol.trim().is_empty()
            || policy.leverage != 2
            || policy.margin_mode != super::MarginMode::Isolated
        {
            return Err(RecoveryIncomeError::Baseline);
        }
        let start = baseline_start(guard.evidence())?;
        window(start, Utc::now().timestamp_millis())?;
        tokio::time::timeout(DEADLINE, async {
            let known = self
                .audit_recovery_projection(policy, configuration_sha256, guard, true)
                .await
                .map_err(RecoveryIncomeError::Known)?;
            let baseline = known
                .expected_wallet_usdt
                .ok_or(RecoveryIncomeError::Baseline)?;
            let first_end = self.income_clock().await?;
            let expected = expected_trades(guard.evidence(), &known, start, first_end)?;
            let changes = exposure_changes(guard.evidence(), &known)?;
            let read = |end| {
                let expected = &expected;
                let changes = &changes;
                async move {
                    window(start, end)?;
                    let rows: Vec<WireIncome> = self
                        .read_signed_query(PATH, |timestamp| query(start, end, timestamp))
                        .await
                        .map_err(RecoveryIncomeError::Account)?;
                    validate_funding_rows(rows, expected, &policy.symbol, changes, start, end)
                }
            };
            let first = read(first_end).await?;
            let (sample, max, rules) = self
                .recovery_sample(policy, known.projection.signed_quantity)
                .await
                .map_err(RecoveryIncomeError::Known)?;
            let second_end = self.income_clock().await?;
            if second_end < first_end {
                return Err(RecoveryIncomeError::Changed);
            }
            let second = read(second_end).await?;
            let (last, max2, rules2) = self
                .recovery_sample(policy, known.projection.signed_quantity)
                .await
                .map_err(RecoveryIncomeError::Known)?;
            if first != second
                || max != max2
                || rules != rules2
                || sample.wallet_usdt != last.wallet_usdt
                || sample.position_quantity != last.position_quantity
                || sample.isolated_wallet != last.isolated_wallet
                || sample.wallet_usdt != known.observed_account.wallet_usdt
                || sample.isolated_wallet != known.observed_account.isolated_wallet
            {
                return Err(RecoveryIncomeError::Changed);
            }
            let (fees, pnl) = totals(&second.0)?;
            if fees != known.projection.fees_usdt || pnl != known.projection.realized_pnl_usdt {
                return Err(RecoveryIncomeError::History);
            }
            let durable = &guard.evidence().v7_funding;
            if second.1.len() < durable.len()
                || second.1.iter().zip(durable).any(|(remote, local)| {
                    remote.transaction_id != local.transaction_id
                        || remote.time_ms != local.settlement_ms
                        || remote.amount_usdt != local.amount_usdt
                        || remote.signed_position != local.signed_position
                })
            {
                return Err(RecoveryIncomeError::History);
            }
            let (net, wallet) = funding_wallet(baseline, &second.1, last.wallet_usdt)?;
            guard
                .verify_unchanged()
                .await
                .map_err(|_| RecoveryIncomeError::Durable)?;
            Ok(FundingRecoveryReport {
                known,
                income: RecoveryIncomeEvidence {
                    start_ms: start,
                    first_end_ms: first_end,
                    second_end_ms: second_end,
                    rows: second.0,
                    commission_usdt: fees,
                    realized_pnl_usdt: pnl,
                },
                funding: second.1,
                funding_net_usdt: net,
                wallet_after_funding_usdt: wallet,
                reconciled_account: super::settled::DemoSettledAccount {
                    available_usdt: sample.available_usdt.min(last.available_usdt),
                    ..last
                },
            })
        })
        .await
        .map_err(|_| RecoveryIncomeError::Timeout)?
    }

    /// Reconcile two unfiltered, bounded income observations with every
    /// known fill and its remote suffix. Does not establish full exchange
    /// history completeness, atomicity, or release/resume authority.
    pub async fn audit_unresolved_income(
        &self,
        policy: &DemoStartupPolicy,
        configuration_sha256: &str,
        guard: &mut RecoveryAuditLock,
    ) -> Result<AuthenticatedIncomeReport, RecoveryIncomeError> {
        let start = baseline_start(guard.evidence())?;
        // Reject old/future baseline and mismatched owner before any read.
        let expected_owner = self
            .ownership_identity(policy, configuration_sha256)
            .map_err(RecoveryIncomeError::Account)?;
        if guard.owner() != &expected_owner {
            return Err(RecoveryIncomeError::Baseline);
        }
        window(start, Utc::now().timestamp_millis())?;
        tokio::time::timeout(DEADLINE, async {
            let known = self
                .audit_unresolved_recovery(policy, configuration_sha256, guard)
                .await
                .map_err(RecoveryIncomeError::Known)?;
            if !known.wallet_baseline_verified {
                return Err(RecoveryIncomeError::Baseline);
            }
            let first_end = self.income_clock().await?;
            let expected = expected_trades(guard.evidence(), &known, start, first_end)?;
            let first = self
                .income_rows(start, first_end, &expected, &policy.symbol)
                .await?;
            let (sample, _, _) = self
                .recovery_sample(policy, known.projection.signed_quantity)
                .await
                .map_err(RecoveryIncomeError::Known)?;
            if sample.wallet_usdt != known.observed_account.wallet_usdt
                || sample.position_quantity != known.observed_account.position_quantity
                || sample.isolated_wallet != known.observed_account.isolated_wallet
            {
                return Err(RecoveryIncomeError::Changed);
            }
            let second_end = self.income_clock().await?;
            if second_end < first_end {
                return Err(RecoveryIncomeError::Changed);
            }
            let second = self
                .income_rows(start, second_end, &expected, &policy.symbol)
                .await?;
            if first != second {
                return Err(RecoveryIncomeError::Changed);
            }
            let (fees, pnl) = totals(&second)?;
            if fees != known.projection.fees_usdt || pnl != known.projection.realized_pnl_usdt {
                return Err(RecoveryIncomeError::History);
            }
            guard
                .verify_unchanged()
                .await
                .map_err(|_| RecoveryIncomeError::Durable)?;
            Ok(AuthenticatedIncomeReport {
                known,
                income: RecoveryIncomeEvidence {
                    start_ms: start,
                    first_end_ms: first_end,
                    second_end_ms: second_end,
                    rows: second,
                    commission_usdt: fees,
                    realized_pnl_usdt: pnl,
                },
            })
        })
        .await
        .map_err(|_| RecoveryIncomeError::Timeout)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    const START: i64 = 1_800_000_000_000;
    const END: i64 = START + 1000;

    fn row(kind: &str, trade: i64, txn: i64, income: &str) -> WireIncome {
        WireIncome {
            symbol: "BTCUSDT".into(),
            asset: "USDT".into(),
            income_type: kind.into(),
            income: income.into(),
            time: START + 10,
            tran_id: txn,
            trade_id: trade.to_string(),
        }
    }

    fn expected() -> Expected {
        let mut map = Expected::new();
        insert_trade(&mut map, 1, dec!(0.01), Decimal::ZERO, START, START, END).unwrap();
        insert_trade(&mut map, 2, dec!(0.02), dec!(-1.25), END, START, END).unwrap();
        map
    }

    fn rows() -> Vec<WireIncome> {
        vec![
            row("COMMISSION", 1, 10, "-0.01"),
            row("COMMISSION", 2, 11, "-0.02"),
            row("REALIZED_PNL", 2, 10, "-1.25"),
        ]
    }

    fn validate(rows: Vec<WireIncome>) -> Result<Vec<RecoveryIncomeRow>, RecoveryIncomeError> {
        validate_rows(rows, &expected(), "BTCUSDT", START, END)
    }

    #[test]
    fn signed_query_is_account_wide_and_explicit() {
        assert_eq!(
            query(START, END, END),
            format!("startTime={START}&endTime={END}&limit=1000&timestamp={END}&recvWindow=5000")
        );
    }

    #[test]
    fn exact_commission_and_signed_pnl_match_independent_of_response_order() {
        let forward = validate(rows()).unwrap();
        let mut reversed = rows();
        reversed.reverse();
        assert_eq!(validate(reversed).unwrap(), forward);
        assert_eq!(totals(&forward).unwrap(), (dec!(0.03), dec!(-1.25)));
    }

    #[test]
    fn zero_expected_income_may_be_absent_but_unknown_zero_refuses() {
        let mut rows = rows();
        rows.push(row("REALIZED_PNL", 1, 99, "0"));
        assert!(validate(rows).is_ok());
        let mut rows = self::rows();
        rows.push(row("REALIZED_PNL", 999, 99, "0"));
        assert_eq!(validate(rows), Err(RecoveryIncomeError::History));
    }

    #[test]
    fn all_unrelated_flows_are_refused_even_if_net_zero() {
        for flow in ["TRANSFER", "FUNDING_FEE", "COMMISSION_REBATE", "UNKNOWN"] {
            let mut rows = rows();
            rows.push(row(flow, 1, 44, "0"));
            assert_eq!(validate(rows), Err(RecoveryIncomeError::Flow));
        }
        let mut rows = rows();
        rows[0].symbol = "ETHUSDT".into();
        assert_eq!(validate(rows), Err(RecoveryIncomeError::Flow));
        let mut rows = self::rows();
        rows[0].asset = "BNB".into();
        assert_eq!(validate(rows), Err(RecoveryIncomeError::Flow));
    }

    #[test]
    fn missing_wrong_and_duplicate_nonzero_income_refuses() {
        let mut incomplete = rows();
        incomplete.pop();
        assert_eq!(validate(incomplete), Err(RecoveryIncomeError::History));
        let mut wrong = rows();
        wrong[0].income = "-0.02".into();
        assert_eq!(validate(wrong), Err(RecoveryIncomeError::History));
        let mut duplicate = rows();
        duplicate.push(row("COMMISSION", 1, 30, "-0.01"));
        assert_eq!(validate(duplicate), Err(RecoveryIncomeError::History));
        let mut duplicate = rows();
        duplicate[1].tran_id = duplicate[0].tran_id;
        assert_eq!(validate(duplicate), Err(RecoveryIncomeError::History));
    }

    #[test]
    fn window_and_full_page_refuse_without_pagination_guess() {
        assert!(window(START, START).is_ok());
        for (start, end) in [(0, END), (END, START), (START, START + WINDOW_MS)] {
            assert_eq!(window(start, end), Err(RecoveryIncomeError::Bound));
        }
        let rows = (0..LIMIT)
            .map(|_| row("COMMISSION", 1, 10, "-0.01"))
            .collect();
        assert_eq!(validate(rows), Err(RecoveryIncomeError::Bound));
    }

    #[test]
    fn noncanonical_id_time_and_amount_are_refused() {
        let mut wrong = rows();
        wrong[0].trade_id = "01".into();
        assert_eq!(validate(wrong), Err(RecoveryIncomeError::History));
        let mut wrong = rows();
        wrong[0].time = END + 1;
        assert_eq!(validate(wrong), Err(RecoveryIncomeError::History));
        let mut wrong = rows();
        wrong[0].income = "1".into();
        assert_eq!(validate(wrong), Err(RecoveryIncomeError::History));
        let mut wrong = rows();
        wrong[0].income = "1e-2".into();
        assert_eq!(
            validate(wrong),
            Err(RecoveryIncomeError::Account(DemoAccountError::Response))
        );
    }

    #[test]
    fn duplicate_trade_or_outside_window_refused_before_read() {
        let mut map = expected();
        assert_eq!(
            insert_trade(&mut map, 1, dec!(1), Decimal::ZERO, START, START, END),
            Err(RecoveryIncomeError::History)
        );
        assert_eq!(
            insert_trade(&mut map, 99, dec!(1), Decimal::ZERO, START - 1, START, END),
            Err(RecoveryIncomeError::History)
        );
    }

    #[test]
    fn wire_requires_all_fields_and_exact_integer_ids() {
        let raw = r#"{"symbol":"BTCUSDT","incomeType":"COMMISSION","income":"-0.01","asset":"USDT","time":1800000000010,"tranId":10,"tradeId":"1"}"#;
        assert!(serde_json::from_str::<WireIncome>(raw).is_ok());
        assert!(
            serde_json::from_str::<WireIncome>(&raw.replace("\"tranId\":10", "\"tranId\":10.5"))
                .is_err()
        );
        assert!(
            serde_json::from_str::<WireIncome>(&raw.replace(",\"tradeId\":\"1\"", "")).is_err()
        );
    }
}

#[cfg(test)]
mod v7_funding_tests {
    use super::*;
    use rust_decimal_macros::dec;
    const B: i64 = 1_800_000_000_000 / 28_800_000 * 28_800_000;

    fn wire(id: i64, time: i64, amount: &str) -> WireIncome {
        WireIncome {
            symbol: "BTCUSDT".into(),
            income_type: "FUNDING_FEE".into(),
            income: amount.into(),
            asset: "USDT".into(),
            time,
            tran_id: id,
            trade_id: String::new(),
        }
    }

    fn changes() -> Vec<ExposureChange> {
        vec![
            ExposureChange {
                time: B - 5000,
                quantity: dec!(0.0013),
            },
            ExposureChange {
                time: B + 5000,
                quantity: dec!(-0.0013),
            },
        ]
    }

    #[test]
    fn actual_funding_credit_or_debit_is_added_to_trade_only_wallet() {
        for (text, net, wallet) in [
            ("-0.03", dec!(-0.03), dec!(99.77)),
            ("0.04", dec!(0.04), dec!(99.84)),
        ] {
            let (trades, funding) = validate_funding_rows(
                vec![wire(1, B, text)],
                &Expected::new(),
                "BTCUSDT",
                &changes(),
                B - 10_000,
                B + 10_000,
            )
            .unwrap();
            assert!(trades.is_empty());
            assert_eq!(funding[0].signed_position, dec!(0.0013));
            assert_eq!(
                funding_wallet(dec!(99.8), &funding, wallet),
                Ok((net, wallet))
            );
            assert_eq!(
                funding_wallet(dec!(99.8), &funding, wallet + dec!(0.01)),
                Err(RecoveryIncomeError::Changed)
            );
        }
    }

    #[test]
    fn missing_duplicate_or_ambiguous_funding_refuses() {
        for rows in [
            vec![],
            vec![wire(1, B, "-0.01"), wire(1, B + 1, "-0.01")],
            vec![wire(1, B, "-0.01"), wire(2, B + 1, "-0.01")],
            vec![wire(1, B + 2001, "-0.01")],
        ] {
            assert!(
                validate_funding_rows(
                    rows,
                    &Expected::new(),
                    "BTCUSDT",
                    &changes(),
                    B - 10_000,
                    B + 10_000
                )
                .is_err()
            );
        }
        assert!(
            validate_funding_rows(
                vec![wire(1, B, "-0.01")],
                &Expected::new(),
                "BTCUSDT",
                &[],
                B - 10_000,
                B + 10_000
            )
            .is_err()
        );
        let ambiguous = [ExposureChange {
            time: B - 1000,
            quantity: dec!(0.001),
        }];
        assert!(
            validate_funding_rows(
                vec![wire(1, B, "-0.01")],
                &Expected::new(),
                "BTCUSDT",
                &ambiguous,
                B - 10_000,
                B + 10_000
            )
            .is_err()
        );
    }

    #[test]
    fn rejects_unknown_cash_flow_foreign_asset_or_trade_link() {
        let mut transfer = wire(1, B, "1");
        transfer.income_type = "TRANSFER".into();
        let mut foreign = wire(1, B, "1");
        foreign.symbol = "ETHUSDT".into();
        let mut asset = wire(1, B, "1");
        asset.asset = "USDC".into();
        let mut linked = wire(1, B, "1");
        linked.trade_id = "123".into();
        for row in [transfer, foreign, asset, linked] {
            assert!(
                validate_funding_rows(
                    vec![row],
                    &Expected::new(),
                    "BTCUSDT",
                    &changes(),
                    B - 10_000,
                    B + 10_000
                )
                .is_err()
            );
        }
        assert!(
            validate_funding_rows(
                (1..=1000).map(|i| wire(i, B, "0")).collect(),
                &Expected::new(),
                "BTCUSDT",
                &changes(),
                B - 10_000,
                B + 10_000
            )
            .is_err()
        );
    }

    #[test]
    fn funding_requires_trade_income_match_and_supports_short_exposure() {
        let changes = [ExposureChange {
            time: B - 5000,
            quantity: dec!(-0.0013),
        }];
        let mut expected = Expected::new();
        expected.insert((9, IncomeKind::Commission), dec!(-0.1));
        let mut fee = wire(3, B - 5000, "-0.1");
        fee.income_type = "COMMISSION".into();
        fee.trade_id = "9".into();
        assert!(
            validate_funding_rows(
                vec![wire(1, B, "0.03")],
                &expected,
                "BTCUSDT",
                &changes,
                B - 10_000,
                B + 10_000
            )
            .is_err()
        );
        let (trade, funding) = validate_funding_rows(
            vec![wire(1, B, "0.03"), fee],
            &expected,
            "BTCUSDT",
            &changes,
            B - 10_000,
            B + 10_000,
        )
        .unwrap();
        assert_eq!(trade.len(), 1);
        assert_eq!(funding[0].signed_position, dec!(-0.0013));
    }
}
