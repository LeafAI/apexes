//! Fresh repeated bounded history for a flat, terminal, unresolved journal.
//! No lease claim, owner mutation, exchange write, or release authorization.
use super::{
    BinanceFuturesDemoAccount, DemoStartupPolicy,
    recovery_audit::RecoveryAuditError,
    recovery_history::{RecoveryHistoryError, RecoveryHistoryReport},
    settled::DemoSettledAccount,
};
use apexes_core::OrderStatus;
use apexes_oms::{
    SubmissionState,
    futures_demo_ownership::recovery::{RecoveryAuditLock, RecoveryEvidence, RecoveryPhase},
};
use rust_decimal::Decimal;
use std::time::Duration;

const DEADLINE: Duration = Duration::from_secs(510);

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum FlatRecoveryError {
    #[error(
        "flat recovery requires the original unresolved terminal journal and fully available startup wallet"
    )]
    Admission,
    #[error(
        "flat recovery history does not match the complete durable journal and fully available wallet"
    )]
    Projection,
    #[error("flat recovery repeated observations changed or their endpoints overlap")]
    Changed,
    #[error("flat recovery original durable marker or journal changed")]
    Durable,
    #[error("flat recovery bounded history refused: {0}")]
    History(#[from] RecoveryHistoryError),
    #[error("flat recovery final settled account refused: {0}")]
    Settled(#[from] RecoveryAuditError),
    #[error("flat recovery timed out")]
    Timeout,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlatRecoveryReport {
    pub first: RecoveryHistoryReport,
    pub repeat: RecoveryHistoryReport,
    pub final_account: DemoSettledAccount,
}

pub fn admit_flat_journal(local: &RecoveryEvidence) -> Result<(), FlatRecoveryError> {
    let baseline = local
        .startup_baseline
        .as_ref()
        .ok_or(FlatRecoveryError::Admission)?;
    if local.phase != RecoveryPhase::ExecutionUnresolved
        || local.epoch <= 0
        || local.session_id.is_none_or(|session| session.is_nil())
        || baseline.epoch != local.epoch
        || Some(baseline.session_id) != local.session_id
        || baseline.observed_at_ms <= 0
        || baseline.wallet_usdt < Decimal::ZERO
        || baseline.wallet_usdt != baseline.available_usdt
        || local.pending_order.is_some()
        || local.signed_quantity != Decimal::ZERO
        || local.fees_usdt < Decimal::ZERO
        || local.orders.len() > 20
        || local
            .orders
            .iter()
            .map(|order| order.fills.len())
            .sum::<usize>()
            >= 1000
        || local.orders.iter().any(|order| {
            !matches!(
                order.order.status,
                OrderStatus::Filled | OrderStatus::Cancelled
            ) || order.submission != SubmissionState::Accepted
                || order.order.exchange_order_id.is_none()
        })
    {
        return Err(FlatRecoveryError::Admission);
    }
    Ok(())
}

fn flat_wallet(account: &DemoSettledAccount, expected: Decimal) -> bool {
    expected >= Decimal::ZERO
        && account.wallet_usdt == expected
        && account.available_usdt == expected
        && account.position_quantity == Decimal::ZERO
        && account.isolated_wallet == Decimal::ZERO
}

fn admit_history(
    local: &RecoveryEvidence,
    history: &RecoveryHistoryReport,
) -> Result<(), FlatRecoveryError> {
    admit_flat_journal(local)?;
    let baseline = local
        .startup_baseline
        .as_ref()
        .ok_or(FlatRecoveryError::Admission)?;
    let expected = baseline
        .wallet_usdt
        .checked_add(local.realized_pnl_usdt)
        .and_then(|value| value.checked_sub(local.fees_usdt))
        .ok_or(FlatRecoveryError::Projection)?;
    let known = &history.income.known;
    let income = &history.income.income;
    if known.epoch != local.epoch
        || Some(known.session_id) != local.session_id
        || known.pending_client_order.is_some()
        || known.resume_authorized
        || !known.wallet_baseline_verified
        || known.expected_wallet_usdt != Some(expected)
        || !flat_wallet(&known.observed_account, expected)
        || known.projection.signed_quantity != local.signed_quantity
        || known.projection.realized_pnl_usdt != local.realized_pnl_usdt
        || known.projection.fees_usdt != local.fees_usdt
        || known.projection.missing_fill_count != 0
        || income.realized_pnl_usdt != local.realized_pnl_usdt
        || income.commission_usdt != local.fees_usdt
        || income.start_ms != baseline.observed_at_ms
        || history.start_ms != income.start_ms
        || income.first_end_ms < income.start_ms
        || income.second_end_ms < income.first_end_ms
        || history.first_end_ms < income.second_end_ms
        || history.second_end_ms < history.first_end_ms
        || known.orders.len() != local.orders.len()
        || history.orders.len() != local.orders.len()
    {
        return Err(FlatRecoveryError::Projection);
    }
    for ((durable, remote), observed) in local.orders.iter().zip(&known.orders).zip(&history.orders)
    {
        let order = &durable.order;
        if order.id != remote.order_id
            || order.id != observed.order_id
            || order.exchange_order_id.as_deref() != Some(remote.exchange_id.to_string().as_str())
            || remote.exchange_id != observed.exchange_order_id
            || order.status != remote.status
            || remote.status != observed.status
            || order.filled_quantity != remote.executed_quantity
            || remote.executed_quantity != observed.executed_quantity
            || remote.update_time_ms != observed.updated_ms
            || !remote.new_trades.is_empty()
            || !durable
                .fills
                .iter()
                .map(|fill| fill.exchange_trade_id)
                .eq(observed.trade_ids.iter().copied())
        {
            return Err(FlatRecoveryError::Projection);
        }
    }
    Ok(())
}

fn admit_pair(
    local: &RecoveryEvidence,
    first: &RecoveryHistoryReport,
    repeat: &RecoveryHistoryReport,
) -> Result<(), FlatRecoveryError> {
    admit_history(local, first)?;
    admit_history(local, repeat)?;
    if repeat.income.income.first_end_ms <= first.second_end_ms {
        return Err(FlatRecoveryError::Changed);
    }
    let mut stable = repeat.clone();
    stable.first_end_ms = first.first_end_ms;
    stable.second_end_ms = first.second_end_ms;
    stable.income.income.first_end_ms = first.income.income.first_end_ms;
    stable.income.income.second_end_ms = first.income.income.second_end_ms;
    if &stable != first {
        return Err(FlatRecoveryError::Changed);
    }
    Ok(())
}

impl BinanceFuturesDemoAccount {
    /// Two fresh full history observations under the same original read-only
    /// guard, followed by a final settled account observation. The result
    /// remains scoped to bounded ordinary history and selected-symbol trades
    /// and conditional history. It does not qualify owner release.
    pub async fn audit_unresolved_flat(
        &self,
        policy: &DemoStartupPolicy,
        configuration_sha256: &str,
        guard: &mut RecoveryAuditLock,
    ) -> Result<FlatRecoveryReport, FlatRecoveryError> {
        admit_flat_journal(guard.evidence())?;
        tokio::time::timeout(DEADLINE, async {
            let first = self
                .audit_unresolved_history(policy, configuration_sha256, guard)
                .await?;
            admit_history(guard.evidence(), &first)?;
            guard
                .verify_unchanged()
                .await
                .map_err(|_| FlatRecoveryError::Durable)?;
            let repeat = self
                .audit_unresolved_history(policy, configuration_sha256, guard)
                .await?;
            admit_pair(guard.evidence(), &first, &repeat)?;
            let (final_account, _, _) = self.recovery_sample(policy, Decimal::ZERO).await?;
            if !flat_wallet(
                &final_account,
                repeat.income.known.observed_account.wallet_usdt,
            ) {
                return Err(FlatRecoveryError::Changed);
            }
            guard
                .verify_unchanged()
                .await
                .map_err(|_| FlatRecoveryError::Durable)?;
            Ok(FlatRecoveryReport {
                first,
                repeat,
                final_account,
            })
        })
        .await
        .map_err(|_| FlatRecoveryError::Timeout)?
    }
}

#[cfg(test)]
mod tests {
    use super::super::{
        recovery_audit::{AuthenticatedRecoveryReport, RecoveryTradeProjection},
        recovery_income::{AuthenticatedIncomeReport, RecoveryIncomeEvidence},
    };
    use super::*;
    use apexes_oms::futures_demo_ownership::baseline::StartupBaseline;
    use uuid::Uuid;

    fn fixture() -> (
        RecoveryEvidence,
        RecoveryHistoryReport,
        RecoveryHistoryReport,
    ) {
        let session = Uuid::new_v4();
        let wallet = Decimal::from(250);
        let local = RecoveryEvidence {
            phase: RecoveryPhase::ExecutionUnresolved,
            epoch: 7,
            session_id: Some(session),
            startup_baseline: Some(StartupBaseline {
                owner_sha256: "a".repeat(64),
                epoch: 7,
                session_id: session,
                wallet_usdt: wallet,
                available_usdt: wallet,
                observed_at_ms: 1000,
            }),
            orders: vec![],
            pending_order: None,
            signed_quantity: Decimal::ZERO,
            realized_pnl_usdt: Decimal::ZERO,
            fees_usdt: Decimal::ZERO,
        };
        let first = RecoveryHistoryReport {
            income: AuthenticatedIncomeReport {
                known: AuthenticatedRecoveryReport {
                    epoch: 7,
                    session_id: session,
                    orders: vec![],
                    projection: RecoveryTradeProjection {
                        signed_quantity: Decimal::ZERO,
                        realized_pnl_usdt: Decimal::ZERO,
                        fees_usdt: Decimal::ZERO,
                        missing_fill_count: 0,
                    },
                    observed_account: DemoSettledAccount {
                        wallet_usdt: wallet,
                        available_usdt: wallet,
                        position_quantity: Decimal::ZERO,
                        isolated_wallet: Decimal::ZERO,
                    },
                    pending_client_order: None,
                    wallet_baseline_verified: true,
                    expected_wallet_usdt: Some(wallet),
                    resume_authorized: false,
                },
                income: RecoveryIncomeEvidence {
                    start_ms: 1000,
                    first_end_ms: 2000,
                    second_end_ms: 3000,
                    rows: vec![],
                    commission_usdt: Decimal::ZERO,
                    realized_pnl_usdt: Decimal::ZERO,
                },
            },
            start_ms: 1000,
            first_end_ms: 4000,
            second_end_ms: 5000,
            orders: vec![],
        };
        let mut repeat = first.clone();
        repeat.income.income.first_end_ms = 6000;
        repeat.income.income.second_end_ms = 7000;
        repeat.first_end_ms = 8000;
        repeat.second_end_ms = 9000;
        (local, first, repeat)
    }

    #[test]
    fn empty_flat_original_journal_is_only_candidate() {
        let (local, first, repeat) = fixture();
        assert_eq!(admit_pair(&local, &first, &repeat), Ok(()));
        assert_eq!(local.phase, RecoveryPhase::ExecutionUnresolved);
    }

    #[test]
    fn refuses_original_phase_marker_pending_inventory_or_unavailable_wallet() {
        let (local, _, _) = fixture();
        for change in 0..9 {
            let mut bad = local.clone();
            match change {
                0 => bad.phase = RecoveryPhase::Idle,
                1 => bad.epoch += 1,
                2 => bad.session_id = None,
                3 => bad.pending_order = Some(apexes_core::OrderId(Uuid::new_v4())),
                4 => bad.signed_quantity = Decimal::ONE,
                5 => bad.startup_baseline = None,
                6 => bad.startup_baseline.as_mut().unwrap().available_usdt = Decimal::ONE,
                7 => bad.startup_baseline.as_mut().unwrap().observed_at_ms = 0,
                8 => bad.fees_usdt = -Decimal::ONE,
                _ => unreachable!(),
            }
            assert_eq!(admit_flat_journal(&bad), Err(FlatRecoveryError::Admission));
        }
    }

    #[test]
    fn refuses_projection_and_authority_drift() {
        let (local, first, repeat) = fixture();
        for change in 0..11 {
            let mut bad = repeat.clone();
            let known = &mut bad.income.known;
            match change {
                0 => known.epoch += 1,
                1 => known.session_id = Uuid::new_v4(),
                2 => known.resume_authorized = true,
                3 => known.wallet_baseline_verified = false,
                4 => known.expected_wallet_usdt = None,
                5 => known.observed_account.available_usdt = Decimal::ONE,
                6 => known.observed_account.isolated_wallet = Decimal::ONE,
                7 => known.observed_account.position_quantity = Decimal::ONE,
                8 => known.projection.missing_fill_count = 1,
                9 => known.projection.fees_usdt = Decimal::ONE,
                10 => bad.income.income.commission_usdt = Decimal::ONE,
                _ => unreachable!(),
            }
            assert_eq!(
                admit_pair(&local, &first, &bad),
                Err(FlatRecoveryError::Projection)
            );
        }
    }

    #[test]
    fn repeat_must_follow_first_complete_history() {
        let (local, first, mut repeat) = fixture();
        assert_eq!(
            admit_pair(&local, &first, &first),
            Err(FlatRecoveryError::Changed)
        );
        repeat.income.income.first_end_ms = first.second_end_ms;
        assert_eq!(
            admit_pair(&local, &first, &repeat),
            Err(FlatRecoveryError::Changed)
        );
    }

    #[test]
    fn final_account_requires_full_wallet_and_zero_inventory() {
        let (_, first, _) = fixture();
        let original = first.income.known.observed_account;
        assert!(flat_wallet(&original, original.wallet_usdt));
        let mut bad = original.clone();
        bad.available_usdt -= Decimal::ONE;
        assert!(!flat_wallet(&bad, original.wallet_usdt));
        bad = original.clone();
        bad.wallet_usdt += Decimal::ONE;
        assert!(!flat_wallet(&bad, original.wallet_usdt));
    }

    #[test]
    fn terminal_cancelled_order_requires_exact_remote_identity_and_no_suffix() {
        use super::super::{reconciliation::DemoReconciledOrder, recovery_history::HistoryOrder};
        use apexes_core::{AssetClass, MarginMode, Order, OrderId, OrderType, Side, Venue};
        use apexes_oms::store::futures_demo_order_evidence::FuturesDemoOrderEvidence;

        let (mut local, mut first, mut repeat) = fixture();
        let id = OrderId(Uuid::new_v4());
        let at = chrono::DateTime::from_timestamp_millis(1100).unwrap();
        local.orders.push(FuturesDemoOrderEvidence {
            order: Order {
                id,
                exchange_order_id: Some("42".into()),
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                asset_class: AssetClass::Perpetual,
                side: Side::Buy,
                order_type: OrderType::Market,
                quantity: Decimal::ONE,
                price: None,
                stop_price: None,
                leverage: Some(Decimal::from(2)),
                margin_mode: Some(MarginMode::Isolated),
                reduce_only: false,
                filled_quantity: Decimal::ZERO,
                status: OrderStatus::Cancelled,
                created_at: at,
                updated_at: at,
            },
            submission: SubmissionState::Accepted,
            fills: vec![],
        });
        for history in [&mut first, &mut repeat] {
            history.income.known.orders.push(DemoReconciledOrder {
                order_id: id,
                exchange_id: 42,
                status: OrderStatus::Cancelled,
                executed_quantity: Decimal::ZERO,
                new_trades: vec![],
                update_time_ms: 1100,
            });
            history.orders.push(HistoryOrder {
                order_id: id,
                exchange_order_id: 42,
                status: OrderStatus::Cancelled,
                executed_quantity: Decimal::ZERO,
                created_ms: 1100,
                updated_ms: 1100,
                trade_ids: vec![],
            });
        }
        assert_eq!(admit_pair(&local, &first, &repeat), Ok(()));
        for change in 0..6 {
            let mut bad = repeat.clone();
            match change {
                0 => bad.orders[0].exchange_order_id = 43,
                1 => bad.orders[0].trade_ids.push(55),
                2 => bad.income.known.orders[0].exchange_id = 43,
                3 => bad.income.known.orders[0].status = OrderStatus::Filled,
                4 => bad.orders[0].executed_quantity = Decimal::ONE,
                5 => bad.orders[0].updated_ms += 1,
                _ => unreachable!(),
            }
            assert_eq!(
                admit_pair(&local, &first, &bad),
                Err(FlatRecoveryError::Projection)
            );
        }
        // A coherent but changed remote observation is also refused.
        repeat.orders[0].updated_ms += 1;
        repeat.income.known.orders[0].update_time_ms += 1;
        assert_eq!(
            admit_pair(&local, &first, &repeat),
            Err(FlatRecoveryError::Changed)
        );
    }
}
