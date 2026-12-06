//! Explicit read-only authenticated recovery audit. The original local
//! owner/session is pinned before any exchange request. No finalization.
use super::{KEY, PlanConfirmation, RUNTIME_URL, SECRET, print, recovery, required};
use apexes_gateway_binance::futures_demo_account::{
    BinanceFuturesDemoAccount, recovery_audit::AuthenticatedRecoveryReport,
};
use apexes_oms::futures_demo_ownership::recovery::{
    RecoveryAuditLock, RecoveryEvidence, RecoveryPhase,
};
use clap::Args;
use serde_json::{Value, json};
use uuid::Uuid;

#[derive(Args)]
pub(super) struct AuditArgs {
    #[command(flatten)]
    selected: PlanConfirmation,
    /// Original unresolved epoch from independently retained local inspection.
    #[arg(long)]
    confirm_epoch: i64,
    /// Original unresolved session UUID from independently retained inspection.
    #[arg(long)]
    confirm_session_id: Uuid,
}

fn verify_marker(evidence: &RecoveryEvidence, epoch: i64, session: Uuid) -> Result<(), String> {
    if epoch <= 0
        || session.is_nil()
        || evidence.phase != RecoveryPhase::ExecutionUnresolved
        || evidence.epoch != epoch
        || evidence.session_id != Some(session)
    {
        return Err("original unresolved epoch/session confirmation differs".into());
    }
    Ok(())
}

fn report(local: Value, remote: &AuthenticatedRecoveryReport) -> Result<Value, String> {
    if remote.resume_authorized
        || local["epoch"] != remote.epoch
        || local["session_id"] != json!(remote.session_id)
    {
        return Err("authenticated audit identity or authority mismatch".into());
    }
    let orders = remote
        .orders
        .iter()
        .map(|order| {
            let suffix = order
                .new_trades
                .iter()
                .map(|trade| {
                    json!({
                        "exchange_trade_id": trade.trade_id,
                        "quantity": trade.quantity.to_string(),
                        "price": trade.price.to_string(),
                        "fee_usdt": trade.fee.to_string(),
                        "realized_pnl_usdt": trade.realized_pnl.to_string(),
                        "filled_at_ms": trade.time_ms,
                    })
                })
                .collect::<Vec<_>>();
            json!({
                "client_order_id": order.order_id.0,
                "exchange_order_id": order.exchange_id,
                "status": format!("{:?}", order.status),
                "executed_quantity": order.executed_quantity.to_string(),
                "updated_at_ms": order.update_time_ms,
                "uncommitted_suffix": suffix,
            })
        })
        .collect::<Vec<_>>();
    Ok(json!({
        "audit_report_version": "apexes-futures-demo-authenticated-recovery-v1",
        "action": "audit-recovery",
        "local_snapshot": local,
        "epoch": remote.epoch,
        "session_id": remote.session_id,
        "remote_known_orders": orders,
        "pending_client_order": remote.pending_client_order.map(|id| id.0),
        "remote_projection": {
            "signed_quantity": remote.projection.signed_quantity.to_string(),
            "realized_pnl_usdt": remote.projection.realized_pnl_usdt.to_string(),
            "fees_usdt": remote.projection.fees_usdt.to_string(),
            "uncommitted_fill_count": remote.projection.missing_fill_count,
        },
        "observed_account": {
            "wallet_usdt": remote.observed_account.wallet_usdt.to_string(),
            "available_usdt": remote.observed_account.available_usdt.to_string(),
            "position_quantity": remote.observed_account.position_quantity.to_string(),
            "isolated_wallet": remote.observed_account.isolated_wallet.to_string(),
        },
        "wallet_baseline_arithmetic_agrees": remote.wallet_baseline_verified,
        "expected_wallet_usdt": remote.expected_wallet_usdt.map(|p| p.to_string()),
        "authenticated_known_order_and_account_audit_completed": true,
        "complete_exchange_history_verified": false,
        "atomic_exchange_snapshot_verified": false,
        "uncommitted_suffix_written": false,
        "owner_marker_changed": false,
        "ownership_reserved": false,
        "strategy_execution_enabled": false,
        "authenticated_demo_qualification_claimed": false,
        "ownership_release_authorized": false,
        "resume_authorized": false,
        "automatic_restart_allowed": false,
    }))
}

pub(super) async fn run(args: AuditArgs) -> Result<u8, String> {
    if args.confirm_epoch <= 0 || args.confirm_session_id.is_nil() {
        return Err("explicit positive original epoch and nonnil session required".into());
    }
    let (selected, confirmed) = args.selected.admit().await?;
    let url = required(RUNTIME_URL)?;
    // Acquire the existing read-only guard; a different phase, owner or
    // active lease refuses before reading exchange credentials.
    let mut guard = RecoveryAuditLock::acquire(&url, &selected.runtime_database, &selected.owner)
        .await
        .map_err(|e| e.to_string())?;
    verify_marker(
        guard.evidence(),
        args.confirm_epoch,
        args.confirm_session_id,
    )?;
    let account = BinanceFuturesDemoAccount::new(required(KEY)?, required(SECRET)?)
        .map_err(|e| e.to_string())?;
    selected
        .verify_account(&account)
        .map_err(|e| e.to_string())?;
    let remote = account
        .audit_unresolved_recovery(
            &selected.policy,
            &selected.summary.configuration_sha256,
            &mut guard,
        )
        .await
        .map_err(|e| e.to_string())?;
    verify_marker(
        guard.evidence(),
        args.confirm_epoch,
        args.confirm_session_id,
    )?;
    let local = recovery::selected_report(&selected, &confirmed, guard.evidence());
    print(report(local, &remote)?)?;
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_gateway_binance::futures_demo_account::{
        recovery_audit::RecoveryTradeProjection, settled::DemoSettledAccount,
    };
    use rust_decimal::Decimal;

    fn evidence(phase: RecoveryPhase, session: Option<Uuid>) -> RecoveryEvidence {
        RecoveryEvidence {
            phase,
            startup_baseline: None,
            epoch: 7,
            session_id: session,
            orders: vec![],
            signed_quantity: Decimal::ZERO,
            realized_pnl_usdt: Decimal::ZERO,
            fees_usdt: Decimal::ZERO,
            pending_order: None,
        }
    }

    #[test]
    fn only_exact_original_unresolved_marker_is_admitted() {
        let session = Uuid::new_v4();
        let unresolved = evidence(RecoveryPhase::ExecutionUnresolved, Some(session));
        assert!(verify_marker(&unresolved, 7, session).is_ok());
        for (epoch, id) in [
            (0, session),
            (6, session),
            (8, session),
            (7, Uuid::nil()),
            (7, Uuid::new_v4()),
        ] {
            assert!(verify_marker(&unresolved, epoch, id).is_err());
        }
        for phase in [RecoveryPhase::Idle, RecoveryPhase::Observing] {
            assert!(verify_marker(&evidence(phase, Some(session)), 7, session).is_err());
        }
        assert!(
            verify_marker(
                &evidence(RecoveryPhase::ExecutionUnresolved, None),
                7,
                session
            )
            .is_err()
        );
    }

    fn remote(session: Uuid) -> AuthenticatedRecoveryReport {
        AuthenticatedRecoveryReport {
            epoch: 7,
            session_id: session,
            orders: vec![],
            projection: RecoveryTradeProjection {
                signed_quantity: Decimal::new(-1, 2),
                realized_pnl_usdt: Decimal::new(-25, 3),
                fees_usdt: Decimal::new(4, 2),
                missing_fill_count: 0,
            },
            observed_account: DemoSettledAccount {
                wallet_usdt: Decimal::new(25025, 2),
                available_usdt: Decimal::new(200125, 3),
                isolated_wallet: Decimal::new(50, 0),
                position_quantity: Decimal::new(-1, 2),
            },
            pending_client_order: None,
            wallet_baseline_verified: true,
            expected_wallet_usdt: Some(Decimal::new(25025, 2)),
            resume_authorized: false,
        }
    }

    #[test]
    fn successful_audit_never_promotes_evidence_into_authority() {
        let session = Uuid::new_v4();
        let local = json!({"epoch":7,"session_id":session});
        let remote = remote(session);
        let result = report(local.clone(), &remote).unwrap();
        assert_eq!(result["local_snapshot"], local);
        assert_eq!(result["remote_projection"]["signed_quantity"], "-0.01");
        assert_eq!(result["remote_projection"]["realized_pnl_usdt"], "-0.025");
        assert_eq!(result["observed_account"]["wallet_usdt"], "250.25");
        assert_eq!(result["expected_wallet_usdt"], "250.25");
        assert_eq!(result["wallet_baseline_arithmetic_agrees"], true);
        assert_eq!(
            result["authenticated_known_order_and_account_audit_completed"],
            true
        );
        for field in [
            "complete_exchange_history_verified",
            "atomic_exchange_snapshot_verified",
            "uncommitted_suffix_written",
            "owner_marker_changed",
            "ownership_reserved",
            "strategy_execution_enabled",
            "authenticated_demo_qualification_claimed",
            "ownership_release_authorized",
            "resume_authorized",
            "automatic_restart_allowed",
        ] {
            assert_eq!(result[field], false, "{field}");
        }
    }

    #[test]
    fn remote_suffix_is_preserved_as_uncommitted_evidence() {
        use apexes_core::{OrderId, OrderStatus};
        use apexes_gateway_binance::futures_demo_account::reconciliation::{
            DemoReconciledOrder, DemoReconciledTrade,
        };
        let session = Uuid::new_v4();
        let id = OrderId(Uuid::new_v4());
        let mut remote = remote(session);
        remote.pending_client_order = Some(id);
        remote.projection.missing_fill_count = 1;
        remote.orders.push(DemoReconciledOrder {
            order_id: id,
            exchange_id: 42,
            status: OrderStatus::Filled,
            executed_quantity: Decimal::new(12, 3),
            update_time_ms: 1_800_000_000_001,
            new_trades: vec![DemoReconciledTrade {
                trade_id: 101,
                quantity: Decimal::new(12, 3),
                price: Decimal::new(500001, 1),
                fee: Decimal::new(3, 5),
                realized_pnl: Decimal::new(-123, 4),
                time_ms: 1_800_000_000_000,
            }],
        });
        let result = report(json!({"epoch":7,"session_id":session}), &remote).unwrap();
        let order = &result["remote_known_orders"][0];
        assert_eq!(order["client_order_id"], json!(id.0));
        assert_eq!(order["exchange_order_id"], 42);
        assert_eq!(order["status"], "Filled");
        assert_eq!(order["executed_quantity"], "0.012");
        assert_eq!(result["pending_client_order"], json!(id.0));
        assert_eq!(result["remote_projection"]["uncommitted_fill_count"], 1);
        assert_eq!(
            order["uncommitted_suffix"],
            json!([{
                "exchange_trade_id": 101,
                "quantity": "0.012",
                "price": "50000.1",
                "fee_usdt": "0.00003",
                "realized_pnl_usdt": "-0.0123",
                "filled_at_ms": 1_800_000_000_000i64,
            }])
        );
        assert_eq!(result["uncommitted_suffix_written"], false);
        assert_eq!(result["resume_authorized"], false);
    }

    #[test]
    fn report_refuses_foreign_epoch_session_or_resume_authority() {
        let session = Uuid::new_v4();
        let mut remote = remote(session);
        assert!(report(json!({"epoch":8,"session_id":session}), &remote).is_err());
        assert!(report(json!({"epoch":7,"session_id":Uuid::new_v4()}), &remote).is_err());
        remote.resume_authorized = true;
        assert!(report(json!({"epoch":7,"session_id":session}), &remote).is_err());
    }
}
