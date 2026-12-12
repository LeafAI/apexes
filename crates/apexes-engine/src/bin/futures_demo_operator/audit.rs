//! Explicit read-only authenticated recovery audit. The original local
//! owner/session is pinned before any exchange request. No finalization.
use super::{KEY, PlanConfirmation, RUNTIME_URL, SECRET, print, recovery, required};
use apexes_gateway_binance::futures_demo_account::{
    BinanceFuturesDemoAccount,
    recovery_audit::AuthenticatedRecoveryReport,
    recovery_flat::{FlatRecoveryReport, admit_flat_journal},
    recovery_history::RecoveryHistoryReport,
    recovery_income::{AuthenticatedIncomeReport, FundingRecoveryReport},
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

#[derive(Args)]
pub(super) struct RuntimeAuditArgs {
    #[command(flatten)]
    audit: AuditArgs,
    #[arg(long)]
    checkpoint_directory: std::path::PathBuf,
    #[arg(long)]
    checkpoint_sequence: u64,
    #[arg(long)]
    checkpoint_sha256: String,
}

pub(super) async fn run_v7_runtime(args: RuntimeAuditArgs) -> Result<u8, String> {
    use apexes_engine::futures_demo_v7_checkpoint::{CheckpointIdentity, load_latest};
    use sha2::{Digest, Sha256};
    let (selected, confirmed) = args.audit.selected.admit().await?;
    if !selected.summary.native_v7 {
        return Err("native V7 plan required".into());
    }
    let identity = CheckpointIdentity::new(
        selected.summary.owner_sha256.clone(),
        args.audit.confirm_epoch,
        args.audit.confirm_session_id,
        format!("{:x}", Sha256::digest(b"apexes-v7-runtime-policy-v1")),
    )
    .map_err(|e| e.to_string())?;
    let checkpoint = load_latest(
        &args.checkpoint_directory,
        args.checkpoint_sequence,
        &args.checkpoint_sha256,
        &identity,
    )
    .map_err(|e| e.to_string())?;
    let url = required(RUNTIME_URL)?;
    let mut guard = RecoveryAuditLock::acquire(&url, &selected.runtime_database, &selected.owner)
        .await
        .map_err(|e| e.to_string())?;
    verify_marker(
        guard.evidence(),
        args.audit.confirm_epoch,
        args.audit.confirm_session_id,
    )?;
    let local = checkpoint
        .record()
        .verify_oms_recovery(guard.evidence())
        .map_err(|e| e.to_string())?;
    let account = BinanceFuturesDemoAccount::new(required(KEY)?, required(SECRET)?)
        .map_err(|e| e.to_string())?;
    selected
        .verify_account(&account)
        .map_err(|e| e.to_string())?;
    let remote = account
        .audit_unresolved_v7_funding(
            &selected.policy,
            &selected.summary.configuration_sha256,
            &mut guard,
        )
        .await
        .map_err(|e| e.to_string())?;
    let funding_suffix = remote
        .funding
        .len()
        .checked_sub(guard.evidence().v7_funding.len())
        .ok_or("funding prefix missing")?;
    let fully_reconciled = !local.pending_order
        && remote.known.projection.missing_fill_count == 0
        && funding_suffix == 0
        && remote.reconciled_account.wallet_usdt == local.current_wallet_usdt
        && remote.reconciled_account.position_quantity == local.current_position;
    let bounded_history = if fully_reconciled {
        Some(
            account
                .verify_v7_runtime_history(&selected.policy, &mut guard, &remote)
                .await
                .map_err(|e| e.to_string())?,
        )
    } else {
        None
    };
    let evidence = v7_funding_report(
        recovery::selected_report(&selected, &confirmed, guard.evidence()),
        &remote,
    )?;
    guard.verify_unchanged().await.map_err(|e| e.to_string())?;
    print(json!({
        "action":"audit-v7-runtime","checkpoint_sequence":args.checkpoint_sequence,"checkpoint_sha256":args.checkpoint_sha256,
        "local":local,"authenticated":evidence,"remote_funding_suffix":funding_suffix,
        "bounded_current_account_reconciled":fully_reconciled,
        "bounded_history":bounded_history,
        "latest_checkpoint_verified":true,
        "resume_authorized":false,"automatic_restart_allowed":false,"owner_marker_changed":false
    }))?;
    Ok(if fully_reconciled { 0 } else { 3 })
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

fn income_report(local: Value, remote: &AuthenticatedIncomeReport) -> Result<Value, String> {
    let known = report(local, &remote.known)?;
    let income = &remote.income;
    if !remote.known.wallet_baseline_verified
        || income.commission_usdt != remote.known.projection.fees_usdt
        || income.realized_pnl_usdt != remote.known.projection.realized_pnl_usdt
    {
        return Err("income audit projection or authority mismatch".into());
    }
    let rows = income
        .rows
        .iter()
        .map(|row| {
            json!({
                "income_type": row.kind.as_str(),
                "transaction_id": row.transaction_id,
                "exchange_trade_id": row.trade_id,
                "amount_usdt": row.amount_usdt.to_string(),
                "time_ms": row.time_ms,
            })
        })
        .collect::<Vec<_>>();
    Ok(json!({
        "income_audit_report_version": "apexes-futures-demo-income-audit-v1",
        "action": "audit-recovery-income",
        "known_order_audit": known,
        "income_observation": {
            "start_ms": income.start_ms,
            "first_end_ms": income.first_end_ms,
            "second_end_ms": income.second_end_ms,
            "rows": rows,
            "commission_usdt": income.commission_usdt.to_string(),
            "realized_pnl_usdt": income.realized_pnl_usdt.to_string(),
        },
        "bounded_account_wide_income_observations_agree": true,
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

fn v7_funding_report(local: Value, remote: &FundingRecoveryReport) -> Result<Value, String> {
    let known = report(local, &remote.known)?;
    let account = &remote.reconciled_account;
    if account.wallet_usdt != remote.wallet_after_funding_usdt
        || account.position_quantity != remote.known.projection.signed_quantity
        || remote
            .known
            .expected_wallet_usdt
            .and_then(|w| w.checked_add(remote.funding_net_usdt))
            != Some(account.wallet_usdt)
        || remote.income.commission_usdt != remote.known.projection.fees_usdt
        || remote.income.realized_pnl_usdt != remote.known.projection.realized_pnl_usdt
    {
        return Err("V7 funding account or projection mismatch".into());
    }
    Ok(json!({
        "report_version": "apexes-v7-funding-recovery-v1",
        "action": "audit-v7-funding",
        "known_order_audit": known,
        "income_start_ms": remote.income.start_ms,
        "first_end_ms": remote.income.first_end_ms,
        "second_end_ms": remote.income.second_end_ms,
        "funding_payments": remote.funding,
        "funding_net_usdt": remote.funding_net_usdt.to_string(),
        "wallet_after_funding_usdt": account.wallet_usdt.to_string(),
        "signed_position": account.position_quantity.to_string(),
        "available_usdt": account.available_usdt.to_string(),
        "isolated_wallet_usdt": account.isolated_wallet.to_string(),
        "bounded_funding_wallet_reconciled": true,
        "complete_exchange_history_verified": false,
        "exchange_equity_verified": false,
        "uncommitted_suffix_written": false,
        "owner_marker_changed": false,
        "resume_authorized": false,
        "strategy_execution_enabled": false,
        "automatic_restart_allowed": false,
    }))
}

pub(super) fn history_report(
    local: Value,
    remote: &RecoveryHistoryReport,
) -> Result<Value, String> {
    let income = income_report(local, &remote.income)?;
    if remote.start_ms != remote.income.income.start_ms
        || remote.first_end_ms < remote.income.income.second_end_ms
        || remote.second_end_ms < remote.first_end_ms
        || remote.orders.len() != remote.income.known.orders.len()
    {
        return Err("history receipt identity mismatch".into());
    }
    let orders = remote
        .orders
        .iter()
        .map(|order| {
            json!({
                "client_order_id": order.order_id.0,
                "exchange_order_id": order.exchange_order_id,
                "status": format!("{:?}", order.status),
                "executed_quantity": order.executed_quantity.to_string(),
                "created_at_ms": order.created_ms,
                "updated_at_ms": order.updated_ms,
                "exchange_trade_ids": order.trade_ids,
            })
        })
        .collect::<Vec<_>>();
    Ok(json!({
        "history_audit_report_version": "apexes-futures-demo-history-audit-v1",
        "action": "audit-recovery-history",
        "income_audit": income,
        "order_history_observation": {
            "start_ms": remote.start_ms,
            "first_end_ms": remote.first_end_ms,
            "second_end_ms": remote.second_end_ms,
            "orders": orders,
            "regular_orders_account_wide_requested": true,
            "trade_and_conditional_history_selected_symbol_only": true,
            "income_rechecked_at_both_history_bounds": true,
        },
        "bounded_order_history_observations_agree": true,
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

pub(super) fn flat_report(local: Value, remote: &FlatRecoveryReport) -> Result<Value, String> {
    let first = history_report(local.clone(), &remote.first)?;
    let repeat = history_report(local.clone(), &remote.repeat)?;
    let mut stable_first = first.clone();
    let mut stable_repeat = repeat.clone();
    for path in [
        "/income_audit/income_observation",
        "/order_history_observation",
    ] {
        for candidate in [&mut stable_first, &mut stable_repeat] {
            let object = candidate
                .pointer_mut(path)
                .and_then(Value::as_object_mut)
                .ok_or("flat history observation missing")?;
            object.remove("first_end_ms");
            object.remove("second_end_ms");
        }
    }
    if stable_first != stable_repeat
        || remote.repeat.income.income.first_end_ms <= remote.first.second_end_ms
        || remote.final_account != remote.repeat.income.known.observed_account
    {
        return Err("flat recovery exact repeated observation differs".into());
    }
    Ok(json!({
        "flat_audit_version": "apexes-futures-demo-paired-flat-audit-v1",
        "action": "audit-recovery-flat",
        "local_snapshot": local,
        "first_history_audit": first,
        "repeat_history_audit": repeat,
        "final_account": {
            "wallet_usdt": remote.final_account.wallet_usdt.to_string(),
            "available_usdt": remote.final_account.available_usdt.to_string(),
            "position_quantity": remote.final_account.position_quantity.to_string(),
            "isolated_wallet": remote.final_account.isolated_wallet.to_string(),
        },
        "same_guard_repeated_flat_history_observed": true,
        "original_owner_inspection_required": true,
        "complete_exchange_history_verified": false,
        "atomic_exchange_snapshot_verified": false,
        "all_symbol_conditional_history_verified": false,
        "exclusive_account_use_verified": false,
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

#[derive(Clone, Copy)]
pub(super) enum Scope {
    Known,
    Income,
    V7Funding,
    History,
    Flat,
}

pub(super) async fn run(args: AuditArgs, scope: Scope) -> Result<u8, String> {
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
    if matches!(scope, Scope::Flat) {
        admit_flat_journal(guard.evidence()).map_err(|e| e.to_string())?;
    }
    let account = BinanceFuturesDemoAccount::new(required(KEY)?, required(SECRET)?)
        .map_err(|e| e.to_string())?;
    selected
        .verify_account(&account)
        .map_err(|e| e.to_string())?;
    let local = recovery::selected_report(&selected, &confirmed, guard.evidence());
    let output = match scope {
        Scope::Flat => {
            let remote = account
                .audit_unresolved_flat(
                    &selected.policy,
                    &selected.summary.configuration_sha256,
                    &mut guard,
                )
                .await
                .map_err(|e| e.to_string())?;
            flat_report(local, &remote)?
        }
        Scope::History => {
            let remote = account
                .audit_unresolved_history(
                    &selected.policy,
                    &selected.summary.configuration_sha256,
                    &mut guard,
                )
                .await
                .map_err(|e| e.to_string())?;
            history_report(local, &remote)?
        }
        Scope::V7Funding => {
            let remote = account
                .audit_unresolved_v7_funding(
                    &selected.policy,
                    &selected.summary.configuration_sha256,
                    &mut guard,
                )
                .await
                .map_err(|e| e.to_string())?;
            v7_funding_report(local, &remote)?
        }
        Scope::Income => {
            let remote = account
                .audit_unresolved_income(
                    &selected.policy,
                    &selected.summary.configuration_sha256,
                    &mut guard,
                )
                .await
                .map_err(|e| e.to_string())?;
            income_report(local, &remote)?
        }
        Scope::Known => {
            let remote = account
                .audit_unresolved_recovery(
                    &selected.policy,
                    &selected.summary.configuration_sha256,
                    &mut guard,
                )
                .await
                .map_err(|e| e.to_string())?;
            report(local, &remote)?
        }
    };
    verify_marker(
        guard.evidence(),
        args.confirm_epoch,
        args.confirm_session_id,
    )?;
    if matches!(scope, Scope::Flat) {
        // The offline verifier deliberately caps the complete outer artifact.
        if super::report_text(&output)?.len() > 256 * 1024 {
            return Err("paired flat audit exceeds private receipt size bound".into());
        }
    }
    print(output)?;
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
            v7_funding: Vec::new(),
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
    fn income_report_never_promotes_bounded_observations_into_authority() {
        use apexes_gateway_binance::futures_demo_account::recovery_income::{
            IncomeKind, RecoveryIncomeEvidence, RecoveryIncomeRow,
        };
        let session = Uuid::new_v4();
        let mut audit = AuthenticatedIncomeReport {
            known: remote(session),
            income: RecoveryIncomeEvidence {
                start_ms: 1_800_000_000_000,
                first_end_ms: 1_800_000_000_100,
                second_end_ms: 1_800_000_000_200,
                rows: vec![RecoveryIncomeRow {
                    kind: IncomeKind::Commission,
                    transaction_id: 1,
                    trade_id: 2,
                    amount_usdt: Decimal::new(-4, 2),
                    time_ms: 1_800_000_000_010,
                }],
                commission_usdt: Decimal::new(4, 2),
                realized_pnl_usdt: Decimal::new(-25, 3),
            },
        };
        let local = json!({"epoch":7,"session_id":session});
        let result = income_report(local.clone(), &audit).unwrap();
        assert_eq!(
            result["income_observation"]["rows"][0]["income_type"],
            "COMMISSION"
        );
        assert_eq!(
            result["income_observation"]["rows"][0]["amount_usdt"],
            "-0.04"
        );
        assert_eq!(result["known_order_audit"]["local_snapshot"], local);
        assert_eq!(
            result["bounded_account_wide_income_observations_agree"],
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
            assert_eq!(result["known_order_audit"][field], false, "{field}");
        }
        audit.known.wallet_baseline_verified = false;
        assert!(income_report(local.clone(), &audit).is_err());
        audit.known.wallet_baseline_verified = true;
        audit.income.commission_usdt = Decimal::ZERO;
        assert!(income_report(local, &audit).is_err());
    }

    #[test]
    fn history_receipt_retains_window_and_never_grants_recovery_authority() {
        use apexes_gateway_binance::futures_demo_account::recovery_income::RecoveryIncomeEvidence;
        let session = Uuid::new_v4();
        let mut audit = RecoveryHistoryReport {
            income: AuthenticatedIncomeReport {
                known: remote(session),
                income: RecoveryIncomeEvidence {
                    start_ms: 1_800_000_000_000,
                    first_end_ms: 1_800_000_000_100,
                    second_end_ms: 1_800_000_000_200,
                    rows: vec![],
                    commission_usdt: Decimal::new(4, 2),
                    realized_pnl_usdt: Decimal::new(-25, 3),
                },
            },
            start_ms: 1_800_000_000_000,
            first_end_ms: 1_800_000_000_300,
            second_end_ms: 1_800_000_000_400,
            orders: vec![],
        };
        let local = json!({"epoch":7,"session_id":session});
        let result = history_report(local.clone(), &audit).unwrap();
        assert_eq!(
            result["order_history_observation"]["second_end_ms"],
            audit.second_end_ms
        );
        assert_eq!(
            result["order_history_observation"]["regular_orders_account_wide_requested"],
            true
        );
        assert_eq!(
            result["order_history_observation"]["trade_and_conditional_history_selected_symbol_only"],
            true
        );
        assert_eq!(
            result["order_history_observation"]["income_rechecked_at_both_history_bounds"],
            true
        );
        assert_eq!(
            result["income_audit"]["known_order_audit"]["local_snapshot"],
            local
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
        audit.second_end_ms = audit.first_end_ms - 1;
        assert!(history_report(local, &audit).is_err());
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
