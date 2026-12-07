//! Explicit local archive operations and archive-backed read-only audit.
//! Migration access is never forwarded to the execution/runtime routes.
use super::{
    KEY, MIGRATION_URL, PlanConfirmation, SECRET, audit, digest, recovery, report_text, required,
    setup_identity,
};
use apexes_engine::futures_demo_plan::FuturesDemoPlan;
use apexes_gateway_binance::futures_demo_account::BinanceFuturesDemoAccount;
use apexes_oms::futures_demo_ownership::recovery::archive::{
    ArchiveReceipt, acquire_archived_audit, inspect_local_archive, preserve_local_archive,
};
use clap::Args;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::io::Write;
use uuid::Uuid;

#[derive(Args)]
pub(super) struct ArchiveArgs {
    #[command(flatten)]
    selected: PlanConfirmation,
    #[arg(long)]
    confirm_migration_db_sha256: String,
    #[arg(long)]
    confirm_epoch: i64,
    #[arg(long)]
    confirm_session_id: Uuid,
}

#[derive(Args)]
pub(super) struct PreserveArgs {
    #[command(flatten)]
    original: ArchiveArgs,
    #[arg(long)]
    confirm_archive_sha256: String,
    #[arg(long)]
    confirm_archive_write: String,
}

#[derive(Args)]
pub(super) struct ArchivedAuditArgs {
    #[command(flatten)]
    original: ArchiveArgs,
    #[arg(long)]
    confirm_archive_sha256: String,
    #[arg(long)]
    confirm_inspection_sha256: String,
}

impl ArchiveArgs {
    async fn admit(&self) -> Result<(FuturesDemoPlan, String, String), String> {
        if self.confirm_epoch <= 0
            || self.confirm_session_id.is_nil()
            || !digest(&self.confirm_migration_db_sha256)
        {
            return Err("explicit positive original epoch, nonnil session and migration database confirmation required".into());
        }
        let (selected, confirmed) = self.selected.admit().await?;
        if selected.migration_database.sha256() != self.confirm_migration_db_sha256 {
            return Err("migration database confirmation differs".into());
        }
        let url = required(MIGRATION_URL)?;
        Ok((selected, confirmed, url))
    }

    async fn inspect(
        &self,
        selected: &FuturesDemoPlan,
        url: &str,
    ) -> Result<ArchiveReceipt, String> {
        inspect_local_archive(
            url,
            &selected.migration_database,
            &selected.owner,
            self.confirm_epoch,
            self.confirm_session_id,
        )
        .await
        .map_err(|e| e.to_string())
    }
}

fn receipt(
    action: &str,
    selected: &FuturesDemoPlan,
    confirmed: &str,
    result: &ArchiveReceipt,
) -> Value {
    let c = &result.candidate;
    json!({
        "local_archive_version": "apexes-futures-demo-local-archive-receipt-v1",
        "action": action,
        "identity": setup_identity(selected, confirmed),
        "epoch": c.epoch, "session_id": c.session_id,
        "archive_sha256": c.snapshot_sha256,
        "archive_bytes": c.snapshot_bytes,
        "order_count": c.order_count,
        "fill_count": c.fill_count,
        "local_archive_readback_verified": result.local_archive_readback_verified,
        "original_owner_inspection_required": true,
        "complete_exchange_history_verified": false,
        "atomic_exchange_snapshot_verified": false,
        "owner_marker_changed": false,
        "active_journal_deleted": false,
        "ownership_reserved": false,
        "strategy_execution_enabled": false,
        "authenticated_demo_qualification_claimed": false,
        "ownership_release_authorized": false,
        "resume_authorized": false,
        "automatic_restart_allowed": false,
    })
}

fn emit(value: &Value) -> Result<u8, String> {
    let output = report_text(value)?;
    let mut stdout = std::io::stdout().lock();
    stdout
        .write_all(output.as_bytes())
        .and_then(|_| stdout.flush())
        .map_err(|_| {
            "archive receipt output unavailable; inspect original owner and archive".to_string()
        })?;
    Ok(0)
}

pub(super) async fn inspect(args: ArchiveArgs) -> Result<u8, String> {
    let (selected, confirmed, url) = args.admit().await?;
    let inspected = args.inspect(&selected, &url).await?;
    emit(&receipt(
        "inspect-local-archive",
        &selected,
        &confirmed,
        &inspected,
    ))
}

pub(super) async fn preserve(args: PreserveArgs) -> Result<u8, String> {
    if !digest(&args.confirm_archive_sha256) || args.confirm_archive_write != "preserve-local-only"
    {
        return Err("explicit archive digest and preserve-local-only confirmation required".into());
    }
    let (selected, confirmed, url) = args.original.admit().await?;
    let inspected = args.original.inspect(&selected, &url).await?;
    if inspected.local_archive_readback_verified
        || inspected.candidate.snapshot_sha256 != args.confirm_archive_sha256
    {
        return Err("independently selected original archive differs or already exists".into());
    }
    let result = preserve_local_archive(
        &url,
        &selected.migration_database,
        &selected.owner,
        &inspected.candidate,
    )
    .await
    .map_err(|e| e.to_string())?;
    emit(&receipt("preserve-local-archive", &selected, &confirmed, &result))
        .map_err(|_| "archive committed but receipt unavailable; inspect original owner and archive; never retry automatically".into())
}

pub(super) async fn audit(args: ArchivedAuditArgs) -> Result<u8, String> {
    if !digest(&args.confirm_archive_sha256) || !digest(&args.confirm_inspection_sha256) {
        return Err("explicit archive and original inspection digests required".into());
    }
    let (selected, confirmed, url) = args.original.admit().await?;
    let inspected = args.original.inspect(&selected, &url).await?;
    if !inspected.local_archive_readback_verified
        || inspected.candidate.snapshot_sha256 != args.confirm_archive_sha256
    {
        return Err("independently selected preserved archive differs or is absent".into());
    }
    let mut guard = acquire_archived_audit(
        &url,
        &selected.migration_database,
        &selected.owner,
        &inspected.candidate,
    )
    .await
    .map_err(|e| e.to_string())?;
    let local = recovery::selected_report(&selected, &confirmed, guard.evidence());
    let pin = format!("{:x}", Sha256::digest(report_text(&local)?.as_bytes()));
    if pin != args.confirm_inspection_sha256 {
        return Err("original runtime inspection digest differs".into());
    }
    // No credentials are read before the independently confirmed local
    // archive, original owner and runtime inspection have been matched.
    let account = BinanceFuturesDemoAccount::new(required(KEY)?, required(SECRET)?)
        .map_err(|e| e.to_string())?;
    selected
        .verify_account(&account)
        .map_err(|e| e.to_string())?;
    let remote = account
        .audit_unresolved_flat(
            &selected.policy,
            &selected.summary.configuration_sha256,
            &mut guard,
        )
        .await
        .map_err(|e| e.to_string())?;
    guard.verify_unchanged().await.map_err(|e| e.to_string())?;
    let paired = audit::flat_report(local, &remote)?;
    let value = json!({
        "archived_audit_version": "apexes-futures-demo-archived-flat-audit-v1",
        "action": "audit-archived-flat",
        "archive": receipt("inspect-local-archive", &selected, &confirmed, &inspected),
        "confirmed_inspection_sha256": pin,
        "paired_flat_audit": paired,
        "archive_and_live_journal_rechecked_under_same_guard": true,
        "original_owner_inspection_required": true,
        "complete_exchange_history_verified": false,
        "atomic_exchange_snapshot_verified": false,
        "all_symbol_conditional_history_verified": false,
        "exclusive_account_use_verified": false,
        "owner_marker_changed": false,
        "active_journal_deleted": false,
        "ownership_reserved": false,
        "strategy_execution_enabled": false,
        "authenticated_demo_qualification_claimed": false,
        "ownership_release_authorized": false,
        "resume_authorized": false,
        "automatic_restart_allowed": false,
    });
    if report_text(&value)?.len() > 256 * 1024 {
        return Err("archived flat audit exceeds private receipt size bound".into());
    }
    emit(&value)
}

use apexes_gateway_binance::futures_demo_account::recovery_flat::FlatFinalizationSelection;
use apexes_oms::futures_demo_ownership::recovery::archive::{
    ArchiveCandidate,
    finalize::{FinalizationLock, FinalizedArchiveEvidence, inspect_finalized_archive},
};

#[derive(Args)]
pub(super) struct FinalizedArgs {
    #[command(flatten)]
    original: ArchiveArgs,
    #[arg(long)]
    confirm_archive_sha256: String,
    #[arg(long)]
    confirm_archive_bytes: usize,
    #[arg(long)]
    confirm_order_count: usize,
    #[arg(long)]
    confirm_fill_count: usize,
}

impl FinalizedArgs {
    fn validate(&self) -> Result<(), String> {
        if !digest(&self.confirm_archive_sha256)
            || !(1..=2 * 1024 * 1024).contains(&self.confirm_archive_bytes)
            || self.confirm_order_count > 20
            || self.confirm_fill_count >= 1000
        {
            return Err(
                "explicit bounded archive digest, byte count and journal counts required".into(),
            );
        }
        Ok(())
    }
    fn candidate(&self, plan: &FuturesDemoPlan) -> ArchiveCandidate {
        ArchiveCandidate {
            owner_sha256: plan.owner.digest(),
            migration_database_sha256: plan.migration_database.sha256().into(),
            epoch: self.original.confirm_epoch,
            session_id: self.original.confirm_session_id,
            snapshot_sha256: self.confirm_archive_sha256.clone(),
            snapshot_bytes: self.confirm_archive_bytes,
            order_count: self.confirm_order_count,
            fill_count: self.confirm_fill_count,
        }
    }
}

#[derive(Args)]
pub(super) struct FinalizeArgs {
    #[command(flatten)]
    retained: FinalizedArgs,
    #[arg(long)]
    confirm_inspection_sha256: String,
    #[arg(long)]
    confirm_history_selection_sha256: String,
    #[arg(long)]
    confirm_history_not_before_ms: i64,
    #[arg(long)]
    confirm_dedicated_account: String,
    #[arg(long)]
    confirm_finalization_write: String,
}

fn finalized_receipt(
    plan: &FuturesDemoPlan,
    confirmed: &str,
    result: &FinalizedArchiveEvidence,
) -> Value {
    let candidate = &result.candidate;
    json!({
        "finalized_archive_version": "apexes-futures-demo-finalized-archive-v1",
        "action": "inspect-finalized-archive",
        "identity": setup_identity(plan, confirmed),
        "original_epoch": candidate.epoch,
        "original_session_id": candidate.session_id,
        "archive_sha256": candidate.snapshot_sha256,
        "archive_bytes": candidate.snapshot_bytes,
        "order_count": candidate.order_count,
        "fill_count": candidate.fill_count,
        "idle_epoch": result.idle_epoch,
        "archive_readback_verified": result.archive_readback_verified,
        "active_journal_empty": result.active_journal_empty,
        "startup_baseline_absent": result.startup_baseline_absent,
        "database_commit_independently_verified": false,
        "original_owner_inspection_required": true,
        "complete_exchange_history_verified": false,
        "atomic_exchange_snapshot_verified": false,
        "all_symbol_conditional_history_verified": false,
        "exclusive_account_use_verified": false,
        "ownership_reserved": false,
        "strategy_execution_enabled": false,
        "authenticated_demo_qualification_claimed": false,
        "ownership_release_authorized": false,
        "resume_authorized": result.resume_authorized,
        "automatic_restart_allowed": false,
    })
}

pub(super) async fn inspect_finalized(args: FinalizedArgs) -> Result<u8, String> {
    args.validate()?;
    let (plan, confirmed, url) = args.original.admit().await?;
    let candidate = args.candidate(&plan);
    let result = inspect_finalized_archive(&url, &plan.migration_database, &plan.owner, &candidate)
        .await
        .map_err(|e| e.to_string())?;
    emit(&finalized_receipt(&plan, &confirmed, &result))
}

fn verify_fresh_selection(
    args: &FinalizeArgs,
    local: &Value,
    fresh: &apexes_gateway_binance::futures_demo_account::recovery_flat::FlatRecoveryReport,
) -> Result<Value, String> {
    let paired = audit::flat_report(local.clone(), fresh)?;
    for key in ["first_history_audit", "repeat_history_audit"] {
        if super::reconcile::history_sha(&paired[key])? != args.confirm_history_selection_sha256 {
            return Err("fresh stable history differs from independent selection".into());
        }
    }
    if fresh.first.income.income.first_end_ms <= args.confirm_history_not_before_ms {
        return Err("fresh history must follow the independently selected observation".into());
    }
    if report_text(&paired)?.len() > 240 * 1024 {
        return Err("fresh paired evidence too large for finalization receipt".into());
    }
    Ok(paired)
}

pub(super) async fn finalize(args: FinalizeArgs) -> Result<u8, String> {
    args.retained.validate()?;
    if !digest(&args.confirm_inspection_sha256)
        || !digest(&args.confirm_history_selection_sha256)
        || args.confirm_history_not_before_ms <= 0
        || args.confirm_dedicated_account != "exclusive-demo-account"
        || args.confirm_finalization_write != "finalize-original-flat-only"
    {
        return Err("explicit original inspection, history, exclusive-demo-account and finalize-original-flat-only confirmations required".into());
    }
    let (plan, confirmed, url) = args.retained.original.admit().await?;
    let candidate = args.retained.candidate(&plan);
    let mut lock =
        FinalizationLock::acquire(&url, &plan.migration_database, &plan.owner, &candidate)
            .await
            .map_err(|e| e.to_string())?;
    let local = recovery::selected_report(&plan, &confirmed, lock.audit_guard().evidence());
    if format!("{:x}", Sha256::digest(report_text(&local)?.as_bytes()))
        != args.confirm_inspection_sha256
    {
        return Err("original runtime inspection digest differs".into());
    }
    // Neither demo credential is read until the exact original archive
    // and journal have passed the local admission checks.
    let account = BinanceFuturesDemoAccount::new(required(KEY)?, required(SECRET)?)
        .map_err(|e| e.to_string())?;
    plan.verify_account(&account).map_err(|e| e.to_string())?;
    let selection = FlatFinalizationSelection {
        archive_sha256: candidate.snapshot_sha256.clone(),
        previous_history_end_ms: args.confirm_history_not_before_ms,
        dedicated_account_confirmed: true,
    };
    let mut paired = None;
    let result = account
        .finalize_archived_flat(
            &plan.policy,
            &plan.summary.configuration_sha256,
            lock,
            &selection,
            |fresh| {
                paired = verify_fresh_selection(&args, &local, fresh).ok();
                paired.is_some()
            },
        )
        .await
        .map_err(|e| e.to_string())?;
    let paired = paired.ok_or("finalization committed but fresh receipt unavailable; independently inspect; never retry automatically")?;
    let finalization = &result.finalization;
    let value = json!({
        "finalization_version": "apexes-futures-demo-finalization-v1",
        "action": "finalize-archived-flat",
        "confirmed_inspection_sha256": args.confirm_inspection_sha256,
        "confirmed_history_selection_sha256": args.confirm_history_selection_sha256,
        "confirmed_history_not_before_ms": args.confirm_history_not_before_ms,
        "dedicated_account_operator_confirmed": true,
        "fresh_paired_audit": paired,
        "finalized_inspection": finalized_receipt(&plan, &confirmed, &finalization.evidence),
        "removed_orders": finalization.removed_orders,
        "removed_fills": finalization.removed_fills,
        "delivery_sequences_unchanged": finalization.delivery_sequences_unchanged,
        "original_marker_transition_reported": true,
        "active_journal_cleared_reported": true,
        "original_owner_inspection_required": true,
        "database_commit_independently_verified": false,
        "complete_exchange_history_verified": false,
        "atomic_exchange_snapshot_verified": false,
        "all_symbol_conditional_history_verified": false,
        "exclusive_account_use_verified": false,
        "ownership_reserved": false,
        "strategy_execution_enabled": false,
        "authenticated_demo_qualification_claimed": false,
        "ownership_release_authorized": false,
        "resume_authorized": false,
        "automatic_restart_allowed": false,
    });
    if report_text(&value)?.len() > 256 * 1024 {
        return Err("finalization committed but receipt exceeds size bound; independently inspect; never retry automatically".into());
    }
    emit(&value).map_err(|_| "finalization committed but receipt unavailable; independently inspect; never retry automatically".into())
}
