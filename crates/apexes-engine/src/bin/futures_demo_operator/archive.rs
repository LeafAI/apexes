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
