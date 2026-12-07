//! Explicit original-owner journal reconciliation. No exchange writes,
//! ownership release, automatic recovery or strategy execution.
use super::{
    KEY, PlanConfirmation, RUNTIME_URL, SECRET, audit, digest, recovery, report_text, required,
};
use apexes_engine::futures_demo_plan::FuturesDemoPlan;
use apexes_gateway_binance::futures_demo_account::{
    BinanceFuturesDemoAccount, recovery_history::TerminalHistoryRecoveryReceipt,
};
use apexes_oms::futures_demo_ownership::recovery::{
    RecoveryEvidence, RecoveryPhase, TerminalRecoveryLock,
};
use clap::Args;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::io::Write;
use uuid::Uuid;

const WRITE_CONFIRMATION: &str = "reconcile-terminal-only";
const SELECTION_VERSION: &str = "apexes-futures-demo-terminal-selection-v1";

#[derive(Args)]
pub(super) struct ReconcileArgs {
    #[command(flatten)]
    selected: PlanConfirmation,
    /// Original unresolved epoch.
    #[arg(long)]
    confirm_epoch: i64,
    /// Original unresolved session UUID.
    #[arg(long)]
    confirm_session_id: Uuid,
    /// Original pending client order UUID.
    #[arg(long)]
    confirm_pending_order: Uuid,
    /// Exact SHA-256 of independently retained inspect-recovery stdout.
    #[arg(long)]
    confirm_inspection_sha256: String,
    /// Canonical stable terminal selection from independently reviewed history.
    #[arg(long)]
    confirm_history_selection_sha256: String,
    /// Latest end bound of the independently reviewed original history.
    #[arg(long)]
    confirm_history_not_before_ms: i64,
    /// Explicit permission for journal-only mutation, not owner release.
    #[arg(long)]
    confirm_journal_write: String,
}

fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn inspection_sha(local: &Value) -> Result<String, String> {
    Ok(sha(report_text(local)?.as_bytes()))
}

/// Only the two observation end bounds in each enclosing report are
/// excluded. All local, remote order, account, income and trade evidence,
/// baseline, identity and starting bounds must agree byte-for-byte after
/// canonical encoding. Even an available-wallet change refuses.
fn history_selection(history: &Value) -> Result<Value, String> {
    if history["action"] != "audit-recovery-history" {
        return Err("terminal history selection requires bounded history".into());
    }
    let mut selected = history.clone();
    for observation in [
        "/income_audit/income_observation",
        "/order_history_observation",
    ] {
        let object = selected
            .pointer_mut(observation)
            .and_then(Value::as_object_mut)
            .ok_or("terminal history selection observation missing")?;
        if object.remove("first_end_ms").is_none() || object.remove("second_end_ms").is_none() {
            return Err("terminal history selection bounds missing".into());
        }
    }
    Ok(json!({"selection_version": SELECTION_VERSION, "history": selected}))
}

pub(super) fn history_sha(history: &Value) -> Result<String, String> {
    let mut selected = history_selection(history)?;
    selected.sort_all_objects();
    let bytes =
        serde_json::to_vec(&selected).map_err(|_| "terminal history selection encoding failed")?;
    Ok(sha(&bytes))
}

impl ReconcileArgs {
    fn validate(&self) -> Result<(), String> {
        if self.confirm_epoch <= 0
            || self.confirm_session_id.is_nil()
            || self.confirm_pending_order.is_nil()
            || !digest(&self.confirm_inspection_sha256)
            || !digest(&self.confirm_history_selection_sha256)
            || self.confirm_history_not_before_ms <= 0
            || self.confirm_journal_write != WRITE_CONFIRMATION
        {
            return Err("explicit original marker, pending order, inspection/history digests and journal-write confirmation required".into());
        }
        self.selected.validate()
    }

    fn verify_local(&self, evidence: &RecoveryEvidence, local: &Value) -> Result<(), String> {
        if evidence.phase != RecoveryPhase::ExecutionUnresolved
            || evidence.epoch != self.confirm_epoch
            || evidence.session_id != Some(self.confirm_session_id)
            || evidence.pending_order.map(|id| id.0) != Some(self.confirm_pending_order)
            || evidence.startup_baseline.is_none()
            || inspection_sha(local)? != self.confirm_inspection_sha256
        {
            return Err(
                "original pending journal differs from independently confirmed inspection".into(),
            );
        }
        Ok(())
    }
}

fn receipt(
    args: &ReconcileArgs,
    selected: &FuturesDemoPlan,
    confirmed: &str,
    committed: &TerminalHistoryRecoveryReceipt,
) -> Result<Value, String> {
    let before = recovery::selected_report(selected, confirmed, &committed.journal.before);
    args.verify_local(&committed.journal.before, &before)?;
    let history = audit::history_report(before, &committed.authenticated_history)?;
    if history_sha(&history)? != args.confirm_history_selection_sha256 {
        return Err("committed history selection differs".into());
    }
    let after = &committed.journal.after;
    if after.phase != RecoveryPhase::ExecutionUnresolved
        || after.epoch != args.confirm_epoch
        || after.session_id != Some(args.confirm_session_id)
        || after.pending_order.is_some()
        || after.startup_baseline != committed.journal.before.startup_baseline
    {
        return Err("committed journal identity differs".into());
    }
    let after = recovery::selected_report(selected, confirmed, after);
    Ok(json!({
        "terminal_reconciliation_version": "apexes-futures-demo-terminal-reconciliation-v1",
        "action": "reconcile-terminal",
        "identity": after["identity"],
        "confirmed_inspection_sha256": args.confirm_inspection_sha256,
        "confirmed_history_selection_sha256": args.confirm_history_selection_sha256,
        "confirmed_pending_order": args.confirm_pending_order,
        "confirmed_history_not_before_ms": args.confirm_history_not_before_ms,
        "fresh_history_audit": history,
        "committed_inspection": after,
        "committed_inspection_sha256": inspection_sha(&after)?,
        "newly_committed_fill_count": committed.journal.newly_committed_fills,
        "terminal_journal_commit_readback_verified": true,
        "original_owner_inspection_required": true,
        "owner_marker_changed": false,
        "ownership_reserved": false,
        "ownership_release_authorized": false,
        "strategy_execution_enabled": false,
        "resume_authorized": false,
        "automatic_restart_allowed": false,
        "authenticated_demo_qualification_claimed": false,
        "complete_exchange_history_verified": false,
        "atomic_exchange_snapshot_verified": false,
    }))
}

pub(super) async fn run(args: ReconcileArgs) -> Result<u8, String> {
    args.validate()?;
    let (selected, confirmed) = args.selected.admit().await?;
    let url = required(RUNTIME_URL)?;
    let mut lock = TerminalRecoveryLock::acquire(
        &url,
        &selected.runtime_database,
        &selected.owner,
        args.confirm_epoch,
        args.confirm_session_id,
    )
    .await
    .map_err(|e| e.to_string())?;
    // Refuse before reading exchange credentials if local evidence changed.
    let evidence = lock.audit_guard().evidence();
    let local = recovery::selected_report(&selected, &confirmed, evidence);
    args.verify_local(evidence, &local)?;
    let account = BinanceFuturesDemoAccount::new(required(KEY)?, required(SECRET)?)
        .map_err(|e| e.to_string())?;
    selected
        .verify_account(&account)
        .map_err(|e| e.to_string())?;
    let committed = account
        .reconcile_unresolved_terminal(
            &selected.policy,
            &selected.summary.configuration_sha256,
            lock,
            |evidence, fresh| {
                let local = recovery::selected_report(&selected, &confirmed, evidence);
                fresh.income.income.first_end_ms >= args.confirm_history_not_before_ms
                    && args.verify_local(evidence, &local).is_ok()
                    && audit::history_report(local, fresh)
                        .and_then(|history| history_sha(&history))
                        .is_ok_and(|pin| pin == args.confirm_history_selection_sha256)
            },
        )
        .await
        .map_err(|e| e.to_string())?;
    // At this point the write has committed. Any report encoding or stdout
    // failure must never be described as a pre-commit refusal.
    let uncertain = || {
        "journal committed but receipt unavailable; inspect original unresolved owner; never retry automatically".to_string()
    };
    let output = receipt(&args, &selected, &confirmed, &committed)
        .and_then(|value| report_text(&value))
        .map_err(|_| uncertain())?;
    let mut stdout = std::io::stdout().lock();
    stdout
        .write_all(output.as_bytes())
        .and_then(|_| stdout.flush())
        .map_err(|_| uncertain())?;
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> Value {
        json!({
            "action": "audit-recovery-history",
            "income_audit": {
                "known_order_audit": {"observed_account": {"wallet_usdt":"200.00"}},
                "income_observation": {"start_ms":1000,"first_end_ms":2000,"second_end_ms":3000,
                    "rows":[{"income_type":"COMMISSION","amount_usdt":"-0.1"}]},
            },
            "order_history_observation": {"start_ms":1000,"first_end_ms":4000,"second_end_ms":5000,
                "orders":[{"status":"Cancelled","exchange_order_id":42}]},
            "resume_authorized":false,
        })
    }

    #[test]
    fn selection_ignores_only_observation_end_bounds() {
        let original = fixture();
        let pin = history_sha(&original).unwrap();
        let mut later = original.clone();
        later["income_audit"]["income_observation"]["first_end_ms"] = json!(6000);
        later["income_audit"]["income_observation"]["second_end_ms"] = json!(7000);
        later["order_history_observation"]["first_end_ms"] = json!(8000);
        later["order_history_observation"]["second_end_ms"] = json!(9000);
        assert_eq!(history_sha(&later).unwrap(), pin);
        for (path, replacement) in [
            ("/income_audit/income_observation/start_ms", json!(999)),
            (
                "/income_audit/known_order_audit/observed_account/wallet_usdt",
                json!("200"),
            ),
            (
                "/order_history_observation/orders/0/status",
                json!("Filled"),
            ),
            (
                "/income_audit/income_observation/rows/0/amount_usdt",
                json!("-0.2"),
            ),
            ("/resume_authorized", json!(true)),
        ] {
            let mut changed = later.clone();
            *changed.pointer_mut(path).unwrap() = replacement;
            assert_ne!(history_sha(&changed).unwrap(), pin);
        }
        let mut missing = original;
        missing["order_history_observation"]
            .as_object_mut()
            .unwrap()
            .remove("first_end_ms");
        assert!(history_sha(&missing).is_err());
    }

    #[test]
    fn canonical_selection_is_compatible_with_offline_python_encoding() {
        let selected = history_selection(&fixture()).unwrap();
        let mut ordered = selected;
        ordered.sort_all_objects();
        let raw = serde_json::to_string(&ordered).unwrap();
        assert_eq!(
            raw,
            r#"{"history":{"action":"audit-recovery-history","income_audit":{"income_observation":{"rows":[{"amount_usdt":"-0.1","income_type":"COMMISSION"}],"start_ms":1000},"known_order_audit":{"observed_account":{"wallet_usdt":"200.00"}}},"order_history_observation":{"orders":[{"exchange_order_id":42,"status":"Cancelled"}],"start_ms":1000},"resume_authorized":false},"selection_version":"apexes-futures-demo-terminal-selection-v1"}"#
        );
    }
}
