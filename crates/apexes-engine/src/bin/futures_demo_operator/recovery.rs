//! Native operator access to the original durable owner under the
//! existing read-only recovery lock. No exchange or recovery mutation.
use super::{PlanConfirmation, RUNTIME_URL, print, required, setup_identity};
use apexes_engine::futures_demo_plan::FuturesDemoPlan;
use apexes_oms::futures_demo_ownership::recovery::{
    RecoveryEvidence, RecoveryPhase, inspect_futures_demo_recovery,
};
use serde_json::{Value, json};

fn phase(evidence: &RecoveryEvidence) -> &'static str {
    match evidence.phase {
        RecoveryPhase::Idle => "idle",
        RecoveryPhase::Observing => "observing",
        RecoveryPhase::ExecutionUnresolved => "execution_unresolved",
    }
}

fn report(identity: Value, evidence: &RecoveryEvidence) -> Value {
    // Retain the locally committed order and fill evidence, not a
    // prediction of remote status or a recovery proposal.
    let orders = evidence
        .orders
        .iter()
        .map(|entry| {
            let order = &entry.order;
            let fills = entry
                .fills
                .iter()
                .map(|durable| {
                    let fill = &durable.fill;
                    json!({
                        "fill_id": fill.id.0,
                        "exchange_trade_id": durable.exchange_trade_id,
                        "quantity": fill.quantity.to_string(),
                        "price": fill.price.to_string(),
                        "fee_usdt": fill.fee.to_string(),
                        "realized_pnl_usdt": durable.realized_pnl_usdt.map(|p| p.to_string()),
                        "filled_at_ms": fill.filled_at.timestamp_millis(),
                    })
                })
                .collect::<Vec<_>>();
            json!({
                "client_order_id": order.id.0,
                "exchange_order_id": order.exchange_order_id,
                "status": format!("{:?}", order.status),
                "submission": format!("{:?}", entry.submission),
                "side": format!("{:?}", order.side),
                "order_type": format!("{:?}", order.order_type),
                "quantity": order.quantity.to_string(),
                "price": order.price.map(|p| p.to_string()),
                "filled_quantity": order.filled_quantity.to_string(),
                "reduce_only": order.reduce_only,
                "created_at_ms": order.created_at.timestamp_millis(),
                "updated_at_ms": order.updated_at.timestamp_millis(),
                "fills": fills,
            })
        })
        .collect::<Vec<_>>();
    let mut report = json!({
        "recovery_report_version": "apexes-futures-demo-native-recovery-v1",
        "action": "inspect-recovery",
        "identity": identity,
        "phase": phase(evidence),
        "epoch": evidence.epoch,
        "session_id": evidence.session_id,
        "signed_quantity": evidence.signed_quantity.to_string(),
        "realized_pnl_usdt": evidence.realized_pnl_usdt.to_string(),
        "fees_usdt": evidence.fees_usdt.to_string(),
        "pending_order": evidence.pending_order.map(|id| id.0),
        "orders": orders,
        "startup_baseline": evidence.startup_baseline.as_ref().map(|b| json!({
            "owner_sha256": b.owner_sha256,
            "epoch": b.epoch,
            "session_id": b.session_id,
            "wallet_usdt": b.wallet_usdt.to_string(),
            "available_usdt": b.available_usdt.to_string(),
            "observed_at_ms": b.observed_at_ms,
        })),
        "database_snapshot_only": true,
        "owner_marker_changed": false,
        "ownership_reserved": false,
        "exchange_verified": false,
        "strategy_execution_enabled": false,
        "authenticated_demo_qualification_claimed": false,
        "ownership_release_authorized": false,
        "resume_authorized": false,
        "automatic_restart_allowed": false,
    });
    if !evidence.v7_funding.is_empty() {
        report["v7_funding"] = json!(evidence.v7_funding);
    }
    report
}

pub(super) fn selected_report(
    selected: &FuturesDemoPlan,
    confirmed: &str,
    evidence: &RecoveryEvidence,
) -> Value {
    report(setup_identity(selected, confirmed), evidence)
}

pub(super) async fn inspect(args: PlanConfirmation) -> Result<u8, String> {
    // Reject source, plan, owner and runtime-pin drift before even reading
    // the runtime environment. Never use a migration or generic DB URL.
    let (selected, confirmed) = args.admit().await?;
    let url = required(RUNTIME_URL)?;
    let evidence = inspect_futures_demo_recovery(&url, &selected.runtime_database, &selected.owner)
        .await
        .map_err(|e| e.to_string())?;
    print(selected_report(&selected, &confirmed, &evidence))?;
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_oms::futures_demo_ownership::baseline::StartupBaseline;
    use rust_decimal::Decimal;
    use uuid::Uuid;

    fn empty(phase: RecoveryPhase) -> RecoveryEvidence {
        let active = phase != RecoveryPhase::Idle;
        RecoveryEvidence {
            phase,
            startup_baseline: None,
            epoch: i64::from(active),
            session_id: active.then(Uuid::new_v4),
            orders: vec![],
            signed_quantity: Decimal::ZERO,
            realized_pnl_usdt: Decimal::ZERO,
            fees_usdt: Decimal::ZERO,
            v7_funding: Vec::new(),
            pending_order: None,
        }
    }

    #[test]
    fn every_phase_preserves_original_identity_and_denies_authority() {
        for (state, name) in [
            (RecoveryPhase::Idle, "idle"),
            (RecoveryPhase::Observing, "observing"),
            (RecoveryPhase::ExecutionUnresolved, "execution_unresolved"),
        ] {
            let evidence = empty(state);
            let identity = json!({"owner_sha256": "a".repeat(64), "plan_sha256": "b".repeat(64)});
            let output = report(identity.clone(), &evidence);
            assert_eq!(output["identity"], identity);
            assert_eq!(output["phase"], name);
            assert_eq!(output["epoch"], evidence.epoch);
            assert_eq!(output["session_id"], json!(evidence.session_id));
            assert_eq!(output["orders"], json!([]));
            assert_eq!(output["startup_baseline"], Value::Null);
            assert_eq!(output["database_snapshot_only"], true);
            for key in [
                "owner_marker_changed",
                "ownership_reserved",
                "exchange_verified",
                "strategy_execution_enabled",
                "authenticated_demo_qualification_claimed",
                "ownership_release_authorized",
                "resume_authorized",
                "automatic_restart_allowed",
            ] {
                assert_eq!(output[key], false, "{key}");
            }
        }
    }

    #[test]
    fn recorded_baseline_and_exact_decimal_values_are_not_lost() {
        let mut evidence = empty(RecoveryPhase::ExecutionUnresolved);
        evidence.startup_baseline = Some(StartupBaseline {
            owner_sha256: "a".repeat(64),
            epoch: evidence.epoch,
            session_id: evidence.session_id.unwrap(),
            wallet_usdt: Decimal::new(12345, 2),
            available_usdt: Decimal::new(12001, 2),
            observed_at_ms: 1_000,
        });
        evidence.signed_quantity = Decimal::new(-123, 3);
        evidence.realized_pnl_usdt = Decimal::new(-234, 4);
        evidence.fees_usdt = Decimal::new(42, 5);
        let output = report(json!({}), &evidence);
        let baseline = &output["startup_baseline"];
        assert_eq!(baseline["owner_sha256"], "a".repeat(64));
        assert_eq!(baseline["epoch"], 1);
        assert_eq!(baseline["session_id"], json!(evidence.session_id));
        assert_eq!(baseline["wallet_usdt"], "123.45");
        assert_eq!(baseline["available_usdt"], "120.01");
        assert_eq!(baseline["observed_at_ms"], 1_000);
        assert_eq!(output["signed_quantity"], "-0.123");
        assert_eq!(output["realized_pnl_usdt"], "-0.0234");
        assert_eq!(output["fees_usdt"], "0.00042");
        assert_eq!(output["exchange_verified"], false);
        assert_eq!(output["resume_authorized"], false);
    }
}
