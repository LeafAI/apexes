use super::tests::{selected_window, trade_evidence_fixture, window_fill, window_order};
use super::*;
use rust_decimal_macros::dec;

fn snapshot_with_amounts(
    quantities: &[Decimal],
    fees: &[Decimal],
    total: Decimal,
) -> (
    ExecutionSnapshot,
    ConnectedDatabaseIdentity,
    ExecutionWindow,
) {
    assert_eq!(quantities.len(), fees.len());
    let (mut snapshot, identity, window) = trade_evidence_fixture();
    snapshot.orders[0].quantity = total;
    snapshot.orders[0].filled_quantity = total;
    snapshot.fills = quantities
        .iter()
        .zip(fees)
        .enumerate()
        .map(|(i, (&quantity, &fee))| {
            let mut row = window_fill(
                &snapshot.orders[0],
                &format!("trade-{i}"),
                window.start_inclusive + chrono::Duration::milliseconds(i as i64),
            );
            row.id = Uuid::from_u128(i as u128 + 1);
            row.quantity = quantity;
            row.fee = fee;
            row
        })
        .collect();
    (snapshot, identity, window)
}

fn window_amounts(evidence: &WindowTradeEvidenceExport) -> &WindowExecutionAmounts {
    let ExecutionReportBody::Window(report) = &evidence.report.report else {
        panic!("window required");
    };
    report.amounts.as_ref().unwrap()
}

#[test]
fn rounded_per_order_quantity_never_reconciles_as_a_clean_report() {
    let tiny = Decimal::new(1, 28);
    let (snapshot, _, _) = snapshot_with_amounts(&[dec!(10), tiny], &[Decimal::ZERO; 2], dec!(10));
    // The previous fold could round away the second fill and match the
    // order's stored 10. Refuse the export rather than assert reconciliation.
    assert!(snapshot.report().is_err());
}

#[test]
fn independent_native_fee_total_cannot_drop_a_positive_commission() {
    let (snapshot, _, _) = snapshot_with_amounts(
        &[dec!(1), dec!(1)],
        &[dec!(10), Decimal::new(1, 28)],
        dec!(2),
    );
    assert!(snapshot.report().is_err());
}

#[test]
fn full_window_and_retained_trade_projection_share_exact_final_sum() {
    let huge = dec!(7922816251426433759354395033.5);
    let total = dec!(7922816251426433759354395034);
    let (snapshot, identity, window) = snapshot_with_amounts(
        &[huge, dec!(0.1), dec!(0.4)],
        &[huge, dec!(0.1), dec!(0.4)],
        total,
    );
    let report = snapshot.report().unwrap();
    assert!(report.reconciled);
    assert_eq!(
        report
            .filled_quantity_by_symbol_side
            .values()
            .copied()
            .collect::<Vec<_>>(),
        vec![total]
    );
    assert_eq!(report.fees_by_asset["USDT"], total);
    let evidence =
        build_window_trade_evidence(&snapshot, &identity, window, &report.journal_sha256).unwrap();
    let amounts = window_amounts(&evidence);
    assert_eq!(amounts.quantities[0].fill_count, 3);
    assert_eq!(amounts.quantities[0].quantity, total);
    assert_eq!(amounts.fees_by_asset["USDT"], total);
    evidence.validate().unwrap();
    let decoded: WindowTradeEvidenceExport =
        serde_json::from_slice(&serde_json::to_vec(&evidence).unwrap()).unwrap();
    assert_eq!(decoded, evidence);
    decoded.validate().unwrap();
}

#[test]
fn representable_complete_snapshot_does_not_authorize_rounded_window_subset() {
    let huge = dec!(7922816251426433759354395033.5);
    let total = dec!(7922816251426433759354395034);
    let (mut snapshot, identity, window) =
        snapshot_with_amounts(&[huge, dec!(0.1), dec!(0.4)], &[Decimal::ZERO; 3], total);
    snapshot.fills[2].filled_at = window.end_exclusive;
    let report = snapshot.report().unwrap();
    assert!(report.reconciled);
    assert!(
        build_window_report(window, report.clone(), &snapshot.orders, &snapshot.fills).is_err()
    );
    assert!(
        build_window_trade_evidence(&snapshot, &identity, window, &report.journal_sha256).is_err()
    );
    let last = ExecutionWindow::new(
        window.end_exclusive,
        window.end_exclusive + chrono::Duration::seconds(1),
    )
    .unwrap();
    let final_window =
        build_window_report(last, report, &snapshot.orders, &snapshot.fills).unwrap();
    assert_eq!(
        final_window.amounts.unwrap().quantities[0].quantity,
        dec!(0.4)
    );
}

#[test]
fn retained_evidence_rejects_rounded_quantity_or_fee_with_unchanged_aggregate() {
    let (snapshot, identity, window) =
        snapshot_with_amounts(&[dec!(10), dec!(1)], &[dec!(10), dec!(1)], dec!(11));
    let report = snapshot.report().unwrap();
    let evidence =
        build_window_trade_evidence(&snapshot, &identity, window, &report.journal_sha256).unwrap();
    for field in ["quantity", "fee"] {
        let mut tampered = evidence.clone();
        if field == "quantity" {
            tampered.trades[1].quantity = Decimal::new(1, 28);
        } else {
            tampered.trades[1].fee = Decimal::new(1, 28);
        }
        let ExecutionReportBody::Window(ref mut report) = tampered.report.report else {
            panic!("window required");
        };
        let amounts = report.amounts.as_mut().unwrap();
        if field == "quantity" {
            amounts.quantities[0].quantity = dec!(10);
        } else {
            amounts.fees_by_asset.insert("USDT".into(), dec!(10));
        }
        assert!(tampered.validate().is_err(), "{field}");
    }
}

#[test]
fn separate_order_and_fee_asset_amounts_never_infer_conversion() {
    let (mut snapshot, identity, window) =
        snapshot_with_amounts(&[Decimal::MAX], &[Decimal::MAX], Decimal::MAX);
    let mut second = window_order(window.start_inclusive, 1);
    second.symbol = "ETHUSDT".into();
    second.quantity = Decimal::MAX;
    second.filled_quantity = Decimal::MAX;
    let mut fill = window_fill(&second, "trade-2", window.start_inclusive);
    fill.quantity = Decimal::MAX;
    fill.fee = Decimal::MAX;
    fill.fee_currency = Some("BNB".into());
    snapshot.orders.push(second);
    snapshot.fills.push(fill);
    let report = snapshot.report().unwrap();
    assert!(report.reconciled);
    assert_eq!(report.filled_quantity_by_symbol_side.len(), 2);
    assert!(
        report
            .filled_quantity_by_symbol_side
            .values()
            .all(|q| *q == Decimal::MAX)
    );
    assert_eq!(report.fees_by_asset.len(), 2);
    assert_eq!(report.fees_by_asset["BNB"], Decimal::MAX);
    assert_eq!(report.fees_by_asset["USDT"], Decimal::MAX);
    let evidence =
        build_window_trade_evidence(&snapshot, &identity, window, &report.journal_sha256).unwrap();
    assert_eq!(window_amounts(&evidence).quantities.len(), 2);
    evidence.validate().unwrap();
}

#[test]
fn separate_order_totals_cannot_hide_inexact_symbol_side_aggregate() {
    let window = selected_window();
    let mut first = window_order(window.start_inclusive, 10);
    let mut second = window_order(window.start_inclusive, 1);
    first.filled_quantity = dec!(10);
    second.quantity = Decimal::new(1, 28);
    second.filled_quantity = second.quantity;
    let mut a = window_fill(&first, "a", window.start_inclusive);
    let mut b = window_fill(&second, "b", window.start_inclusive);
    a.quantity = first.quantity;
    b.quantity = second.quantity;
    a.fee = Decimal::ZERO;
    b.fee = Decimal::ZERO;
    assert!(
        build_report(
            "oms".into(),
            "public".into(),
            &[first, second],
            &[a, b],
            &[]
        )
        .is_err()
    );
}

#[test]
fn signed_corrupt_quantity_still_retains_structural_exception() {
    let (snapshot, _, window) =
        snapshot_with_amounts(&[dec!(3), dec!(-1)], &[Decimal::ZERO; 2], dec!(2));
    let report = snapshot.report().unwrap();
    assert!(!report.reconciled);
    assert!(
        report
            .exceptions
            .iter()
            .any(|e| e.code == "invalid_fill_amount")
    );
    assert_eq!(
        *report
            .filled_quantity_by_symbol_side
            .values()
            .next()
            .unwrap(),
        dec!(2)
    );
    let window = build_window_report(window, report, &snapshot.orders, &snapshot.fills).unwrap();
    assert!(window.amounts.is_none());
}
