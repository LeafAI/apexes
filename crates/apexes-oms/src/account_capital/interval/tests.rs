use super::*;
use crate::account_capital::{AccountCapitalState, ExecutionDebit, persistence::replay_snapshot};
use apexes_risk::portfolio::{AssetExposureLimit, PortfolioLimits};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

fn snapshot(
    initial: &AccountCapitalState,
    commands: &[CapitalCommand],
) -> (CapitalJournalEvidence, JournalSelection) {
    let mut state = initial.clone();
    let journal = commands
        .iter()
        .enumerate()
        .map(|(index, command)| {
            (
                (index + 1) as i64,
                Uuid::from_u128((index + 1) as u128),
                serde_json::to_string(command).unwrap(),
                serde_json::to_string(&state.apply(command)).unwrap(),
            )
        })
        .collect();
    let evidence = CapitalJournalEvidence {
        schema_version: 1,
        account: "interval-fixture".into(),
        sequence: commands.len() as i64,
        genesis: serde_json::to_string(initial).unwrap(),
        stored: serde_json::to_string(&state).unwrap(),
        journal,
    };
    let selected = pin(&evidence);
    (evidence, selected)
}

fn pin(evidence: &CapitalJournalEvidence) -> JournalSelection {
    let (_, report) = replay_snapshot(
        &evidence.account,
        &evidence.genesis,
        &evidence.stored,
        evidence.sequence,
        &evidence.journal,
        true,
    )
    .unwrap();
    JournalSelection {
        account: evidence.account.clone(),
        sequence: evidence.sequence,
        journal_sha256: report.unwrap().journal_sha256,
    }
}

fn initial() -> AccountCapitalState {
    AccountCapitalState::new(Amounts::from([
        ("USDT".into(), dec!(100)),
        ("BNB".into(), dec!(2)),
    ]))
    .unwrap()
}

fn reserve(order: u128) -> CapitalCommand {
    CapitalCommand::Reserve {
        order: Uuid::from_u128(order),
        strategy: "alpha".into(),
        spend_asset: "USDT".into(),
        receive_asset: "BTC".into(),
        budget: Amounts::from([("USDT".into(), dec!(60)), ("BNB".into(), dec!(1))]),
    }
}

fn fill(order: u128, number: u32) -> CapitalCommand {
    CapitalCommand::Fill {
        order: Uuid::from_u128(order),
        strategy: "alpha".into(),
        execution: ExecutionDebit {
            fill_id: format!("venue/BTCUSDT/{number}"),
            spent: dec!(20),
            received: dec!(1),
            fees: Amounts::from([("USDT".into(), dec!(1)), ("BNB".into(), dec!(0.1))]),
        },
    }
}

fn interval(
    initial: &AccountCapitalState,
    commands: &[CapitalCommand],
    offset: usize,
) -> CapitalJournalIntervalReport {
    let (before, prior) = snapshot(initial, &commands[..offset]);
    let (after, current) = snapshot(initial, commands);
    after.verify_interval(&current, &before, &prior).unwrap()
}

fn no_authority(report: &CapitalJournalIntervalReport) {
    assert!(report.exact_prefix_verified);
    assert!(!report.independent_source_provenance_verified);
    assert!(!report.external_exchange_reconciled);
    assert!(!report.regulatory_certification);
    assert!(!report.trading_authorization);
}

#[test]
fn interval_counts_only_new_activity_and_carries_prior_fill_identities() {
    let commands = [reserve(9), fill(9, 1), fill(9, 1), fill(9, 2)];
    let report = interval(&initial(), &commands, 2);
    assert_eq!(report.prior.sequence, 2);
    assert_eq!(report.current.sequence, 4);
    assert_eq!(report.operation_count, 2);
    assert_eq!(report.applied, 2);
    assert_eq!(report.unique_fills, 1);
    assert_eq!(report.repeated_fills, 1);
    assert_eq!(report.opening["USDT"], dec!(79));
    assert_eq!(report.closing["USDT"], dec!(58));
    assert_eq!(report.opening["BTC"], Decimal::ONE);
    assert_eq!(report.closing["BTC"], dec!(2));
    assert_eq!(
        report.gross_spent,
        Amounts::from([("USDT".into(), dec!(20))])
    );
    assert_eq!(
        report.gross_received,
        Amounts::from([("BTC".into(), Decimal::ONE)])
    );
    assert_eq!(
        report.fees,
        Amounts::from([("USDT".into(), Decimal::ONE), ("BNB".into(), dec!(0.1))])
    );
    assert_eq!(report.opening_working_orders, 1);
    assert_eq!(report.closing_working_orders, 1);
    assert!(report.exposure.is_none());
    assert!(report.exceptions.is_empty());
    no_authority(&report);
    let raw = serde_json::to_vec(&report).unwrap();
    assert_eq!(
        serde_json::from_slice::<CapitalJournalIntervalReport>(&raw).unwrap(),
        report
    );
}

#[test]
fn genesis_interval_matches_full_report_and_noop_has_no_flows() {
    let commands = [reserve(9), fill(9, 1), fill(9, 1)];
    let initial = initial();
    let (after, current) = snapshot(&initial, &commands);
    let full = after.verify(&current).unwrap();
    let report = interval(&initial, &commands, 0);
    assert_eq!(report.opening, full.opening);
    assert_eq!(report.closing, full.closing);
    assert_eq!(report.gross_spent, full.gross_spent);
    assert_eq!(report.gross_received, full.gross_received);
    assert_eq!(report.fees, full.fees);
    assert_eq!(report.unique_fills, full.unique_fills);
    assert_eq!(report.repeated_fills, full.repeated_fills);
    let noop = after.verify_interval(&current, &after, &current).unwrap();
    assert_eq!(noop.operation_count, 0);
    assert_eq!(noop.opening, noop.closing);
    assert!(noop.gross_spent.is_empty());
    assert!(noop.gross_received.is_empty());
    assert!(noop.fees.is_empty());
    assert_eq!(noop.unique_fills, 0);
    assert_eq!(noop.repeated_fills, 0);
    assert!(noop.exceptions.is_empty());
    assert_eq!(noop.opening_working_orders, noop.closing_working_orders);
    let zero = interval(&initial, &[], 0);
    assert_eq!(zero.operation_count, 0);
    assert_eq!(zero.opening, zero.closing);
}

#[test]
fn refusal_and_frozen_transition_preserve_original_ordinals_and_reason() {
    let commands = [reserve(9), reserve(10), fill(999, 3), fill(9, 1)];
    let report = interval(&initial(), &commands, 1);
    assert_eq!(
        (report.applied, report.refused, report.frozen_operations),
        (0, 1, 2)
    );
    assert!(!report.opening_frozen);
    assert!(report.closing_frozen);
    assert_eq!(
        report
            .exceptions
            .iter()
            .map(|row| row.sequence)
            .collect::<Vec<_>>(),
        vec![2, 3, 4]
    );
    assert_eq!(
        report.exceptions[0].refusal_reason,
        Some(crate::account_capital::CapitalRefusalReason::InsufficientAvailableBalance)
    );
    assert!(!report.exceptions[0].newly_frozen);
    assert!(report.exceptions[1].newly_frozen);
    assert_eq!(report.exceptions[1].refusal_reason, None);
    assert!(!report.exceptions[2].newly_frozen);
    let frozen = interval(&initial(), &commands, 3);
    assert!(frozen.opening_frozen && frozen.closing_frozen);
    assert_eq!(frozen.exceptions.len(), 1);
    assert!(!frozen.exceptions[0].newly_frozen);
    assert_eq!(frozen.frozen_operations, 1);
    assert!(frozen.fees.is_empty());
}

fn risk_initial() -> AccountCapitalState {
    AccountCapitalState::new_with_limits(
        Amounts::from([("USDT".into(), dec!(100))]),
        PortfolioLimits {
            assets: BTreeMap::from([
                (
                    "USDT".into(),
                    AssetExposureLimit {
                        max_quantity: dec!(100),
                        weight: Decimal::ZERO,
                    },
                ),
                (
                    "BTC".into(),
                    AssetExposureLimit {
                        max_quantity: dec!(10),
                        weight: dec!(2),
                    },
                ),
            ]),
            max_weighted_exposure: dec!(20),
        },
    )
    .unwrap()
}

#[test]
fn interval_exposure_peaks_recompute_from_opening_and_suffix_not_lifetime_peak() {
    let exposed = CapitalCommand::ReserveExposed {
        order: Uuid::from_u128(9),
        strategy: "alpha".into(),
        spend_asset: "USDT".into(),
        receive_asset: "BTC".into(),
        budget: Amounts::from([("USDT".into(), dec!(60))]),
        max_received: dec!(8),
    };
    let terminal = CapitalCommand::Terminal {
        order: Uuid::from_u128(9),
        strategy: "alpha".into(),
        expected_fills: BTreeSet::new(),
    };
    let next = CapitalCommand::ReserveExposed {
        order: Uuid::from_u128(10),
        strategy: "alpha".into(),
        spend_asset: "USDT".into(),
        receive_asset: "BTC".into(),
        budget: Amounts::from([("USDT".into(), dec!(20))]),
        max_received: dec!(2),
    };
    let commands = [exposed, terminal, next];
    let initial = risk_initial();
    let (after, current) = snapshot(&initial, &commands);
    let lifetime = after.verify(&current).unwrap().exposure.unwrap();
    assert_eq!(lifetime.peak_native["BTC"], dec!(8));
    let report = interval(&initial, &commands, 2);
    assert_eq!(report.opening_working_orders, 0);
    let exposure = report.exposure.unwrap();
    assert_eq!(exposure.peak_native["BTC"], dec!(2));
    assert_eq!(exposure.peak_weighted, dec!(4));
    assert_eq!(exposure.closing.worst_case["BTC"], dec!(2));
    // A no-op interval includes the selected opening state.
    let noop = after
        .verify_interval(&current, &after, &current)
        .unwrap()
        .exposure
        .unwrap();
    assert_eq!(noop.peak_weighted, dec!(4));
    assert_eq!(noop.peak_native["BTC"], dec!(2));
}

#[test]
fn reconciling_only_suffix_does_not_copy_prior_reconciliation_sequence() {
    let initial = risk_initial();
    let command = CapitalCommand::Reconcile {
        balances: initial.balances().clone(),
        working_orders: BTreeSet::new(),
        fill_ids: BTreeSet::new(),
    };
    let commands = [command.clone(), command];
    let report = interval(&initial, &commands, 1);
    assert_eq!(report.last_applied_reconciliation_in_interval, Some(2));
    let report = interval(&initial, &commands[..1], 1);
    assert_eq!(report.last_applied_reconciliation_in_interval, None);
}

#[test]
fn independently_valid_alternative_history_or_genesis_bytes_refused() {
    let initial = initial();
    let commands = [reserve(9), fill(9, 1)];
    let (before, prior) = snapshot(&initial, &commands[..1]);
    let (mut after, _) = snapshot(&initial, &commands);
    // Semantic equivalence of the JSON is insufficient; exact raw bytes
    // contribute to the pre-existing independently selected journal digest.
    after.journal[0].2.push(' ');
    let alternate = pin(&after);
    assert!(after.verify(&alternate).is_ok());
    assert!(after.verify_interval(&alternate, &before, &prior).is_err());
    let (mut after, _) = snapshot(&initial, &commands);
    after.genesis.push(' ');
    let alternate = pin(&after);
    assert!(after.verify(&alternate).is_ok());
    assert!(after.verify_interval(&alternate, &before, &prior).is_err());
    let (mut after, _) = snapshot(&initial, &commands);
    after.journal[0].1 = Uuid::from_u128(99);
    let alternate = pin(&after);
    assert!(after.verify_interval(&alternate, &before, &prior).is_err());
    let (mut after, _) = snapshot(&initial, &commands);
    after.journal[0].3.push(' ');
    let alternate = pin(&after);
    assert!(after.verify_interval(&alternate, &before, &prior).is_err());
}

#[test]
fn wrong_pins_cross_account_reversal_and_tampering_refuse() {
    let initial = initial();
    let commands = [reserve(9), fill(9, 1)];
    let (before, prior) = snapshot(&initial, &commands[..1]);
    let (mut after, current) = snapshot(&initial, &commands);
    let bad = JournalSelection {
        journal_sha256: "f".repeat(64),
        ..prior.clone()
    };
    assert!(after.verify_interval(&current, &before, &bad).is_err());
    let bad = JournalSelection {
        journal_sha256: "f".repeat(64),
        ..current.clone()
    };
    assert!(after.verify_interval(&bad, &before, &prior).is_err());
    let bad = JournalSelection {
        account: "other".into(),
        ..prior.clone()
    };
    assert!(after.verify_interval(&current, &before, &bad).is_err());
    assert!(before.verify_interval(&prior, &after, &current).is_err());
    after.stored = after.genesis.clone();
    assert!(after.verify_interval(&current, &before, &prior).is_err());
    let (mut before, _) = snapshot(&initial, &commands[..1]);
    before.journal.clear();
    let (after, current) = snapshot(&initial, &commands);
    assert!(after.verify_interval(&current, &before, &prior).is_err());
}

#[test]
fn atomic_batch_repeat_across_boundary_does_not_rebook_fees() {
    let CapitalCommand::Fill { execution, .. } = fill(9, 1) else {
        unreachable!()
    };
    let batch = CapitalCommand::FillBatch {
        order: Uuid::from_u128(9),
        strategy: "alpha".into(),
        executions: vec![execution],
    };
    let commands = [reserve(9), batch.clone(), batch];
    let report = interval(&initial(), &commands, 2);
    assert_eq!(report.unique_fills, 0);
    assert_eq!(report.repeated_fills, 1);
    assert!(report.fees.is_empty());
    assert!(report.gross_spent.is_empty());
    assert_eq!(report.opening, report.closing);
}
