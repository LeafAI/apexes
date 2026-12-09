use super::*;
use crate::account_capital::{AccountCapitalState, persistence::replay_snapshot};
use rust_decimal_macros::dec;
use std::collections::BTreeSet;

fn snapshot(commands: &[CapitalCommand]) -> (CapitalJournalEvidence, JournalSelection) {
    let initial = AccountCapitalState::new(Amounts::from([
        ("USDT".into(), dec!(200)),
        ("USDC".into(), dec!(200)),
        ("BNB".into(), dec!(10)),
    ]))
    .unwrap();
    let mut state = initial.clone();
    let journal = commands
        .iter()
        .enumerate()
        .map(|(i, command)| {
            (
                (i + 1) as i64,
                Uuid::from_u128((i + 1) as u128),
                serde_json::to_string(command).unwrap(),
                serde_json::to_string(&state.apply(command)).unwrap(),
            )
        })
        .collect();
    let evidence = CapitalJournalEvidence {
        schema_version: 1,
        account: "inventory-fixture".into(),
        sequence: commands.len() as i64,
        genesis: serde_json::to_string(&initial).unwrap(),
        stored: serde_json::to_string(&state).unwrap(),
        journal,
    };
    let (_, report) = replay_snapshot(
        &evidence.account,
        &evidence.genesis,
        &evidence.stored,
        evidence.sequence,
        &evidence.journal,
        true,
    )
    .unwrap();
    let selected = JournalSelection {
        account: evidence.account.clone(),
        sequence: evidence.sequence,
        journal_sha256: report.unwrap().journal_sha256,
    };
    (evidence, selected)
}

fn reserve(id: u128, strategy: &str, spend: &str, receive: &str) -> CapitalCommand {
    CapitalCommand::Reserve {
        order: Uuid::from_u128(id),
        strategy: strategy.into(),
        spend_asset: spend.into(),
        receive_asset: receive.into(),
        budget: Amounts::from([(spend.into(), dec!(100)), ("BNB".into(), dec!(2))]),
    }
}

fn debit(id: &str) -> ExecutionDebit {
    ExecutionDebit {
        fill_id: id.into(),
        spent: dec!(20),
        received: dec!(2),
        fees: Amounts::from([("BNB".into(), dec!(0.1))]),
    }
}

fn fill(order: u128, strategy: &str, execution: ExecutionDebit) -> CapitalCommand {
    CapitalCommand::Fill {
        order: Uuid::from_u128(order),
        strategy: strategy.into(),
        execution,
    }
}

fn batch(order: u128, strategy: &str, executions: Vec<ExecutionDebit>) -> CapitalCommand {
    CapitalCommand::FillBatch {
        order: Uuid::from_u128(order),
        strategy: strategy.into(),
        executions,
    }
}

fn review(commands: &[CapitalCommand]) -> CapitalExecutionInventory {
    let (evidence, selected) = snapshot(commands);
    evidence.verify_execution_inventory(&selected).unwrap()
}

#[test]
fn first_seen_order_and_every_applied_occurrence_preserved_across_batches() {
    let a = debit("opaque/z");
    let b = debit("opaque/a");
    let report = review(&[
        reserve(9, "alpha", "USDT", "BTC"),
        batch(9, "alpha", vec![a.clone(), b.clone(), a.clone()]),
        fill(9, "alpha", b.clone()),
        CapitalCommand::Terminal {
            order: Uuid::from_u128(9),
            strategy: "alpha".into(),
            expected_fills: BTreeSet::from([a.fill_id.clone(), b.fill_id.clone()]),
        },
        fill(9, "alpha", a.clone()),
    ]);
    assert_eq!(report.executions.len(), 2);
    assert_eq!(report.executions[0].execution, a);
    assert_eq!(report.executions[1].execution, b);
    assert_eq!(report.executions[0].first_sequence, 2);
    assert_eq!(report.executions[0].first_operation, Uuid::from_u128(2));
    assert_eq!(report.executions[0].first_batch_index, Some(0));
    assert_eq!(report.executions[0].repeat_count, 2);
    assert_eq!(report.executions[1].first_batch_index, Some(1));
    assert_eq!(report.executions[1].repeat_count, 1);
    assert_eq!(
        report
            .occurrences
            .iter()
            .map(|o| (o.sequence, o.batch_index, o.repeated))
            .collect::<Vec<_>>(),
        vec![
            (2, Some(0), false),
            (2, Some(1), false),
            (2, Some(2), true),
            (3, None, true),
            (5, None, true)
        ]
    );
    assert_eq!(report.occurrences[4].operation, Uuid::from_u128(5));
    assert_eq!(report.total.unique_fills, 2);
    assert_eq!(report.total.repeated_fills, 3);
    assert_eq!(report.total.gross_spent["USDT"], dec!(40));
    assert_eq!(report.total.gross_received["BTC"], dec!(4));
    assert_eq!(report.total.fees["BNB"], dec!(0.2));
    assert_eq!(report.by_strategy["alpha"], report.total);
    assert!(!report.frozen);
    assert!(report.exact_local_flow_totals_match);
    assert!(!report.external_execution_identity_verified);
    assert!(!report.external_venue_reconciled);
    assert!(!report.regulatory_certification);
    assert!(!report.trading_authorization);
    assert_eq!(
        serde_json::from_slice::<CapitalExecutionInventory>(&serde_json::to_vec(&report).unwrap())
            .unwrap(),
        report
    );
}

#[test]
fn multiple_strategies_and_native_assets_never_net_fees_or_currency() {
    let mut a = debit("same-text-is-not-parsed");
    a.fees.insert("BTC".into(), dec!(0.2));
    a.fees.insert("USDT".into(), dec!(1));
    let mut b = debit("other-opaque-id");
    b.fees.insert("ETH".into(), dec!(0.5));
    let report = review(&[
        reserve(9, "alpha", "USDT", "BTC"),
        reserve(10, "beta", "USDC", "ETH"),
        fill(10, "beta", b.clone()),
        fill(9, "alpha", a.clone()),
        fill(9, "alpha", a),
    ]);
    assert_eq!(report.executions[0].strategy, "beta");
    assert_eq!(report.executions[0].spend_asset, "USDC");
    assert_eq!(report.executions[0].receive_asset, "ETH");
    assert_eq!(report.executions[1].strategy, "alpha");
    assert_eq!(
        report.total.gross_spent,
        Amounts::from([("USDT".into(), dec!(20)), ("USDC".into(), dec!(20))])
    );
    assert_eq!(
        report.total.gross_received,
        Amounts::from([("BTC".into(), dec!(2)), ("ETH".into(), dec!(2))])
    );
    assert_eq!(
        report.total.fees,
        Amounts::from([
            ("BTC".into(), dec!(0.2)),
            ("ETH".into(), dec!(0.5)),
            ("USDT".into(), dec!(1)),
            ("BNB".into(), dec!(0.2))
        ])
    );
    let alpha = &report.by_strategy["alpha"];
    assert_eq!((alpha.unique_fills, alpha.repeated_fills), (1, 1));
    assert_eq!(alpha.gross_received["BTC"], dec!(2));
    assert_eq!(alpha.fees["BTC"], dec!(0.2));
    let beta = &report.by_strategy["beta"];
    assert_eq!((beta.unique_fills, beta.repeated_fills), (1, 0));
    assert_eq!(beta.gross_received["ETH"], dec!(2));
    assert_eq!(beta.fees["ETH"], dec!(0.5));
}

#[test]
fn failed_atomic_batch_and_frozen_operations_never_create_partial_occurrences() {
    let a = debit("committed");
    let b = debit("must-not-be-committed");
    let mut conflicting = a.clone();
    conflicting.spent = dec!(21);
    let report = review(&[
        reserve(9, "alpha", "USDT", "BTC"),
        fill(9, "alpha", a.clone()),
        batch(9, "alpha", vec![b.clone(), conflicting]),
        fill(9, "alpha", a),
        fill(9, "alpha", b),
    ]);
    assert!(report.frozen);
    assert_eq!(report.non_applied_operations, 3);
    assert_eq!(report.executions.len(), 1);
    assert_eq!(report.occurrences.len(), 1);
    assert_eq!(report.total.unique_fills, 1);
    assert_eq!(report.total.repeated_fills, 0);
    assert_eq!(report.total.fees["BNB"], dec!(0.1));
}

#[test]
fn empty_and_refused_only_journals_do_not_imply_execution() {
    let empty = review(&[]);
    assert!(
        empty.executions.is_empty() && empty.occurrences.is_empty() && empty.by_strategy.is_empty()
    );
    assert_eq!(empty.total, CapitalExecutionFlows::default());
    let report = review(&[
        batch(9, "alpha", vec![]),
        reserve(9, "alpha", "USDT", "BTC"),
        CapitalCommand::RequestCancel {
            order: Uuid::from_u128(9),
            strategy: "alpha".into(),
        },
    ]);
    assert_eq!(report.total, CapitalExecutionFlows::default());
    assert!(report.by_strategy.is_empty());
    assert_eq!(report.non_applied_operations, 1);
}

#[test]
fn cross_order_identity_conflict_does_not_join_flows() {
    let a = debit("same");
    let report = review(&[
        reserve(9, "alpha", "USDT", "BTC"),
        reserve(10, "beta", "USDC", "ETH"),
        fill(9, "alpha", a.clone()),
        fill(10, "beta", a),
    ]);
    assert!(report.frozen);
    assert_eq!(report.non_applied_operations, 1);
    assert_eq!(report.executions.len(), 1);
    assert!(!report.by_strategy.contains_key("beta"));
}

#[test]
fn independent_selection_and_complete_native_replay_required() {
    let (mut evidence, selected) = snapshot(&[
        reserve(9, "alpha", "USDT", "BTC"),
        fill(9, "alpha", debit("id")),
    ]);
    let bad = JournalSelection {
        journal_sha256: "f".repeat(64),
        ..selected.clone()
    };
    assert!(evidence.verify_execution_inventory(&bad).is_err());
    let bad = JournalSelection {
        account: "other".into(),
        ..selected.clone()
    };
    assert!(evidence.verify_execution_inventory(&bad).is_err());
    let bad = JournalSelection {
        sequence: 1,
        ..selected.clone()
    };
    assert!(evidence.verify_execution_inventory(&bad).is_err());
    evidence.journal[1].3 = serde_json::to_string(&CapitalOutcome::Frozen).unwrap();
    assert!(evidence.verify_execution_inventory(&selected).is_err());
    let (mut evidence, selected) = snapshot(&[
        reserve(9, "alpha", "USDT", "BTC"),
        fill(9, "alpha", debit("id")),
    ]);
    evidence.stored = evidence.genesis.clone();
    assert!(evidence.verify_execution_inventory(&selected).is_err());
    let (mut evidence, selected) = snapshot(&[
        reserve(9, "alpha", "USDT", "BTC"),
        fill(9, "alpha", debit("id")),
    ]);
    evidence.journal[1].1 = evidence.journal[0].1;
    assert!(evidence.verify_execution_inventory(&selected).is_err());
}

#[test]
fn exact_amount_addition_refuses_rounding_and_overflow() {
    assert_eq!(exact_add(dec!(0.1), dec!(0.02)), Some(dec!(0.12)));
    assert_eq!(
        exact_add(
            dec!(0.0000000000000000000000000001),
            dec!(0.0000000000000000000000000001)
        ),
        Some(dec!(0.0000000000000000000000000002))
    );
    assert_eq!(exact_add(Decimal::MAX, Decimal::ONE), None);
    assert_eq!(
        exact_add(Decimal::MAX, dec!(0.0000000000000000000000000001)),
        None
    );
    assert_eq!(exact_add(dec!(1), dec!(-1)), None);
}

#[test]
fn applied_occurrence_capacity_includes_repeats_and_never_truncates() {
    let execution = debit("same");
    let order = Uuid::from_u128(9);
    let reservation = Reservation {
        strategy: "alpha".into(),
        spend_asset: "USDT".into(),
        receive_asset: "BTC".into(),
        remaining: Amounts::new(),
        fills: BTreeSet::from([execution.fill_id.clone()]),
        cancel_requested: false,
        terminal: true,
    };
    let mut builder = InventoryBuilder::default();
    let occurrence = CapitalExecutionOccurrence {
        sequence: 2,
        operation: Uuid::from_u128(2),
        batch_index: Some(0),
        fill_id: execution.fill_id.clone(),
        repeated: false,
    };
    for _ in 0..MAX_EXECUTION_OCCURRENCES {
        builder
            .record(occurrence.clone(), order, &reservation, execution.clone())
            .unwrap();
    }
    assert_eq!(builder.total.unique_fills, 1);
    assert_eq!(
        builder.total.repeated_fills,
        MAX_EXECUTION_OCCURRENCES as u64 - 1
    );
    assert!(
        builder
            .record(occurrence, order, &reservation, execution)
            .is_err()
    );
    assert_eq!(builder.occurrences.len(), MAX_EXECUTION_OCCURRENCES);
}
