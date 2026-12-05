use super::*;
use rust_decimal_macros::dec;

fn reserve(order: Uuid, strategy: &str, amount: Decimal) -> CapitalCommand {
    CapitalCommand::Reserve {
        order,
        strategy: strategy.into(),
        spend_asset: "USDT".into(),
        receive_asset: "BTC".into(),
        budget: Amounts::from([("USDT".into(), amount), ("BNB".into(), dec!(1))]),
    }
}

fn fill(order: Uuid, spent: Decimal) -> CapitalCommand {
    CapitalCommand::Fill {
        order,
        strategy: "alpha".into(),
        execution: ExecutionDebit {
            fill_id: "binance/BTCUSDT/123".into(),
            spent,
            received: dec!(2),
            fees: Amounts::from([
                ("USDT".into(), dec!(1)),
                ("BTC".into(), dec!(0.1)),
                ("BNB".into(), dec!(0.2)),
            ]),
        },
    }
}

#[test]
fn shared_reservations_hold_until_complete_authoritative_terminal() {
    let mut state = AccountCapitalState::new(Amounts::from([
        ("USDT".into(), dec!(100)),
        ("BNB".into(), dec!(2)),
    ]))
    .unwrap();
    let order = Uuid::from_u128(1);
    let other = Uuid::from_u128(2);
    assert_eq!(
        state.apply(&reserve(order, "alpha", dec!(80))),
        CapitalOutcome::Applied
    );
    assert_eq!(state.available("USDT"), Some(dec!(20)));
    assert_eq!(
        state.apply(&reserve(other, "beta", dec!(21))),
        CapitalOutcome::Refused
    );
    let execution = fill(order, dec!(40));
    assert_eq!(state.apply(&execution), CapitalOutcome::Applied);
    assert_eq!(state.balances()["USDT"], dec!(59));
    assert_eq!(state.balances()["BTC"], dec!(1.9));
    assert_eq!(state.balances()["BNB"], dec!(1.8));
    assert_eq!(state.available("USDT"), Some(dec!(20)));
    assert_eq!(state.available("BNB"), Some(dec!(1)));
    let prior = state.clone();
    assert_eq!(state.apply(&execution), CapitalOutcome::Applied);
    assert_eq!(state, prior);
    assert_eq!(
        state.apply(&CapitalCommand::RequestCancel {
            order,
            strategy: "alpha".into(),
        }),
        CapitalOutcome::Applied
    );
    assert_eq!(state.available("USDT"), Some(dec!(20)));
    let mut terminal = CapitalCommand::Terminal {
        order,
        strategy: "alpha".into(),
        expected_fills: BTreeSet::new(),
    };
    assert_eq!(state.apply(&terminal), CapitalOutcome::Refused);
    assert_eq!(state.available("USDT"), Some(dec!(20)));
    if let CapitalCommand::Terminal { expected_fills, .. } = &mut terminal {
        expected_fills.insert("binance/BTCUSDT/123".into());
    }
    assert_eq!(state.apply(&terminal), CapitalOutcome::Applied);
    assert_eq!(state.available("USDT"), Some(dec!(59)));
    assert_eq!(state.available("BNB"), Some(dec!(1.8)));
    assert_eq!(
        state.apply(&reserve(other, "beta", dec!(59))),
        CapitalOutcome::Applied
    );
    assert_eq!(state.available("USDT"), Some(Decimal::ZERO));
}

#[test]
fn over_budget_authoritative_fill_freezes_without_partial_debits() {
    let mut state = AccountCapitalState::new(Amounts::from([
        ("USDT".into(), dec!(100)),
        ("BNB".into(), dec!(2)),
    ]))
    .unwrap();
    let order = Uuid::from_u128(1);
    assert_eq!(
        state.apply(&reserve(order, "alpha", dec!(80))),
        CapitalOutcome::Applied
    );
    let prior = state.clone();
    assert_eq!(state.apply(&fill(order, dec!(80))), CapitalOutcome::Frozen);
    assert_eq!(state.balances(), prior.balances());
    assert_eq!(state.reservations(), prior.reservations());
    assert!(state.frozen());
    assert_eq!(state.available("USDT"), None);
    assert_eq!(
        state.apply(&reserve(Uuid::from_u128(2), "beta", dec!(1))),
        CapitalOutcome::Frozen
    );
}

#[test]
fn conflicting_fill_identity_and_late_fill_after_terminal_fail_closed() {
    let mut state = AccountCapitalState::new(Amounts::from([
        ("USDT".into(), dec!(100)),
        ("BNB".into(), dec!(2)),
    ]))
    .unwrap();
    let order = Uuid::from_u128(1);
    assert_eq!(
        state.apply(&reserve(order, "alpha", dec!(80))),
        CapitalOutcome::Applied
    );
    let mut terminal_state = state.clone();
    assert_eq!(
        terminal_state.apply(&CapitalCommand::Terminal {
            order,
            strategy: "alpha".into(),
            expected_fills: BTreeSet::new(),
        }),
        CapitalOutcome::Applied
    );
    assert_eq!(
        terminal_state.apply(&fill(order, dec!(10))),
        CapitalOutcome::Frozen
    );
    assert_eq!(state.apply(&fill(order, dec!(10))), CapitalOutcome::Applied);
    assert_eq!(state.apply(&fill(order, dec!(11))), CapitalOutcome::Frozen);
    assert!(state.frozen());
}

#[test]
fn fee_asset_is_reserved_account_wide_even_with_disjoint_spend_assets() {
    let mut state = AccountCapitalState::new(Amounts::from([
        ("USDT".into(), dec!(100)),
        ("EURC".into(), dec!(100)),
        ("BNB".into(), dec!(1)),
    ]))
    .unwrap();
    assert_eq!(
        state.apply(&reserve(Uuid::from_u128(1), "alpha", dec!(50))),
        CapitalOutcome::Applied
    );
    assert_eq!(
        state.apply(&CapitalCommand::Reserve {
            order: Uuid::from_u128(2),
            strategy: "beta".into(),
            spend_asset: "EURC".into(),
            receive_asset: "ETH".into(),
            budget: Amounts::from([("EURC".into(), dec!(50)), ("BNB".into(), dec!(0.1))]),
        }),
        CapitalOutcome::Refused
    );
}
#[test]
fn fill_batch_commits_all_native_fees_and_deduplicates_exact_retries() {
    let mut state = AccountCapitalState::new(Amounts::from([
        ("USDT".into(), dec!(100)),
        ("BNB".into(), dec!(2)),
    ]))
    .unwrap();
    let order = Uuid::from_u128(31);
    assert_eq!(
        state.apply(&reserve(order, "alpha", dec!(80))),
        CapitalOutcome::Applied
    );
    let executions = vec![
        ExecutionDebit {
            fill_id: "venue/BTCUSDT/31".into(),
            spent: dec!(20),
            received: dec!(1),
            fees: Amounts::from([("USDT".into(), dec!(1)), ("BNB".into(), dec!(0.1))]),
        },
        ExecutionDebit {
            fill_id: "venue/BTCUSDT/32".into(),
            spent: dec!(20),
            received: dec!(1),
            fees: Amounts::from([("USDT".into(), dec!(1)), ("BNB".into(), dec!(0.1))]),
        },
    ];
    let batch = CapitalCommand::FillBatch {
        order,
        strategy: "alpha".into(),
        executions: executions.clone(),
    };
    assert_eq!(state.apply(&batch), CapitalOutcome::Applied);
    let after = state.clone();
    assert_eq!(state.apply(&batch), CapitalOutcome::Applied);
    assert_eq!(state, after);
    assert_eq!(state.balances()["USDT"], dec!(58));
    assert_eq!(state.balances()["BTC"], dec!(2));
    assert_eq!(state.balances()["BNB"], dec!(1.8));
    assert_eq!(state.reservations()[&order].fills.len(), 2);
    assert_eq!(state.available("USDT"), Some(dec!(20)));
}

#[test]
fn over_budget_later_fill_freezes_batch_without_partial_debits() {
    let opening = Amounts::from([("USDT".into(), dec!(100)), ("BNB".into(), dec!(2))]);
    let mut state = AccountCapitalState::new(opening.clone()).unwrap();
    let order = Uuid::from_u128(32);
    assert_eq!(
        state.apply(&reserve(order, "alpha", dec!(50))),
        CapitalOutcome::Applied
    );
    let batch = CapitalCommand::FillBatch {
        order,
        strategy: "alpha".into(),
        executions: vec![
            ExecutionDebit {
                fill_id: "venue/BTCUSDT/33".into(),
                spent: dec!(10),
                received: dec!(1),
                fees: Amounts::new(),
            },
            ExecutionDebit {
                fill_id: "venue/BTCUSDT/34".into(),
                spent: dec!(45),
                received: dec!(1),
                fees: Amounts::new(),
            },
        ],
    };
    assert_eq!(state.apply(&batch), CapitalOutcome::Frozen);
    assert!(state.frozen());
    assert_eq!(state.balances(), &opening);
    assert!(state.reservations()[&order].fills.is_empty());
    assert_eq!(state.reservations()[&order].remaining["USDT"], dec!(50));
}

#[test]
fn conflicting_fill_identity_in_batch_freezes_without_partial_debits() {
    let opening = Amounts::from([("USDT".into(), dec!(100)), ("BNB".into(), dec!(2))]);
    let mut state = AccountCapitalState::new(opening.clone()).unwrap();
    let order = Uuid::from_u128(34);
    assert_eq!(
        state.apply(&reserve(order, "alpha", dec!(50))),
        CapitalOutcome::Applied
    );
    let command = CapitalCommand::FillBatch {
        order,
        strategy: "alpha".into(),
        executions: vec![
            ExecutionDebit {
                fill_id: "venue/BTCUSDT/conflict".into(),
                spent: dec!(10),
                received: dec!(1),
                fees: Amounts::new(),
            },
            ExecutionDebit {
                fill_id: "venue/BTCUSDT/conflict".into(),
                spent: dec!(11),
                received: dec!(1),
                fees: Amounts::new(),
            },
        ],
    };
    assert_eq!(state.apply(&command), CapitalOutcome::Frozen);
    assert!(state.frozen());
    assert_eq!(state.balances(), &opening);
    assert!(state.reservations()[&order].fills.is_empty());
}

#[test]
fn invalid_batch_size_is_refused_without_freezing_account() {
    let mut state = AccountCapitalState::new(Amounts::from([
        ("USDT".into(), dec!(100)),
        ("BNB".into(), dec!(2)),
    ]))
    .unwrap();
    let order = Uuid::from_u128(33);
    assert_eq!(
        state.apply(&reserve(order, "alpha", dec!(50))),
        CapitalOutcome::Applied
    );
    let command = CapitalCommand::FillBatch {
        order,
        strategy: "alpha".into(),
        executions: Vec::new(),
    };
    assert_eq!(state.apply(&command), CapitalOutcome::Refused);
    let oversized = CapitalCommand::FillBatch {
        order,
        strategy: "alpha".into(),
        executions: (0..=MAX_FILL_BATCH_SIZE)
            .map(|index| ExecutionDebit {
                fill_id: format!("venue/BTCUSDT/{index}"),
                spent: dec!(1),
                received: dec!(1),
                fees: Amounts::new(),
            })
            .collect(),
    };
    assert_eq!(state.apply(&oversized), CapitalOutcome::Refused);
    assert!(!state.frozen());
    assert_eq!(state.balances()["USDT"], dec!(100));
}

#[cfg(test)]
mod portfolio_tests {
    use super::*;
    use apexes_risk::portfolio::AssetExposureLimit;
    use rust_decimal_macros::dec;

    fn state() -> AccountCapitalState {
        AccountCapitalState::new_with_limits(
            Amounts::from([("USDT".into(), dec!(100)), ("BTC".into(), dec!(1))]),
            PortfolioLimits {
                assets: BTreeMap::from([
                    (
                        "USDT".into(),
                        AssetExposureLimit {
                            max_quantity: dec!(200),
                            weight: Decimal::ZERO,
                        },
                    ),
                    (
                        "BTC".into(),
                        AssetExposureLimit {
                            max_quantity: dec!(3),
                            weight: dec!(10),
                        },
                    ),
                    (
                        "ETH".into(),
                        AssetExposureLimit {
                            max_quantity: dec!(10),
                            weight: dec!(2),
                        },
                    ),
                ]),
                max_weighted_exposure: dec!(30),
            },
        )
        .unwrap()
    }

    fn reserve(order: u128, asset: &str, received: Decimal) -> CapitalCommand {
        CapitalCommand::ReserveExposed {
            order: Uuid::from_u128(order),
            strategy: format!("strategy-{order}"),
            spend_asset: "USDT".into(),
            receive_asset: asset.into(),
            budget: Amounts::from([("USDT".into(), dec!(20))]),
            max_received: received,
        }
    }

    fn fill(received: Decimal) -> CapitalCommand {
        CapitalCommand::Fill {
            order: Uuid::from_u128(1),
            strategy: "strategy-1".into(),
            execution: ExecutionDebit {
                fill_id: "venue/BTCUSDT/1".into(),
                spent: dec!(10),
                received,
                fees: Amounts::from([("BTC".into(), dec!(0.1))]),
            },
        }
    }

    #[test]
    fn detailed_application_classifies_missing_policy_batch_and_terminal_refusals() {
        let mut state = AccountCapitalState::new(Amounts::from([
            ("USDT".into(), dec!(100)),
            ("BNB".into(), dec!(2)),
        ]))
        .unwrap();
        let cases = [
            (
                CapitalCommand::ReserveExposed {
                    order: Uuid::from_u128(201),
                    strategy: "alpha".into(),
                    spend_asset: "USDT".into(),
                    receive_asset: "BTC".into(),
                    budget: Amounts::from([("USDT".into(), dec!(1))]),
                    max_received: Decimal::ZERO,
                },
                CapitalRefusalReason::MissingPortfolioPolicy,
            ),
            (
                CapitalCommand::Reconcile {
                    balances: state.balances().clone(),
                    working_orders: BTreeSet::new(),
                    fill_ids: BTreeSet::new(),
                },
                CapitalRefusalReason::ReconciliationRequiresPortfolioPolicy,
            ),
            (
                CapitalCommand::FillBatch {
                    order: Uuid::from_u128(201),
                    strategy: "alpha".into(),
                    executions: Vec::new(),
                },
                CapitalRefusalReason::EmptyOrOversizedFillBatch,
            ),
            (
                CapitalCommand::RequestCancel {
                    order: Uuid::from_u128(999),
                    strategy: "missing".into(),
                },
                CapitalRefusalReason::UnknownOrder,
            ),
        ];
        for (command, expected) in cases {
            let (outcome, reason) = state.apply_detailed(&command);
            assert_eq!(outcome, CapitalOutcome::Refused);
            assert_eq!(reason, Some(expected));
            assert!(!state.frozen());
        }
        assert_eq!(
            state.apply(&CapitalCommand::Reserve {
                order: Uuid::from_u128(202),
                strategy: "alpha".into(),
                spend_asset: "USDT".into(),
                receive_asset: "BTC".into(),
                budget: Amounts::from([("USDT".into(), dec!(10))]),
            }),
            CapitalOutcome::Applied
        );
        let (outcome, reason) = state.apply_detailed(&CapitalCommand::RequestCancel {
            order: Uuid::from_u128(202),
            strategy: "other".into(),
        });
        assert_eq!(outcome, CapitalOutcome::Refused);
        assert_eq!(reason, Some(CapitalRefusalReason::CancelNotAllowed));
        let (outcome, reason) = state.apply_detailed(&CapitalCommand::Terminal {
            order: Uuid::from_u128(202),
            strategy: "alpha".into(),
            expected_fills: BTreeSet::from(["missing-fill".into()]),
        });
        assert_eq!(outcome, CapitalOutcome::Refused);
        assert_eq!(reason, Some(CapitalRefusalReason::TerminalEvidenceMismatch));
    }

    #[test]
    fn detailed_application_classifies_strategy_attribution_refusals() {
        let limits = PortfolioLimits {
            assets: BTreeMap::from([
                (
                    "USDT".into(),
                    AssetExposureLimit {
                        max_quantity: dec!(200),
                        weight: Decimal::ZERO,
                    },
                ),
                (
                    "BTC".into(),
                    AssetExposureLimit {
                        max_quantity: dec!(3),
                        weight: dec!(10),
                    },
                ),
                (
                    "ETH".into(),
                    AssetExposureLimit {
                        max_quantity: dec!(10),
                        weight: dec!(2),
                    },
                ),
            ]),
            max_weighted_exposure: dec!(30),
        };
        let mut state = AccountCapitalState::new_orchestrated(
            Amounts::from([("USDT".into(), dec!(100)), ("BTC".into(), dec!(1))]),
            limits,
            BTreeMap::from([
                ("alpha".into(), Amounts::from([("USDT".into(), dec!(10))])),
                (
                    "beta".into(),
                    Amounts::from([("USDT".into(), dec!(90)), ("BTC".into(), dec!(1))]),
                ),
            ]),
            Amounts::from([
                ("USDT".into(), Decimal::ONE),
                ("BTC".into(), dec!(100)),
                ("ETH".into(), Decimal::ONE),
            ]),
        )
        .unwrap();
        let command = |strategy: &str, amount| CapitalCommand::ReserveExposed {
            order: Uuid::from_u128(301),
            strategy: strategy.into(),
            spend_asset: "USDT".into(),
            receive_asset: "BTC".into(),
            budget: Amounts::from([("USDT".into(), amount)]),
            max_received: dec!(1),
        };
        let (outcome, reason) = state.apply_detailed(&command("missing", dec!(1)));
        assert_eq!(outcome, CapitalOutcome::Refused);
        assert_eq!(
            reason,
            Some(CapitalRefusalReason::StrategyAllocationUnavailable)
        );
        let (outcome, reason) = state.apply_detailed(&command("alpha", dec!(20)));
        assert_eq!(outcome, CapitalOutcome::Refused);
        assert_eq!(reason, Some(CapitalRefusalReason::StrategyBudgetExceeded));
    }

    #[test]
    fn detailed_application_classifies_policy_and_exposure_refusals() {
        let mut unbound = AccountCapitalState::new(Amounts::from([
            ("USDT".into(), dec!(100)),
            ("BTC".into(), dec!(1)),
        ]))
        .unwrap();
        let (outcome, reason) = unbound.apply_detailed(&CapitalCommand::Reserve {
            order: Uuid::from_u128(1),
            strategy: "legacy".into(),
            spend_asset: "USDT".into(),
            receive_asset: "BTC".into(),
            budget: Amounts::from([("USDT".into(), dec!(10))]),
        });
        assert_eq!(outcome, CapitalOutcome::Applied);
        assert_eq!(reason, None);
        let (outcome, reason) = unbound.apply_detailed(&CapitalCommand::ReserveExposed {
            order: Uuid::from_u128(2),
            strategy: "alpha".into(),
            spend_asset: "USDT".into(),
            receive_asset: "BTC".into(),
            budget: Amounts::from([("USDT".into(), dec!(10))]),
            max_received: dec!(1),
        });
        assert_eq!(outcome, CapitalOutcome::Refused);
        assert_eq!(reason, Some(CapitalRefusalReason::MissingPortfolioPolicy));

        let mut bounded = state();
        let (outcome, reason) = bounded.apply_detailed(&CapitalCommand::ReserveExposed {
            order: Uuid::from_u128(3),
            strategy: "alpha".into(),
            spend_asset: "USDT".into(),
            receive_asset: "BTC".into(),
            budget: Amounts::from([("USDT".into(), dec!(1))]),
            max_received: Decimal::ZERO,
        });
        assert_eq!(outcome, CapitalOutcome::Refused);
        assert_eq!(reason, Some(CapitalRefusalReason::InvalidExposureLimit));
        let (outcome, reason) = bounded.apply_detailed(&CapitalCommand::Reserve {
            order: Uuid::from_u128(3),
            strategy: "legacy".into(),
            spend_asset: "USDT".into(),
            receive_asset: "BTC".into(),
            budget: Amounts::from([("USDT".into(), dec!(1))]),
        });
        assert_eq!(outcome, CapitalOutcome::Refused);
        assert_eq!(
            reason,
            Some(CapitalRefusalReason::PortfolioPolicyRequiresExposedReservation)
        );
        let (outcome, reason) = bounded.apply_detailed(&reserve(4, "BTC", dec!(3)));
        assert_eq!(outcome, CapitalOutcome::Refused);
        assert_eq!(reason, Some(CapitalRefusalReason::ExposureLimitExceeded));
    }

    #[test]
    fn gross_pending_receipts_and_filled_balances_share_account_limits() {
        let mut state = state();
        assert_eq!(
            state.apply(&CapitalCommand::Reserve {
                order: Uuid::from_u128(99),
                strategy: "legacy".into(),
                spend_asset: "USDT".into(),
                receive_asset: "BTC".into(),
                budget: Amounts::from([("USDT".into(), dec!(1))]),
            }),
            CapitalOutcome::Refused
        );
        assert_eq!(
            state.apply(&reserve(1, "BTC", dec!(2))),
            CapitalOutcome::Applied
        );
        assert_eq!(
            state.apply(&reserve(2, "ETH", dec!(1))),
            CapitalOutcome::Refused
        );
        assert_eq!(
            state.apply(&reserve(2, "BTC", dec!(0.1))),
            CapitalOutcome::Refused
        );
        let debit = fill(dec!(1));
        assert_eq!(state.apply(&debit), CapitalOutcome::Applied);
        assert_eq!(state.apply(&debit), CapitalOutcome::Applied);
        assert_eq!(state.balances()["BTC"], dec!(1.9));
        let review = state.exposure_review().unwrap().unwrap();
        assert_eq!(review.assets["BTC"].filled, dec!(1.9));
        assert_eq!(review.assets["BTC"].pending_receipts, dec!(1));
        assert_eq!(review.assets["BTC"].worst_case, dec!(2.9));
        assert_eq!(
            review.weighted_exposure,
            state.exposure().unwrap().unwrap().weighted_exposure
        );

        assert_eq!(
            state.exposure().unwrap().unwrap().worst_case["BTC"],
            dec!(2.9)
        );
        assert_eq!(
            state.apply(&CapitalCommand::RequestCancel {
                order: Uuid::from_u128(1),
                strategy: "strategy-1".into(),
            }),
            CapitalOutcome::Applied
        );
        assert_eq!(
            state.apply(&reserve(2, "ETH", dec!(1))),
            CapitalOutcome::Refused
        );
        assert_eq!(
            state.apply(&CapitalCommand::Terminal {
                order: Uuid::from_u128(1),
                strategy: "strategy-1".into(),
                expected_fills: BTreeSet::from(["venue/BTCUSDT/1".into()]),
            }),
            CapitalOutcome::Applied
        );
        assert_eq!(
            state.apply(&reserve(2, "ETH", dec!(5))),
            CapitalOutcome::Applied
        );
        assert_eq!(
            state.exposure().unwrap().unwrap().weighted_exposure,
            dec!(29)
        );
    }

    #[test]
    fn reconciliation_disagreement_and_excess_execution_freeze() {
        let mut state = state();
        assert_eq!(
            state.apply(&reserve(1, "BTC", dec!(1))),
            CapitalOutcome::Applied
        );
        let mut excess = state.clone();
        assert_eq!(excess.apply(&fill(dec!(2))), CapitalOutcome::Frozen);
        assert_eq!(excess.balances(), state.balances());
        let evidence = CapitalCommand::Reconcile {
            balances: state.balances().clone(),
            working_orders: BTreeSet::from([Uuid::from_u128(1)]),
            fill_ids: BTreeSet::new(),
        };
        assert_eq!(state.apply(&evidence), CapitalOutcome::Applied);
        let CapitalCommand::Reconcile {
            balances, fill_ids, ..
        } = evidence
        else {
            unreachable!()
        };
        assert_eq!(
            state.apply(&CapitalCommand::Reconcile {
                balances,
                working_orders: BTreeSet::new(),
                fill_ids,
            }),
            CapitalOutcome::Frozen
        );
        assert_eq!(
            state.apply(&reserve(2, "ETH", dec!(1))),
            CapitalOutcome::Frozen
        );
    }
}
