//! Scoped v2 admission must not commit one side of a rejected callback.
//! Legacy v1 and unscoped scripts deliberately retain their old behavior.
use super::*;
use apexes_core::{Fill, FillId, OrderId};
use apexes_strategy::{
    AttemptStage, FillOutcome, FillSource, OrderOutcome, OrderOutcomeKind, ParentOrderId,
    ParentOutcome, ParentOutcomeKind, TerminalKind, TerminalOutcome, drift_dsl::WarmupError,
};

fn transactional_candidate() -> DriftScriptStrategy {
    DriftScriptStrategy::from_file_with_scoped_global_checkpoints(
        &fixture_path("checkpoint_globals_transaction.drift"),
        HashMap::new(),
        &instruments(),
    )
    .unwrap()
}

fn warmup_event(step: u64, price: Decimal, instrument: &Instrument) -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: instrument.symbol.clone(),
        venue: instrument.venue,
        price,
        quantity: dec!(1),
        side: None,
        trade_id: None,
        timestamp: cursor(step).observed_at,
    })
}

fn assert_unchanged(strategy: &DriftScriptStrategy, previous: &str) {
    assert_eq!(strategy.checkpoint_payload().unwrap(), previous);
}

fn quantity(intents: Vec<apexes_strategy::OrderIntent>) -> Decimal {
    assert_eq!(intents.len(), 1);
    intents[0].quantity
}

#[test]
fn invalid_return_does_not_commit_nested_globals_or_symbol_state() {
    with_runtime(|| {
        let mut strategy = transactional_candidate();
        let instrument = &instruments()[0];
        assert_eq!(
            quantity(run_step(&mut strategy, 1, dec!(100), instrument)),
            dec!(3)
        );
        let previous = strategy.checkpoint_payload().unwrap();
        assert!(run_step(&mut strategy, 2, dec!(990), instrument).is_empty());
        assert_unchanged(&strategy, &previous);
        assert_eq!(
            quantity(run_step(&mut strategy, 3, dec!(101), instrument)),
            dec!(6)
        );
    });
}

#[test]
fn refused_symbol_state_discards_exported_global_changes_and_intents() {
    with_runtime(|| {
        let mut strategy = transactional_candidate();
        let universe = instruments();
        let previous = strategy.checkpoint_payload().unwrap();
        assert!(run_step(&mut strategy, 1, dec!(991), &universe[0]).is_empty());
        assert_unchanged(&strategy, &previous);
        assert_eq!(
            quantity(run_step(&mut strategy, 2, dec!(100), &universe[0])),
            dec!(3)
        );
        assert_eq!(
            quantity(run_step(&mut strategy, 3, dec!(101), &universe[1])),
            dec!(5)
        );
        let previous = strategy.checkpoint_payload().unwrap();
        assert!(run_step(&mut strategy, 4, dec!(991), &universe[2]).is_empty());
        assert_unchanged(&strategy, &previous);
        assert_eq!(
            quantity(run_step(&mut strategy, 5, dec!(102), &universe[2])),
            dec!(7)
        );
    });
}

#[test]
fn runtime_error_rolls_back_after_prior_valid_decisions() {
    with_runtime(|| {
        let mut strategy = transactional_candidate();
        let instrument = &instruments()[0];
        run_step(&mut strategy, 1, dec!(100), instrument);
        let previous = strategy.checkpoint_payload().unwrap();
        assert!(run_step(&mut strategy, 2, dec!(993), instrument).is_empty());
        assert_unchanged(&strategy, &previous);
        assert_eq!(
            quantity(run_step(&mut strategy, 3, dec!(101), instrument)),
            dec!(6)
        );
    });
}

#[test]
fn unsupported_export_values_reject_even_a_valid_order_return() {
    with_runtime(|| {
        let mut strategy = transactional_candidate();
        let instrument = &instruments()[0];
        for (index, price) in [dec!(992), dec!(994), dec!(995)].into_iter().enumerate() {
            let before = strategy.checkpoint_payload().unwrap();
            assert!(
                run_step(&mut strategy, index as u64 + 1, price, instrument).is_empty(),
                "unsupported value for price {price}"
            );
            assert_unchanged(&strategy, &before);
        }
        assert_eq!(
            quantity(run_step(&mut strategy, 4, dec!(100), instrument)),
            dec!(3)
        );
    });
}

#[test]
fn valid_empty_return_commits_state_without_emitting_intents() {
    with_runtime(|| {
        let mut strategy = transactional_candidate();
        let instrument = &instruments()[0];
        let before = strategy.checkpoint_payload().unwrap();
        assert!(run_step(&mut strategy, 1, dec!(996), instrument).is_empty());
        assert_ne!(strategy.checkpoint_payload().unwrap(), before);
        assert_eq!(
            quantity(run_step(&mut strategy, 2, dec!(100), instrument)),
            dec!(6)
        );
    });
}

#[test]
fn checkpoint_continuation_matches_reference_that_skipped_rejected_callbacks() {
    with_runtime(|| {
        let mut reference = transactional_candidate();
        let mut interrupted = transactional_candidate();
        let universe = instruments();
        let identity = identity(&reference);
        let mut valid_steps = 0;
        for (index, price) in [
            dec!(100),
            dec!(990),
            dec!(101),
            dec!(991),
            dec!(992),
            dec!(102),
            dec!(993),
            dec!(994),
            dec!(995),
            dec!(996),
        ]
        .into_iter()
        .enumerate()
        {
            let step = index as u64 + 1;
            let instrument = &universe[index % universe.len()];
            let actual = run_step(&mut interrupted, step, price, instrument);
            if (dec!(990)..=dec!(995)).contains(&price) {
                assert!(actual.is_empty());
            } else {
                valid_steps += 1;
                let expected = run_step(&mut reference, step, price, instrument);
                assert_eq!(format!("{actual:?}"), format!("{expected:?}"));
            }
            assert_eq!(
                checkpoint::capture(&interrupted, identity.clone(), cursor(step)).unwrap(),
                checkpoint::capture(&reference, identity.clone(), cursor(step)).unwrap()
            );
        }
        assert_eq!(valid_steps, 4);
        let bytes = checkpoint::capture(&interrupted, identity.clone(), cursor(10)).unwrap();
        let mut restored = transactional_candidate();
        checkpoint::restore(
            &mut restored,
            transactional_candidate(),
            &bytes,
            &identity,
            cursor(10),
        )
        .unwrap();
        for step in 11..=20 {
            let instrument = &universe[(step as usize - 1) % universe.len()];
            let expected = run_step(&mut reference, step, dec!(120), instrument);
            let actual = run_step(&mut restored, step, dec!(120), instrument);
            assert_eq!(format!("{actual:?}"), format!("{expected:?}"));
            assert_eq!(
                checkpoint::capture(&restored, identity.clone(), cursor(step)).unwrap(),
                checkpoint::capture(&reference, identity.clone(), cursor(step)).unwrap()
            );
        }
    });
}

#[test]
fn successful_warmup_commits_both_state_domains() {
    with_runtime(|| {
        let mut strategy = transactional_candidate();
        let instrument = &instruments()[0];
        let before = strategy.checkpoint_payload().unwrap();
        let event = warmup_event(1, dec!(100), instrument);
        strategy
            .warmup_observation(&event, cursor(1).observed_at)
            .unwrap();
        assert_ne!(strategy.checkpoint_payload().unwrap(), before);
        assert_eq!(
            quantity(run_step(&mut strategy, 2, dec!(101), instrument)),
            dec!(6)
        );
    });
}

#[test]
fn rejected_warmup_does_not_admit_exported_or_symbol_state() {
    with_runtime(|| {
        for (price, expected) in [
            (dec!(990), WarmupError::NonemptyReturn),
            (dec!(991), WarmupError::State),
            (dec!(992), WarmupError::State),
            (dec!(994), WarmupError::State),
        ] {
            // Separate isolated candidate per the offline warm-up contract.
            let mut candidate = transactional_candidate();
            let previous = candidate.checkpoint_payload().unwrap();
            let event = warmup_event(1, price, &instruments()[0]);
            assert_eq!(
                candidate.warmup_observation(&event, cursor(1).observed_at),
                Err(expected)
            );
            assert_unchanged(&candidate, &previous);
        }
    });
}

#[test]
fn v1_and_unscoped_callbacks_keep_legacy_nontransactional_globals() {
    with_runtime(|| {
        let path = fixture_path("checkpoint_globals_transaction.drift");
        let universe = instruments();
        for mut strategy in [
            DriftScriptStrategy::from_file(&path).unwrap(),
            DriftScriptStrategy::from_file_with_scoped_checkpoints(
                &path,
                HashMap::new(),
                &universe,
            )
            .unwrap(),
        ] {
            assert!(run_step(&mut strategy, 1, dec!(990), &universe[0]).is_empty());
            // The scoped write was discarded, but both ordinary global
            // counters retained the rejected attempt under legacy semantics.
            assert_eq!(
                quantity(run_step(&mut strategy, 2, dec!(100), &universe[0])),
                dec!(5)
            );
        }
    });
}

#[test]
fn direct_outcome_admits_valid_exports_and_rolls_back_unsupported_exports() {
    with_runtime(|| {
        let mut strategy = transactional_candidate();
        let instrument = &instruments()[0];
        let intent = run_step(&mut strategy, 1, dec!(100), instrument).remove(0);
        let before = strategy.checkpoint_payload().unwrap();
        strategy.on_order_outcome(&OrderOutcome {
            intent_id: None,
            at: cursor(2).observed_at,
            stage: AttemptStage::Decision,
            intent: &intent,
            kind: OrderOutcomeKind::Rejected {
                code: "risk_rejected",
            },
        });
        assert_unchanged(&strategy, &before);

        strategy.on_order_outcome(&OrderOutcome {
            intent_id: None,
            at: cursor(2).observed_at,
            stage: AttemptStage::Decision,
            intent: &intent,
            kind: OrderOutcomeKind::Scheduled,
        });
        assert_ne!(strategy.checkpoint_payload().unwrap(), before);
        assert_eq!(
            quantity(run_step(&mut strategy, 3, dec!(101), instrument)),
            dec!(8)
        );
    });
}

#[test]
fn fill_notification_with_unsupported_export_preserves_previous_image() {
    with_runtime(|| {
        let mut strategy = transactional_candidate();
        let instrument = &instruments()[0];
        run_step(&mut strategy, 1, dec!(100), instrument);
        let before = strategy.checkpoint_payload().unwrap();
        let fill = Fill {
            id: FillId(uuid::Uuid::from_u128(1)),
            order_id: OrderId(uuid::Uuid::from_u128(2)),
            symbol: instrument.symbol.clone(),
            venue: instrument.venue,
            side: Side::Buy,
            price: dec!(100),
            quantity: dec!(1),
            fee: dec!(0.01),
            fee_currency: Some("USDT".into()),
            filled_at: cursor(2).observed_at,
            leverage: None,
            margin_mode: None,
        };
        strategy.on_fill(&FillOutcome {
            intent_id: None,
            parent_id: None,
            parent_executed_quantity: None,
            at: cursor(2).observed_at,
            source: FillSource::Direct,
            fill: &fill,
        });
        assert_unchanged(&strategy, &before);
        assert_eq!(
            quantity(run_step(&mut strategy, 3, dec!(101), instrument)),
            dec!(6)
        );
    });
}

#[test]
fn terminal_error_rolls_back_but_successful_parent_notification_commits() {
    with_runtime(|| {
        let mut strategy = transactional_candidate();
        let instrument = &instruments()[0];
        let intent = run_step(&mut strategy, 1, dec!(100), instrument).remove(0);
        let before = strategy.checkpoint_payload().unwrap();
        strategy.on_order_terminal(&TerminalOutcome {
            intent_id: None,
            at: cursor(2).observed_at,
            kind: TerminalKind::TransitCancelled { intent: &intent },
        });
        assert_unchanged(&strategy, &before);
        strategy.on_parent_outcome(&ParentOutcome {
            intent_id: None,
            at: cursor(2).observed_at,
            kind: ParentOutcomeKind::Unavailable {
                id: ParentOrderId(uuid::Uuid::from_u128(3)),
            },
        });
        assert_ne!(strategy.checkpoint_payload().unwrap(), before);
        assert_eq!(
            quantity(run_step(&mut strategy, 3, dec!(101), instrument)),
            dec!(8)
        );
    });
}

#[test]
fn invalid_initial_export_cannot_be_repaired_by_executing_a_decision() {
    with_runtime(|| {
        let path = fixture_path("checkpoint_globals_invalid_initial.drift");
        let universe = instruments();
        let mut strategy = DriftScriptStrategy::from_file_with_scoped_global_checkpoints(
            &path,
            HashMap::new(),
            &universe,
        )
        .unwrap();
        assert_eq!(strategy.checkpoint_payload(), Err(CheckpointError::Payload));
        assert!(run_step(&mut strategy, 1, dec!(100), &universe[0]).is_empty());
        assert_eq!(strategy.checkpoint_payload(), Err(CheckpointError::Payload));
        let event = warmup_event(2, dec!(100), &universe[0]);
        assert_eq!(
            strategy.warmup_observation(&event, cursor(2).observed_at),
            Err(WarmupError::State)
        );
        assert_eq!(strategy.checkpoint_payload(), Err(CheckpointError::Payload));
    });
}

#[test]
fn direct_async_callbacks_are_refused_only_for_exported_global_checkpointing() {
    with_runtime(|| {
        let path = fixture_path("checkpoint_globals_async.drift");
        let scope = instruments();
        assert!(matches!(
            DriftScriptStrategy::from_file_with_scoped_global_checkpoints(
                &path,
                HashMap::new(),
                &scope,
            ),
            Err(apexes_strategy::error::StrategyError::Checkpoint(
                CheckpointError::Unsupported
            ))
        ));
        // Compatibility: construction for strategies without the v2 contract
        // is unchanged. Do not launch asynchronous callbacks here.
        assert!(DriftScriptStrategy::from_file(&path).is_ok());
        assert!(
            DriftScriptStrategy::from_file_with_scoped_checkpoints(&path, HashMap::new(), &scope,)
                .is_ok()
        );
    });
}
