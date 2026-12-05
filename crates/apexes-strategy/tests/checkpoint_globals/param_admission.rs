//! The admitted parameter declaration map must agree with scoped state and
//! exported globals. Rejected attempts are not parameter discoveries.
use super::*;
use apexes_core::{Fill, FillId, OrderId};
use apexes_strategy::{
    AttemptStage, FillOutcome, FillSource, OrderOutcome, OrderOutcomeKind, ParentOrderId,
    ParentOutcome, ParentOutcomeKind, TerminalKind, TerminalOutcome, drift_dsl::WarmupError,
};

fn strategy() -> DriftScriptStrategy {
    DriftScriptStrategy::from_file_with_scoped_global_checkpoints(
        &fixture_path("checkpoint_params_transaction.drift"),
        HashMap::from([("override".into(), dec!(10))]),
        &instruments(),
    )
    .unwrap()
}

fn bytes(s: &DriftScriptStrategy, ordinal: u64) -> Vec<u8> {
    checkpoint::capture(s, identity(s), cursor(ordinal)).unwrap()
}

fn warm(s: &mut DriftScriptStrategy, n: u64, price: Decimal) -> Result<(), WarmupError> {
    let i = &instruments()[0];
    let e = MarketEvent::Trade(TradeEvent {
        symbol: i.symbol.clone(),
        venue: i.venue,
        price,
        quantity: dec!(1),
        side: None,
        trade_id: None,
        timestamp: cursor(n).observed_at,
    });
    s.warmup_observation(&e, cursor(n).observed_at)
}

fn quantity(intents: Vec<apexes_strategy::OrderIntent>) -> Decimal {
    assert_eq!(intents.len(), 1);
    intents[0].quantity
}

fn expected_initial() -> HashMap<String, Decimal> {
    HashMap::from([("initial".into(), dec!(4)), ("override".into(), dec!(10))])
}

#[test]
fn rejected_market_declarations_leave_exact_checkpoint_and_console_unchanged() {
    with_runtime(|| {
        let mut s = strategy();
        let i = &instruments()[0];
        assert_eq!(s.current_params(), expected_initial());
        let before = bytes(&s, 1);
        for price in 990..=995 {
            assert!(run_step(&mut s, 1, Decimal::from(price), i).is_empty());
            assert_eq!(s.current_params(), expected_initial());
            assert_eq!(bytes(&s, 1), before, "price {price}");
        }
        assert_eq!(quantity(run_step(&mut s, 2, dec!(100), i)), dec!(23));
        assert_eq!(s.current_params()["lazy"], dec!(5));
        assert!(!s.current_params().contains_key("rejected_only"));
        assert_eq!(s.current_params()["override"], dec!(10));
    });
}

#[test]
fn valid_empty_return_publishes_new_declarations() {
    with_runtime(|| {
        let mut s = strategy();
        assert!(run_step(&mut s, 1, dec!(996), &instruments()[0]).is_empty());
        let mut expected = expected_initial();
        expected.extend([("lazy".into(), dec!(5)), ("empty_return".into(), dec!(8))]);
        assert_eq!(s.current_params(), expected);
        assert_eq!(
            quantity(run_step(&mut s, 2, dec!(100), &instruments()[0])),
            dec!(25)
        );
    });
}

#[test]
fn rejected_warmup_keeps_declarations_and_prior_defaults_unchanged() {
    with_runtime(|| {
        let mut s = strategy();
        for (price, reason) in [
            (990, WarmupError::NonemptyReturn),
            (991, WarmupError::State),
            (992, WarmupError::State),
            (993, WarmupError::Callback),
            (994, WarmupError::State),
        ] {
            let before = bytes(&s, 1);
            assert_eq!(warm(&mut s, 1, Decimal::from(price)), Err(reason));
            assert_eq!(bytes(&s, 1), before);
            assert_eq!(s.current_params(), expected_initial());
        }
        warm(&mut s, 2, dec!(100)).unwrap();
        assert_eq!(s.current_params()["lazy"], dec!(5));
        let before = bytes(&s, 3);
        assert_eq!(warm(&mut s, 3, dec!(990)), Err(WarmupError::NonemptyReturn));
        assert_eq!(bytes(&s, 3), before);
    });
}

#[test]
fn warmup_and_ordinary_callback_admit_same_parameter_declarations() {
    with_runtime(|| {
        let mut a = strategy();
        let mut b = strategy();
        let i = &instruments()[0];
        warm(&mut a, 1, dec!(100)).unwrap();
        assert_eq!(quantity(run_step(&mut b, 1, dec!(100), i)), dec!(23));
        assert_eq!(bytes(&a, 1), bytes(&b, 1));
        assert_eq!(a.current_params(), b.current_params());
    });
}

#[test]
fn operator_overrides_survive_rejected_attempts_and_restore() {
    with_runtime(|| {
        let mut s = strategy();
        let i = &instruments()[0];
        s.set_param("lazy", dec!(20)).unwrap();
        s.set_param("external", dec!(30)).unwrap();
        let before = bytes(&s, 1);
        assert!(run_step(&mut s, 1, dec!(990), i).is_empty());
        assert_eq!(bytes(&s, 1), before);
        assert_eq!(s.current_params()["lazy"], dec!(20));
        assert_eq!(s.current_params()["external"], dec!(30));
        assert_eq!(quantity(run_step(&mut s, 2, dec!(100), i)), dec!(36));
        let saved = bytes(&s, 2);
        let mut restored = strategy();
        checkpoint::restore(&mut restored, strategy(), &saved, &identity(&s), cursor(2)).unwrap();
        assert_eq!(bytes(&restored, 2), saved);
        assert_eq!(restored.current_params(), s.current_params());
        restored.set_param("lazy", dec!(22)).unwrap();
        s.set_param("lazy", dec!(22)).unwrap();
        assert_eq!(quantity(run_step(&mut restored, 3, dec!(100), i)), dec!(40));
        run_step(&mut s, 3, dec!(100), i);
        assert_eq!(bytes(&restored, 3), bytes(&s, 3));
    });
}

#[test]
fn notifications_admit_only_successful_declarations() {
    with_runtime(|| {
        let mut s = strategy();
        let i = &instruments()[0];
        let intent = run_step(&mut s, 1, dec!(100), i).remove(0);
        let before = bytes(&s, 2);
        s.on_order_outcome(&OrderOutcome {
            intent_id: None,
            at: cursor(2).observed_at,
            stage: AttemptStage::Decision,
            intent: &intent,
            kind: OrderOutcomeKind::Rejected {
                code: "risk_rejected",
            },
        });
        assert_eq!(bytes(&s, 2), before);
        s.on_order_outcome(&OrderOutcome {
            intent_id: None,
            at: cursor(2).observed_at,
            stage: AttemptStage::Decision,
            intent: &intent,
            kind: OrderOutcomeKind::Scheduled,
        });
        assert_eq!(s.current_params()["order"], dec!(2));
        let before = bytes(&s, 3);
        let fill = Fill {
            id: FillId(uuid::Uuid::from_u128(1)),
            order_id: OrderId(uuid::Uuid::from_u128(2)),
            symbol: i.symbol.clone(),
            venue: i.venue,
            side: Side::Buy,
            price: dec!(100),
            quantity: dec!(1),
            fee: dec!(0.01),
            fee_currency: Some("USDT".into()),
            filled_at: cursor(3).observed_at,
            leverage: None,
            margin_mode: None,
        };
        s.on_fill(&FillOutcome {
            intent_id: None,
            parent_id: None,
            parent_executed_quantity: None,
            at: cursor(3).observed_at,
            source: FillSource::Direct,
            fill: &fill,
        });
        assert_eq!(bytes(&s, 3), before);
        s.on_order_terminal(&TerminalOutcome {
            intent_id: None,
            at: cursor(3).observed_at,
            kind: TerminalKind::TransitCancelled { intent: &intent },
        });
        assert_eq!(bytes(&s, 3), before);
        s.on_parent_outcome(&ParentOutcome {
            intent_id: None,
            at: cursor(3).observed_at,
            kind: ParentOutcomeKind::Unavailable {
                id: ParentOrderId(uuid::Uuid::from_u128(3)),
            },
        });
        assert_eq!(s.current_params()["parent"], dec!(3));
        for name in ["fill", "terminal"] {
            assert!(!s.current_params().contains_key(name));
        }
        let saved = bytes(&s, 3);
        let mut restored = strategy();
        checkpoint::restore(&mut restored, strategy(), &saved, &identity(&s), cursor(3)).unwrap();
        assert_eq!(bytes(&restored, 3), saved);
    });
}

#[test]
fn multi_instrument_rejected_history_matches_skipped_reference() {
    with_runtime(|| {
        let mut a = strategy();
        let mut b = strategy();
        let universe = instruments();
        for n in 1..=15 {
            let i = &universe[(n as usize - 1) % universe.len()];
            let price = if n % 2 == 0 { dec!(990) } else { dec!(100) };
            let actual = run_step(&mut a, n, price, i);
            if n % 2 == 0 {
                assert!(actual.is_empty());
            } else {
                let expected = run_step(&mut b, n, price, i);
                assert_eq!(format!("{actual:?}"), format!("{expected:?}"));
            }
            assert_eq!(bytes(&a, n), bytes(&b, n));
        }
        let mut restored = strategy();
        let saved = bytes(&a, 15);
        checkpoint::restore(&mut restored, strategy(), &saved, &identity(&a), cursor(15)).unwrap();
        for n in 16..=21 {
            let i = &universe[(n as usize - 1) % universe.len()];
            assert_eq!(
                quantity(run_step(&mut restored, n, dec!(100), i)),
                quantity(run_step(&mut b, n, dec!(100), i)),
            );
            assert_eq!(bytes(&restored, n), bytes(&b, n));
        }
    });
}

#[test]
fn schema_v1_and_unscoped_keep_rejected_declaration_behavior() {
    with_runtime(|| {
        let path = fixture_path("checkpoint_params_transaction.drift");
        let universe = instruments();
        for mut s in [
            DriftScriptStrategy::from_file(&path).unwrap(),
            DriftScriptStrategy::from_file_with_scoped_checkpoints(
                &path,
                HashMap::new(),
                &universe,
            )
            .unwrap(),
        ] {
            assert!(run_step(&mut s, 1, dec!(990), &universe[0]).is_empty());
            assert_eq!(s.current_params()["lazy"], dec!(90));
            assert_eq!(s.current_params()["rejected_only"], dec!(1));
            run_step(&mut s, 2, dec!(100), &universe[0]);
            assert_eq!(s.current_params()["lazy"], dec!(90));
        }
    });
}
