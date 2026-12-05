//! F04.01/F04.05 — exact no-order warmup qualification for the three
//! opt-in reference strategies. No executor, account recovery or live startup.
use super::*;
use apexes_strategy::drift_dsl::WarmupError;

fn selected(kind: Kind, universe: &[Instrument], enabled: Decimal) -> DriftScriptStrategy {
    DriftScriptStrategy::from_file_with_scoped_checkpoints(
        &path(kind, true),
        HashMap::from([("enabled".into(), enabled)]),
        universe,
    )
    .unwrap()
}

fn warm(strategy: &mut DriftScriptStrategy, event: &MarketEvent, now: DateTime<Utc>) {
    strategy.warmup_observation(event, now).unwrap();
}

fn checkpoint_bytes(kind: Kind, strategy: &DriftScriptStrategy, n: i64) -> Vec<u8> {
    checkpoint::capture(strategy, identity(kind, strategy), cursor(n)).unwrap()
}

fn assert_same(kind: Kind, left: &DriftScriptStrategy, right: &DriftScriptStrategy, n: i64) {
    assert_eq!(
        left.checkpoint_payload().unwrap(),
        right.checkpoint_payload().unwrap(),
        "{kind:?}: payload differs at minute {n}",
    );
    assert_eq!(
        checkpoint_bytes(kind, left, n),
        checkpoint_bytes(kind, right, n),
        "{kind:?}: checkpoint differs at minute {n}",
    );
}

fn cold_observe(
    strategy: &mut DriftScriptStrategy,
    universe: &[Instrument],
    event: &MarketEvent,
    now: DateTime<Utc>,
) {
    // Flat, no working orders, no cost evidence: no entry or exit allowed.
    let intents = evaluate(strategy, universe, event, now, None, &Account::default());
    assert!(intents.is_empty(), "{intents:?}");
}

fn recorded_trade(instrument: &Instrument, n: i64) -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: instrument.symbol.clone(),
        venue: instrument.venue,
        price: dec!(123),
        quantity: Decimal::ONE,
        side: None,
        trade_id: None,
        timestamp: minute(n),
    })
}

#[test]
fn asymmetric_warmup_matches_flat_no_order_history_exactly() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();
    let universe = instruments();
    for kind in KINDS {
        for enabled in [Decimal::ZERO, Decimal::ONE] {
            let mut actual = selected(kind, &universe, enabled);
            let mut reference = selected(kind, &universe, enabled);
            for n in 1..=12 {
                let event = bar(&universe[BTC], n, kind.trend_price(n) * dec!(10));
                warm(&mut actual, &event, minute(n));
                cold_observe(&mut reference, &universe, &event, minute(n));
                if n % 3 == 0 {
                    let event = bar(&universe[ETH], n, kind.trend_price(n));
                    warm(&mut actual, &event, minute(n));
                    cold_observe(&mut reference, &universe, &event, minute(n));
                }
                assert_same(kind, &actual, &reference, n);
            }
            assert_eq!(actual.current_params()["enabled"], enabled);
        }
    }
}

#[test]
fn default_parameter_declaration_matches_ordinary_observation() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();
    let universe = instruments();
    for kind in KINDS {
        let mut actual = scoped(kind, &universe);
        let mut reference = scoped(kind, &universe);
        assert!(actual.current_params().is_empty());
        let ignored = recorded_trade(&universe[ETH], 1);
        warm(&mut actual, &ignored, minute(1));
        assert!(actual.current_params().is_empty());
        let event = bar(&universe[ETH], 2, dec!(100));
        warm(&mut actual, &event, minute(2));
        cold_observe(&mut reference, &universe, &event, minute(2));
        assert_eq!(actual.current_params()["enabled"], Decimal::ONE);
        assert_same(kind, &actual, &reference, 2);
    }
}

#[test]
fn warmed_state_restores_and_preserves_independent_intent_continuation() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();
    let mut universe = instruments();
    universe[BTC].lot_size = dec!(0.001);
    universe[ETH].lot_size = dec!(0.01);
    for kind in KINDS {
        let mut actual = selected(kind, &universe, Decimal::ONE);
        let mut reference = selected(kind, &universe, Decimal::ONE);
        for n in 1..=8 {
            for (index, price) in [(BTC, dec!(1000)), (ETH, dec!(100))] {
                if index == ETH && n < 5 {
                    continue;
                }
                let event = bar(&universe[index], n, price);
                warm(&mut actual, &event, minute(n));
                cold_observe(&mut reference, &universe, &event, minute(n));
            }
        }
        assert_same(kind, &actual, &reference, 8);
        let saved = checkpoint_bytes(kind, &actual, 8);
        let id = identity(kind, &actual);
        let mut resumed = selected(kind, &universe, Decimal::ONE);
        checkpoint::restore(
            &mut resumed,
            selected(kind, &universe, Decimal::ONE),
            &saved,
            &id,
            cursor(8),
        )
        .unwrap();
        let mut account = Account::default();
        let mut entry_counts = [0, 0];
        for n in 9..=16 {
            for (index, base) in [(BTC, dec!(1000)), (ETH, dec!(100))] {
                let price = if n == 9 || n == 13 {
                    kind.entry_price(base)
                } else {
                    base
                };
                let event = bar(&universe[index], n, price);
                let a = evaluate(&mut resumed, &universe, &event, minute(n), FEE, &account);
                let b = evaluate(&mut reference, &universe, &event, minute(n), FEE, &account);
                compare(&a, &b);
                if index == BTC && n == 9 {
                    assert_eq!(a.len(), 1, "{kind:?}");
                    assert_eq!(a[0].side, Side::Buy);
                }
                for intent in &a {
                    assert_eq!(intent.quantity % universe[index].lot_size, Decimal::ZERO);
                    if intent.side == Side::Buy {
                        entry_counts[index] += 1;
                    }
                    account.apply(&universe[index], intent, price);
                }
                assert_same(kind, &resumed, &reference, n);
            }
        }
        assert!(entry_counts[BTC] >= 1, "{kind:?}");
        // ETH starts much later than BTC. No BTC warmup can populate its state.
        assert!(entry_counts[ETH] >= 1, "{kind:?}");
    }
}

#[test]
fn warmup_does_not_create_entry_budget_or_cooldown_from_trade_signal() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();
    let universe = instruments();
    for kind in KINDS {
        let mut warmed = scoped(kind, &universe);
        let mut traded = scoped(kind, &universe);
        for n in 1..=8 {
            let event = bar(&universe[BTC], n, dec!(1000));
            warm(&mut warmed, &event, minute(n));
            cold_observe(&mut traded, &universe, &event, minute(n));
        }
        let signal = bar(&universe[BTC], 9, kind.entry_price(dec!(1000)));
        warm(&mut warmed, &signal, minute(9));
        let intents = evaluate(
            &mut traded,
            &universe,
            &signal,
            minute(9),
            FEE,
            &Account::default(),
        );
        assert_eq!(intents.len(), 1, "{kind:?}");
        assert_eq!(intents[0].side, Side::Buy);
        assert_ne!(
            checkpoint_bytes(kind, &warmed, 9),
            checkpoint_bytes(kind, &traded, 9),
            "no-order reconstruction must not match post-decision checkpoint",
        );
        // The warmup replay matches a real flat observation, not the order decision.
        let mut reference = scoped(kind, &universe);
        for n in 1..=8 {
            let event = bar(&universe[BTC], n, dec!(1000));
            cold_observe(&mut reference, &universe, &event, minute(n));
        }
        cold_observe(&mut reference, &universe, &signal, minute(9));
        assert_same(kind, &warmed, &reference, 9);
    }
}

#[test]
fn duplicate_wrong_interval_and_trade_events_do_not_advance_warmup_state() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();
    let universe = instruments();
    for kind in KINDS {
        let mut actual = scoped(kind, &universe);
        let mut reference = scoped(kind, &universe);
        for n in 1..=8 {
            let event = bar(&universe[BTC], n, dec!(1000));
            warm(&mut actual, &event, minute(n));
            cold_observe(&mut reference, &universe, &event, minute(n));
            warm(&mut actual, &event, minute(n));
            let mut wrong_interval = bar(&universe[ETH], n, dec!(100));
            if let MarketEvent::Bar(bar) = &mut wrong_interval {
                bar.interval = BarInterval::FiveMinutes;
                bar.open_time = minute(n - 5);
            }
            warm(&mut actual, &wrong_interval, minute(n));
            warm(&mut actual, &recorded_trade(&universe[ETH], n), minute(n));
            assert_same(kind, &actual, &reference, n);
        }
        let event = bar(&universe[ETH], 9, dec!(100));
        assert_eq!(
            actual.warmup_observation(&event, minute(8)),
            Err(WarmupError::Observation),
        );
        assert_same(kind, &actual, &reference, 9);
    }
}

#[test]
fn configured_scope_refuses_foreign_events_and_unsupported_markets() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();
    let universe = instruments();
    for kind in KINDS {
        let mut candidate = scoped(kind, &universe);
        let before = candidate.checkpoint_payload().unwrap();
        let mut foreign = universe[BTC].clone();
        foreign.venue = Venue::Okx;
        assert_eq!(
            candidate.warmup_observation(&bar(&foreign, 1, dec!(100)), minute(1)),
            Err(WarmupError::Observation),
        );
        assert_eq!(candidate.checkpoint_payload().unwrap(), before);
        for case in 0..4 {
            let mut unsupported = universe[BTC].clone();
            match case {
                0 => unsupported.asset_class = AssetClass::Perpetual,
                1 => unsupported.quote_currency = Some("USDC".into()),
                2 => unsupported.multiplier = dec!(2),
                3 => unsupported.venue = Venue::Okx,
                _ => unreachable!(),
            }
            let selected = [unsupported.clone(), universe[ETH].clone()];
            let mut candidate = scoped(kind, &selected);
            let before = candidate.checkpoint_payload().unwrap();
            warm(&mut candidate, &bar(&unsupported, 1, dec!(1000)), minute(1));
            assert_eq!(
                candidate.checkpoint_payload().unwrap(),
                before,
                "{kind:?} case {case}"
            );
        }
    }
}

#[test]
fn ambiguous_symbol_has_no_configured_market_and_does_not_warm() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();
    let universe = instruments();
    let mut other = universe[BTC].clone();
    other.venue = Venue::Okx;
    let selected = [universe[BTC].clone(), other];
    for kind in KINDS {
        let mut candidate = scoped(kind, &selected);
        let before = candidate.checkpoint_payload().unwrap();
        warm(&mut candidate, &bar(&selected[0], 1, dec!(1000)), minute(1));
        assert_eq!(candidate.checkpoint_payload().unwrap(), before);
    }
}

#[test]
fn configured_metadata_is_detached_and_does_not_include_session_context() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();
    let universe = instruments();
    let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/warmup_configured_market.drift");
    let mut strategy =
        DriftScriptStrategy::from_file_with_scoped_checkpoints(&fixture, HashMap::new(), &universe)
            .unwrap();
    let first = bar(&universe[BTC], 1, dec!(1000));
    warm(&mut strategy, &first, minute(1));
    let state = strategy.checkpoint_payload().unwrap();
    assert!(state.contains("BTCUSDT"));
    assert!(state.contains("USDT"));
    assert!(state.contains("spot"));
    // Identical configured metadata is materialized again on each call.
    warm(
        &mut strategy,
        &bar(&universe[BTC], 2, dec!(1000)),
        minute(2),
    );
    assert_eq!(strategy.checkpoint_payload().unwrap(), state);
    warm(&mut strategy, &bar(&universe[ETH], 2, dec!(100)), minute(2));
    assert_ne!(strategy.checkpoint_payload().unwrap(), state);
}

#[test]
fn changed_configuration_or_source_cannot_restore_warmed_checkpoint() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();
    let universe = instruments();
    for kind in KINDS {
        let mut original = scoped(kind, &universe);
        warm(
            &mut original,
            &bar(&universe[BTC], 1, dec!(1000)),
            minute(1),
        );
        let selected = checkpoint_bytes(kind, &original, 1);
        let id = identity(kind, &original);
        let mut changed = universe.clone();
        changed[BTC].lot_size = dec!(0.01);
        let mut target = scoped(kind, &changed);
        let before = target.checkpoint_payload().unwrap();
        assert!(
            checkpoint::restore(
                &mut target,
                scoped(kind, &changed),
                &selected,
                &id,
                cursor(1),
            )
            .is_err()
        );
        assert_eq!(target.checkpoint_payload().unwrap(), before);
        assert!(
            DriftScriptStrategy::from_file_with_verified_scoped_checkpoints(
                &path(kind, true),
                HashMap::new(),
                &universe,
                &"0".repeat(64),
            )
            .is_err()
        );
    }
}
