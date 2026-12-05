//! No-order reconstruction is exact for observation-only history, not account effects.
use super::*;
use apexes_strategy::drift_dsl::WarmupError;

fn observe(
    strategy: &mut DriftScriptStrategy,
    universe: &[Instrument],
    event: &MarketEvent,
    n: i64,
) {
    assert!(
        evaluate(
            strategy,
            universe,
            event,
            minute(n),
            None,
            &Account::default()
        )
        .is_empty()
    );
}

fn warm(strategy: &mut DriftScriptStrategy, event: &MarketEvent, n: i64) {
    strategy.warmup_observation(event, minute(n)).unwrap();
}

fn bytes(strategy: &DriftScriptStrategy, n: i64) -> Vec<u8> {
    checkpoint::capture(strategy, identity(strategy), cursor(n)).unwrap()
}

fn same(a: &DriftScriptStrategy, b: &DriftScriptStrategy, n: i64) {
    assert_eq!(
        a.checkpoint_payload().unwrap(),
        b.checkpoint_payload().unwrap()
    );
    assert_eq!(bytes(a, n), bytes(b, n));
}

#[test]
fn asymmetric_history_reconstructs_indicators_and_observation_counter() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let universe = instruments();
    for enabled in [Decimal::ZERO, Decimal::ONE] {
        let make = || {
            DriftScriptStrategy::from_file_with_scoped_checkpoints(
                &path(true),
                HashMap::from([("enabled".into(), enabled)]),
                &universe,
            )
            .unwrap()
        };
        let mut actual = make();
        let mut expected = make();
        for n in 1..=16 {
            let event = bar(&universe[BTC], n, dec!(1000) + Decimal::from(n) * dec!(10));
            warm(&mut actual, &event, n);
            observe(&mut expected, &universe, &event, n);
            if n % 2 == 0 {
                let event = bar(&universe[ETH], n, dec!(100) - Decimal::from(n));
                warm(&mut actual, &event, n);
                observe(&mut expected, &universe, &event, n);
            }
            same(&actual, &expected, n);
        }
        assert_eq!(actual.current_params()["enabled"], enabled);
    }
}

#[test]
fn warmed_checkpoint_restores_and_matches_fee_aware_continuation() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut universe = instruments();
    universe[BTC].lot_size = dec!(0.001);
    universe[ETH].lot_size = dec!(0.01);
    let mut actual = scoped(&universe);
    let mut expected = scoped(&universe);
    for n in 1..=7 {
        for (index, price) in [(BTC, dec!(1000)), (ETH, dec!(100))] {
            let event = bar(&universe[index], n, price);
            warm(&mut actual, &event, n);
            observe(&mut expected, &universe, &event, n);
        }
    }
    same(&actual, &expected, 7);
    let saved = bytes(&actual, 7);
    let mut resumed = scoped(&universe);
    checkpoint::restore(
        &mut resumed,
        scoped(&universe),
        &saved,
        &identity(&actual),
        cursor(7),
    )
    .unwrap();
    let mut account = Account::default();
    let mut buys = 0;
    let mut sells = 0;
    for (n, btc, eth) in [
        (8, 1100, 110),
        (9, 1120, 90),
        (10, 1000, 100),
        (11, 1000, 100),
        (12, 1100, 110),
    ] {
        for (index, price) in [(BTC, Decimal::from(btc)), (ETH, Decimal::from(eth))] {
            let event = bar(&universe[index], n, price);
            let a = evaluate(
                &mut resumed,
                &universe,
                &event,
                minute(n),
                Some(dec!(5)),
                &account,
            );
            let b = evaluate(
                &mut expected,
                &universe,
                &event,
                minute(n),
                Some(dec!(5)),
                &account,
            );
            compare(&a, &b);
            for intent in a {
                assert_eq!(intent.quantity % universe[index].lot_size, Decimal::ZERO);
                buys += usize::from(intent.side == Side::Buy);
                sells += usize::from(intent.side == Side::Sell);
                account.apply(&universe[index], &intent, price);
            }
            same(&resumed, &expected, n);
        }
    }
    assert!(buys >= 2);
    assert!(sells >= 2);
}

#[test]
fn recovery_never_fabricates_entries_or_exit_counter_reset() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let universe = instruments();
    let mut actual = scoped(&universe);
    let mut traded = scoped(&universe);
    let mut expected = scoped(&universe);
    for n in 1..=7 {
        let event = bar(&universe[BTC], n, dec!(1000));
        warm(&mut actual, &event, n);
        observe(&mut traded, &universe, &event, n);
        observe(&mut expected, &universe, &event, n);
    }
    let mut account = Account::default();
    let event = bar(&universe[BTC], 8, dec!(1100));
    warm(&mut actual, &event, 8);
    observe(&mut expected, &universe, &event, 8);
    let intents = evaluate(
        &mut traded,
        &universe,
        &event,
        minute(8),
        Some(dec!(5)),
        &account,
    );
    assert_eq!(intents.len(), 1);
    assert_eq!(intents[0].side, Side::Buy);
    account.apply(&universe[BTC], &intents[0], dec!(1100));
    assert_ne!(bytes(&actual, 8), bytes(&traded, 8));
    same(&actual, &expected, 8);
    let event = bar(&universe[BTC], 9, dec!(900));
    warm(&mut actual, &event, 9);
    observe(&mut expected, &universe, &event, 9);
    let intents = evaluate(&mut traded, &universe, &event, minute(9), None, &account);
    assert_eq!(intents.len(), 1);
    assert_eq!(intents[0].side, Side::Sell);
    assert_ne!(bytes(&actual, 9), bytes(&traded, 9));
    same(&actual, &expected, 9);
}

#[test]
fn invalid_or_duplicate_observations_do_not_advance_recovery() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let universe = instruments();
    let mut actual = scoped(&universe);
    let event = bar(&universe[BTC], 1, dec!(1000));
    warm(&mut actual, &event, 1);
    let before = bytes(&actual, 2);
    warm(&mut actual, &event, 1);
    let mut wrong = bar(&universe[ETH], 2, dec!(100));
    if let MarketEvent::Bar(bar) = &mut wrong {
        bar.interval = BarInterval::FiveMinutes;
        bar.open_time = minute(-3);
    }
    warm(&mut actual, &wrong, 2);
    let trade = MarketEvent::Trade(TradeEvent {
        symbol: universe[ETH].symbol.clone(),
        venue: Venue::Binance,
        price: dec!(100),
        quantity: Decimal::ONE,
        side: None,
        trade_id: None,
        timestamp: minute(2),
    });
    warm(&mut actual, &trade, 2);
    assert_eq!(
        actual.warmup_observation(&bar(&universe[ETH], 3, dec!(100)), minute(2)),
        Err(WarmupError::Observation)
    );
    assert_eq!(bytes(&actual, 2), before);
}

#[test]
fn unsupported_metadata_and_changed_source_do_not_qualify() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let universe = instruments();
    let mut actual = scoped(&universe);
    warm(&mut actual, &bar(&universe[BTC], 1, dec!(1000)), 1);
    let saved = bytes(&actual, 1);
    for case in 0..4 {
        let mut changed = universe.clone();
        match case {
            0 => changed[BTC].asset_class = AssetClass::Perpetual,
            1 => changed[BTC].quote_currency = Some("USDC".into()),
            2 => changed[BTC].multiplier = dec!(2),
            3 => changed[BTC].venue = Venue::Okx,
            _ => unreachable!(),
        }
        let mut target = scoped(&changed);
        let before = target.checkpoint_payload().unwrap();
        warm(&mut target, &bar(&changed[BTC], 1, dec!(1000)), 1);
        assert_eq!(target.checkpoint_payload().unwrap(), before);
        assert!(
            checkpoint::restore(
                &mut target,
                scoped(&changed),
                &saved,
                &identity(&actual),
                cursor(1)
            )
            .is_err()
        );
        assert_eq!(target.checkpoint_payload().unwrap(), before);
    }
    assert!(
        DriftScriptStrategy::from_file_with_verified_scoped_checkpoints(
            &path(true),
            HashMap::new(),
            &universe,
            &"0".repeat(64)
        )
        .is_err()
    );
}

#[test]
fn later_duplicate_preserves_ordinary_observation_clock_semantics() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let u = instruments();
    let mut actual = scoped(&u);
    let mut expected = scoped(&u);
    let event = bar(&u[BTC], 1, dec!(1000));
    warm(&mut actual, &event, 1);
    observe(&mut expected, &u, &event, 1);
    let before = bytes(&actual, 2);
    warm(&mut actual, &event, 2);
    observe(&mut expected, &u, &event, 2);
    same(&actual, &expected, 2);
    assert_ne!(bytes(&actual, 2), before);
    let next = bar(&u[BTC], 2, dec!(1100));
    warm(&mut actual, &next, 2);
    observe(&mut expected, &u, &next, 2);
    same(&actual, &expected, 2);
}
