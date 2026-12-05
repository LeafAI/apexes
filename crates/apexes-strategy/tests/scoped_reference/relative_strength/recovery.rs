//! A shared benchmark is restored through payload v2; target histories stay scoped.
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

fn bytes(strategy: &DriftScriptStrategy, n: i64, ordinal: u64) -> Vec<u8> {
    checkpoint::capture(strategy, identity(strategy), cursor(n, ordinal)).unwrap()
}

fn same(a: &DriftScriptStrategy, b: &DriftScriptStrategy, n: i64, ordinal: u64) {
    assert_eq!(
        a.checkpoint_payload().unwrap(),
        b.checkpoint_payload().unwrap()
    );
    assert_eq!(bytes(a, n, ordinal), bytes(b, n, ordinal));
}

#[test]
fn benchmark_only_history_does_not_declare_target_parameters() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let u = universe();
    let mut actual = candidate(&u);
    let mut expected = candidate(&u);
    for n in 1..=4 {
        let event = bar(&u[BTC], n, dec!(1000) + Decimal::from(n));
        warm(&mut actual, &event, n);
        observe(&mut expected, &u, &event, n);
        assert!(actual.current_params().is_empty());
        same(&actual, &expected, n, n as u64);
    }
    let event = bar(&u[ETH], 4, dec!(100));
    warm(&mut actual, &event, 4);
    observe(&mut expected, &u, &event, 4);
    assert_eq!(actual.current_params()["enabled"], Decimal::ONE);
    same(&actual, &expected, 4, 5);
}

#[test]
fn asymmetric_and_gapped_histories_preserve_shared_benchmark_and_target_isolation() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let u = universe();
    for enabled in [Decimal::ZERO, Decimal::ONE] {
        let make = || {
            DriftScriptStrategy::from_file_with_scoped_global_checkpoints(
                &path(true),
                HashMap::from([("enabled".into(), enabled)]),
                &u,
            )
            .unwrap()
        };
        let mut actual = make();
        let mut expected = make();
        let mut ordinal = 0;
        for (index, n, price) in [
            (BTC, 1, 1000),
            (ETH, 1, 100),
            (SOL, 1, 200),
            (ETH, 2, 102),
            (BTC, 2, 1005),
            (SOL, 2, 204),
            (ETH, 3, 103),
            (SOL, 3, 205),
            (BTC, 4, 1001),
            (SOL, 4, 208),
            (BTC, 5, 1002),
            (ETH, 5, 108),
        ] {
            ordinal += 1;
            let event = bar(&u[index], n, Decimal::from(price));
            warm(&mut actual, &event, n);
            observe(&mut expected, &u, &event, n);
            same(&actual, &expected, n, ordinal);
        }
        assert_eq!(actual.current_params()["enabled"], enabled);
    }
}

#[test]
fn mid_interval_checkpoint_recovery_keeps_shared_benchmark_for_both_targets() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut u = universe();
    u[ETH].lot_size = dec!(0.01);
    u[SOL].lot_size = dec!(0.001);
    let mut actual = candidate(&u);
    let mut expected = candidate(&u);
    let mut ordinal = 0;
    for (index, n, price) in [(BTC, 1, 1000), (ETH, 1, 100), (SOL, 1, 200), (BTC, 2, 1000)] {
        ordinal += 1;
        let event = bar(&u[index], n, Decimal::from(price));
        warm(&mut actual, &event, n);
        observe(&mut expected, &u, &event, n);
    }
    same(&actual, &expected, 2, ordinal);
    let saved = bytes(&actual, 2, ordinal);
    let mut resumed = candidate(&u);
    checkpoint::restore(
        &mut resumed,
        candidate(&u),
        &saved,
        &identity(&actual),
        cursor(2, ordinal),
    )
    .unwrap();
    let mut account = Account::default();
    for (index, n, price, side) in [
        (ETH, 2, 102, Some(Side::Buy)),
        (SOL, 2, 204, Some(Side::Buy)),
        (BTC, 3, 1000, None),
        (ETH, 3, 104, Some(Side::Sell)),
        (SOL, 3, 200, Some(Side::Sell)),
        (BTC, 4, 1000, None),
        (SOL, 4, 206, None),
        (ETH, 4, 106, None),
    ] {
        ordinal += 1;
        let price = Decimal::from(price);
        let event = bar(&u[index], n, price);
        let a = evaluate(&mut resumed, &u, &event, minute(n), FEE, &account);
        let b = evaluate(&mut expected, &u, &event, minute(n), FEE, &account);
        compare(&a, &b);
        assert_eq!(a.first().map(|i| i.side), side);
        for intent in a {
            assert_eq!(intent.quantity % u[index].lot_size, Decimal::ZERO);
            account.apply(&u[index], &intent, price);
        }
        same(&resumed, &expected, n, ordinal);
    }
}

#[test]
fn warming_target_signal_does_not_restore_entry_budget_or_cooldown() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let u = universe();
    let mut actual = candidate(&u);
    let mut expected = candidate(&u);
    let mut traded = candidate(&u);
    for (index, n, price) in [(BTC, 1, 1000), (ETH, 1, 100), (BTC, 2, 1000)] {
        let event = bar(&u[index], n, Decimal::from(price));
        warm(&mut actual, &event, n);
        observe(&mut expected, &u, &event, n);
        observe(&mut traded, &u, &event, n);
    }
    let event = bar(&u[ETH], 2, dec!(102));
    warm(&mut actual, &event, 2);
    observe(&mut expected, &u, &event, 2);
    let intents = evaluate(&mut traded, &u, &event, minute(2), FEE, &Account::default());
    assert_eq!(intents.len(), 1);
    assert_eq!(intents[0].side, Side::Buy);
    same(&actual, &expected, 2, 4);
    assert_ne!(bytes(&actual, 2, 4), bytes(&traded, 2, 4));
}

#[test]
fn ignored_or_future_benchmark_cannot_change_restored_state() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let u = universe();
    let mut actual = candidate(&u);
    let event = bar(&u[BTC], 1, dec!(1000));
    warm(&mut actual, &event, 1);
    let before = bytes(&actual, 2, 2);
    warm(&mut actual, &event, 1);
    let mut wrong = bar(&u[BTC], 2, dec!(2000));
    if let MarketEvent::Bar(bar) = &mut wrong {
        bar.interval = BarInterval::FiveMinutes;
        bar.open_time = minute(-3);
    }
    warm(&mut actual, &wrong, 2);
    let trade = MarketEvent::Trade(TradeEvent {
        symbol: u[BTC].symbol.clone(),
        venue: Venue::Binance,
        price: dec!(2000),
        quantity: Decimal::ONE,
        side: None,
        trade_id: None,
        timestamp: minute(2),
    });
    warm(&mut actual, &trade, 2);
    assert_eq!(
        actual.warmup_observation(&bar(&u[BTC], 3, dec!(2000)), minute(2)),
        Err(WarmupError::Observation)
    );
    assert_eq!(bytes(&actual, 2, 2), before);
}

#[test]
fn unsupported_and_ambiguous_benchmark_metadata_does_not_seed_globals() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let u = universe();
    for case in 0..4 {
        let mut changed = u.clone();
        match case {
            0 => changed[BTC].asset_class = AssetClass::Perpetual,
            1 => changed[BTC].quote_currency = Some("USDC".into()),
            2 => changed[BTC].multiplier = dec!(2),
            3 => {
                let mut other = changed[BTC].clone();
                other.venue = Venue::Okx;
                changed.push(other);
            }
            _ => unreachable!(),
        }
        let mut actual = candidate(&changed);
        let before = actual.checkpoint_payload().unwrap();
        warm(&mut actual, &bar(&changed[BTC], 1, dec!(1000)), 1);
        assert_eq!(actual.checkpoint_payload().unwrap(), before);
    }
}

#[test]
fn later_duplicate_matches_ordinary_clock_without_replacing_benchmark_return() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let u = universe();
    let mut actual = candidate(&u);
    let mut expected = candidate(&u);
    for (index, n, price) in [(BTC, 1, 1000), (ETH, 1, 100), (BTC, 2, 1000)] {
        let event = bar(&u[index], n, Decimal::from(price));
        warm(&mut actual, &event, n);
        observe(&mut expected, &u, &event, n);
    }
    let before = bytes(&actual, 3, 4);
    let duplicate = bar(&u[BTC], 2, dec!(2000));
    warm(&mut actual, &duplicate, 3);
    observe(&mut expected, &u, &duplicate, 3);
    same(&actual, &expected, 3, 4);
    assert_ne!(bytes(&actual, 3, 4), before);
    // The target can still see the genuine benchmark for the retained interval.
    let target = bar(&u[ETH], 2, dec!(102));
    let a = evaluate(
        &mut actual,
        &u,
        &target,
        minute(3),
        FEE,
        &Account::default(),
    );
    let b = evaluate(
        &mut expected,
        &u,
        &target,
        minute(3),
        FEE,
        &Account::default(),
    );
    compare(&a, &b);
    assert_eq!(a.len(), 1);
    assert_eq!(a[0].side, Side::Buy);
    same(&actual, &expected, 3, 5);
}
