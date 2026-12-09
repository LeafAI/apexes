use super::*;
use apexes_core::{UsdmWalletBalance, UsdmWalletSnapshot};
use chrono::{DateTime, TimeDelta, Utc};

fn at() -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 0).unwrap()
}

fn wallet(instrument: &Instrument, received: DateTime<Utc>) -> apexes_core::UsdmWalletObservation {
    UsdmWalletSnapshot::new(
        received - TimeDelta::milliseconds(100),
        received,
        [(
            instrument.quote_currency.clone().unwrap(),
            UsdmWalletBalance {
                wallet: dec!(999),
                cross_wallet: dec!(800),
                cross_unrealized_pnl: dec!(-123),
                available: dec!(-12),
                max_withdraw: dec!(0),
                margin_available: false,
                updated_at: None,
            },
        )],
    )
    .unwrap()
    .observation(instrument, received)
    .unwrap()
}

#[test]
fn local_mode_totals_exclude_other_quote_and_spot() {
    let f = Fixture::new();
    for (symbol, event_mode, event_amount) in [
        ("BTCUSDT", MarginMode::Cross, dec!(50)),
        ("SOLUSDT", MarginMode::Isolated, dec!(30)),
    ] {
        let c = f.observe(symbol).0.unwrap();
        assert_eq!(c.cross_allocated_margin, dec!(50));
        assert_eq!(c.isolated_allocated_margin, dec!(30));
        assert_eq!(
            (c.cross_positions, c.isolated_positions, c.scoped_positions),
            (1, 1, 2)
        );
        assert_eq!(c.total_allocated_margin, dec!(80));
        assert_eq!(c.event_margin_mode, Some(event_mode));
        assert_eq!(c.event_allocated_margin, event_amount);
        assert_eq!(c.other_quote_positions, 1);
        assert!(c.venue_wallet.is_none());
    }
    let eth = f.observe("ETHUSDC").0.unwrap();
    assert_eq!(eth.cross_allocated_margin, dec!(900));
    assert_eq!(eth.isolated_allocated_margin, Decimal::ZERO);
    assert_eq!(
        (
            eth.cross_positions,
            eth.isolated_positions,
            eth.scoped_positions
        ),
        (1, 0, 1)
    );
    assert_eq!(eth.other_quote_positions, 2);
    assert!(f.observe("LINKUSDT").0.is_none());
}

#[test]
fn active_zero_allocation_is_distinct_from_flat_and_missing_balance() {
    let mut f = Fixture::new();
    let p = f.positions.get_mut("BTCUSDT").unwrap();
    p.allocated_margin = Decimal::ZERO;
    f.balances.remove("USDT");
    let active = f.observe("BTCUSDT").0.unwrap();
    assert_eq!(active.event_margin_mode, Some(MarginMode::Cross));
    assert_eq!(active.event_allocated_margin, Decimal::ZERO);
    assert_eq!(active.cross_positions, 1);
    assert_eq!(active.cross_allocated_margin, Decimal::ZERO);
    assert_eq!(active.unallocated_quote, None);
    assert_eq!(active.allocation_shortfall, None);
    f.positions.get_mut("BTCUSDT").unwrap().quantity = Decimal::ZERO;
    let flat = f.observe("BTCUSDT").0.unwrap();
    assert_eq!(flat.event_margin_mode, None);
    assert_eq!(flat.cross_positions, 0);
    assert_eq!(flat.isolated_positions, 1);
    assert_eq!(flat.total_allocated_margin, dec!(30));
    assert_eq!(flat.ledger_balance, None);
    f.balances.insert("USDT".into(), Decimal::ZERO);
    let deficit = f.observe("BTCUSDT").0.unwrap();
    assert_eq!(deficit.unallocated_quote, Some(Decimal::ZERO));
    assert_eq!(deficit.allocation_shortfall, Some(dec!(30)));
}

#[test]
fn signed_short_allocations_do_not_net_against_longs() {
    let mut f = Fixture::new();
    let p = f.positions.get_mut("BTCUSDT").unwrap();
    p.quantity = dec!(-5);
    let c = f.observe("BTCUSDT").0.unwrap();
    assert_eq!(c.cross_allocated_margin, dec!(50));
    assert_eq!(c.total_allocated_margin, dec!(80));
    assert_eq!(c.event_margin_mode, Some(MarginMode::Cross));
    f.positions.get_mut("SOLUSDT").unwrap().allocated_margin = dec!(-1);
    assert!(f.observe("BTCUSDT").0.is_none());
}

#[test]
fn exact_local_allocations_refuse_lost_low_order_digits() {
    let mut f = Fixture::new();
    let tiny = Decimal::new(1, 28);
    f.positions.get_mut("BTCUSDT").unwrap().allocated_margin = dec!(10);
    f.positions.get_mut("SOLUSDT").unwrap().allocated_margin = tiny;
    assert!(f.observe("BTCUSDT").0.is_none());
    f.positions.get_mut("SOLUSDT").unwrap().margin_mode = Some(MarginMode::Cross);
    assert!(f.observe("BTCUSDT").0.is_none());
    f.positions.get_mut("BTCUSDT").unwrap().allocated_margin = dec!(1);
    f.balances.insert("USDT".into(), dec!(3));
    let c = f.observe("BTCUSDT").0.unwrap();
    assert_eq!(
        c.cross_allocated_margin,
        dec!(1.0000000000000000000000000001)
    );
    assert_eq!(c.total_allocated_margin, c.cross_allocated_margin);
    assert_eq!(
        c.unallocated_quote,
        Some(dec!(1.9999999999999999999999999999))
    );
    f.balances.insert("USDT".into(), Decimal::MAX);
    assert!(f.observe("BTCUSDT").0.is_none());
}

#[test]
fn exact_deficit_is_not_rounded_to_a_representable_nonzero() {
    let mut f = Fixture::new();
    f.positions.get_mut("BTCUSDT").unwrap().allocated_margin = dec!(10);
    f.positions.get_mut("SOLUSDT").unwrap().allocated_margin = Decimal::ZERO;
    f.balances.insert("USDT".into(), Decimal::new(1, 28));
    assert!(f.observe("BTCUSDT").0.is_none());
    f.balances.insert("USDT".into(), dec!(10));
    let covered = f.observe("BTCUSDT").0.unwrap();
    assert_eq!(covered.unallocated_quote, Some(Decimal::ZERO));
    assert_eq!(covered.allocation_shortfall, Some(Decimal::ZERO));
}

#[test]
fn venue_wallet_evidence_preserves_signed_values_without_affecting_local_amounts() {
    let f = Fixture::new();
    let evidence = wallet(&f.instruments[0], at());
    let local = f.observe("BTCUSDT").0.unwrap();
    let mut joined = f
        .observe_with_wallet("BTCUSDT", at(), Some(&evidence))
        .0
        .unwrap();
    let venue = joined.venue_wallet.take().unwrap();
    assert_eq!(venue, evidence);
    assert_eq!(venue.balance().available, dec!(-12));
    assert_eq!(venue.balance().cross_unrealized_pnl, dec!(-123));
    assert_eq!(venue.balance().max_withdraw, Decimal::ZERO);
    assert_eq!(joined, local);
    assert_eq!(joined.unallocated_quote, Some(dec!(20)));
}

#[test]
fn detached_wallet_never_crosses_instrument_scope_or_age_boundary() {
    let f = Fixture::new();
    let evidence = wallet(&f.instruments[0], at());
    for symbol in ["SOLUSDT", "ETHUSDC"] {
        assert!(
            f.observe_with_wallet(symbol, at(), Some(&evidence))
                .0
                .unwrap()
                .venue_wallet
                .is_none()
        );
    }
    let boundary = at() + TimeDelta::milliseconds(29900);
    assert!(
        f.observe_with_wallet("BTCUSDT", boundary, Some(&evidence))
            .0
            .unwrap()
            .venue_wallet
            .is_some()
    );
    for invalid in [
        at() - TimeDelta::nanoseconds(1),
        boundary + TimeDelta::nanoseconds(1),
    ] {
        assert!(
            f.observe_with_wallet("BTCUSDT", invalid, Some(&evidence))
                .0
                .unwrap()
                .venue_wallet
                .is_none()
        );
    }
}

#[test]
fn venue_wallet_does_not_supply_missing_local_balance_or_rescue_invalid_ledger() {
    let mut f = Fixture::new();
    let evidence = wallet(&f.instruments[0], at());
    f.balances.remove("USDT");
    let c = f
        .observe_with_wallet("BTCUSDT", at(), Some(&evidence))
        .0
        .unwrap();
    assert!(c.venue_wallet.is_some());
    assert_eq!(c.ledger_balance, None);
    assert_eq!(c.unallocated_quote, None);
    assert_eq!(c.allocation_shortfall, None);
    f.balances.insert("USDT".into(), dec!(-1));
    assert!(
        f.observe_with_wallet("BTCUSDT", at(), Some(&evidence))
            .0
            .is_none()
    );
    f.balances.insert("USDT".into(), dec!(100));
    f.positions.get_mut("BTCUSDT").unwrap().margin_mode = None;
    assert!(
        f.observe_with_wallet("BTCUSDT", at(), Some(&evidence))
            .0
            .is_none()
    );
}

#[test]
fn exact_sum_is_independent_of_hash_iteration_and_partial_decimal_overflow() {
    let values = [
        dec!(9),
        dec!(0.0000000000000000000000000001),
        dec!(0.0000000000000000000000000009),
    ];
    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let mut sum = exact::NonnegativeSum::default();
        for index in order {
            sum.push(values[index]).unwrap();
        }
        assert_eq!(sum.finish(), Some(dec!(9.000000000000000000000000001)));
    }
    for order in [[0, 1], [1, 0]] {
        let mut sum = exact::NonnegativeSum::default();
        for index in order {
            sum.push(values[index]).unwrap();
        }
        assert_eq!(sum.finish(), None);
    }
}
