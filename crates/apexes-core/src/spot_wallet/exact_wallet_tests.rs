use super::*;
use rust_decimal_macros::dec;

fn at() -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 0).unwrap()
}

fn balance(free: Decimal, locked: Decimal) -> SpotWalletBalance {
    SpotWalletBalance { free, locked }
}

fn instrument() -> Instrument {
    Instrument::new(
        "BTCUSDT",
        crate::MarketType::Crypto,
        Venue::Binance,
        AssetClass::Spot,
        Some("BTC".into()),
        Some("USDT".into()),
        dec!(0.01),
        dec!(0.001),
        Decimal::ONE,
    )
    .unwrap()
}

#[test]
fn exact_total_preserves_zero_scale_and_fractional_digits() {
    let tiny = Decimal::new(1, 28);
    for (free, locked, total) in [
        (Decimal::ZERO, Decimal::ZERO, Decimal::ZERO),
        (dec!(0.00), dec!(2.300), dec!(2.3)),
        (dec!(1), tiny, dec!(1.0000000000000000000000000001)),
        (tiny, tiny, Decimal::new(2, 28)),
        (dec!(0.125), dec!(0.875), Decimal::ONE),
        (Decimal::MAX, Decimal::ZERO, Decimal::MAX),
        (
            dec!(7922816251426433759354395033.5),
            dec!(0.5),
            dec!(7922816251426433759354395034),
        ),
    ] {
        assert_eq!(balance(free, locked).total(), Some(total));
        assert_eq!(balance(locked, free).total(), Some(total));
    }
}

#[test]
fn nonnegative_but_nonrepresentable_total_is_not_rounded() {
    let tiny = Decimal::new(1, 28);
    for (a, b) in [
        (Decimal::MAX, tiny),
        (Decimal::MAX, Decimal::ONE),
        (dec!(10), tiny),
        (dec!(7922816251426433759354395033.5), dec!(0.1)),
        (Decimal::MAX, Decimal::MAX),
        (dec!(-1), dec!(2)),
        (dec!(2), dec!(-1)),
    ] {
        assert!(balance(a, b).total().is_none(), "{a} + {b}");
        assert!(balance(b, a).total().is_none(), "{b} + {a}");
    }
}

#[test]
fn decimal_integer_oracle_across_mixed_scales() {
    for a in [0, 1, 2, 7, 99, 999, 10_001] {
        for b in [0, 1, 3, 19, 55, 255, 123_456] {
            for sa in 0..=6 {
                for sb in 0..=6 {
                    let common = sa.max(sb);
                    let oracle = a * 10i64.pow(common - sa) + b * 10i64.pow(common - sb);
                    let actual = balance(Decimal::new(a, sa), Decimal::new(b, sb)).total();
                    assert_eq!(actual, Some(Decimal::new(oracle, common)));
                }
            }
        }
    }
}

#[test]
fn whole_snapshot_refuses_unrepresentable_totals_even_for_unselected_assets() {
    let now = at();
    let good = balance(dec!(1), dec!(2));
    let bad = balance(dec!(10), Decimal::new(1, 28));
    for asset in ["BTC", "USDT", "ETH"] {
        let entries = [
            ("BTC".to_owned(), if asset == "BTC" { bad } else { good }),
            ("USDT".to_owned(), if asset == "USDT" { bad } else { good }),
            ("ETH".to_owned(), if asset == "ETH" { bad } else { good }),
        ];
        assert!(SpotWalletSnapshot::new(now, now, entries).is_none());
    }
}

#[test]
fn detached_copy_preserves_identity_amounts_and_causal_window() {
    let start = at();
    let received = start + TimeDelta::seconds(5);
    let snapshot = SpotWalletSnapshot::new(
        start,
        received,
        [
            ("BTC".into(), balance(Decimal::ZERO, dec!(0.125))),
            ("USDT".into(), balance(dec!(100), dec!(2.5))),
        ],
    )
    .unwrap();
    let pair = instrument();
    let view = snapshot.observation(&pair, received).unwrap();
    let mut detached = view.base();
    detached.free = dec!(99);
    assert_eq!(view.base().free, Decimal::ZERO);
    assert_eq!(view.base().total(), Some(dec!(0.125)));
    assert_eq!(view.quote().total(), Some(dec!(102.5)));
    assert_eq!(view.requested_at(), start);
    assert_eq!(view.received_at(), received);
    assert_eq!(detached.total(), Some(dec!(99.125)));
    assert!(!view.valid_at(received - TimeDelta::nanoseconds(1)));
    assert!(view.valid_at(received));
    assert!(view.matches_at(&pair, start + SPOT_WALLET_MAX_AGE));
    assert!(!view.matches_at(
        &pair,
        start + SPOT_WALLET_MAX_AGE + TimeDelta::nanoseconds(1)
    ));
    let changed = Instrument {
        base_currency: Some("BT".into()),
        quote_currency: Some("CUSDT".into()),
        ..pair.clone()
    };
    assert!(!view.matches_at(&changed, received));
    assert_eq!(snapshot.observation(&pair, received).unwrap(), view);
}

#[test]
fn no_cross_asset_total_or_synthetic_missing_row() {
    let now = at();
    let max = balance(Decimal::MAX, Decimal::ZERO);
    let snapshot =
        SpotWalletSnapshot::new(now, now, [("BTC".into(), max), ("USDT".into(), max)]).unwrap();
    let view = snapshot.observation(&instrument(), now).unwrap();
    assert_eq!(view.base().total(), Some(Decimal::MAX));
    assert_eq!(view.quote().total(), Some(Decimal::MAX));
    let partial = SpotWalletSnapshot::new(now, now, [("BTC".into(), max)]).unwrap();
    assert!(partial.observation(&instrument(), now).is_none());
}
