use super::*;
use crate::{AssetClass, MarketType, Venue};
use rust_decimal_macros::dec;

fn at() -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 0).unwrap()
}

fn instrument(base: &str, quote: &str) -> Instrument {
    Instrument::new(
        format!("{base}{quote}"),
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Perpetual,
        Some(base.into()),
        Some(quote.into()),
        dec!(0.1),
        dec!(0.001),
        Decimal::ONE,
    )
    .unwrap()
}

fn balance() -> UsdmWalletBalance {
    UsdmWalletBalance {
        wallet: dec!(200.12345678),
        cross_wallet: dec!(180),
        cross_unrealized_pnl: dec!(-10.25),
        available: dec!(75.50),
        max_withdraw: dec!(65),
        margin_available: true,
        updated_at: Some(at() - TimeDelta::days(1)),
    }
}

fn snapshot(rows: Vec<(String, UsdmWalletBalance)>) -> Option<UsdmWalletSnapshot> {
    UsdmWalletSnapshot::new(at(), at() + TimeDelta::seconds(1), rows)
}

#[test]
fn quote_scope_never_merges_currencies_or_treats_missing_as_zero() {
    let other = UsdmWalletBalance {
        wallet: dec!(900),
        ..balance()
    };
    let btc = instrument("BTC", "USDT");
    let eth = instrument("ETH", "USDC");
    let value = snapshot(vec![("USDT".into(), balance()), ("USDC".into(), other)]).unwrap();
    let now = at() + TimeDelta::seconds(1);
    let observed = value.observation(&btc, now).unwrap();
    assert_eq!(observed.balance(), balance());
    assert_eq!(observed.quote_currency(), "USDT");
    assert_eq!(observed.instrument(), &btc);
    assert_eq!(value.observation(&eth, now).unwrap().balance(), other);
    assert!(!observed.matches_at(&eth, now));
    let one = snapshot(vec![("USDC".into(), other)]).unwrap();
    assert!(one.observation(&btc, now).is_none());
}

#[test]
fn signed_fields_preserve_liabilities_and_no_inferred_margin_equation() {
    let signed = UsdmWalletBalance {
        wallet: dec!(-5),
        cross_wallet: dec!(-3),
        cross_unrealized_pnl: dec!(4),
        available: dec!(-10),
        max_withdraw: Decimal::ZERO,
        margin_available: false,
        updated_at: None,
    };
    let now = at() + TimeDelta::seconds(1);
    let view = snapshot(vec![("USDT".into(), signed)])
        .unwrap()
        .observation(&instrument("BTC", "USDT"), now)
        .unwrap();
    assert_eq!(view.balance(), signed);
    let positive = UsdmWalletBalance {
        available: dec!(250),
        ..balance()
    };
    assert!(snapshot(vec![("USDT".into(), positive)]).is_some());
}

#[test]
fn explicit_zero_is_distinct_from_absence() {
    let zero = UsdmWalletBalance {
        wallet: Decimal::ZERO,
        cross_wallet: Decimal::ZERO,
        cross_unrealized_pnl: Decimal::ZERO,
        available: Decimal::ZERO,
        max_withdraw: Decimal::ZERO,
        margin_available: false,
        updated_at: None,
    };
    let now = at() + TimeDelta::seconds(1);
    let value = snapshot(vec![("USDT".into(), zero)]).unwrap();
    assert_eq!(
        value
            .observation(&instrument("BTC", "USDT"), now)
            .unwrap()
            .balance(),
        zero
    );
    assert!(value.observation(&instrument("ETH", "USDC"), now).is_none());
}

#[test]
fn causal_and_exact_freshness_boundaries() {
    let instrument = instrument("BTC", "USDT");
    let request = at();
    let receipt = request + USDM_WALLET_MAX_REQUEST;
    let rows = vec![("USDT".into(), balance())];
    assert!(
        UsdmWalletSnapshot::new(request, request - TimeDelta::nanoseconds(1), rows.clone())
            .is_none()
    );
    assert!(
        UsdmWalletSnapshot::new(request, receipt + TimeDelta::nanoseconds(1), rows.clone())
            .is_none()
    );
    let value = UsdmWalletSnapshot::new(request, receipt, rows).unwrap();
    assert!(
        value
            .observation(&instrument, receipt - TimeDelta::nanoseconds(1))
            .is_none()
    );
    let view = value.observation(&instrument, receipt).unwrap();
    assert_eq!(view.requested_at(), request);
    assert_eq!(view.received_at(), receipt);
    assert!(view.matches_at(&instrument, request + USDM_WALLET_MAX_AGE));
    let expired = request + USDM_WALLET_MAX_AGE + TimeDelta::nanoseconds(1);
    assert!(!view.matches_at(&instrument, expired));
    assert!(value.observation(&instrument, expired).is_none());
}

#[test]
fn exact_instrument_binding_includes_rules_and_product() {
    let original = instrument("BTC", "USDT");
    let now = at() + TimeDelta::seconds(1);
    let value = snapshot(vec![("USDT".into(), balance())]).unwrap();
    let view = value.observation(&original, now).unwrap();
    let mut variants = vec![instrument("ETH", "USDT"), instrument("BTC", "USDC")];
    let mut spot = original.clone();
    spot.asset_class = AssetClass::Spot;
    variants.push(spot);
    let mut foreign = original.clone();
    foreign.venue = Venue::Okx;
    variants.push(foreign);
    let mut inverse = original.clone();
    inverse.multiplier = dec!(100);
    variants.push(inverse);
    let mut changed_tick = original.clone();
    changed_tick.tick_size = dec!(0.2);
    variants.push(changed_tick);
    let mut changed_lot = original.clone();
    changed_lot.lot_size = dec!(0.01);
    variants.push(changed_lot);
    let mut ambiguous = original.clone();
    ambiguous.base_currency = Some("BT".into());
    variants.push(ambiguous);
    for other in variants {
        assert!(!view.matches_at(&other, now));
    }
}

#[test]
fn invalid_assets_and_duplicate_inventory_refuse_whole_snapshot() {
    for name in [
        "",
        "usdt",
        "US-DT",
        " USDT",
        "USDT\n",
        "ABCDEFGHIJKLMNOPQRSTUVWXYZ",
    ] {
        assert!(snapshot(vec![("USDT".into(), balance()), (name.into(), balance())]).is_none());
    }
    assert!(snapshot(vec![]).is_none());
    assert!(snapshot(vec![("USDT".into(), balance()), ("USDT".into(), balance())]).is_none());
    let rows = |count| {
        (0..count)
            .map(|n| (format!("COIN{n}"), balance()))
            .collect()
    };
    assert!(snapshot(rows(MAX_ASSETS)).is_some());
    assert!(snapshot(rows(MAX_ASSETS + 1)).is_none());
}

#[test]
fn reject_invalid_asset_update_and_negative_max_withdraw() {
    for invalid in [
        UsdmWalletBalance {
            max_withdraw: dec!(-0.1),
            ..balance()
        },
        UsdmWalletBalance {
            updated_at: Some(at() + TimeDelta::seconds(2)),
            ..balance()
        },
        UsdmWalletBalance {
            updated_at: DateTime::from_timestamp(0, 0),
            ..balance()
        },
        UsdmWalletBalance {
            updated_at: DateTime::from_timestamp(-1, 0),
            ..balance()
        },
    ] {
        assert!(snapshot(vec![("USDT".into(), balance()), ("USDC".into(), invalid)]).is_none());
    }
    let old = UsdmWalletBalance {
        updated_at: DateTime::from_timestamp(1, 0),
        ..balance()
    };
    assert!(snapshot(vec![("USDT".into(), old)]).is_some());
}
