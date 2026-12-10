use super::*;
use crate::{AssetClass, MarketType, Venue};
use rust_decimal_macros::dec;

fn at() -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 0).unwrap()
}

fn instrument() -> Instrument {
    Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Perpetual,
        Some("BTC".into()),
        Some("USDT".into()),
        dec!(0.1),
        dec!(0.001),
        Decimal::ONE,
    )
    .unwrap()
}

fn row() -> UsdmPositionRiskRow {
    UsdmPositionRiskRow {
        symbol: "BTCUSDT".into(),
        signed_quantity: dec!(-0.2),
        entry_price: dec!(50000),
        break_even_price: dec!(49990),
        mark_price: dec!(50500),
        signed_notional: dec!(-10100),
        unrealized_pnl: dec!(-100),
        liquidation_price: dec!(60000),
        leverage: dec!(5),
        margin_mode: MarginMode::Isolated,
        isolated_margin: dec!(2000),
        isolated_wallet: dec!(2100),
        updated_at: Some(at() - TimeDelta::seconds(300)),
    }
}

#[test]
fn signed_venue_observation_preserves_native_amounts_and_distinct_update_clock() {
    let i = instrument();
    let r = row();
    let requested = at();
    let received = requested + TimeDelta::seconds(3);
    let obs = UsdmPositionRiskObservation::new(&i, requested, received, r.clone()).unwrap();
    assert_eq!(obs.instrument(), &i);
    assert_eq!(obs.requested_at(), requested);
    assert_eq!(obs.received_at(), received);
    assert_eq!(obs.row().unwrap(), &r);
    assert!(obs.matches_at(&i, requested + USDM_POSITION_RISK_MAX_AGE));
    assert!(!obs.matches_at(
        &i,
        requested + USDM_POSITION_RISK_MAX_AGE + TimeDelta::nanoseconds(1)
    ));
    assert!(!obs.matches_at(&i, received - TimeDelta::nanoseconds(1)));
}

#[test]
fn exact_scope_and_time_boundaries() {
    let i = instrument();
    let now = at();
    assert!(
        UsdmPositionRiskObservation::new(&i, now, now + USDM_POSITION_RISK_MAX_REQUEST, row())
            .is_some()
    );
    assert!(
        UsdmPositionRiskObservation::new(
            &i,
            now,
            now + USDM_POSITION_RISK_MAX_REQUEST + TimeDelta::nanoseconds(1),
            row()
        )
        .is_none()
    );
    assert!(
        UsdmPositionRiskObservation::new(&i, now, now - TimeDelta::nanoseconds(1), row()).is_none()
    );
    let obs = UsdmPositionRiskObservation::new(&i, now, now, row()).unwrap();
    let changes: [fn(&mut Instrument); 8] = [
        |i| i.asset_class = AssetClass::Spot,
        |i| i.venue = Venue::Okx,
        |i| i.multiplier = dec!(0.1),
        |i| i.quote_currency = Some("USDC".into()),
        |i| i.base_currency = None,
        |i| i.symbol = "BTCUSDC".into(),
        |i| i.tick_size = Decimal::ZERO,
        |i| i.lot_size = Decimal::ZERO,
    ];
    for change in changes {
        let mut wrong = i.clone();
        change(&mut wrong);
        assert!(!obs.matches_at(&wrong, now));
        assert!(UsdmPositionRiskObservation::new(&wrong, now, now, row()).is_none());
    }
    let mut changed = i;
    changed.tick_size = dec!(0.01);
    assert!(UsdmPositionRiskObservation::supports(&changed));
    assert!(!obs.matches_at(&changed, now));
}

#[test]
fn explicit_flat_is_not_a_missing_row_and_keeps_independent_mark_and_wallet() {
    let i = instrument();
    let mut r = row();
    r.signed_quantity = Decimal::ZERO;
    r.signed_notional = Decimal::ZERO;
    r.entry_price = Decimal::ZERO;
    r.break_even_price = Decimal::ZERO;
    r.unrealized_pnl = Decimal::ZERO;
    r.updated_at = None;
    let obs = UsdmPositionRiskObservation::new(&i, at(), at(), r.clone()).unwrap();
    assert_eq!(obs.row().unwrap(), &r);
    for change in [
        (|r: &mut UsdmPositionRiskRow| r.signed_notional = dec!(1)) as fn(&mut UsdmPositionRiskRow),
        |r| r.entry_price = dec!(1),
        |r| r.unrealized_pnl = dec!(1),
        |r| r.break_even_price = dec!(1),
    ] {
        let mut wrong = r.clone();
        change(&mut wrong);
        assert!(UsdmPositionRiskObservation::new(&i, at(), at(), wrong).is_none());
    }
}

#[test]
fn malformed_rows_refuse_without_rounded_or_inferred_substitution() {
    let i = instrument();
    let changes: [fn(&mut UsdmPositionRiskRow); 13] = [
        |r| r.symbol = "ETHUSDT".into(),
        |r| r.entry_price = Decimal::ZERO,
        |r| r.mark_price = Decimal::ZERO,
        |r| r.signed_notional = Decimal::ZERO,
        |r| r.signed_notional = dec!(10100),
        |r| r.leverage = Decimal::ZERO,
        |r| r.leverage = dec!(1.5),
        |r| r.break_even_price = dec!(-1),
        |r| r.liquidation_price = dec!(-1),
        |r| r.isolated_margin = dec!(-1),
        |r| r.isolated_wallet = dec!(-1),
        |r| r.updated_at = Some(at() + TimeDelta::nanoseconds(1)),
        |r| r.updated_at = DateTime::from_timestamp(0, 0),
    ];
    for change in changes {
        let mut r = row();
        change(&mut r);
        assert!(
            UsdmPositionRiskObservation::new(&i, at(), at(), r.clone()).is_none(),
            "{r:?}"
        );
    }
}

#[test]
fn signed_fields_are_not_recomputed_from_local_arithmetic() {
    let i = instrument();
    let mut r = row();
    r.signed_quantity = dec!(0.2);
    r.signed_notional = dec!(10099.99);
    r.unrealized_pnl = dec!(123.456);
    r.margin_mode = MarginMode::Cross;
    r.liquidation_price = Decimal::ZERO;
    let obs = UsdmPositionRiskObservation::new(&i, at(), at(), r.clone()).unwrap();
    assert_eq!(obs.row().unwrap(), &r);
}

#[test]
fn hedge_constructor_requires_both_causal_exact_symbol_and_signs() {
    let selected = instrument();
    let now = at();
    let short = row();
    let mut long = short.clone();
    long.signed_quantity = short.signed_quantity.abs();
    long.signed_notional = short.signed_notional.abs();
    long.liquidation_price = dec!(40000);
    let observation =
        UsdmPositionRiskObservation::new_hedge(&selected, now, now, long.clone(), short.clone())
            .unwrap();
    assert!(observation.row().is_none());
    assert_eq!(observation.hedge_rows(), Some((&long, &short)));
    assert!(observation.matches_at(&selected, now + USDM_POSITION_RISK_MAX_AGE));
    assert!(!observation.matches_at(
        &selected,
        now + USDM_POSITION_RISK_MAX_AGE + TimeDelta::nanoseconds(1)
    ));
    assert!(!observation.matches_at(&selected, now - TimeDelta::nanoseconds(1)));
    let mut wrong = long.clone();
    wrong.symbol = "ETHUSDT".into();
    assert!(
        UsdmPositionRiskObservation::new_hedge(&selected, now, now, wrong, short.clone()).is_none()
    );
    assert!(
        UsdmPositionRiskObservation::new_hedge(&selected, now, now, short.clone(), long.clone())
            .is_none()
    );
    let mut wrong = short.clone();
    wrong.updated_at = Some(now + TimeDelta::seconds(1));
    assert!(
        UsdmPositionRiskObservation::new_hedge(&selected, now, now, long.clone(), wrong).is_none()
    );
    assert!(
        UsdmPositionRiskObservation::new_hedge(
            &selected,
            now,
            now + USDM_POSITION_RISK_MAX_REQUEST + TimeDelta::nanoseconds(1),
            long,
            short
        )
        .is_none()
    );
}
