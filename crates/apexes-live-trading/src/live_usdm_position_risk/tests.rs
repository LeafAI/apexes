use super::*;
use apexes_core::{AssetClass, MarginMode, MarketType, UsdmPositionRiskRow, Venue};
use chrono::TimeDelta;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::time::Instant;

fn origin() -> Stamp {
    Stamp {
        wall: DateTime::from_timestamp(1_800_000_000, 0).unwrap(),
        mono: Instant::now(),
    }
}

fn at(t: Stamp, wall: i64, mono: u64) -> Stamp {
    Stamp {
        wall: t.wall + TimeDelta::seconds(wall),
        mono: t.mono + Duration::from_secs(mono),
    }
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

pub(crate) fn fixture(
    i: &Instrument,
    requested: DateTime<Utc>,
    received: DateTime<Utc>,
) -> UsdmPositionRiskObservation {
    UsdmPositionRiskObservation::new(
        i,
        requested,
        received,
        UsdmPositionRiskRow {
            symbol: i.symbol.clone(),
            signed_quantity: dec!(-2),
            entry_price: dec!(100),
            break_even_price: dec!(99),
            mark_price: dec!(101),
            signed_notional: dec!(-202),
            unrealized_pnl: dec!(-2),
            liquidation_price: dec!(150),
            leverage: dec!(5),
            margin_mode: MarginMode::Isolated,
            isolated_margin: dec!(40),
            isolated_wallet: dec!(40),
            updated_at: None,
        },
    )
    .unwrap()
}

#[test]
fn all_scope_rows_are_required_and_exact_instrument_readback() {
    let t = origin();
    let i = instrument("BTC", "USDT");
    let j = instrument("ETH", "USDC");
    let cache = LiveUsdmPositionRisk::for_scope(&[i.clone(), j.clone()]);
    let refresh = cache.begin(|| t).unwrap();
    assert!(cache.begin(|| t).is_none());
    assert!(cache.observation(&i, t.wall, || t).is_none());
    let done = at(t, 2, 2);
    let left = fixture(&i, t.wall, done.wall);
    let right = fixture(&j, t.wall + TimeDelta::seconds(1), done.wall);
    assert!(refresh.finish(Some(vec![right.clone(), left.clone()]), || done));
    assert_eq!(cache.observation(&i, done.wall, || done), Some(left));
    assert_eq!(cache.observation(&j, done.wall, || done), Some(right));
    let mut wrong = i.clone();
    wrong.tick_size = dec!(0.01);
    assert!(cache.observation(&wrong, done.wall, || done).is_none());
    assert!(
        cache
            .observation(&i, done.wall - TimeDelta::nanoseconds(1), || done)
            .is_none()
    );
    assert!(
        cache
            .observation(&i, done.wall + TimeDelta::nanoseconds(1), || done)
            .is_none()
    );
    let next = at(t, 3, 3);
    let refresh = cache.begin(|| next).unwrap();
    assert!(cache.observation(&i, next.wall, || next).is_none());
    assert!(!refresh.finish(Some(vec![fixture(&i, next.wall, next.wall)]), || next));
    assert!(cache.observation(&j, next.wall, || next).is_none());
}

#[test]
fn invalid_scopes_and_duplicate_or_unselected_rows_never_publish() {
    let t = origin();
    let i = instrument("BTC", "USDT");
    let j = instrument("ETH", "USDC");
    let mut spot = i.clone();
    spot.asset_class = AssetClass::Spot;
    for scope in [
        vec![],
        vec![spot],
        vec![i.clone(), i.clone()],
        (0..33)
            .map(|n| instrument(&format!("ASSET{n}"), "USDT"))
            .collect(),
    ] {
        assert!(
            LiveUsdmPositionRisk::for_scope(&scope)
                .begin(|| t)
                .is_none()
        );
    }
    let cache = LiveUsdmPositionRisk::for_scope(&[i.clone(), j.clone()]);
    for rows in [
        vec![fixture(&i, t.wall, t.wall), fixture(&i, t.wall, t.wall)],
        vec![
            fixture(&i, t.wall, t.wall),
            fixture(&instrument("SOL", "USDT"), t.wall, t.wall),
        ],
        vec![
            fixture(&i, t.wall, t.wall),
            fixture(&j, t.wall, t.wall),
            fixture(&j, t.wall, t.wall),
        ],
    ] {
        assert!(!cache.begin(|| t).unwrap().finish(Some(rows), || t));
        assert!(cache.observation(&i, t.wall, || t).is_none());
    }
}

#[test]
fn cancellation_and_failure_withdraw_whole_previous_view() {
    let t = origin();
    let i = instrument("BTC", "USDT");
    let cache = LiveUsdmPositionRisk::for_scope(std::slice::from_ref(&i));
    assert!(
        cache
            .begin(|| t)
            .unwrap()
            .finish(Some(vec![fixture(&i, t.wall, t.wall)]), || t)
    );
    let next = at(t, 1, 1);
    let refresh = cache.begin(|| next).unwrap();
    assert!(cache.observation(&i, next.wall, || next).is_none());
    drop(refresh);
    assert!(cache.observation(&i, next.wall, || next).is_none());
    assert!(!cache.begin(|| next).unwrap().finish(None, || next));
    assert!(
        cache
            .begin(|| next)
            .unwrap()
            .finish(Some(vec![fixture(&i, next.wall, next.wall)]), || next)
    );
}

#[test]
fn rejects_old_request_and_replayed_receipts_after_refresh() {
    let t = origin();
    let i = instrument("BTC", "USDT");
    let cache = LiveUsdmPositionRisk::for_scope(std::slice::from_ref(&i));
    let first = fixture(&i, t.wall, t.wall);
    assert!(
        cache
            .begin(|| t)
            .unwrap()
            .finish(Some(vec![first.clone()]), || t)
    );
    assert!(
        !cache
            .begin(|| t)
            .unwrap()
            .finish(Some(vec![first.clone()]), || t)
    );
    let next = at(t, 1, 1);
    assert!(
        !cache
            .begin(|| next)
            .unwrap()
            .finish(Some(vec![first]), || next)
    );
    assert!(
        cache
            .begin(|| next)
            .unwrap()
            .finish(Some(vec![fixture(&i, next.wall, next.wall)]), || next)
    );
}

#[test]
fn batch_deadline_and_age_from_earliest_local_start() {
    let t = origin();
    let i = instrument("BTC", "USDT");
    let cache = LiveUsdmPositionRisk::for_scope(std::slice::from_ref(&i));
    let done = at(t, 25, 25);
    let refresh = cache.begin(|| t).unwrap();
    assert!(refresh.finish(Some(vec![fixture(&i, done.wall, done.wall)]), || done));
    let end = at(t, 30, 30);
    assert!(cache.observation(&i, end.wall, || end).is_some());
    let expired = at(t, 31, 31);
    assert!(cache.observation(&i, expired.wall, || expired).is_none());
    let too_late = at(t, 57, 57);
    assert!(!cache.begin(|| expired).unwrap().finish(
        Some(vec![fixture(&i, too_late.wall, too_late.wall)]),
        || too_late
    ));
}

#[test]
fn clock_regression_revokes_pending_and_requires_new_request_boundary() {
    let t = origin();
    let i = instrument("BTC", "USDT");
    let cache = LiveUsdmPositionRisk::for_scope(std::slice::from_ref(&i));
    let refresh = cache.begin(|| t).unwrap();
    let forward = at(t, 5, 5);
    assert!(cache.observation(&i, forward.wall, || forward).is_none());
    let bad = at(t, 4, 6);
    assert!(cache.observation(&i, bad.wall, || bad).is_none());
    let recovered = at(t, 7, 7);
    assert!(!refresh.finish(
        Some(vec![fixture(&i, recovered.wall, recovered.wall)]),
        || recovered
    ));
    let next = at(t, 8, 8);
    assert!(
        cache
            .begin(|| next)
            .unwrap()
            .finish(Some(vec![fixture(&i, next.wall, next.wall)]), || next)
    );
}

#[test]
fn wall_stall_and_monotonic_elapsed_cannot_extend_evidence() {
    let t = origin();
    let i = instrument("BTC", "USDT");
    let cache = LiveUsdmPositionRisk::for_scope(std::slice::from_ref(&i));
    assert!(
        cache
            .begin(|| t)
            .unwrap()
            .finish(Some(vec![fixture(&i, t.wall, t.wall)]), || t)
    );
    let jump = at(t, 20, 1);
    assert!(cache.observation(&i, jump.wall, || jump).is_some());
    let stall = at(t, 20, 12);
    assert!(cache.observation(&i, stall.wall, || stall).is_none());
}
