//! Reconstruct the exact owned base quantities without allowing Decimal
//! precision loss or malformed durable history to become startup capital.
use super::*;
use apexes_core::{FillId, MarketType, OrderId, Venue};
use chrono::TimeDelta;
use rust_decimal_macros::dec;
use uuid::Uuid;

fn at() -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 0).unwrap()
}

fn instrument(base: &str, quote: &str) -> Instrument {
    Instrument::new(
        format!("{base}{quote}"),
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Spot,
        Some(base.into()),
        Some(quote.into()),
        dec!(0.01),
        dec!(0.001),
        Decimal::ONE,
    )
    .unwrap()
}

fn fill(
    symbol: &str,
    side: Side,
    qty: Decimal,
    price: Decimal,
    fee: Decimal,
    asset: Option<&str>,
) -> Fill {
    Fill {
        id: FillId(Uuid::new_v4()),
        order_id: OrderId(Uuid::new_v4()),
        symbol: symbol.into(),
        venue: Venue::Binance,
        side,
        price,
        quantity: qty,
        fee,
        fee_currency: asset.map(str::to_owned),
        filled_at: at(),
        leverage: None,
        margin_mode: None,
    }
}

fn buy(qty: Decimal, price: Decimal, fee: Decimal) -> Fill {
    fill("BTCUSDT", Side::Buy, qty, price, fee, Some("BTC"))
}

fn sell(qty: Decimal, fee: Decimal) -> Fill {
    fill("BTCUSDT", Side::Sell, qty, dec!(100), fee, Some("BTC"))
}

fn balances(base: Decimal, quote: Decimal) -> HashMap<String, SpotWalletBalance> {
    HashMap::from([
        (
            "BTC".into(),
            SpotWalletBalance {
                free: base,
                locked: Decimal::ZERO,
            },
        ),
        (
            "USDT".into(),
            SpotWalletBalance {
                free: quote,
                locked: Decimal::ZERO,
            },
        ),
    ])
}

fn strict(
    fills: &[Fill],
    wallet: &HashMap<String, SpotWalletBalance>,
) -> Result<HashMap<String, Position>, SpotRecoveryError> {
    recover_promoted_positions(&[instrument("BTC", "USDT")], fills, wallet, at())
}

#[test]
fn explicit_zero_wallet_rows_are_distinct_from_absence() {
    let both = balances(Decimal::ZERO, Decimal::ZERO);
    assert!(strict(&[], &both).unwrap().is_empty());
    for asset in ["BTC", "USDT"] {
        let mut missing = both.clone();
        missing.remove(asset);
        assert!(
            matches!(strict(&[], &missing), Err(SpotRecoveryError::MissingBalance(a)) if a == asset)
        );
        // No behavior change for legacy sparse, flat wallets.
        assert!(
            recover_spot_positions(&[instrument("BTC", "USDT")], &[], &missing, false)
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn selected_wallet_requires_explicit_valid_free_unlocked_rows() {
    for asset in ["BTC", "USDT"] {
        let mut w = balances(dec!(2), dec!(200));
        w.get_mut(asset).unwrap().free = dec!(-1);
        assert!(matches!(strict(&[], &w), Err(SpotRecoveryError::InvalidBalance(a)) if a == asset));
        w.get_mut(asset).unwrap().free = Decimal::ZERO;
        w.get_mut(asset).unwrap().locked = dec!(-1);
        assert!(matches!(strict(&[], &w), Err(SpotRecoveryError::InvalidBalance(a)) if a == asset));
        w.get_mut(asset).unwrap().locked = dec!(0.00000001);
        assert!(matches!(strict(&[], &w), Err(SpotRecoveryError::LockedBalance(a)) if a == asset));
    }
}

#[test]
fn exact_base_fee_quantity_and_rounding_compatible_basis_survive_multiple_buys_and_sells() {
    let fills = [
        buy(dec!(1), dec!(100), dec!(0.01)),
        buy(dec!(0.5), dec!(110), dec!(0.001)),
        sell(dec!(0.2), dec!(0.002)),
        buy(dec!(0.1), dec!(95), dec!(0.00001)),
    ];
    let w = balances(dec!(20), dec!(1000));
    let i = instrument("BTC", "USDT");
    let recovered = strict(&fills, &w).unwrap();
    let mut ledger = apexes_backtest::PortfolioLedger::new(
        HashMap::from([(i.symbol.clone(), i)]),
        HashMap::from([("BTC".into(), dec!(20)), ("USDT".into(), dec!(1000))]),
    );
    for f in &fills {
        ledger.apply_fill(f).unwrap();
    }
    let p = &recovered["BTCUSDT"];
    assert_eq!(p.quantity, dec!(1.38699));
    assert_eq!(p.quantity, ledger.positions()["BTCUSDT"].quantity);
    assert_eq!(
        p.average_entry_price,
        ledger.positions()["BTCUSDT"].average_entry_price
    );
    assert!(p.leverage.is_none() && p.margin_mode.is_none() && p.allocated_margin.is_zero());
    assert!(matches!(
        strict(&fills, &balances(dec!(1.38698999), dec!(1000))),
        Err(SpotRecoveryError::InventoryShortfall(_))
    ));
}

#[test]
fn exact_flat_then_reopen_does_not_inherit_cost_or_external_wallet_inventory() {
    let fills = [
        buy(dec!(1), dec!(100), dec!(0.01)),
        sell(dec!(0.98), dec!(0.01)),
        buy(dec!(2), dec!(80), Decimal::ZERO),
    ];
    let w = balances(dec!(100), dec!(10000));
    assert!(strict(&fills[..2], &w).unwrap().is_empty());
    let p = &strict(&fills, &w).unwrap()["BTCUSDT"];
    assert_eq!(p.quantity, dec!(2));
    assert_eq!(p.average_entry_price, dec!(80));
    assert!(strict(&[], &w).unwrap().is_empty());
}

#[test]
fn base_fee_cannot_erase_quantity_even_when_decimal_would_round() {
    let dust = dec!(0.0000000000000000000000000001);
    for fills in [
        vec![buy(Decimal::MAX, Decimal::ONE, dust)],
        vec![
            buy(Decimal::MAX, Decimal::ONE, Decimal::ZERO),
            buy(dust, Decimal::ONE, Decimal::ZERO),
        ],
        vec![
            buy(Decimal::MAX, Decimal::ONE, Decimal::ZERO),
            sell(dust, Decimal::ZERO),
        ],
        vec![
            buy(Decimal::MAX, Decimal::ONE, Decimal::ZERO),
            sell(Decimal::MAX, dust),
        ],
    ] {
        assert!(matches!(
            strict(&fills, &balances(Decimal::MAX, Decimal::MAX)),
            Err(SpotRecoveryError::Arithmetic(_))
        ));
        // Arithmetic faults are errors for ordinary startup too.
        assert!(matches!(
            recover_spot_positions(
                &[instrument("BTC", "USDT")],
                &fills,
                &balances(Decimal::MAX, Decimal::MAX),
                false
            ),
            Err(SpotRecoveryError::Arithmetic(_))
        ));
    }
}

#[test]
fn gross_cost_overflow_and_underflow_are_errors_not_panics() {
    let dust = dec!(0.0000000000000000000000000001);
    for fills in [
        vec![buy(Decimal::MAX, dec!(2), Decimal::ZERO)],
        vec![buy(dust, dust, Decimal::ZERO)],
        vec![buy(dec!(2), Decimal::MAX, Decimal::ZERO)],
        vec![
            buy(dec!(1), Decimal::MAX, Decimal::ZERO),
            buy(dec!(1), Decimal::ONE, Decimal::ZERO),
        ],
        vec![
            buy(Decimal::MAX, Decimal::ONE, Decimal::ZERO),
            buy(Decimal::ONE, Decimal::ONE, Decimal::ZERO),
        ],
    ] {
        assert!(matches!(
            strict(&fills, &balances(Decimal::MAX, Decimal::MAX)),
            Err(SpotRecoveryError::Arithmetic(_))
        ));
    }
}

#[test]
fn representable_dust_is_not_rejected_by_a_fixed_precision_threshold() {
    let dust = dec!(0.0000000000000000000000000001);
    let fills = [buy(dust, Decimal::ONE, Decimal::ZERO)];
    let p = &strict(&fills, &balances(dust, Decimal::ONE)).unwrap()["BTCUSDT"];
    assert_eq!(p.quantity, dust);
    assert_eq!(p.average_entry_price, Decimal::ONE);
    assert!(
        strict(
            &[fills[0].clone(), sell(dust, Decimal::ZERO)],
            &balances(dust, Decimal::ONE)
        )
        .unwrap()
        .is_empty()
    );
}

#[test]
fn buy_fees_equal_or_exceeding_base_receipt_and_unowned_sell_refuse() {
    for f in [
        buy(dec!(1), dec!(100), dec!(1)),
        buy(dec!(1), dec!(100), dec!(2)),
    ] {
        assert!(matches!(
            strict(&[f], &balances(dec!(10), dec!(1000))),
            Err(SpotRecoveryError::InvalidFill(_))
        ));
    }
    assert!(matches!(
        strict(
            &[
                buy(dec!(1), dec!(100), dec!(0.01)),
                sell(dec!(0.99), dec!(0.001))
            ],
            &balances(dec!(10), dec!(1000))
        ),
        Err(SpotRecoveryError::UnownedSale(_))
    ));
}

#[test]
fn strict_positive_commission_requires_valid_asset_without_inventing_conversion() {
    for asset in [None, Some(""), Some(" btc"), Some("btc"), Some("BAD-ASSET")] {
        let f = fill("BTCUSDT", Side::Buy, dec!(1), dec!(100), dec!(0.01), asset);
        assert!(matches!(
            strict(&[f], &balances(dec!(10), dec!(1000))),
            Err(SpotRecoveryError::InvalidFill(_))
        ));
    }
    for asset in [Some("USDT"), Some("BNB"), None] {
        let fee = if asset.is_none() {
            Decimal::ZERO
        } else {
            dec!(0.01)
        };
        let f = fill("BTCUSDT", Side::Buy, dec!(1), dec!(100), fee, asset);
        let p = &strict(&[f], &balances(dec!(10), dec!(1000))).unwrap()["BTCUSDT"];
        assert_eq!(p.quantity, dec!(1));
        assert_eq!(p.average_entry_price, dec!(100));
    }
}

#[test]
fn cross_owned_base_fee_is_not_silently_attributed_to_wrong_position() {
    let instruments = [instrument("BTC", "USDT"), instrument("ETH", "USDT")];
    let mut w = balances(dec!(10), dec!(1000));
    w.insert(
        "ETH".into(),
        SpotWalletBalance {
            free: dec!(20),
            locked: Decimal::ZERO,
        },
    );
    let f = fill(
        "BTCUSDT",
        Side::Buy,
        dec!(1),
        dec!(100),
        dec!(0.01),
        Some("ETH"),
    );
    assert!(matches!(
        recover_promoted_positions(&instruments, &[f], &w, at()),
        Err(SpotRecoveryError::InvalidFill(_))
    ));
}

#[test]
fn strict_duplicate_reordered_and_future_fills_are_refused_not_sorted() {
    let f = buy(dec!(1), dec!(100), Decimal::ZERO);
    let w = balances(dec!(10), dec!(1000));
    assert!(matches!(
        strict(&[f.clone(), f.clone()], &w),
        Err(SpotRecoveryError::FillSequence(_))
    ));
    let mut earlier = buy(dec!(1), dec!(100), Decimal::ZERO);
    earlier.filled_at = at() - TimeDelta::nanoseconds(1);
    assert!(matches!(
        strict(&[f.clone(), earlier.clone()], &w),
        Err(SpotRecoveryError::FillSequence(_))
    ));
    assert!(strict(&[earlier, f.clone()], &w).is_ok());
    let mut future = f;
    future.filled_at = at() + TimeDelta::nanoseconds(1);
    assert!(matches!(
        strict(&[future], &w),
        Err(SpotRecoveryError::FillSequence(_))
    ));
}

#[test]
fn equal_timestamp_order_is_preserved_and_not_inferred_from_ids() {
    let b = buy(dec!(1), dec!(100), Decimal::ZERO);
    let s = sell(dec!(1), Decimal::ZERO);
    let w = balances(dec!(10), dec!(1000));
    assert_eq!(b.filled_at, s.filled_at);
    assert!(strict(&[b.clone(), s.clone()], &w).unwrap().is_empty());
    assert!(matches!(
        strict(&[s, b], &w),
        Err(SpotRecoveryError::UnownedSale(_))
    ));
}

#[test]
fn instrument_scope_refuses_wrong_multiplier_and_ambiguous_assets() {
    let w = balances(dec!(1), dec!(100));
    let btc = instrument("BTC", "USDT");
    let mut multiplied = btc.clone();
    multiplied.multiplier = dec!(2);
    let mut wrong_venue = btc.clone();
    wrong_venue.venue = Venue::Okx;
    let mut wrong_symbol = btc.clone();
    wrong_symbol.symbol = "OTHER".into();
    for instruments in [
        vec![multiplied],
        vec![wrong_venue],
        vec![wrong_symbol],
        vec![btc.clone(), btc.clone()],
        vec![btc.clone(), instrument("BTC", "USDC")],
        vec![btc, instrument("USDT", "USDC")],
    ] {
        assert!(matches!(
            recover_promoted_positions(&instruments, &[], &w, at()),
            Err(SpotRecoveryError::Instrument(_))
        ));
    }
}

#[test]
fn unrelated_wallet_rows_neither_fund_nor_block_selected_inventory() {
    let mut w = balances(dec!(1), dec!(100));
    w.insert(
        "EXTERNAL".into(),
        SpotWalletBalance {
            free: dec!(10000),
            locked: dec!(1),
        },
    );
    let p = strict(&[buy(dec!(1), dec!(100), Decimal::ZERO)], &w).unwrap();
    assert_eq!(p.len(), 1);
    assert_eq!(p["BTCUSDT"].quantity, dec!(1));
    w.remove("BTC");
    assert!(matches!(
        strict(&[], &w),
        Err(SpotRecoveryError::MissingBalance(_))
    ));
}
