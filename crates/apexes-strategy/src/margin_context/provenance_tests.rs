use super::*;
use apexes_core::{
    MarketType, Tick, UsdmPositionRiskObservation, UsdmPositionRiskRow, UsdmWalletBalance,
    UsdmWalletSnapshot, Venue,
};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal_macros::dec;
use std::collections::HashMap;

use crate::{DemoAccountAmounts, DemoAccountObservation, DemoAccountSource};

fn at() -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 0).unwrap()
}

fn instrument(symbol: &str, base: &str) -> Instrument {
    Instrument::new(
        symbol,
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Perpetual,
        Some(base.into()),
        Some("USDT".into()),
        dec!(0.1),
        dec!(0.001),
        Decimal::ONE,
    )
    .unwrap()
}

fn event(i: &Instrument) -> MarketEvent {
    MarketEvent::Tick(Tick {
        symbol: i.symbol.clone(),
        venue: i.venue,
        timestamp: at(),
        bid_price: dec!(100),
        bid_size: dec!(1),
        ask_price: dec!(101),
        ask_size: dec!(1),
    })
}

fn wallet(i: &Instrument, requested: DateTime<Utc>) -> apexes_core::UsdmWalletObservation {
    UsdmWalletSnapshot::new(
        requested,
        requested + TimeDelta::seconds(1),
        [(
            "USDT".into(),
            UsdmWalletBalance {
                wallet: dec!(-20),
                cross_wallet: dec!(-25),
                cross_unrealized_pnl: dec!(2),
                available: dec!(-10),
                max_withdraw: Decimal::ZERO,
                margin_available: false,
                updated_at: None,
            },
        )],
    )
    .unwrap()
    .observation(i, at())
    .unwrap()
}

fn risk(i: &Instrument, requested: DateTime<Utc>) -> UsdmPositionRiskObservation {
    UsdmPositionRiskObservation::new(
        i,
        requested,
        requested + TimeDelta::seconds(1),
        UsdmPositionRiskRow {
            symbol: i.symbol.clone(),
            signed_quantity: dec!(-2),
            entry_price: dec!(100),
            break_even_price: dec!(100),
            mark_price: dec!(101),
            signed_notional: dec!(-202),
            unrealized_pnl: dec!(-2),
            liquidation_price: dec!(150),
            leverage: dec!(5),
            margin_mode: MarginMode::Isolated,
            isolated_margin: dec!(40),
            isolated_wallet: dec!(42),
            updated_at: None,
        },
    )
    .unwrap()
}

fn position(i: &Instrument) -> Position {
    Position {
        symbol: i.symbol.clone(),
        quantity: dec!(-2),
        average_entry_price: dec!(100),
        leverage: Some(dec!(5)),
        margin_mode: Some(MarginMode::Isolated),
        allocated_margin: dec!(40),
    }
}

fn account(i: &Instrument, quantity: Decimal, requested: DateTime<Utc>) -> DemoAccountObservation {
    DemoAccountObservation::new(
        i.symbol.clone(),
        DemoAccountSource::TerminalReconciliation,
        requested,
        requested + TimeDelta::seconds(1),
        DemoAccountAmounts {
            wallet_usdt: dec!(200),
            available_usdt: dec!(175),
            isolated_wallet_usdt: if quantity.is_zero() {
                Decimal::ZERO
            } else {
                dec!(42)
            },
            position_quantity: quantity,
        },
    )
    .unwrap()
}

#[test]
fn wallet_and_risk_are_separate_from_absent_local_rows_and_from_each_other() {
    let i = instrument("BTCUSDT", "BTC");
    let other = instrument("ETHUSDT", "ETH");
    let instruments = [i.clone(), other.clone()];
    let rules = HashMap::new();
    let e = event(&i);
    let w = wallet(&i, at() - TimeDelta::seconds(20));
    let r = risk(&i, at() - TimeDelta::seconds(2));
    let market = InstrumentContext::for_event(&e, &instruments, &rules)
        .unwrap()
        .with_usdm_wallet(Some(&w), at())
        .with_usdm_position_risk(Some(&r), at());
    let positions = HashMap::new();
    let balances = HashMap::new();
    let orders = HashMap::new();
    let parents = HashMap::new();
    let margin = HashMap::new();
    let mut ctx = StrategyContext {
        positions: &positions,
        balances: &balances,
        open_orders: &orders,
        open_parent_orders: &parents,
        margin_status: &margin,
        now: at(),
        market: Some(market),
        book: None,
        depth_book: None,
        costs: None,
        capital: None,
        health: None,
    };
    let view = ctx.margin_capital(&e).unwrap();
    assert_eq!(view.local_source, None);
    assert!(view.local_allocation().is_none());
    assert_eq!(view.venue_wallet.as_ref(), Some(&w));
    assert_eq!(view.venue_position_risk.as_ref(), Some(&r));
    assert_eq!(view.venue_wallet.unwrap().balance().available, dec!(-10));
    assert_eq!(
        view.venue_position_risk
            .unwrap()
            .row()
            .unwrap()
            .signed_quantity,
        dec!(-2)
    );
    assert!(view.demo_account.is_none());
    assert_eq!(view.ledger_balance, None);
    assert_eq!(view.unallocated_quote, None);
    assert_eq!(view.allocation_shortfall, None);

    // Independent expiration: newer position risk remains available;
    // stale wallet neither clears risk nor becomes a fabricated zero.
    ctx.now += TimeDelta::seconds(11);
    let view = ctx.margin_capital(&e).unwrap();
    assert!(view.local_allocation().is_none() && view.venue_wallet.is_none());
    assert_eq!(view.venue_position_risk.as_ref(), Some(&r));
    ctx.now += TimeDelta::seconds(20);
    let view = ctx.margin_capital(&e).unwrap();
    assert!(view.local_allocation().is_none() && view.venue_position_risk.is_none());

    let wrong = risk(&other, at() - TimeDelta::seconds(2));
    ctx.now = at();
    ctx.market = Some(market.with_usdm_position_risk(Some(&wrong), at()));
    assert!(
        ctx.margin_capital(&e)
            .unwrap()
            .venue_position_risk
            .is_none()
    );
    assert!(ctx.margin_capital(&event(&other)).is_none());
}

#[test]
fn explicit_empty_ledger_is_distinct_from_unknown_and_other_asset_only() {
    let i = instrument("BTCUSDT", "BTC");
    let e = event(&i);
    let rules = HashMap::new();
    let market = InstrumentContext::for_event(&e, std::slice::from_ref(&i), &rules).unwrap();
    let positions = HashMap::new();
    let empty = HashMap::new();
    let other = HashMap::from([("USDC".into(), dec!(100))]);
    let zero = HashMap::from([("USDT".into(), Decimal::ZERO)]);
    let orders = HashMap::new();
    let parents = HashMap::new();
    let margin = HashMap::new();
    let mut ctx = StrategyContext {
        positions: &positions,
        balances: &empty,
        open_orders: &orders,
        open_parent_orders: &parents,
        margin_status: &margin,
        now: at(),
        market: Some(market),
        book: None,
        depth_book: None,
        costs: None,
        capital: None,
        health: None,
    };
    assert!(ctx.margin_capital(&e).unwrap().local_allocation().is_none());
    ctx.balances = &other;
    assert!(ctx.margin_capital(&e).unwrap().local_allocation().is_none());
    ctx.balances = &zero;
    let local = ctx.margin_capital(&e).unwrap().local_allocation().unwrap();
    assert_eq!(
        local.source,
        MarginLedgerSource::UnspecifiedLedgerProjection
    );
    assert_eq!(local.ledger_balance, Some(Decimal::ZERO));
    assert_eq!(local.total_allocated_margin, Decimal::ZERO);
    assert_eq!(local.unallocated_quote, Some(Decimal::ZERO));

    ctx.balances = &empty;
    ctx.market =
        Some(market.with_margin_ledger_source(MarginLedgerSource::UnifiedLedgerProjection));
    let local = ctx.margin_capital(&e).unwrap().local_allocation().unwrap();
    assert_eq!(local.source, MarginLedgerSource::UnifiedLedgerProjection);
    assert_eq!(local.ledger_balance, None);
    assert_eq!(local.scoped_positions, 0);
    assert_eq!(local.unallocated_quote, None);
}

#[test]
fn owned_demo_evidence_requires_matching_quiescent_projection_and_never_merges_live_sources() {
    let i = instrument("BTCUSDT", "BTC");
    let other = instrument("ETHUSDT", "ETH");
    let instruments = [i.clone(), other.clone()];
    let rules = HashMap::new();
    let e = event(&i);
    let a = account(&i, dec!(-2), at() - TimeDelta::seconds(1));
    let w = wallet(&i, at() - TimeDelta::seconds(2));
    let r = risk(&i, at() - TimeDelta::seconds(2));
    let market = InstrumentContext::for_event(&e, &instruments, &rules)
        .unwrap()
        .with_usdm_wallet(Some(&w), at())
        .with_usdm_position_risk(Some(&r), at())
        .with_demo_account(Some(&a), at());
    let positions = HashMap::from([(i.symbol.clone(), position(&i))]);
    let extra_position = HashMap::from([
        (i.symbol.clone(), position(&i)),
        (other.symbol.clone(), position(&other)),
    ]);
    let balances = HashMap::from([("USDT".into(), dec!(200))]);
    let wrong_wallet = HashMap::from([("USDT".into(), dec!(201))]);
    let extra_balance = HashMap::from([("USDT".into(), dec!(200)), ("USDC".into(), Decimal::ZERO)]);
    let empty = HashMap::new();
    let orders = HashMap::new();
    let parents = HashMap::new();
    let working_parent = HashMap::from([(
        crate::ParentOrderId(uuid::Uuid::new_v4()),
        crate::ParentOrderStatus::Scheduling,
    )]);
    let margin = HashMap::new();
    let mut ctx = StrategyContext {
        positions: &positions,
        balances: &balances,
        open_orders: &orders,
        open_parent_orders: &parents,
        margin_status: &margin,
        now: at(),
        market: Some(market),
        book: None,
        depth_book: None,
        costs: None,
        capital: None,
        health: None,
    };
    assert!(ctx.margin_capital(&e).unwrap().demo_account.is_none());
    ctx.market =
        Some(market.with_margin_ledger_source(MarginLedgerSource::OwnedDemoLedgerProjection));
    let view = ctx.margin_capital(&e).unwrap();
    assert_eq!(
        view.local_source,
        Some(MarginLedgerSource::OwnedDemoLedgerProjection)
    );
    assert_eq!(view.demo_account.as_ref(), Some(&a));
    assert!(view.venue_wallet.is_none() && view.venue_position_risk.is_none());
    assert_eq!(
        view.local_allocation().unwrap().total_allocated_margin,
        dec!(40)
    );
    // Available wallet from the historical account is not local unallocated capital.
    assert_eq!(view.unallocated_quote, Some(dec!(160)));
    assert_eq!(a.amounts().available_usdt, dec!(175));

    ctx.balances = &wrong_wallet;
    assert!(ctx.margin_capital(&e).unwrap().demo_account.is_none());
    ctx.balances = &extra_balance;
    assert!(ctx.margin_capital(&e).unwrap().demo_account.is_none());
    ctx.balances = &balances;
    ctx.positions = &extra_position;
    assert!(ctx.margin_capital(&e).unwrap().demo_account.is_none());
    ctx.positions = &empty;
    assert!(ctx.margin_capital(&e).unwrap().demo_account.is_none());
    ctx.positions = &positions;
    ctx.open_parent_orders = &working_parent;
    assert!(ctx.margin_capital(&e).unwrap().demo_account.is_none());
    ctx.open_parent_orders = &parents;
    ctx.now += TimeDelta::seconds(31);
    let view = ctx.margin_capital(&e).unwrap();
    assert!(view.demo_account.is_none());
    assert_eq!(
        view.local_allocation().unwrap().total_allocated_margin,
        dec!(40)
    );
}
