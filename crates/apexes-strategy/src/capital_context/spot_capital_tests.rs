use super::*;
use apexes_core::{
    DepthUpdate, Instrument, MarketType, SpotWalletBalance, SpotWalletSnapshot, Tick, Venue,
};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal_macros::dec;
use std::collections::HashMap;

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

fn event(i: &Instrument) -> MarketEvent {
    MarketEvent::Tick(Tick {
        symbol: i.symbol.clone(),
        venue: i.venue,
        timestamp: at(),
        bid_price: dec!(99),
        bid_size: dec!(1),
        ask_price: dec!(101),
        ask_size: dec!(1),
    })
}

fn wallet(i: &Instrument) -> SpotWalletObservation {
    SpotWalletSnapshot::new(
        at() - TimeDelta::milliseconds(100),
        at(),
        [
            (
                "BTC".into(),
                SpotWalletBalance {
                    free: Decimal::ZERO,
                    locked: dec!(2),
                },
            ),
            (
                "USDT".into(),
                SpotWalletBalance {
                    free: dec!(400),
                    locked: dec!(20),
                },
            ),
            (
                "ETH".into(),
                SpotWalletBalance {
                    free: dec!(3),
                    locked: Decimal::ZERO,
                },
            ),
        ],
    )
    .unwrap()
    .observation(i, at())
    .unwrap()
}

#[derive(Default)]
struct Fixture {
    balances: HashMap<String, Decimal>,
    capital: Option<HashMap<String, CapitalObservation>>,
}

impl Fixture {
    fn modeled() -> Self {
        Self {
            balances: HashMap::from([
                ("BTC".into(), dec!(1)),
                ("USDT".into(), dec!(100)),
                ("ETH".into(), dec!(5)),
            ]),
            capital: Some(HashMap::from([
                (
                    "BTC".into(),
                    CapitalObservation::from_balances(dec!(1), dec!(2)).unwrap(),
                ),
                (
                    "USDT".into(),
                    CapitalObservation::from_balances(dec!(100), dec!(40)).unwrap(),
                ),
                (
                    "ETH".into(),
                    CapitalObservation::from_balances(dec!(5), dec!(0)).unwrap(),
                ),
            ])),
        }
    }

    fn observe(
        &self,
        selected: &Instrument,
        observed: &MarketEvent,
        decision: DateTime<Utc>,
        wallet: Option<SpotWalletObservation>,
    ) -> (
        Option<SpotCapitalObservation>,
        Option<SpotWalletObservation>,
    ) {
        self.observe_scope(
            std::slice::from_ref(selected),
            observed,
            observed,
            decision,
            wallet,
        )
    }

    fn observe_scope(
        &self,
        instruments: &[Instrument],
        selected_event: &MarketEvent,
        actual_event: &MarketEvent,
        decision: DateTime<Utc>,
        wallet: Option<SpotWalletObservation>,
    ) -> (
        Option<SpotCapitalObservation>,
        Option<SpotWalletObservation>,
    ) {
        let rules = HashMap::new();
        let market = crate::InstrumentContext::for_event(selected_event, instruments, &rules)
            .map(|m| m.with_spot_wallet(wallet, at()));
        let ctx = StrategyContext {
            positions: &HashMap::new(),
            balances: &self.balances,
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now: decision,
            market,
            book: None,
            depth_book: None,
            costs: None,
            capital: self.capital.clone().map(CapitalSnapshot::simulated),
            health: None,
        };
        (
            ctx.spot_capital(actual_event),
            ctx.event_spot_wallet(actual_event),
        )
    }
}

#[test]
fn local_pair_rows_are_exact_and_other_assets_are_not_aggregated() {
    let f = Fixture::modeled();
    let btc = instrument("BTC", "USDT");
    let eth = instrument("ETH", "USDT");
    let b = f.observe(&btc, &event(&btc), at(), None).0.unwrap();
    assert_eq!(b.base_currency, "BTC");
    assert_eq!(b.quote_currency, "USDT");
    assert_eq!(b.local_base.unwrap().unreserved, Decimal::ZERO);
    assert_eq!(b.local_base.unwrap().reservation_shortfall(), Some(dec!(1)));
    assert_eq!(b.local_quote.unwrap().unreserved, dec!(60));
    assert!(b.venue_wallet.is_none());
    let e = f.observe(&eth, &event(&eth), at(), None).0.unwrap();
    assert_eq!(e.base_currency, "ETH");
    assert_eq!(e.local_base.unwrap().unreserved, dec!(5));
    assert_eq!(e.local_quote, b.local_quote);
}

#[test]
fn local_and_venue_amounts_are_independent_in_both_directions() {
    let btc = instrument("BTC", "USDT");
    let w = wallet(&btc);
    let e = event(&btc);
    let f = Fixture::modeled();
    let local = f.observe(&btc, &e, at(), None).0.unwrap();
    let (combined, standalone) = f.observe(&btc, &e, at(), Some(w));
    let mut combined = combined.unwrap();
    assert_eq!(standalone, Some(w));
    assert_eq!(combined.venue_wallet.take(), Some(w));
    assert_eq!(combined, local);
    assert_eq!(w.base().free, Decimal::ZERO);
    assert_eq!(w.base().locked, dec!(2));
    assert_eq!(w.quote().free, dec!(400));
    let venue = Fixture::default()
        .observe(&btc, &e, at(), Some(w))
        .0
        .unwrap();
    assert!(venue.local_base.is_none());
    assert!(venue.local_quote.is_none());
    assert_eq!(venue.venue_wallet, Some(w));
    assert!(Fixture::default().observe(&btc, &e, at(), None).0.is_none());
}

#[test]
fn missing_rows_are_not_manufactured_from_ledger_or_wallet() {
    let btc = instrument("BTC", "USDT");
    let e = event(&btc);
    let mut f = Fixture::modeled();
    f.capital.as_mut().unwrap().remove("BTC");
    let b = f.observe(&btc, &e, at(), Some(wallet(&btc))).0.unwrap();
    assert!(b.local_base.is_none());
    assert_eq!(b.local_quote.unwrap().reserved, dec!(40));
    f.balances.remove("USDT");
    let b = f.observe(&btc, &e, at(), Some(wallet(&btc))).0.unwrap();
    assert!(b.local_quote.is_none());
    assert!(b.venue_wallet.is_some());
    assert!(f.observe(&btc, &e, at(), None).0.is_none());
}

#[test]
fn inconsistent_or_rounded_local_rows_do_not_mask_valid_independent_rows() {
    let btc = instrument("BTC", "USDT");
    let e = event(&btc);
    let mut f = Fixture::modeled();
    f.capital
        .as_mut()
        .unwrap()
        .get_mut("BTC")
        .unwrap()
        .unreserved = dec!(1);
    let c = f.observe(&btc, &e, at(), None).0.unwrap();
    assert!(c.local_base.is_none());
    assert_eq!(c.local_quote.unwrap().unreserved, dec!(60));
    f.balances.insert("USDT".into(), dec!(101));
    assert!(f.observe(&btc, &e, at(), None).0.is_none());
    let c = f.observe(&btc, &e, at(), Some(wallet(&btc))).0.unwrap();
    assert!(c.local_base.is_none() && c.local_quote.is_none());
    assert!(c.venue_wallet.is_some());
    f.balances.insert("USDT".into(), dec!(10));
    f.capital.as_mut().unwrap().insert(
        "USDT".into(),
        CapitalObservation {
            ledger_balance: dec!(10),
            reserved: Decimal::new(1, 28),
            unreserved: dec!(10),
        },
    );
    assert!(f.observe(&btc, &e, at(), None).0.is_none());
}

#[test]
fn zero_local_balance_and_shortfall_are_not_unavailable() {
    let btc = instrument("BTC", "USDT");
    let mut f = Fixture::default();
    f.balances.insert("BTC".into(), Decimal::ZERO);
    f.capital = Some(HashMap::from([(
        "BTC".into(),
        CapitalObservation::from_balances(Decimal::ZERO, dec!(5)).unwrap(),
    )]));
    let c = f.observe(&btc, &event(&btc), at(), None).0.unwrap();
    assert_eq!(c.local_base.unwrap().reservation_shortfall(), Some(dec!(5)));
    assert_eq!(c.local_base.unwrap().unreserved, Decimal::ZERO);
    assert!(c.local_quote.is_none());
    f.capital.as_mut().unwrap().insert(
        "BTC".into(),
        CapitalObservation::from_balances(Decimal::ZERO, Decimal::ZERO).unwrap(),
    );
    assert_eq!(
        f.observe(&btc, &event(&btc), at(), None)
            .0
            .unwrap()
            .local_base
            .unwrap()
            .reservation_shortfall(),
        Some(Decimal::ZERO)
    );
}

#[test]
fn copied_callback_context_rechecks_raw_receipt_and_request_age() {
    let btc = instrument("BTC", "USDT");
    let e = event(&btc);
    let w = wallet(&btc);
    let f = Fixture::modeled();
    let boundary = at() + TimeDelta::milliseconds(29900);
    for now in [at(), boundary] {
        let (c, standalone) = f.observe(&btc, &e, now, Some(w));
        assert_eq!(standalone, Some(w));
        assert_eq!(c.unwrap().venue_wallet, Some(w));
    }
    for now in [
        at() - TimeDelta::nanoseconds(1),
        boundary + TimeDelta::nanoseconds(1),
    ] {
        let (c, standalone) = f.observe(&btc, &e, now, Some(w));
        assert!(standalone.is_none());
        let c = c.unwrap();
        assert!(c.venue_wallet.is_none());
        assert_eq!(c.local_quote.unwrap().unreserved, dec!(60));
        assert!(
            Fixture::default()
                .observe(&btc, &e, now, Some(w))
                .0
                .is_none()
        );
    }
}

#[test]
fn mismatched_instruments_products_and_callback_events_are_refused() {
    let btc = instrument("BTC", "USDT");
    let eth = instrument("ETH", "USDT");
    let e = event(&btc);
    let w = wallet(&btc);
    let f = Fixture::modeled();
    let (c, v) = f.observe(&eth, &event(&eth), at(), Some(w));
    assert!(v.is_none());
    assert!(c.unwrap().venue_wallet.is_none());
    assert_eq!(
        f.observe_scope(&[btc.clone(), btc.clone()], &e, &e, at(), Some(w)),
        (None, None)
    );
    assert_eq!(
        f.observe_scope(std::slice::from_ref(&btc), &e, &event(&eth), at(), Some(w)),
        (None, None)
    );
    let mut other_venue = btc.clone();
    other_venue.venue = Venue::Okx;
    assert_eq!(
        f.observe_scope(
            std::slice::from_ref(&btc),
            &e,
            &event(&other_venue),
            at(),
            Some(w)
        ),
        (None, None)
    );
    let wrong_product = MarketEvent::Depth(DepthUpdate {
        symbol: btc.symbol.clone(),
        venue: btc.venue,
        asset_class: Some(AssetClass::Perpetual),
        source: None,
        bids: vec![],
        asks: vec![],
        sequence: Some(1),
        source_range: None,
        is_snapshot: true,
        timestamp: at(),
    });
    assert_eq!(
        f.observe_scope(
            std::slice::from_ref(&btc),
            &e,
            &wrong_product,
            at(),
            Some(w)
        ),
        (None, None)
    );
    let mut i = btc.clone();
    i.asset_class = AssetClass::Perpetual;
    assert_eq!(f.observe(&i, &event(&i), at(), Some(w)), (None, None));
    let mut i = btc.clone();
    i.multiplier = dec!(2);
    assert_eq!(f.observe(&i, &event(&i), at(), Some(w)), (None, None));
    let mut i = btc.clone();
    i.base_currency = None;
    assert_eq!(f.observe(&i, &event(&i), at(), Some(w)), (None, None));
    let mut i = btc.clone();
    i.quote_currency = i.base_currency.clone();
    assert_eq!(f.observe(&i, &event(&i), at(), Some(w)), (None, None));
}

#[test]
fn same_symbol_changed_pair_boundary_or_increments_cannot_relabel_wallet() {
    let btc = instrument("BTC", "USDT");
    let w = wallet(&btc);
    let f = Fixture::modeled();
    let mut candidates = Vec::new();
    let mut changed = btc.clone();
    changed.tick_size = dec!(0.02);
    candidates.push(changed);
    let mut changed = btc.clone();
    changed.lot_size = dec!(0.002);
    candidates.push(changed);
    let mut changed = btc.clone();
    changed.base_currency = Some("BTCU".into());
    changed.quote_currency = Some("SDT".into());
    candidates.push(changed);
    for changed in candidates {
        let (_, v) = f.observe(&changed, &event(&changed), at(), Some(w));
        assert!(v.is_none());
    }
}
