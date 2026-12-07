//! No-order recovery for opt-in scoped Trend Guard V1/V2 and trade mean
//! reversion. Synthetic observation and intent parity, not traded-account
//! reconstruction or live execution.
use apexes_core::{
    AssetClass, Bar, BarInterval, Instrument, MarketEvent, MarketType, Side, TradeEvent, Venue,
};
use apexes_strategy::{
    CostObservation, InstrumentContext, OrderIntent, Position, Strategy, StrategyContext,
    checkpoint::{self, StateCursor, StateIdentity},
    drift_dsl::{DriftScriptStrategy, WarmupError},
};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::{collections::HashMap, path::PathBuf};

#[derive(Clone, Copy, Debug)]
enum Kind {
    TrendTrade,
    TrendBar,
    MeanTrade,
}

const KINDS: [Kind; 3] = [Kind::TrendTrade, Kind::TrendBar, Kind::MeanTrade];

impl Kind {
    fn file(self) -> &'static str {
        match self {
            Self::TrendTrade => "trend_guard_v1_scoped.drift",
            Self::TrendBar => "trend_guard_v2_scoped.drift",
            Self::MeanTrade => "mean_reversion_scoped.drift",
        }
    }

    fn period(self) -> i64 {
        match self {
            Self::TrendTrade => 120,
            Self::TrendBar => 8,
            Self::MeanTrade => 600,
        }
    }

    fn signal(self, base: Decimal) -> Decimal {
        match self {
            Self::MeanTrade => base * dec!(0.995),
            _ => base * dec!(1.1),
        }
    }

    fn event(self, instrument: &Instrument, n: i64, price: Decimal) -> MarketEvent {
        match self {
            Self::TrendBar => bar(instrument, n, price),
            _ => trade(instrument, n, price),
        }
    }

    fn candidate(
        self,
        universe: &[Instrument],
        params: HashMap<String, Decimal>,
    ) -> DriftScriptStrategy {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../research/strategies")
            .join(self.file());
        DriftScriptStrategy::from_file_with_scoped_checkpoints(&path, params, universe).unwrap()
    }

    fn identity(self, s: &DriftScriptStrategy) -> StateIdentity {
        StateIdentity {
            strategy: self.file().into(),
            revision: "v1".into(),
            config_sha256: s.scoped_config_sha256().unwrap().into(),
            scope: "offline:btc-eth".into(),
            payload_version: 1,
        }
    }
}

fn universe() -> Vec<Instrument> {
    [("BTCUSDT", "BTC"), ("ETHUSDT", "ETH")]
        .into_iter()
        .map(|(symbol, base)| {
            Instrument::new(
                symbol,
                MarketType::Crypto,
                Venue::Binance,
                AssetClass::Spot,
                Some(base.into()),
                Some("USDT".into()),
                dec!(0.01),
                dec!(0.0001),
                Decimal::ONE,
            )
            .unwrap()
        })
        .collect()
}

fn at(n: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_767_225_600, 0).unwrap() + TimeDelta::minutes(n)
}

fn cursor(n: i64) -> StateCursor {
    StateCursor {
        ordinal: n as u64,
        observed_at: at(n),
    }
}

fn trade(i: &Instrument, n: i64, price: Decimal) -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: i.symbol.clone(),
        venue: i.venue,
        price,
        quantity: Decimal::ONE,
        side: None,
        trade_id: Some(n.to_string()),
        timestamp: at(n),
    })
}

fn bar(i: &Instrument, n: i64, price: Decimal) -> MarketEvent {
    MarketEvent::Bar(Bar {
        symbol: i.symbol.clone(),
        venue: i.venue,
        open: price,
        high: price,
        low: price,
        close: price,
        volume: Decimal::ONE,
        interval: BarInterval::OneMinute,
        open_time: at(n - 1),
        close_time: at(n),
    })
}

type Positions = HashMap<String, Position>;

fn evaluate(
    s: &mut DriftScriptStrategy,
    universe: &[Instrument],
    e: &MarketEvent,
    n: i64,
    fee: bool,
    positions: &Positions,
) -> Vec<OrderIntent> {
    let rules = HashMap::new();
    let market = InstrumentContext::for_event(e, universe, &rules);
    let costs = market.and_then(|market| {
        if fee {
            CostObservation::from_frozen_rates(market.instrument(), Decimal::ZERO, dec!(10))
        } else {
            None
        }
    });
    let ctx = StrategyContext {
        health: None,
        capital: None,
        costs,
        book: None,
        depth_book: None,
        market,
        positions,
        balances: &HashMap::new(),
        open_orders: &HashMap::new(),
        open_parent_orders: &HashMap::new(),
        margin_status: &HashMap::new(),
        now: at(n),
    };
    s.on_market_event(e, &ctx)
}

fn saved(kind: Kind, s: &DriftScriptStrategy, n: i64) -> Vec<u8> {
    checkpoint::capture(s, kind.identity(s), cursor(n)).unwrap()
}

fn equal(kind: Kind, a: &DriftScriptStrategy, b: &DriftScriptStrategy, n: i64) {
    assert_eq!(
        a.current_params(),
        b.current_params(),
        "{kind:?} parameters at {n}"
    );
    assert_eq!(
        saved(kind, a, n),
        saved(kind, b, n),
        "{kind:?} checkpoint at {n}"
    );
}

fn with_runtime(test: impl FnOnce()) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    test();
}

struct Pair {
    kind: Kind,
    instruments: Vec<Instrument>,
    warmed: DriftScriptStrategy,
    ordinary: DriftScriptStrategy,
    params: HashMap<String, Decimal>,
    ordinal: i64,
}

impl Pair {
    fn new(kind: Kind, params: HashMap<String, Decimal>) -> Self {
        let instruments = universe();
        Self {
            kind,
            warmed: kind.candidate(&instruments, params.clone()),
            ordinary: kind.candidate(&instruments, params.clone()),
            instruments,
            params,
            ordinal: 0,
        }
    }

    fn next(&mut self, symbol: usize, price: Decimal) -> MarketEvent {
        self.ordinal += 1;
        self.kind
            .event(&self.instruments[symbol], self.ordinal, price)
    }

    fn observe(&mut self, symbol: usize, price: Decimal) {
        let e = self.next(symbol, price);
        self.warmed
            .warmup_observation(&e, at(self.ordinal))
            .unwrap();
        let intents = evaluate(
            &mut self.ordinary,
            &self.instruments,
            &e,
            self.ordinal,
            false,
            &Positions::new(),
        );
        assert!(intents.is_empty(), "{:?}: {intents:?}", self.kind);
    }

    fn equal(&self) {
        equal(self.kind, &self.warmed, &self.ordinary, self.ordinal.max(1));
    }

    fn restore(&mut self) {
        let id = self.kind.identity(&self.warmed);
        let raw = saved(self.kind, &self.warmed, self.ordinal);
        let candidate = self.kind.candidate(&self.instruments, self.params.clone());
        let mut target = self.kind.candidate(&self.instruments, self.params.clone());
        checkpoint::restore(&mut target, candidate, &raw, &id, cursor(self.ordinal)).unwrap();
        self.warmed = target;
        self.equal();
    }

    fn decision(
        &mut self,
        index: usize,
        price: Decimal,
        positions: &Positions,
    ) -> Vec<OrderIntent> {
        let e = self.next(index, price);
        let a = evaluate(
            &mut self.warmed,
            &self.instruments,
            &e,
            self.ordinal,
            true,
            positions,
        );
        let b = evaluate(
            &mut self.ordinary,
            &self.instruments,
            &e,
            self.ordinal,
            true,
            positions,
        );
        assert_eq!(format!("{a:?}"), format!("{b:?}"));
        self.equal();
        a
    }

    fn flat(&mut self, index: usize, price: Decimal, count: i64) {
        for _ in 0..count {
            self.observe(index, price);
        }
    }
}

#[test]
fn asymmetric_flat_history_and_parameter_defaults_match_exactly() {
    with_runtime(|| {
        for kind in KINDS {
            let mut pair = Pair::new(kind, HashMap::new());
            for n in 1..kind.period() {
                pair.observe(0, dec!(1000));
                if n % 3 == 0 {
                    pair.observe(1, dec!(100));
                }
                if n % 17 == 0 {
                    pair.equal();
                }
            }
            pair.equal();
            assert_eq!(pair.warmed.current_params()["enabled"], Decimal::ONE);
            pair.restore();
            assert_eq!(pair.warmed.current_params(), pair.ordinary.current_params());
        }
    });
}

#[test]
fn warmed_checkpoint_continues_independent_entry_and_exit_decisions() {
    with_runtime(|| {
        for kind in KINDS {
            let mut p = Pair::new(kind, HashMap::new());
            p.flat(0, dec!(1000), kind.period() - 1);
            p.flat(1, dec!(100), kind.period() - 2);
            p.equal();
            p.restore();
            let btc = p.decision(0, kind.signal(dec!(1000)), &Positions::new());
            assert_eq!(btc.len(), 1, "{kind:?}");
            assert_eq!(btc[0].side, Side::Buy);
            assert!(p.decision(1, dec!(100), &Positions::new()).is_empty());
            let eth = p.decision(1, kind.signal(dec!(100)), &Positions::new());
            assert_eq!(eth.len(), 1, "{kind:?}");
            assert_eq!(eth[0].side, Side::Buy);
            let mut positions = Positions::new();
            for (index, intents, price) in [
                (0, &btc, kind.signal(dec!(1000))),
                (1, &eth, kind.signal(dec!(100))),
            ] {
                let i = &p.instruments[index];
                positions.insert(
                    i.symbol.clone(),
                    Position {
                        symbol: i.symbol.clone(),
                        quantity: intents[0].quantity,
                        average_entry_price: price,
                        leverage: None,
                        margin_mode: None,
                        allocated_margin: Decimal::ZERO,
                    },
                );
            }
            // Recovered and ordinary state must match across actual decision gates,
            // without claiming historical orders occurred during warmup.
            let mut exited = false;
            for _ in 0..6 {
                for intent in p.decision(0, dec!(1000), &positions) {
                    assert_eq!(intent.side, Side::Sell);
                    positions.remove(&intent.symbol);
                    exited = true;
                }
            }
            assert!(exited, "{kind:?}");
            assert!(positions.contains_key("ETHUSDT"));
        }
    });
}

#[test]
fn mean_reversion_guard_streak_and_accepted_window_survive_restart() {
    with_runtime(|| {
        let kind = Kind::MeanTrade;
        let mut p = Pair::new(kind, HashMap::from([("guard_resync".into(), dec!(3))]));
        p.flat(0, dec!(1000), 598);
        p.flat(1, dec!(100), 598);
        for _ in 0..2 {
            p.observe(0, dec!(500));
            p.observe(1, dec!(50));
        }
        p.equal();
        p.restore();
        // BTC's third outlier reanchors; ETH's original anchor remains.
        p.observe(0, dec!(500));
        p.observe(1, dec!(100));
        p.equal();
        assert_eq!(
            p.decision(1, dec!(99.5), &Positions::new())[0].side,
            Side::Buy
        );
        assert_eq!(
            p.decision(0, dec!(500), &Positions::new())[0].side,
            Side::Buy
        );
    });
}

#[test]
fn disabled_history_preserves_overrides_and_can_continue_after_enabling() {
    with_runtime(|| {
        for kind in KINDS {
            let mut p = Pair::new(kind, HashMap::from([("enabled".into(), Decimal::ZERO)]));
            p.flat(0, dec!(1000), kind.period());
            // Deliberately warm a qualifying signal while disabled.
            p.observe(0, kind.signal(dec!(1000)));
            p.equal();
            assert_eq!(p.warmed.current_params()["enabled"], Decimal::ZERO);
            p.restore();
            p.warmed.set_param("enabled", Decimal::ONE).unwrap();
            p.ordinary.set_param("enabled", Decimal::ONE).unwrap();
            let entry = p.decision(0, kind.signal(dec!(1000)), &Positions::new());
            assert_eq!(entry.len(), 1, "{kind:?}");
            assert_eq!(entry[0].side, Side::Buy);
        }
    });
}

#[test]
fn qualifying_signal_in_warmup_does_not_reconstruct_entry_effects() {
    with_runtime(|| {
        for kind in KINDS {
            let mut p = Pair::new(kind, HashMap::new());
            p.flat(0, dec!(1000), kind.period() - 1);
            p.equal();
            let e = p.next(0, kind.signal(dec!(1000)));
            p.warmed.warmup_observation(&e, at(p.ordinal)).unwrap();
            let intents = evaluate(
                &mut p.ordinary,
                &p.instruments,
                &e,
                p.ordinal,
                true,
                &Positions::new(),
            );
            assert_eq!(intents.len(), 1, "{kind:?}");
            assert_eq!(intents[0].side, Side::Buy);
            assert_ne!(
                saved(kind, &p.warmed, p.ordinal),
                saved(kind, &p.ordinary, p.ordinal)
            );
            // No entry decision/cooldown was invented: a subsequent qualifying
            // observation can still produce the first actual decision.
            let e = p.next(0, kind.signal(dec!(1000)));
            let intents = evaluate(
                &mut p.warmed,
                &p.instruments,
                &e,
                p.ordinal,
                true,
                &Positions::new(),
            );
            assert_eq!(intents.len(), 1, "{kind:?}");
        }
    });
}

#[test]
fn unsupported_and_future_observations_do_not_warm_or_declare() {
    with_runtime(|| {
        for kind in KINDS {
            let mut p = Pair::new(kind, HashMap::new());
            let i = &p.instruments[0];
            let wrong = match kind {
                Kind::TrendBar => trade(i, 1, dec!(1000)),
                _ => bar(i, 1, dec!(1000)),
            };
            p.warmed.warmup_observation(&wrong, at(1)).unwrap();
            let future = kind.event(i, 2, dec!(1000));
            assert_eq!(
                p.warmed.warmup_observation(&future, at(1)),
                Err(WarmupError::Observation)
            );
            let mut foreign = i.clone();
            foreign.venue = Venue::Okx;
            assert_eq!(
                p.warmed
                    .warmup_observation(&kind.event(&foreign, 2, dec!(1000)), at(2)),
                Err(WarmupError::Observation)
            );
            p.equal();
            for case in 0..3 {
                let mut bad = i.clone();
                match case {
                    0 => bad.asset_class = AssetClass::Perpetual,
                    1 => bad.quote_currency = Some("USDC".into()),
                    2 => bad.multiplier = dec!(2),
                    _ => unreachable!(),
                }
                let selected = [bad.clone(), p.instruments[1].clone()];
                let mut s = kind.candidate(&selected, HashMap::new());
                let before = saved(kind, &s, 1);
                s.warmup_observation(&kind.event(&bad, 1, dec!(1000)), at(1))
                    .unwrap();
                assert_eq!(saved(kind, &s, 1), before);
            }
        }
    });
}

#[test]
fn bar_duplicates_and_other_intervals_do_not_advance_recovery_time_gates() {
    with_runtime(|| {
        let mut p = Pair::new(Kind::TrendBar, HashMap::new());
        for n in 1..8 {
            p.observe(0, dec!(1000));
            let duplicate = bar(&p.instruments[0], n, dec!(1000));
            p.warmed.warmup_observation(&duplicate, at(n)).unwrap();
            let mut wrong = bar(&p.instruments[1], n, dec!(100));
            if let MarketEvent::Bar(b) = &mut wrong {
                b.interval = BarInterval::FiveMinutes;
                b.open_time = at(n - 5);
            }
            p.warmed.warmup_observation(&wrong, at(n)).unwrap();
            p.equal();
        }
        p.restore();
        assert_eq!(
            p.decision(0, dec!(1100), &Positions::new())[0].side,
            Side::Buy
        );
        assert!(p.decision(1, dec!(110), &Positions::new()).is_empty());
    });
}

#[test]
fn metadata_change_cannot_restore_warmed_checkpoint() {
    with_runtime(|| {
        for kind in KINDS {
            let mut p = Pair::new(kind, HashMap::new());
            p.observe(0, dec!(1000));
            let raw = saved(kind, &p.warmed, p.ordinal);
            let id = kind.identity(&p.warmed);
            let mut changed = p.instruments.clone();
            changed[0].lot_size = dec!(0.01);
            let mut target = kind.candidate(&changed, HashMap::new());
            let before = saved(kind, &target, 1);
            assert!(
                checkpoint::restore(
                    &mut target,
                    kind.candidate(&changed, HashMap::new()),
                    &raw,
                    &id,
                    cursor(1)
                )
                .is_err()
            );
            assert_eq!(saved(kind, &target, 1), before);
        }
    });
}
