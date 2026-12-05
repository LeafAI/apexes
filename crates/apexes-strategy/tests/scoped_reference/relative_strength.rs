//! Explicit shared benchmark and independent target state regression tests.
use super::*;

const SOL: usize = 2;

fn universe() -> Vec<Instrument> {
    let mut result = instruments();
    result.push(
        Instrument::new(
            "SOLUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("SOL".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.0001),
            Decimal::ONE,
        )
        .unwrap(),
    );
    result
}

fn path(scoped: bool) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../research/strategies")
        .join(if scoped {
            "reference_relative_strength_scoped.drift"
        } else {
            "reference_relative_strength.drift"
        })
}

fn candidate(instruments: &[Instrument]) -> DriftScriptStrategy {
    DriftScriptStrategy::from_file_with_scoped_global_checkpoints(
        &path(true),
        HashMap::new(),
        instruments,
    )
    .unwrap()
}

fn oracle(target: &Instrument) -> DriftScriptStrategy {
    use sha2::{Digest, Sha256};
    let source = std::fs::read_to_string(path(false)).unwrap();
    // Only replace the target guard. The BTC benchmark and all
    // arithmetic, entry and exit policy remain unchanged.
    let guard = "event.symbol != \"ETHUSDT\"";
    assert_eq!(source.matches(guard).count(), 1);
    let source = source.replace(guard, &format!("event.symbol != \"{}\"", target.symbol));
    let digest = format!("{:x}", Sha256::digest(source.as_bytes()));
    DriftScriptStrategy::from_verified_source(&source, &digest).unwrap()
}

struct Pair {
    universe: Vec<Instrument>,
    strategy: DriftScriptStrategy,
    oracles: [DriftScriptStrategy; 2],
    account: Account,
}

impl Pair {
    fn new() -> Self {
        let universe = universe();
        Self {
            strategy: candidate(&universe),
            oracles: [oracle(&universe[ETH]), oracle(&universe[SOL])],
            universe,
            account: Account::default(),
        }
    }

    fn event(
        &mut self,
        index: usize,
        event: &MarketEvent,
        now: DateTime<Utc>,
        fee: Option<Decimal>,
    ) -> Vec<OrderIntent> {
        let actual = evaluate(
            &mut self.strategy,
            &self.universe,
            event,
            now,
            fee,
            &self.account,
        );
        // The legacy interpreters receive precisely the shared benchmark
        // and their own target. They never share target-local state.
        for target in [ETH, SOL] {
            if index == BTC || index == target {
                let local_universe = [self.universe[BTC].clone(), self.universe[target].clone()];
                let local_account = self.account.local(&self.universe[target].symbol);
                let expected = evaluate(
                    &mut self.oracles[target - 1],
                    &local_universe,
                    event,
                    now,
                    fee,
                    &local_account,
                );
                compare(&actual, &expected);
            }
        }
        if index == BTC {
            assert!(actual.is_empty(), "benchmark must not emit orders");
        }
        actual
    }

    fn tick(
        &mut self,
        index: usize,
        n: i64,
        price: Decimal,
        fee: Option<Decimal>,
    ) -> Vec<OrderIntent> {
        let event = bar(&self.universe[index], n, price);
        self.event(index, &event, minute(n), fee)
    }

    fn no_intent(&mut self, index: usize, n: i64, price: Decimal) {
        assert!(self.tick(index, n, price, FEE).is_empty());
    }

    fn buy(&mut self, index: usize, n: i64, price: Decimal) -> OrderIntent {
        let intents = self.tick(index, n, price, FEE);
        assert_eq!(intents.len(), 1);
        assert_eq!(intents[0].side, Side::Buy);
        assert_eq!(intents[0].symbol, self.universe[index].symbol);
        intents.into_iter().next().unwrap()
    }

    fn enable(&mut self, enabled: bool) {
        let v = if enabled { Decimal::ONE } else { Decimal::ZERO };
        self.strategy.set_param("enabled", v).unwrap();
        for oracle in &mut self.oracles {
            oracle.set_param("enabled", v).unwrap();
        }
    }

    fn warm(&mut self) {
        self.no_intent(BTC, 1, dec!(1000));
        self.no_intent(ETH, 1, dec!(100));
        self.no_intent(SOL, 1, dec!(200));
    }
}

#[test]
fn shared_benchmark_with_distinct_target_scales_matches_independent_oracles() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Pair::new();
    h.warm();
    h.no_intent(BTC, 2, dec!(1000));
    let sol = h.buy(SOL, 2, dec!(202));
    let eth = h.buy(ETH, 2, dec!(101));
    assert_ne!(eth.quantity, sol.quantity);
    h.account.apply(&h.universe[ETH], &eth, dec!(101));
    h.account.apply(&h.universe[SOL], &sol, dec!(202));
    // SOL reaches its existing target while ETH is still held.
    h.no_intent(BTC, 3, dec!(1000));
    let sell = h.tick(SOL, 3, dec!(206), None);
    assert_eq!(sell.len(), 1);
    assert_eq!(sell[0].side, Side::Sell);
    h.account.apply(&h.universe[SOL], &sell[0], dec!(206));
    assert!(h.tick(ETH, 3, dec!(101), None).is_empty());
    assert!(h.account.positions.contains_key("ETHUSDT"));
    assert!(!h.account.positions.contains_key("SOLUSDT"));
    // Explicitly disable to demonstrate the fee-independent legacy exit.
    h.enable(false);
    h.no_intent(BTC, 4, dec!(1000));
    let sell = h.tick(ETH, 4, dec!(101), None);
    assert_eq!(sell.len(), 1);
    assert_eq!(sell[0].side, Side::Sell);
    assert!(h.tick(SOL, 4, dec!(210), FEE).is_empty());
}

#[test]
fn missing_late_and_gapped_benchmark_never_backfill_target_decisions() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Pair::new();
    h.warm();
    // ETH arrives before the exact interval benchmark, SOL after it.
    h.no_intent(ETH, 2, dec!(102));
    h.no_intent(BTC, 2, dec!(1000));
    h.buy(SOL, 2, dec!(204));
    let before = h.strategy.checkpoint_payload().unwrap();
    h.no_intent(ETH, 2, dec!(102));
    assert_eq!(h.strategy.checkpoint_payload().unwrap(), before);
    // A missing benchmark minute cannot be substituted by a prior return.
    h.no_intent(ETH, 3, dec!(104));
    h.no_intent(SOL, 3, dec!(208));
    h.no_intent(BTC, 4, dec!(1000));
    h.no_intent(ETH, 4, dec!(106));
    h.no_intent(SOL, 4, dec!(212));
    h.no_intent(BTC, 5, dec!(1000));
    h.buy(ETH, 5, dec!(108));
    h.buy(SOL, 5, dec!(216));
}

#[test]
fn missing_target_history_is_not_warmed_by_the_other_target() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Pair::new();
    h.no_intent(BTC, 1, dec!(1000));
    h.no_intent(ETH, 1, dec!(100));
    h.no_intent(BTC, 2, dec!(1000));
    h.buy(ETH, 2, dec!(102));
    h.no_intent(SOL, 2, dec!(200));
    h.no_intent(BTC, 3, dec!(1000));
    h.buy(SOL, 3, dec!(204));
    // Skip ETH at minute three; BTC and SOL cannot fill the gap.
    h.no_intent(BTC, 4, dec!(1000));
    h.no_intent(ETH, 4, dec!(106));
    h.no_intent(SOL, 4, dec!(208)); // cooldown
    h.no_intent(BTC, 5, dec!(1000));
    h.buy(ETH, 5, dec!(108));
    h.no_intent(SOL, 5, dec!(212)); // cooldown
    h.no_intent(BTC, 6, dec!(1000));
    h.buy(SOL, 6, dec!(216));
}

#[test]
fn working_orders_cost_evidence_and_entry_cooldown_are_target_local() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Pair::new();
    h.warm();
    h.account.working(&h.universe[ETH]);
    h.no_intent(BTC, 2, dec!(1000));
    h.no_intent(ETH, 2, dec!(102));
    assert!(h.tick(SOL, 2, dec!(204), None).is_empty());
    h.no_intent(BTC, 3, dec!(1000));
    assert!(h.tick(ETH, 3, dec!(104), FEE).is_empty());
    h.buy(SOL, 3, dec!(208));
    h.account.orders.clear();
    h.no_intent(BTC, 4, dec!(1000));
    assert!(h.tick(ETH, 4, dec!(106), Some(dec!(100))).is_empty());
    h.no_intent(SOL, 4, dec!(212));
    h.no_intent(BTC, 5, dec!(1000));
    h.buy(ETH, 5, dec!(108));
    h.no_intent(SOL, 5, dec!(216));
    h.no_intent(BTC, 6, dec!(1000));
    h.no_intent(ETH, 6, dec!(110));
    h.buy(SOL, 6, dec!(220));
}

#[test]
fn benchmark_remains_observation_only_even_with_position_and_disable() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Pair::new();
    h.account.hold(&h.universe[BTC], dec!(1), dec!(1200));
    h.enable(false);
    h.no_intent(BTC, 1, dec!(1000));
    h.no_intent(BTC, 2, dec!(500));
    assert!(h.account.positions.contains_key("BTCUSDT"));
    h.no_intent(ETH, 2, dec!(100));
    h.no_intent(SOL, 2, dec!(200));
}

#[test]
fn independent_entry_caps_remain_fifteen_under_interleaved_events() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Pair::new();
    let mut counts = [0; 3];
    let mut previous = [None; 3];
    // Repeated rising target closes with a flat benchmark. These
    // synthetic intents are intentionally not filled.
    for n in 1..=100 {
        h.no_intent(BTC, n, dec!(1000));
        let price = dec!(100) + Decimal::from(n) * dec!(2);
        for (index, price) in [(ETH, price), (SOL, price * dec!(2))] {
            let intents = h.tick(index, n, price, FEE);
            if !intents.is_empty() {
                assert_eq!(intents.len(), 1);
                assert_eq!(intents[0].side, Side::Buy);
                if let Some(last) = previous[index] {
                    assert!(n - last >= 3);
                }
                previous[index] = Some(n);
                counts[index] += 1;
            }
        }
    }
    assert_eq!(counts, [0, 15, 15]);
}

fn identity(strategy: &DriftScriptStrategy) -> StateIdentity {
    StateIdentity {
        strategy: "relative-strength-scoped".into(),
        revision: "v1".into(),
        config_sha256: strategy.scoped_config_sha256().unwrap().into(),
        scope: "offline:btc-eth-sol".into(),
        payload_version: 2,
    }
}

fn cursor(n: i64, ordinal: u64) -> StateCursor {
    StateCursor {
        ordinal,
        observed_at: minute(n),
    }
}

#[test]
fn exported_benchmark_and_scoped_targets_restore_at_mid_interval_boundary() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Pair::new();
    h.warm();
    h.no_intent(BTC, 2, dec!(1000));
    let id = identity(&h.strategy);
    let at = cursor(2, 4);
    let bytes = checkpoint::capture(&h.strategy, id.clone(), at).unwrap();
    let mut restored = candidate(&h.universe);
    checkpoint::restore(&mut restored, candidate(&h.universe), &bytes, &id, at).unwrap();
    assert_eq!(
        checkpoint::capture(&restored, id.clone(), at).unwrap(),
        bytes
    );
    // The next target receives the exact benchmark return already seen
    // before capture. No artificial extra benchmark callback is needed.
    let mut ordinal = 4;
    let mut buys = 0;
    for (index, n, price) in [
        (ETH, 2, dec!(102)),
        (SOL, 2, dec!(204)),
        (BTC, 3, dec!(1000)),
        (ETH, 3, dec!(104)),
        (SOL, 3, dec!(208)),
        (BTC, 4, dec!(1000)),
        (SOL, 4, dec!(212)),
        (ETH, 4, dec!(106)),
        (BTC, 5, dec!(1000)),
        (ETH, 5, dec!(108)),
        (SOL, 5, dec!(216)),
    ] {
        let event = bar(&h.universe[index], n, price);
        let actual = evaluate(
            &mut restored,
            &h.universe,
            &event,
            minute(n),
            FEE,
            &h.account,
        );
        let expected = h.tick(index, n, price, FEE);
        compare(&actual, &expected);
        buys += actual.len();
        ordinal += 1;
        let at = cursor(n, ordinal);
        assert_eq!(
            checkpoint::capture(&restored, id.clone(), at).unwrap(),
            checkpoint::capture(&h.strategy, id.clone(), at).unwrap()
        );
    }
    assert_eq!(buys, 4);
}

#[test]
fn duplicate_early_and_non_bar_callbacks_preserve_checkpoint() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Pair::new();
    h.warm();
    h.no_intent(BTC, 2, dec!(1000));
    let before = h.strategy.checkpoint_payload().unwrap();
    h.no_intent(BTC, 2, dec!(1000));
    assert_eq!(h.strategy.checkpoint_payload().unwrap(), before);
    let event = bar(&h.universe[ETH], 2, dec!(102));
    assert!(h.event(ETH, &event, minute(1), FEE).is_empty());
    assert_eq!(h.strategy.checkpoint_payload().unwrap(), before);
    let trade = MarketEvent::Trade(TradeEvent {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        price: dec!(100),
        quantity: dec!(1),
        side: None,
        trade_id: None,
        timestamp: minute(2),
    });
    assert!(h.event(BTC, &trade, minute(2), FEE).is_empty());
    assert_eq!(h.strategy.checkpoint_payload().unwrap(), before);
    h.buy(ETH, 2, dec!(102));
    h.buy(SOL, 2, dec!(204));
}

#[test]
fn fresh_session_cannot_use_retained_benchmark_or_target_history() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Pair::new();
    h.warm();
    h.no_intent(BTC, 2, dec!(1000));
    h.buy(ETH, 2, dec!(102));
    h.buy(SOL, 2, dec!(204));
    let mut fresh = Pair::new();
    fresh.no_intent(BTC, 2, dec!(1000));
    fresh.no_intent(ETH, 2, dec!(102));
    fresh.no_intent(SOL, 2, dec!(204));
    fresh.no_intent(BTC, 3, dec!(1000));
    fresh.buy(ETH, 3, dec!(104));
    fresh.buy(SOL, 3, dec!(208));
}

#[path = "relative_strength/recovery.rs"]
mod recovery;
