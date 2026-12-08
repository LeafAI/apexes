//! Explicit V2 opt-in for existing scoped scripts, selected retained source
//! bytes, empty exported inventory and isolated candidate recovery.
use apexes_core::{
    AssetClass, Bar, BarInterval, Instrument, MarketEvent, MarketType, Side, TradeEvent, Venue,
};
use apexes_strategy::{
    CostObservation, InstrumentContext, OrderIntent, Strategy, StrategyContext, StrategyError,
    checkpoint::{self, CheckpointError, StateCursor, StateIdentity},
    drift_dsl::DriftScriptStrategy,
};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{collections::HashMap, path::PathBuf};

const FIXTURE: &str = include_str!("fixtures/scoped_v2_no_globals.drift");
const SHARED: &str =
    include_str!("../../../research/strategies/reference_relative_strength_scoped.drift");

fn universe() -> Vec<Instrument> {
    [("BTCUSDT", "BTC"), ("ETHUSDT", "ETH"), ("SOLUSDT", "SOL")]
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

fn digest(source: &str) -> String {
    format!("{:x}", Sha256::digest(source.as_bytes()))
}

fn v2(
    source: &str,
    universe: &[Instrument],
    params: HashMap<String, Decimal>,
) -> DriftScriptStrategy {
    DriftScriptStrategy::from_verified_source_with_scoped_v2_checkpoints(
        source,
        params,
        universe,
        &digest(source),
    )
    .unwrap()
}

fn v1(
    source: &str,
    universe: &[Instrument],
    params: HashMap<String, Decimal>,
) -> DriftScriptStrategy {
    DriftScriptStrategy::from_verified_source_with_scoped_checkpoints(
        source,
        params,
        universe,
        &digest(source),
    )
    .unwrap()
}

fn identity(s: &DriftScriptStrategy) -> StateIdentity {
    StateIdentity {
        strategy: "explicit-v2-migration".into(),
        revision: "selected-source".into(),
        config_sha256: s.scoped_config_sha256().unwrap().into(),
        scope: "offline:btc-eth-sol".into(),
        payload_version: s.checkpoint_schema_version().unwrap(),
    }
}

fn saved(s: &DriftScriptStrategy, n: i64) -> Vec<u8> {
    checkpoint::capture(s, identity(s), cursor(n)).unwrap()
}

fn payload(s: &DriftScriptStrategy) -> Value {
    serde_json::from_str(&s.checkpoint_payload().unwrap()).unwrap()
}

fn restore(
    active: &mut DriftScriptStrategy,
    candidate: DriftScriptStrategy,
    bytes: &[u8],
    id: &StateIdentity,
    n: i64,
) -> Result<(), CheckpointError> {
    checkpoint::restore(active, candidate, bytes, id, cursor(n))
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

fn step(
    s: &mut DriftScriptStrategy,
    u: &[Instrument],
    event: &MarketEvent,
    n: i64,
) -> Vec<OrderIntent> {
    let rules = HashMap::new();
    let market = InstrumentContext::for_event(event, u, &rules);
    let costs = market
        .and_then(|m| CostObservation::from_frozen_rates(m.instrument(), Decimal::ZERO, dec!(10)));
    let ctx = StrategyContext {
        health: None,
        capital: None,
        costs,
        book: None,
        depth_book: None,
        market,
        positions: &HashMap::new(),
        balances: &HashMap::new(),
        open_orders: &HashMap::new(),
        open_parent_orders: &HashMap::new(),
        margin_status: &HashMap::new(),
        now: at(n),
    };
    s.on_market_event(event, &ctx)
}

fn compare(a: &[OrderIntent], b: &[OrderIntent]) {
    assert_eq!(a.len(), b.len());
    for (a, b) in a.iter().zip(b) {
        assert_eq!(a.symbol, b.symbol);
        assert_eq!(a.venue, b.venue);
        assert_eq!(a.asset_class, b.asset_class);
        assert_eq!(a.side, b.side);
        assert_eq!(a.order_type, b.order_type);
        assert_eq!(a.quantity, b.quantity);
        assert_eq!(a.price, b.price);
        assert_eq!(a.stop_price, b.stop_price);
        assert_eq!(a.routing, b.routing);
        assert!(a.execution_algo.is_none() && b.execution_algo.is_none());
        assert_eq!(a.leverage, b.leverage);
        assert_eq!(a.margin_mode, b.margin_mode);
    }
}

fn with_runtime(f: impl FnOnce()) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();
    f();
}

fn disabled() -> HashMap<String, Decimal> {
    HashMap::from([("enabled".into(), Decimal::ZERO)])
}

fn empty_globals(s: &DriftScriptStrategy) {
    assert_eq!(s.checkpoint_schema_version(), Some(2));
    let p = payload(s);
    assert_eq!(p["config"]["global_names"], serde_json::json!([]));
    assert_eq!(p["globals"]["entries"], serde_json::json!([]));
}

fn common_state(v1: &DriftScriptStrategy, v2: &DriftScriptStrategy) {
    let a = payload(v1);
    let b = payload(v2);
    assert_eq!(a["config"], b["config"]["scoped"]);
    assert_eq!(a["params"], b["params"]);
    assert_eq!(a["state"], b["state"]);
}

#[test]
fn empty_inventory_is_explicit_v2_not_an_implicit_v1_upgrade() {
    with_runtime(|| {
        let u = universe();
        let a = v1(FIXTURE, &u, HashMap::new());
        let b = v2(FIXTURE, &u, HashMap::new());
        assert_eq!(a.checkpoint_schema_version(), Some(1));
        empty_globals(&b);
        common_state(&a, &b);
        assert_ne!(a.scoped_config_sha256(), b.scoped_config_sha256());
        assert_eq!(a.scoped_source_sha256(), b.scoped_source_sha256());
        assert_eq!(a.scoped_source_sha256(), Some(digest(FIXTURE).as_str()));
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/scoped_v2_no_globals.drift");
        let strict = DriftScriptStrategy::from_file_with_scoped_global_checkpoints(
            &path,
            HashMap::new(),
            &u,
        );
        assert!(matches!(
            strict,
            Err(StrategyError::Checkpoint(CheckpointError::Identity))
        ));
        let file =
            DriftScriptStrategy::from_file_with_scoped_v2_checkpoints(&path, HashMap::new(), &u)
                .unwrap();
        assert_eq!(saved(&b, 1), saved(&file, 1));
    });
}

#[test]
fn verified_source_refuses_mismatch_before_parsing_or_evaluation() {
    with_runtime(|| {
        let u = universe();
        for (source, hash) in [
            (FIXTURE, "0".repeat(64)),
            ("not syntactically valid !@#", digest(FIXTURE)),
            ("throw \"unexpected evaluation\";", digest(FIXTURE)),
        ] {
            assert!(matches!(
                DriftScriptStrategy::from_verified_source_with_scoped_v2_checkpoints(
                    source,
                    HashMap::new(),
                    &u,
                    &hash
                ),
                Err(StrategyError::Checkpoint(CheckpointError::Identity))
            ));
        }
        let source = format!("{FIXTURE}\n// changed exact source bytes");
        let a = v2(FIXTURE, &u, HashMap::new());
        let b = v2(&source, &u, HashMap::new());
        assert_ne!(a.scoped_source_sha256(), b.scoped_source_sha256());
        assert_ne!(a.scoped_config_sha256(), b.scoped_config_sha256());
    });
}

#[test]
fn retained_source_does_not_reread_changed_file() {
    with_runtime(|| {
        let u = universe();
        let path =
            std::env::temp_dir().join(format!("apexes-v2-selected-{}.drift", uuid::Uuid::new_v4()));
        struct Remove(PathBuf);
        impl Drop for Remove {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(&self.0);
            }
        }
        let _remove = Remove(path.clone());
        std::fs::write(&path, FIXTURE).unwrap();
        let selected = std::fs::read_to_string(&path).unwrap();
        let hash = digest(&selected);
        std::fs::write(&path, format!("{FIXTURE}\n// replaced")).unwrap();
        let retained = DriftScriptStrategy::from_verified_source_with_scoped_v2_checkpoints(
            &selected,
            HashMap::new(),
            &u,
            &hash,
        )
        .unwrap();
        let file =
            DriftScriptStrategy::from_file_with_scoped_v2_checkpoints(&path, HashMap::new(), &u)
                .unwrap();
        assert_eq!(retained.scoped_source_sha256(), Some(hash.as_str()));
        assert_ne!(identity(&retained), identity(&file));
        std::fs::remove_file(&path).unwrap();
        assert_eq!(
            saved(&retained, 1),
            saved(&v2(FIXTURE, &u, HashMap::new()), 1)
        );
    });
}

#[test]
fn v2_empty_inventory_rollback_includes_parameters_time_and_indicators() {
    with_runtime(|| {
        let u = universe();
        let mut s = v2(FIXTURE, &u, HashMap::new());
        let first = step(&mut s, &u, &trade(&u[0], 1, dec!(1)), 1);
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].quantity, Decimal::ONE);
        let before = saved(&s, 1);
        assert!(step(&mut s, &u, &trade(&u[0], 2, dec!(2)), 2).is_empty());
        assert_eq!(saved(&s, 1), before);
        assert!(!s.current_params().contains_key("rejected_only"));
        let retry = step(&mut s, &u, &trade(&u[0], 2, dec!(3)), 2);
        assert_eq!(retry.len(), 1);
        assert_eq!(retry[0].quantity, dec!(2));
        let other = step(&mut s, &u, &trade(&u[1], 2, dec!(3)), 2);
        assert_eq!(other.len(), 1);
        assert_eq!(other[0].quantity, Decimal::ONE);
        empty_globals(&s);
    });
}

#[test]
fn empty_inventory_warmup_rollback_and_same_clock_retry() {
    with_runtime(|| {
        let u = universe();
        let mut s = v2(FIXTURE, &u, HashMap::new());
        s.warmup_observation(&trade(&u[0], 1, dec!(1)), at(1))
            .unwrap();
        let before = saved(&s, 1);
        assert!(
            s.warmup_observation(&trade(&u[0], 2, dec!(2)), at(2))
                .is_err()
        );
        assert_eq!(saved(&s, 1), before);
        assert!(!s.current_params().contains_key("rejected_warmup"));
        assert_eq!(
            s.warmup_observation(&trade(&u[0], 2, dec!(3)), at(2)),
            Ok(())
        );
        let next = step(&mut s, &u, &trade(&u[0], 3, dec!(3)), 3);
        assert_eq!(next[0].quantity, dec!(3));
    });
}

#[test]
fn empty_inventory_still_enforces_exact_payload_capacity() {
    with_runtime(|| {
        let u = universe();
        let mut s = v2(FIXTURE, &u, HashMap::new());
        let before = saved(&s, 1);
        assert!(matches!(
            s.set_param(&"x".repeat(checkpoint::MAX_PAYLOAD_BYTES), Decimal::ONE),
            Err(StrategyError::Checkpoint(CheckpointError::TooLarge))
        ));
        assert_eq!(saved(&s, 1), before);
        let initial = HashMap::from([("x".repeat(checkpoint::MAX_PAYLOAD_BYTES), Decimal::ONE)]);
        assert!(matches!(
            DriftScriptStrategy::from_verified_source_with_scoped_v2_checkpoints(
                FIXTURE,
                initial,
                &u,
                &digest(FIXTURE)
            ),
            Err(StrategyError::Checkpoint(CheckpointError::TooLarge))
        ));
    });
}

#[test]
fn instrument_and_parameter_selection_remains_identity_bound() {
    with_runtime(|| {
        let u = universe();
        let mut reverse = u.clone();
        reverse.reverse();
        let a = v2(FIXTURE, &u, disabled());
        let b = v2(FIXTURE, &reverse, disabled());
        assert_eq!(identity(&a), identity(&b));
        assert_eq!(saved(&a, 1), saved(&b, 1));
        assert_ne!(identity(&a), identity(&v2(FIXTURE, &u[..2], disabled())));
        assert_ne!(identity(&a), identity(&v2(FIXTURE, &u, HashMap::new())));
        let mut dup = u.clone();
        dup.push(u[0].clone());
        assert!(
            DriftScriptStrategy::from_verified_source_with_scoped_v2_checkpoints(
                FIXTURE,
                disabled(),
                &dup,
                &digest(FIXTURE)
            )
            .is_err()
        );
        assert!(
            DriftScriptStrategy::from_verified_source_with_scoped_v2_checkpoints(
                FIXTURE,
                disabled(),
                &[],
                &digest(FIXTURE)
            )
            .is_err()
        );
    });
}

#[test]
fn schema_cross_restore_refuses_and_preserves_active_state() {
    with_runtime(|| {
        let u = universe();
        let mut a = v1(FIXTURE, &u, HashMap::new());
        let mut b = v2(FIXTURE, &u, HashMap::new());
        step(&mut a, &u, &trade(&u[0], 1, dec!(3)), 1);
        step(&mut b, &u, &trade(&u[1], 1, dec!(3)), 1);
        let a_bytes = saved(&a, 1);
        let b_bytes = saved(&b, 1);
        let aid = identity(&a);
        let bid = identity(&b);
        assert_eq!(
            restore(&mut b, v2(FIXTURE, &u, HashMap::new()), &a_bytes, &aid, 1),
            Err(CheckpointError::Identity)
        );
        assert_eq!(
            restore(&mut a, v1(FIXTURE, &u, HashMap::new()), &b_bytes, &bid, 1),
            Err(CheckpointError::Identity)
        );
        assert_eq!(saved(&a, 1), a_bytes);
        assert_eq!(saved(&b, 1), b_bytes);
    });
}

#[test]
fn incompatible_candidate_source_scope_parameters_and_cursor_refused() {
    with_runtime(|| {
        let u = universe();
        let mut active = v2(FIXTURE, &u, disabled());
        step(&mut active, &u, &trade(&u[0], 1, dec!(3)), 1);
        let bytes = saved(&active, 1);
        let id = identity(&active);
        let modified = format!("{FIXTURE}\n// different");
        for candidate in [
            v2(&modified, &u, disabled()),
            v2(FIXTURE, &u[..2], disabled()),
            v2(FIXTURE, &u, HashMap::new()),
            v1(FIXTURE, &u, disabled()),
        ] {
            assert_eq!(
                restore(&mut active, candidate, &bytes, &id, 1),
                Err(CheckpointError::Identity)
            );
            assert_eq!(saved(&active, 1), bytes);
        }
        assert_eq!(
            restore(&mut active, v2(FIXTURE, &u, disabled()), &bytes, &id, 2),
            Err(CheckpointError::Cursor)
        );
        assert_eq!(saved(&active, 1), bytes);
    });
}

#[derive(Clone, Copy)]
struct Profile {
    source: &'static str,
    path: &'static str,
    trade: bool,
    warm: i64,
}
impl Profile {
    fn event(self, i: &Instrument, n: i64, price: Decimal) -> MarketEvent {
        if self.trade {
            trade(i, n, price)
        } else {
            bar(i, n, price)
        }
    }
    fn path(self) -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(self.path)
    }
}
const TREND: Profile = Profile {
    source: include_str!("../../../research/strategies/reference_trend_scoped.drift"),
    path: "research/strategies/reference_trend_scoped.drift",
    trade: false,
    warm: 12,
};
const MEAN: Profile = Profile {
    source: include_str!("../../../research/strategies/reference_mean_reversion_scoped.drift"),
    path: "research/strategies/reference_mean_reversion_scoped.drift",
    trade: false,
    warm: 12,
};
const BREAKOUT: Profile = Profile {
    source: include_str!("../../../research/strategies/reference_breakout_scoped.drift"),
    path: "research/strategies/reference_breakout_scoped.drift",
    trade: false,
    warm: 25,
};
const TREND_TRADE: Profile = Profile {
    source: include_str!("../../../research/strategies/trend_guard_v1_scoped.drift"),
    path: "research/strategies/trend_guard_v1_scoped.drift",
    trade: true,
    warm: 125,
};
const TREND_BAR: Profile = Profile {
    source: include_str!("../../../research/strategies/trend_guard_v2_scoped.drift"),
    path: "research/strategies/trend_guard_v2_scoped.drift",
    trade: false,
    warm: 12,
};
const MEAN_TRADE: Profile = Profile {
    source: include_str!("../../../research/strategies/mean_reversion_scoped.drift"),
    path: "research/strategies/mean_reversion_scoped.drift",
    trade: true,
    warm: 605,
};
const EXAMPLE: Profile = Profile {
    source: include_str!("../../../deploy/strategy.example.scoped.drift"),
    path: "deploy/strategy.example.scoped.drift",
    trade: true,
    warm: 24,
};

fn qualify(profile: Profile) {
    with_runtime(|| {
        let u = universe();
        let mut old = v1(profile.source, &u, disabled());
        let mut modern = v2(profile.source, &u, disabled());
        let mut file = DriftScriptStrategy::from_file_with_scoped_v2_checkpoints(
            &profile.path(),
            disabled(),
            &u,
        )
        .unwrap();
        empty_globals(&modern);
        assert_eq!(identity(&modern), identity(&file));
        // Deliberately unequal histories; never use another instrument's
        // accepted observation count to warm the short-history instrument.
        for n in 1..=profile.warm {
            for (index, instrument) in u.iter().take(2).enumerate() {
                if index == 1 && n % 3 == 0 {
                    continue;
                }
                let price = dec!(100)
                    + Decimal::from(index as i64 * 100)
                    + Decimal::from(n % 7) / dec!(100);
                let e = profile.event(instrument, n, price);
                let a = step(&mut old, &u, &e, n);
                let b = step(&mut modern, &u, &e, n);
                let c = step(&mut file, &u, &e, n);
                assert!(a.is_empty());
                compare(&a, &b);
                compare(&b, &c);
            }
        }
        common_state(&old, &modern);
        let n = profile.warm;
        let bytes = saved(&modern, n);
        assert_eq!(saved(&file, n), bytes);
        let id = identity(&modern);
        let mut restored = v2(profile.source, &u, disabled());
        restore(
            &mut restored,
            v2(profile.source, &u, disabled()),
            &bytes,
            &id,
            n,
        )
        .unwrap();
        assert_eq!(saved(&restored, n), bytes);
        for s in [&mut old, &mut modern, &mut restored] {
            s.set_param("enabled", Decimal::ONE).unwrap();
        }
        for k in n + 1..=n + 8 {
            for (index, instrument) in u.iter().take(2).enumerate() {
                let price = dec!(100)
                    + Decimal::from(index as i64 * 100)
                    + if k % 2 == 0 { dec!(2) } else { dec!(-1) };
                let e = profile.event(instrument, k, price);
                let a = step(&mut old, &u, &e, k);
                let b = step(&mut modern, &u, &e, k);
                let c = step(&mut restored, &u, &e, k);
                compare(&a, &b);
                compare(&b, &c);
            }
            assert_eq!(saved(&modern, k), saved(&restored, k));
            common_state(&old, &modern);
        }
    });
}

#[test]
fn reference_trend_explicit_v2() {
    qualify(TREND);
}
#[test]
fn reference_mean_reversion_explicit_v2() {
    qualify(MEAN);
}
#[test]
fn reference_breakout_explicit_v2() {
    qualify(BREAKOUT);
}
#[test]
fn trade_trend_guard_explicit_v2() {
    qualify(TREND_TRADE);
}
#[test]
fn bar_trend_guard_explicit_v2() {
    qualify(TREND_BAR);
}
#[test]
fn trade_mean_reversion_explicit_v2() {
    qualify(MEAN_TRADE);
}
#[test]
fn example_strategy_explicit_v2() {
    qualify(EXAMPLE);
}

#[test]
fn shared_benchmark_v2_retained_source_matches_original_global_constructor() {
    with_runtime(|| {
        let u = universe();
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../research/strategies/reference_relative_strength_scoped.drift");
        let mut old = DriftScriptStrategy::from_file_with_scoped_global_checkpoints(
            &path,
            HashMap::new(),
            &u,
        )
        .unwrap();
        let mut modern = v2(SHARED, &u, HashMap::new());
        assert_eq!(identity(&old), identity(&modern));
        assert_eq!(
            payload(&modern)["config"]["global_names"]
                .as_array()
                .unwrap()
                .len(),
            4
        );
        for n in 1..=2 {
            for (index, price) in [(0, dec!(1000)), (1, dec!(100)), (2, dec!(200))] {
                let e = bar(&u[index], n, price);
                compare(&step(&mut old, &u, &e, n), &step(&mut modern, &u, &e, n));
            }
        }
        let benchmark = bar(&u[0], 3, dec!(1000));
        assert!(step(&mut old, &u, &benchmark, 3).is_empty());
        assert!(step(&mut modern, &u, &benchmark, 3).is_empty());
        let bytes = saved(&modern, 3);
        assert_eq!(saved(&old, 3), bytes);
        let id = identity(&modern);
        let mut restored = v2(SHARED, &u, HashMap::new());
        restore(
            &mut restored,
            v2(SHARED, &u, HashMap::new()),
            &bytes,
            &id,
            3,
        )
        .unwrap();
        for (index, price) in [(2, dec!(204)), (1, dec!(102))] {
            let e = bar(&u[index], 3, price);
            let a = step(&mut old, &u, &e, 3);
            let b = step(&mut modern, &u, &e, 3);
            let c = step(&mut restored, &u, &e, 3);
            assert_eq!(a.len(), 1);
            assert_eq!(a[0].side, Side::Buy);
            compare(&a, &b);
            compare(&b, &c);
        }
        assert_eq!(saved(&modern, 3), saved(&restored, 3));
    });
}

#[test]
fn shared_benchmark_v2_refuses_v1_cross_version_restore_and_isolates_symbols() {
    with_runtime(|| {
        let u = universe();
        let mut modern = v2(SHARED, &u, HashMap::new());
        let mut legacy_v1 = v1(SHARED, &u, HashMap::new());
        assert_ne!(identity(&modern), identity(&legacy_v1));

        for (index, price) in [(0, dec!(1000)), (1, dec!(100)), (2, dec!(200))] {
            let e = bar(&u[index], 1, price);
            assert!(step(&mut modern, &u, &e, 1).is_empty());
        }
        let v2_bytes = saved(&modern, 1);
        let v2_id = identity(&modern);
        let v1_bytes = saved(&legacy_v1, 1);
        let v1_id = identity(&legacy_v1);

        // Cross-version restore is refused in both directions (V2 <-> V1).
        assert!(matches!(
            restore(
                &mut legacy_v1,
                v1(SHARED, &u, HashMap::new()),
                &v2_bytes,
                &v2_id,
                1
            ),
            Err(CheckpointError::Identity)
        ));
        let mut v2_target = v2(SHARED, &u, HashMap::new());
        assert!(matches!(
            restore(
                &mut v2_target,
                v2(SHARED, &u, HashMap::new()),
                &v1_bytes,
                &v1_id,
                1
            ),
            Err(CheckpointError::Identity)
        ));

        // Per-symbol state and indicators remain isolated across BTCUSDT/ETHUSDT/SOLUSDT.
        let entry_for = |root: &Value, symbol: &str| {
            root["state"]["entries"]
                .as_array()
                .unwrap()
                .iter()
                .find(|entry| entry["instrument"]["symbol"] == symbol)
                .cloned()
                .unwrap()
        };
        let before = payload(&modern);
        let eth_only = bar(&u[1], 2, dec!(105));
        assert!(step(&mut modern, &u, &eth_only, 2).is_empty());
        let after = payload(&modern);
        assert_eq!(entry_for(&before, "BTCUSDT"), entry_for(&after, "BTCUSDT"));
        assert_eq!(entry_for(&before, "SOLUSDT"), entry_for(&after, "SOLUSDT"));
        assert_ne!(entry_for(&before, "ETHUSDT"), entry_for(&after, "ETHUSDT"));
    });
}
