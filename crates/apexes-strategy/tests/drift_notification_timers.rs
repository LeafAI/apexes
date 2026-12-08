use apexes_core::{MarketEvent, Side, TradeEvent, Venue};
use apexes_strategy::{
    Strategy, StrategyContext,
    drift_dsl::DriftScriptStrategy,
    error::StrategyError,
    timer::{TimerError, TimerSchedule},
};
use chrono::{DateTime, Duration, TimeZone, Utc};
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use std::collections::HashMap;

const MARKET: &str = r#"
function on_market_event(event, ctx) {
  return [{symbol: event.symbol, venue: event.venue, asset_class: "spot",
           side: "buy", order_type: "market", quantity: 1}];
}
"#;

fn with_runtime(f: impl FnOnce()) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    f();
}

fn load(source: &str) -> Result<DriftScriptStrategy, StrategyError> {
    DriftScriptStrategy::from_verified_source(
        source,
        &format!("{:x}", Sha256::digest(source.as_bytes())),
    )
}

fn at(ms: i64) -> DateTime<Utc> {
    Utc.timestamp_millis_opt(1_800_000_000_000 + ms)
        .single()
        .unwrap()
}

fn event(ms: i64) -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        price: Decimal::from(42),
        quantity: Decimal::ONE,
        side: Some(Side::Buy),
        trade_id: None,
        timestamp: at(ms),
    })
}

fn market_count(strategy: &mut DriftScriptStrategy) -> usize {
    strategy
        .on_market_event(
            &event(0),
            &StrategyContext {
                health: None,
                capital: None,
                costs: None,
                book: None,
                depth_book: None,
                market: None,
                positions: &HashMap::new(),
                balances: &HashMap::new(),
                open_orders: &HashMap::new(),
                open_parent_orders: &HashMap::new(),
                margin_status: &HashMap::new(),
                now: at(0),
            },
        )
        .len()
}

fn source(start: &str, timer: &str, market: &str) -> String {
    [
        "let apexes_timer_capacity = 2;",
        MARKET,
        "function on_timer_start(ctx) {",
        start,
        "}",
        "function on_timer(observation, ctx) {",
        timer,
        "}",
        market,
    ]
    .join("\n")
}

#[test]
fn fresh_named_timers_fire_in_order_and_use_observed_not_scheduled_time() {
    with_runtime(|| {
        let src = source(
            r#"return [{name: "alpha", after_ms: 10}, {name: "beta", after_ms: 10}];"#,
            r#"
            if (observation.name == "alpha" && observation.id == "1"
                && observation.scheduled_at != observation.observed_at
                && observation.observed_at == ctx.now) {
              return [{name: "alpha", after_ms: 20}];
            }
            if (observation.name == "beta" && observation.id == "2") {
              return [{name: "gamma", after_ms: 30}];
            }
            return [];
            "#,
            "",
        );
        let mut strategy = load(&src).unwrap();
        assert_eq!(strategy.timer_capacity(), Some(2));
        assert_eq!(market_count(&mut strategy), 0);
        let mut schedule = TimerSchedule::new(at(0), 2).unwrap();
        strategy
            .initialize_timers(&mut schedule.registration())
            .unwrap();
        assert_eq!(market_count(&mut strategy), 1);
        let due = schedule.advance(at(15)).unwrap();
        assert_eq!(
            due.iter().map(|e| e.id.get()).collect::<Vec<_>>(),
            vec![1, 2]
        );
        for observation in due {
            strategy
                .on_timer(observation, &mut schedule.registration())
                .unwrap();
        }
        let snapshot = schedule.snapshot().unwrap();
        assert_eq!(snapshot.last_id, 4);
        assert_eq!(
            snapshot
                .pending
                .iter()
                .map(|e| (e.id.get(), e.deadline))
                .collect::<Vec<_>>(),
            vec![(3, at(35)), (4, at(45))]
        );
        assert!(schedule.advance(at(15)).unwrap().is_empty());
        for observation in schedule.advance(at(45)).unwrap() {
            strategy
                .on_timer(observation, &mut schedule.registration())
                .unwrap();
        }
        assert!(schedule.snapshot().unwrap().pending.is_empty());
    });
}

#[test]
fn market_hook_cancels_and_registers_without_replacing_the_market_callback() {
    with_runtime(|| {
        let src = source(
            r#"return [{name: "old", after_ms: 100}];"#,
            "return [];",
            r#"
            function on_timer_market(event, ctx) {
              if (event.symbol == "BTCUSDT" && ctx.pending[0].name == "old"
                  && ctx.pending[0].id == "1") {
                return [{name: "old", cancel: true}, {name: "new", after_ms: 20}];
              }
              return [];
            }
            "#,
        );
        let mut strategy = load(&src).unwrap();
        let mut schedule = TimerSchedule::new(at(0), 2).unwrap();
        strategy
            .initialize_timers(&mut schedule.registration())
            .unwrap();
        schedule.advance(at(5)).unwrap();
        assert_eq!(market_count(&mut strategy), 1);
        strategy
            .update_timers(&event(5), &mut schedule.registration())
            .unwrap();
        let state = schedule.snapshot().unwrap();
        assert_eq!(state.last_id, 2);
        assert_eq!(state.pending.len(), 1);
        assert_eq!(state.pending[0].deadline, at(25));
        let observation = schedule.advance(at(25)).unwrap()[0];
        strategy
            .on_timer(observation, &mut schedule.registration())
            .unwrap();
        assert!(schedule.advance(at(100)).unwrap().is_empty());
    });
}

#[test]
fn invalid_operation_batches_are_atomic_and_poison_the_instance() {
    with_runtime(|| {
        for body in [
            r#"return [{name:"new", after_ms:20}, {name:"missing", cancel:true}];"#,
            r#"return [{name:"new", after_ms:20}, {name:"another", after_ms:30}];"#,
            r#"return [{name:"old", cancel:true}, {name:"new", after_ms:0}];"#,
            r#"return [{name:"old", cancel:true}, {name:"old", after_ms:5}];"#,
            r#"return [{name:"old", cancel:true, extra:1}];"#,
            r#"return [{name:"bad name", after_ms:1}];"#,
            r#"return [{name:"new", after_ms:0.5}];"#,
            r#"return [{name:"new", after_ms:604800001}];"#,
            r#"return [{symbol:"BTCUSDT", side:"buy", quantity:1}];"#,
            "return 7;",
        ] {
            let src = source(
                r#"return [{name:"old", after_ms:100}];"#,
                "return [];",
                &["function on_timer_market(event, ctx) {", body, "}"].join("\n"),
            );
            let mut strategy = load(&src).unwrap();
            let mut schedule = TimerSchedule::new(at(0), 2).unwrap();
            strategy
                .initialize_timers(&mut schedule.registration())
                .unwrap();
            schedule.advance(at(5)).unwrap();
            let before = schedule.snapshot().unwrap();
            assert!(
                strategy
                    .update_timers(&event(5), &mut schedule.registration())
                    .is_err(),
                "{body}"
            );
            assert_eq!(schedule.snapshot().unwrap(), before, "{body}");
            assert_eq!(market_count(&mut strategy), 0);
            assert!(
                strategy
                    .update_timers(&event(5), &mut schedule.registration())
                    .is_err()
            );
        }
    });
}

#[test]
fn invalid_initial_batch_allocates_nothing_and_cannot_be_retried() {
    with_runtime(|| {
        let src = source(
            r#"return [{name:"a",after_ms:1},{name:"b",after_ms:2},{name:"c",after_ms:3}];"#,
            "return [];",
            "",
        );
        let mut strategy = load(&src).unwrap();
        let mut schedule = TimerSchedule::new(at(0), 2).unwrap();
        assert_eq!(
            strategy.initialize_timers(&mut schedule.registration()),
            Err(TimerError::Capacity)
        );
        assert_eq!(schedule.snapshot().unwrap().last_id, 0);
        assert!(schedule.snapshot().unwrap().pending.is_empty());
        assert!(
            strategy
                .initialize_timers(&mut schedule.registration())
                .is_err()
        );
    });
}

#[test]
fn due_siblings_cannot_be_cancelled_and_late_or_duplicate_callbacks_refuse() {
    with_runtime(|| {
        let src = source(
            r#"return [{name:"a",after_ms:1},{name:"b",after_ms:1}];"#,
            r#"return [{name:"b",cancel:true}];"#,
            "",
        );
        let mut strategy = load(&src).unwrap();
        let mut schedule = TimerSchedule::new(at(0), 2).unwrap();
        strategy
            .initialize_timers(&mut schedule.registration())
            .unwrap();
        let due = schedule.advance(at(5)).unwrap();
        assert_eq!(
            strategy.on_timer(due[0], &mut schedule.registration()),
            Err(TimerError::Callback)
        );
        assert_eq!(schedule.snapshot().unwrap().last_id, 2);
        assert!(
            strategy
                .on_timer(due[1], &mut schedule.registration())
                .is_err()
        );
        let mut valid = load(&source(
            r#"return [{name:"a",after_ms:1}];"#,
            "return [];",
            "",
        ))
        .unwrap();
        let mut schedule = TimerSchedule::new(at(0), 2).unwrap();
        valid
            .initialize_timers(&mut schedule.registration())
            .unwrap();
        let observation = schedule.advance(at(1)).unwrap()[0];
        valid
            .on_timer(observation, &mut schedule.registration())
            .unwrap();
        assert!(
            valid
                .on_timer(observation, &mut schedule.registration())
                .is_err()
        );
    });
}

#[test]
fn unsupported_or_malformed_opt_in_fails_closed_and_legacy_is_unchanged() {
    with_runtime(|| {
        let mut legacy = load(MARKET).unwrap();
        assert_eq!(legacy.timer_capacity(), None);
        assert_eq!(market_count(&mut legacy), 1);
        for prefix in [
            "let apexes_timer_capacity = 0;",
            "let apexes_timer_capacity = 1025;",
            "let apexes_timer_capacity = 1.5;",
            "let apexes_timer_capacity = 2;",
            "let apexes_timer_capacity = 2; function on_timer_start(ctx){return [];}",
            "let apexes_timer_capacity = 2; function on_timer_start(ctx){return [];} let on_timer = 1;",
            "let apexes_timer_capacity = 2; function on_timer_start(ctx){return [];} async function on_timer(e,ctx){return [];}",
        ] {
            assert!(
                matches!(
                    load(&format!("{prefix}\n{MARKET}")),
                    Err(StrategyError::TimerContract)
                ),
                "{prefix}"
            );
        }
        let src = source("return [];", "return [];", "");
        let digest = format!("{:x}", Sha256::digest(src.as_bytes()));
        assert!(matches!(
            DriftScriptStrategy::from_verified_futures_demo_source_with_params(
                &src,
                HashMap::new(),
                &digest,
                "BTCUSDT",
                1,
                apexes_core::MarginMode::Isolated
            ),
            Err(StrategyError::TimerContract)
        ));
        let mut strategy = load(&src).unwrap();
        let mut schedule = TimerSchedule::new(at(0), 1).unwrap();
        assert!(
            strategy
                .initialize_timers(&mut schedule.registration())
                .is_err()
        );
        assert_eq!(market_count(&mut strategy), 0);
    });
}

#[test]
fn fresh_initialization_rejects_previously_allocated_schedule() {
    with_runtime(|| {
        let src = source("return [];", "return [];", "");
        let mut strategy = load(&src).unwrap();
        let mut schedule = TimerSchedule::new(at(0), 2).unwrap();
        let id = schedule
            .schedule(at(0) + Duration::milliseconds(1))
            .unwrap();
        assert!(schedule.cancel(id));
        assert!(
            strategy
                .initialize_timers(&mut schedule.registration())
                .is_err()
        );
    });
}

#[test]
fn timer_notification_changes_only_the_next_real_market_decision() {
    with_runtime(|| {
        let src = r#"
let apexes_timer_capacity = 1;
let elapsed = false;
function on_timer_start(ctx) {
    return [{name:"wake", after_ms:10}];
}
function on_timer(observation, ctx) {
    elapsed = true;
    return [];
}
function on_market_event(event, ctx) {
    if (!elapsed) { return []; }
    return [{symbol:event.symbol, venue:event.venue, asset_class:"spot",
             side:"buy", order_type:"market", quantity:1}];
}
"#;
        let mut strategy = load(src).unwrap();
        let mut schedule = TimerSchedule::new(at(0), 1).unwrap();
        strategy
            .initialize_timers(&mut schedule.registration())
            .unwrap();
        assert_eq!(market_count(&mut strategy), 0);
        let due = schedule.advance(at(10)).unwrap();
        strategy
            .on_timer(due[0], &mut schedule.registration())
            .unwrap();
        assert_eq!(market_count(&mut strategy), 1);
        assert!(schedule.snapshot().unwrap().pending.is_empty());
    });
}

#[test]
fn checkpoint_constructors_refuse_session_local_named_timer_state() {
    with_runtime(|| {
        let src = source("return [];", "return [];", "");
        let digest = format!("{:x}", Sha256::digest(src.as_bytes()));
        let instrument = apexes_core::Instrument::new(
            "BTCUSDT",
            apexes_core::MarketType::Crypto,
            Venue::Binance,
            apexes_core::AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            Decimal::new(1, 2),
            Decimal::new(1, 4),
            Decimal::ONE,
        )
        .unwrap();
        assert!(matches!(
            DriftScriptStrategy::from_verified_source_with_scoped_checkpoints(
                &src,
                HashMap::new(),
                std::slice::from_ref(&instrument),
                &digest
            ),
            Err(StrategyError::TimerContract)
        ));
        assert!(matches!(
            DriftScriptStrategy::from_verified_source_with_scoped_v2_checkpoints(
                &src,
                HashMap::new(),
                &[instrument],
                &digest
            ),
            Err(StrategyError::TimerContract)
        ));
    });
}

#[test]
fn notification_hook_cancels_pending_timer_and_reschedules_in_causal_order() {
    with_runtime(|| {
        let src = source(
            r#"return [{name: "alpha", after_ms: 20}, {name: "beta", after_ms: 40}];"#,
            r#"
            if (observation.name == "alpha" && observation.id == "1") {
              return [
                {name: "beta", cancel: true},
                {name: "gamma", after_ms: 10},
                {name: "alpha", after_ms: 30}
              ];
            }
            if (observation.name == "beta") {
              return [{name: "unexpected", after_ms: 5}];
            }
            return [];
            "#,
            "",
        );
        let mut strategy = load(&src).unwrap();
        let mut schedule = TimerSchedule::new(at(0), 2).unwrap();
        strategy
            .initialize_timers(&mut schedule.registration())
            .unwrap();

        // Advance to 20ms: only "alpha" (id=1) is due; on_timer cancels "beta" (id=2)
        // and schedules "gamma" (id=3, deadline 30ms) and "alpha" (id=4, deadline 50ms).
        let due_20 = schedule.advance(at(20)).unwrap();
        assert_eq!(
            due_20.iter().map(|e| e.id.get()).collect::<Vec<_>>(),
            vec![1]
        );
        for observation in due_20 {
            strategy
                .on_timer(observation, &mut schedule.registration())
                .unwrap();
        }
        let snapshot = schedule.snapshot().unwrap();
        assert_eq!(
            snapshot
                .pending
                .iter()
                .map(|e| (e.id.get(), e.deadline))
                .collect::<Vec<_>>(),
            vec![(3, at(30)), (4, at(50))]
        );

        // Advancing to 40ms fires only "gamma" (id=3); cancelled "beta" never fires.
        let due_40 = schedule.advance(at(40)).unwrap();
        assert_eq!(
            due_40.iter().map(|e| e.id.get()).collect::<Vec<_>>(),
            vec![3]
        );
        for observation in due_40 {
            strategy
                .on_timer(observation, &mut schedule.registration())
                .unwrap();
        }

        // Advancing to 50ms fires the rescheduled "alpha" (id=4).
        let due_50 = schedule.advance(at(50)).unwrap();
        assert_eq!(
            due_50.iter().map(|e| e.id.get()).collect::<Vec<_>>(),
            vec![4]
        );
        for observation in due_50 {
            strategy
                .on_timer(observation, &mut schedule.registration())
                .unwrap();
        }
        assert!(schedule.snapshot().unwrap().pending.is_empty());
    });
}
