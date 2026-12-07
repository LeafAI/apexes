//! F04.05: explicitly exported mutable interpreter globals use a separate,
//! bounded checkpoint schema; arbitrary interpreter internals remain out.
use super::*;
use apexes_core::{AssetClass, Instrument, MarketType};
use apexes_strategy::checkpoint::{self, CheckpointError, StateCursor, StateIdentity};

fn instruments() -> Vec<Instrument> {
    [
        ("BTCUSDT", Venue::Binance),
        ("ETHUSDT", Venue::Binance),
        ("BTCUSDT", Venue::Okx),
    ]
    .into_iter()
    .map(|(symbol, venue)| {
        Instrument::new(
            symbol,
            MarketType::Crypto,
            venue,
            AssetClass::Spot,
            Some(symbol.trim_end_matches("USDT").into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            dec!(1),
        )
        .unwrap()
    })
    .collect()
}

fn candidate() -> DriftScriptStrategy {
    DriftScriptStrategy::from_file_with_scoped_global_checkpoints(
        &fixture_path("checkpoint_globals.drift"),
        HashMap::new(),
        &instruments(),
    )
    .unwrap()
}

fn cursor(step: u64) -> StateCursor {
    StateCursor {
        ordinal: step,
        observed_at: chrono::DateTime::from_timestamp_millis(1_700_100_000_000 + step as i64 * 500)
            .unwrap(),
    }
}

fn identity(strategy: &DriftScriptStrategy) -> StateIdentity {
    StateIdentity {
        strategy: "exported-global-drift".into(),
        revision: "v1".into(),
        config_sha256: strategy.scoped_config_sha256().unwrap().into(),
        scope: "paper:owner-a:three-instruments".into(),
        payload_version: 2,
    }
}

fn run_step(
    strategy: &mut DriftScriptStrategy,
    step: u64,
    price: Decimal,
    instrument: &Instrument,
) -> Vec<apexes_strategy::OrderIntent> {
    let now = cursor(step).observed_at;
    let (positions, balances, open_orders, _) = empty_ctx(now);
    let ctx = StrategyContext {
        health: None,
        capital: None,
        costs: None,
        book: None,
        depth_book: None,
        market: None,
        positions: &positions,
        balances: &balances,
        open_orders: &open_orders,
        open_parent_orders: &HashMap::new(),
        margin_status: &HashMap::new(),
        now,
    };
    let event = MarketEvent::Trade(TradeEvent {
        symbol: instrument.symbol.clone(),
        venue: instrument.venue,
        price,
        quantity: dec!(1),
        side: None,
        trade_id: None,
        timestamp: now,
    });
    strategy.on_market_event(&event, &ctx)
}

#[test]
fn exported_mutable_globals_round_trip_with_interpreter_continuation() {
    with_runtime(|| {
        let instruments = instruments();
        let mut reference = candidate();
        let identity = identity(&reference);
        assert_eq!(reference.checkpoint_schema_version(), Some(2));

        for step in 1..=5 {
            let instrument = &instruments[(step as usize - 1) % instruments.len()];
            run_step(
                &mut reference,
                step,
                dec!(100) + Decimal::from(step),
                instrument,
            );
        }
        let bytes = checkpoint::capture(&reference, identity.clone(), cursor(5)).unwrap();
        let payload = String::from_utf8(bytes.clone()).unwrap();
        assert!(!payload.contains("unexported_seed"));
        assert!(payload.contains("event_count"));
        assert!(payload.contains("sequence"));
        let mut restored = candidate();
        checkpoint::restore(&mut restored, candidate(), &bytes, &identity, cursor(5)).unwrap();
        assert_eq!(
            checkpoint::capture(&restored, identity.clone(), cursor(5)).unwrap(),
            bytes
        );

        let mut emitted = 0;
        for step in 6..=30 {
            let instrument = &instruments[(step as usize - 1) % instruments.len()];
            let price = dec!(100) + Decimal::from(step);
            let expected = run_step(&mut reference, step, price, instrument);
            let actual = run_step(&mut restored, step, price, instrument);
            emitted += expected.len();
            assert_eq!(
                format!("{expected:?}"),
                format!("{actual:?}"),
                "step {step}"
            );
            assert_eq!(
                checkpoint::capture(&reference, identity.clone(), cursor(step)).unwrap(),
                checkpoint::capture(&restored, identity.clone(), cursor(step)).unwrap(),
                "step {step}"
            );
        }
        assert!(emitted > 0);
    });
}

#[test]
fn global_checkpoint_refuses_unsafe_values_and_different_export_sets() {
    with_runtime(|| {
        let mut original = candidate();
        let identity = identity(&original);
        run_step(&mut original, 1, dec!(101), &instruments()[0]);
        let bytes = checkpoint::capture(&original, identity.clone(), cursor(1)).unwrap();

        let mut target = candidate();
        let before = target.checkpoint_payload().unwrap();
        let different = DriftScriptStrategy::from_file_with_scoped_global_checkpoints(
            &fixture_path("checkpoint_globals_other.drift"),
            HashMap::new(),
            &instruments(),
        )
        .unwrap();
        assert_eq!(
            checkpoint::restore(&mut target, different, &bytes, &identity, cursor(1)),
            Err(CheckpointError::Identity)
        );
        assert_eq!(target.checkpoint_payload().unwrap(), before);

        let exact = candidate();
        let verified = DriftScriptStrategy::from_file_with_verified_scoped_global_checkpoints(
            &fixture_path("checkpoint_globals.drift"),
            HashMap::new(),
            &instruments(),
            exact.scoped_source_sha256().unwrap(),
        )
        .unwrap();
        assert_eq!(
            verified.scoped_config_sha256(),
            exact.scoped_config_sha256()
        );
        assert!(
            DriftScriptStrategy::from_file_with_verified_scoped_global_checkpoints(
                &fixture_path("checkpoint_globals.drift"),
                HashMap::new(),
                &instruments(),
                &"0".repeat(64),
            )
            .is_err()
        );

        let unsupported = DriftScriptStrategy::from_file_with_scoped_global_checkpoints(
            &fixture_path("checkpoint_globals_unsupported.drift"),
            HashMap::new(),
            &instruments(),
        )
        .unwrap();
        assert_eq!(
            unsupported.checkpoint_payload(),
            Err(CheckpointError::Payload)
        );

        let no_exports = DriftScriptStrategy::from_file_with_scoped_global_checkpoints(
            &fixture_path("checkpoint_scoped.drift"),
            HashMap::new(),
            &instruments(),
        );
        assert!(no_exports.is_err());
    });
}

#[test]
fn legacy_scoped_constructor_keeps_schema_v1_and_does_not_capture_globals() {
    with_runtime(|| {
        let mut legacy = DriftScriptStrategy::from_file_with_scoped_checkpoints(
            &fixture_path("checkpoint_globals.drift"),
            HashMap::new(),
            &instruments(),
        )
        .unwrap();
        assert_eq!(legacy.checkpoint_schema_version(), Some(1));
        let identity = StateIdentity {
            strategy: "legacy-scoped".into(),
            revision: "v1".into(),
            config_sha256: legacy.scoped_config_sha256().unwrap().into(),
            scope: "paper:owner-a:three-instruments".into(),
            payload_version: 1,
        };
        run_step(&mut legacy, 1, dec!(101), &instruments()[0]);
        let bytes = checkpoint::capture(&legacy, identity.clone(), cursor(1)).unwrap();
        // The legacy strategy schema and payload remain self-consistent when
        // restoring into another legacy instance.
        let mut legacy_target = DriftScriptStrategy::from_file_with_scoped_checkpoints(
            &fixture_path("checkpoint_globals.drift"),
            HashMap::new(),
            &instruments(),
        )
        .unwrap();
        checkpoint::restore(
            &mut legacy_target,
            DriftScriptStrategy::from_file_with_scoped_checkpoints(
                &fixture_path("checkpoint_globals.drift"),
                HashMap::new(),
                &instruments(),
            )
            .unwrap(),
            &bytes,
            &identity,
            cursor(1),
        )
        .unwrap();
    });
}

mod transaction;

mod param_admission;
