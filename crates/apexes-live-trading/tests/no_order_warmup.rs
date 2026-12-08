//! Actual Drift interpreter qualification with no database or order executor.
use apexes_backtest::observation_receipt::{
    CompletedObservation, ObservationClock, ObservationReceipt,
};
use apexes_core::{AssetClass, Instrument, MarketEvent, MarketType, TradeEvent, Venue};
use apexes_live_trading::{
    OpeningObservationEvidence, RecoverySelection, WarmupInspectionError, inspect_no_order_warmup,
    inspect_retained_source_pinned_warmup, inspect_source_pinned_warmup,
};
use apexes_strategy::{
    Strategy, StrategyContext,
    checkpoint::{self, CheckpointReceipt, StateCursor, StateIdentity},
    drift_dsl::{DriftScriptStrategy, WarmupError},
};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
};

fn script() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/no_order_warmup.drift")
}

fn cursor(ordinal: u64) -> StateCursor {
    StateCursor {
        ordinal,
        observed_at: DateTime::<Utc>::from_timestamp(1_800_000_000 + ordinal as i64, 0).unwrap(),
    }
}

fn instruments() -> Vec<Instrument> {
    ["BTC", "ETH"]
        .into_iter()
        .map(|base| {
            Instrument::new(
                format!("{base}USDT"),
                MarketType::Crypto,
                Venue::Binance,
                AssetClass::Spot,
                Some(base.into()),
                Some("USDT".into()),
                dec!(0.01),
                dec!(0.001),
                dec!(1),
            )
            .unwrap()
        })
        .collect()
}

fn record(ordinal: u64, price: Decimal, symbol: &str) -> CompletedObservation {
    CompletedObservation {
        cursor: cursor(ordinal),
        event: MarketEvent::Trade(TradeEvent {
            symbol: symbol.into(),
            venue: Venue::Binance,
            price,
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp: cursor(ordinal).observed_at,
        }),
    }
}

fn receipt(
    records: &[CompletedObservation],
    instruments: &[Instrument],
    path: &Path,
) -> (RecoverySelection, OpeningObservationEvidence) {
    let params = HashMap::from([("factor".into(), dec!(3))]);
    let mut strategy =
        DriftScriptStrategy::from_file_with_scoped_checkpoints(path, params.clone(), instruments)
            .unwrap();
    for record in records {
        let ctx = StrategyContext {
            positions: &HashMap::new(),
            balances: &HashMap::new(),
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now: record.cursor.observed_at,
            market: None,
            book: None,
            depth_book: None,
            costs: None,
            capital: None,
            health: None,
        };
        assert!(strategy.on_market_event(&record.event, &ctx).is_empty());
    }
    let identity = StateIdentity {
        strategy: "warmup-test".into(),
        revision: "1".into(),
        config_sha256: strategy.scoped_config_sha256().unwrap().into(),
        scope: "test".into(),
        payload_version: 1,
    };
    let through = records.last().unwrap().cursor;
    let bytes = checkpoint::capture(&strategy, identity.clone(), through).unwrap();
    let selected = checkpoint::verify_checkpoint(&bytes, &identity, through).unwrap();
    let prepared = apexes_live_trading::PreparedSourcePinnedCapture::prepare(
        &strategy,
        identity,
        through,
        "b".repeat(64),
        params.clone(),
    )
    .unwrap();
    assert_eq!(prepared.envelope(), bytes);
    assert_eq!(prepared.expected_receipt(), &selected);
    let opening = opening(&selected, records, instruments, "b");
    (
        RecoverySelection::new_source_pinned(
            "b".repeat(64),
            selected,
            params,
            strategy.scoped_source_sha256().unwrap().into(),
        )
        .unwrap(),
        opening,
    )
}

fn global_script() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/no_order_global_warmup.drift")
}

fn global_receipt(
    records: &[CompletedObservation],
    instruments: &[Instrument],
) -> (RecoverySelection, OpeningObservationEvidence) {
    let params = HashMap::from([("factor".into(), dec!(3))]);
    let mut strategy = DriftScriptStrategy::from_file_with_scoped_global_checkpoints(
        &global_script(),
        params.clone(),
        instruments,
    )
    .unwrap();
    for record in records {
        let ctx = StrategyContext {
            positions: &HashMap::new(),
            balances: &HashMap::new(),
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now: record.cursor.observed_at,
            market: None,
            book: None,
            depth_book: None,
            costs: None,
            capital: None,
            health: None,
        };
        assert!(strategy.on_market_event(&record.event, &ctx).is_empty());
    }
    let identity = StateIdentity {
        strategy: "warmup-global-test".into(),
        revision: "2".into(),
        config_sha256: strategy.scoped_config_sha256().unwrap().into(),
        scope: "test".into(),
        payload_version: 2,
    };
    let through = records.last().unwrap().cursor;
    let bytes = checkpoint::capture(&strategy, identity.clone(), through).unwrap();
    let selected = checkpoint::verify_checkpoint(&bytes, &identity, through).unwrap();
    let prepared = apexes_live_trading::PreparedSourcePinnedCapture::prepare(
        &strategy,
        identity,
        through,
        "b".repeat(64),
        params.clone(),
    )
    .unwrap();
    assert_eq!(prepared.envelope(), bytes);
    assert_eq!(prepared.expected_receipt(), &selected);
    let source_sha256 = strategy.scoped_source_sha256().unwrap().to_owned();
    let opening = opening(&selected, records, instruments, "b");
    (
        RecoverySelection::new_source_pinned("b".repeat(64), selected, params, source_sha256)
            .unwrap(),
        opening,
    )
}

fn opening(
    target: &CheckpointReceipt,
    records: &[CompletedObservation],
    instruments: &[Instrument],
    owner: &str,
) -> OpeningObservationEvidence {
    let scope = instruments
        .iter()
        .map(|i| (i.venue, i.symbol.clone()))
        .collect::<Vec<_>>();
    let receipt = ObservationReceipt::build(
        cursor(1),
        target.cursor,
        ObservationClock::SourceAvailability,
        &scope,
        records,
    )
    .unwrap();
    OpeningObservationEvidence::new(owner.repeat(64), target.clone(), receipt).unwrap()
}

#[test]
fn opening_observation_refuses_malformed_checkpoint_identity_metadata() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = runtime.enter();
    let instruments = instruments();
    let records = [record(2, dec!(100), "BTCUSDT")];
    let (selection, _) = receipt(&records, &instruments, &script());
    let target = selection.receipt();
    let scope = instruments
        .iter()
        .map(|i| (i.venue, i.symbol.clone()))
        .collect::<Vec<_>>();
    let history = ObservationReceipt::build(
        cursor(1),
        target.cursor,
        ObservationClock::SourceAvailability,
        &scope,
        &records,
    )
    .unwrap();
    for malformed in [
        StateIdentity {
            strategy: String::new(),
            ..target.identity.clone()
        },
        StateIdentity {
            config_sha256: "A".repeat(64),
            ..target.identity.clone()
        },
        StateIdentity {
            scope: String::new(),
            ..target.identity.clone()
        },
    ] {
        let mut changed = target.clone();
        changed.identity = malformed;
        assert!(OpeningObservationEvidence::new("b".repeat(64), changed, history.clone()).is_err());
    }
}

#[test]
fn exported_global_and_scoped_state_warmup_matches_v2_checkpoint() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = runtime.enter();
    let instruments = instruments();
    let records = vec![
        record(2, dec!(100), "BTCUSDT"),
        record(3, dec!(200), "ETHUSDT"),
        record(4, dec!(105), "BTCUSDT"),
    ];
    let (selection, evidence) = global_receipt(&records, &instruments);
    assert_eq!(selection.receipt().identity.payload_version, 2);

    // The same exact source and selected history must reproduce both the
    // exported global image and each instrument's scoped state/indicators.
    for _ in 0..2 {
        assert_eq!(
            inspect_source_pinned_warmup(
                &selection,
                &global_script(),
                &instruments,
                &evidence,
                &records,
            )
            .unwrap(),
            records.len()
        );
    }

    let mut changed = records.clone();
    changed[1] = record(3, dec!(201), "ETHUSDT");
    assert!(matches!(
        inspect_no_order_warmup(
            &selection,
            &global_script(),
            &instruments,
            &evidence,
            &changed,
        ),
        Err(WarmupInspectionError::Evidence(_))
    ));

    let wrong_owner = opening(selection.receipt(), &records, &instruments, "c");
    assert!(matches!(
        inspect_source_pinned_warmup(
            &selection,
            &global_script(),
            &instruments,
            &wrong_owner,
            &records,
        ),
        Err(WarmupInspectionError::Evidence(_))
    ));
    assert!(matches!(
        inspect_source_pinned_warmup(
            &selection,
            &global_script(),
            &instruments[..1],
            &evidence,
            &records,
        ),
        Err(WarmupInspectionError::Evidence(_))
    ));

    let wrong_source = RecoverySelection::new_source_pinned(
        "b".repeat(64),
        selection.receipt().clone(),
        selection.initial_params(),
        "f".repeat(64),
    )
    .unwrap();
    assert!(matches!(
        inspect_source_pinned_warmup(
            &wrong_source,
            &global_script(),
            &instruments,
            &evidence,
            &records,
        ),
        Err(WarmupInspectionError::Strategy(_))
    ));

    let wrong_params = RecoverySelection::new_source_pinned(
        "b".repeat(64),
        selection.receipt().clone(),
        HashMap::from([("factor".into(), dec!(4))]),
        selection.source_sha256().unwrap().into(),
    )
    .unwrap();
    assert!(matches!(
        inspect_source_pinned_warmup(
            &wrong_params,
            &global_script(),
            &instruments,
            &evidence,
            &records,
        ),
        Err(WarmupInspectionError::Mismatch)
    ));
}

#[test]
fn v2_warmup_failures_discard_exported_global_and_scoped_mutations() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = runtime.enter();
    let instruments = instruments();
    for (price, expected) in [
        (dec!(990), WarmupError::NonemptyReturn),
        (dec!(991), WarmupError::Callback),
        (dec!(992), WarmupError::State),
    ] {
        let record = record(2, price, "BTCUSDT");
        let records = [record.clone()];
        let (selection, evidence) = global_receipt(&records, &instruments);
        let mut candidate = DriftScriptStrategy::from_file_with_verified_scoped_global_checkpoints(
            &global_script(),
            selection.initial_params(),
            &instruments,
            selection.source_sha256().unwrap(),
        )
        .unwrap();
        let before = candidate.checkpoint_payload().unwrap();
        assert!(matches!(
            candidate.warmup_observation(&record.event, record.cursor.observed_at),
            Err(error) if error == expected
        ));
        assert_eq!(candidate.checkpoint_payload().unwrap(), before);
        assert!(matches!(
            inspect_source_pinned_warmup(
                &selection,
                &global_script(),
                &instruments,
                &evidence,
                &records,
            ),
            Err(WarmupInspectionError::Callback { ordinal: 2, error }) if error == expected
        ));
    }
}

#[test]
fn global_warmup_supports_legacy_selection_but_refuses_unknown_payload_versions() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = runtime.enter();
    let instruments = instruments();
    let records = vec![record(2, dec!(100), "BTCUSDT")];
    let (pinned, evidence) = global_receipt(&records, &instruments);
    let unpinned = RecoverySelection::new(
        "b".repeat(64),
        pinned.receipt().clone(),
        pinned.initial_params(),
    )
    .unwrap();
    assert_eq!(
        inspect_no_order_warmup(
            &unpinned,
            &global_script(),
            &instruments,
            &evidence,
            &records,
        )
        .unwrap(),
        records.len()
    );

    let mut unsupported_identity = pinned.receipt().identity.clone();
    unsupported_identity.payload_version = 3;
    let unsupported_receipt = CheckpointReceipt {
        identity: unsupported_identity,
        ..pinned.receipt().clone()
    };
    let unsupported_evidence = opening(&unsupported_receipt, &records, &instruments, "b");
    let unsupported = RecoverySelection::new_source_pinned(
        "b".repeat(64),
        unsupported_receipt,
        pinned.initial_params(),
        pinned.source_sha256().unwrap().into(),
    )
    .unwrap();
    assert!(matches!(
        inspect_no_order_warmup(
            &unsupported,
            Path::new("absent-script"),
            &instruments,
            &unsupported_evidence,
            &records,
        ),
        Err(WarmupInspectionError::Mismatch)
    ));
}

#[test]
fn retained_export_warmup_reconstructs_exported_global_checkpoint() {
    use sha2::{Digest, Sha256};

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = runtime.enter();
    let instruments = instruments();
    let records = vec![
        record(2, dec!(100), "BTCUSDT"),
        record(3, dec!(200), "ETHUSDT"),
        record(4, dec!(105), "BTCUSDT"),
    ];
    let (selection, evidence) = global_receipt(&records, &instruments);
    let owner = "b".repeat(64);
    let scope = instruments
        .iter()
        .map(|instrument| (instrument.venue, instrument.symbol.clone()))
        .collect::<Vec<_>>();
    let directory = std::env::temp_dir().join(format!(
        "apexes-global-warmup-export-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir(&directory).unwrap();
    let path = directory.join("global-observations.json");
    let digest = evidence
        .retain_selected_timing_export(&path, &owner, selection.receipt(), &scope, &records)
        .unwrap();
    assert_eq!(
        digest,
        format!("{:x}", Sha256::digest(std::fs::read(&path).unwrap()))
    );
    assert_eq!(
        inspect_retained_source_pinned_warmup(
            &selection,
            &global_script(),
            &instruments,
            &evidence,
            &path,
            &digest,
        )
        .unwrap(),
        records.len()
    );
    assert!(
        inspect_retained_source_pinned_warmup(
            &selection,
            &global_script(),
            &instruments,
            &evidence,
            &path,
            &"0".repeat(64),
        )
        .is_err()
    );
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn independently_selected_warmup_matches_reference_and_refuses_changed_history() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = runtime.enter();
    let instruments = instruments();
    let records = vec![
        record(2, dec!(100), "BTCUSDT"),
        record(3, dec!(200), "ETHUSDT"),
        record(4, dec!(105), "BTCUSDT"),
    ];
    let (selection, evidence) = receipt(&records, &instruments, &script());
    for _ in 0..2 {
        assert_eq!(
            inspect_no_order_warmup(&selection, &script(), &instruments, &evidence, &records)
                .unwrap(),
            3
        );
    }
    let mut changed = records.clone();
    changed[1] = record(3, dec!(201), "ETHUSDT");
    assert!(matches!(
        inspect_no_order_warmup(
            &selection,
            Path::new("absent-script"),
            &instruments,
            &evidence,
            &changed
        ),
        Err(WarmupInspectionError::Evidence(_))
    ));
    let changed_receipt = opening(selection.receipt(), &changed, &instruments, "b");
    assert!(matches!(
        inspect_no_order_warmup(
            &selection,
            &script(),
            &instruments,
            &changed_receipt,
            &changed
        ),
        Err(WarmupInspectionError::Mismatch)
    ));
    let wrong_owner = opening(selection.receipt(), &records, &instruments, "c");
    assert!(matches!(
        inspect_no_order_warmup(&selection, &script(), &instruments, &wrong_owner, &records),
        Err(WarmupInspectionError::Evidence(_))
    ));
    assert!(matches!(
        inspect_no_order_warmup(
            &selection,
            &script(),
            &instruments[..1],
            &evidence,
            &records
        ),
        Err(WarmupInspectionError::Evidence(_))
    ));
    let mut future = records.clone();
    if let MarketEvent::Trade(t) = &mut future[1].event {
        t.timestamp = cursor(5).observed_at;
    }
    assert!(matches!(
        inspect_no_order_warmup(&selection, &script(), &instruments, &evidence, &future),
        Err(WarmupInspectionError::Evidence(_))
    ));
    let wrong_source = RecoverySelection::new_source_pinned(
        "b".repeat(64),
        selection.receipt().clone(),
        selection.initial_params(),
        "f".repeat(64),
    )
    .unwrap();
    assert!(matches!(
        inspect_no_order_warmup(&wrong_source, &script(), &instruments, &evidence, &records),
        Err(WarmupInspectionError::Strategy(
            apexes_strategy::StrategyError::Checkpoint(
                apexes_strategy::checkpoint::CheckpointError::Identity
            )
        ))
    ));
    let wrong_params = RecoverySelection::new_source_pinned(
        "b".repeat(64),
        selection.receipt().clone(),
        HashMap::new(),
        selection.source_sha256().unwrap().into(),
    )
    .unwrap();
    assert!(matches!(
        inspect_no_order_warmup(&wrong_params, &script(), &instruments, &evidence, &records),
        Err(WarmupInspectionError::Mismatch)
    ));
}

#[test]
fn pinned_warmup_refuses_legacy_source_selection_before_script_loading() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = runtime.enter();
    let instruments = instruments();
    let records = [record(2, dec!(100), "BTCUSDT")];
    let (selection, evidence) = receipt(&records, &instruments, &script());
    let legacy = RecoverySelection::new(
        "b".repeat(64),
        selection.receipt().clone(),
        selection.initial_params(),
    )
    .unwrap();
    assert!(matches!(
        inspect_source_pinned_warmup(
            &legacy,
            Path::new("absent-script"),
            &instruments,
            &evidence,
            &records
        ),
        Err(WarmupInspectionError::SourceNotPinned)
    ));
    assert_eq!(
        inspect_source_pinned_warmup(&selection, &script(), &instruments, &evidence, &records)
            .unwrap(),
        1
    );
    assert_eq!(
        inspect_no_order_warmup(&legacy, &script(), &instruments, &evidence, &records).unwrap(),
        1
    );
}

#[test]
fn durable_selected_history_reproduces_scoped_checkpoint() {
    use sha2::{Digest, Sha256};
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = runtime.enter();
    let instruments = instruments();
    let records = vec![
        record(2, dec!(100), "BTCUSDT"),
        record(3, dec!(200), "ETHUSDT"),
        record(4, dec!(105), "BTCUSDT"),
    ];
    let (selection, evidence) = receipt(&records, &instruments, &script());
    let scope = instruments
        .iter()
        .map(|i| (i.venue, i.symbol.clone()))
        .collect::<Vec<_>>();
    let dir = std::env::temp_dir().join(format!("apexes-warmup-export-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("observations.json");
    let owner = &"b".repeat(64);
    let checkpoint = selection.receipt();
    assert!(
        evidence
            .retain_selected_timing_export(&path, owner, checkpoint, &scope, &records[..2])
            .is_err()
    );
    assert!(!path.exists());
    let digest = evidence
        .retain_selected_timing_export(&path, owner, checkpoint, &scope, &records)
        .unwrap();
    let bytes = std::fs::read(&path).unwrap();
    assert_eq!(digest, format!("{:x}", Sha256::digest(&bytes)));
    assert!(
        evidence
            .retain_selected_timing_export(&path, owner, checkpoint, &scope, &records)
            .is_err()
    );
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    let export = evidence
        .read_selected_timing_export(&path, &digest, owner, checkpoint, &scope)
        .unwrap();
    assert_eq!(export.records, records);
    assert_eq!(
        inspect_no_order_warmup(
            &selection,
            &script(),
            &instruments,
            &evidence,
            &export.records
        )
        .unwrap(),
        records.len()
    );
    assert!(
        evidence
            .read_selected_timing_export(&path, &"0".repeat(64), owner, checkpoint, &scope)
            .is_err()
    );
    assert!(
        evidence
            .read_selected_timing_export(&path, &digest, &"a".repeat(64), checkpoint, &scope)
            .is_err()
    );
    assert!(
        evidence
            .read_selected_timing_export(&path, &digest, owner, checkpoint, &scope[..1])
            .is_err()
    );
    let mut wrong_checkpoint = checkpoint.clone();
    wrong_checkpoint.envelope_sha256 = "0".repeat(64);
    assert!(
        evidence
            .read_selected_timing_export(&path, &digest, owner, &wrong_checkpoint, &scope)
            .is_err()
    );
    for _ in 0..2 {
        assert_eq!(
            inspect_retained_source_pinned_warmup(
                &selection,
                &script(),
                &instruments,
                &evidence,
                &path,
                &digest
            )
            .unwrap(),
            records.len()
        );
    }
    // An invalid independently chosen scope is refused before file access.
    let mut duplicate_scope = instruments.clone();
    duplicate_scope.push(instruments[0].clone());
    assert!(matches!(
        inspect_retained_source_pinned_warmup(
            &selection,
            Path::new("absent-script"),
            &duplicate_scope,
            &evidence,
            &dir.join("absent-export"),
            &digest
        ),
        Err(WarmupInspectionError::Evidence(
            apexes_live_trading::ObservationEvidenceError::History(
                apexes_backtest::observation_receipt::ObservationError::Scope
            )
        ))
    ));
    let legacy = RecoverySelection::new(
        owner.clone(),
        checkpoint.clone(),
        selection.initial_params(),
    )
    .unwrap();
    assert!(matches!(
        inspect_retained_source_pinned_warmup(
            &legacy,
            Path::new("absent-script"),
            &instruments,
            &evidence,
            Path::new("absent-export"),
            &digest
        ),
        Err(WarmupInspectionError::SourceNotPinned)
    ));
    assert!(matches!(
        inspect_retained_source_pinned_warmup(
            &selection,
            Path::new("absent-script"),
            &instruments,
            &evidence,
            &path,
            &"0".repeat(64)
        ),
        Err(WarmupInspectionError::Evidence(_))
    ));
    let wrong_source = RecoverySelection::new_source_pinned(
        owner.clone(),
        checkpoint.clone(),
        selection.initial_params(),
        "f".repeat(64),
    )
    .unwrap();
    assert!(matches!(
        inspect_retained_source_pinned_warmup(
            &wrong_source,
            &script(),
            &instruments,
            &evidence,
            &path,
            &digest
        ),
        Err(WarmupInspectionError::Strategy(_))
    ));
    // A copied script with identical bytes is acceptable; a semantically
    // equivalent whitespace edit must not satisfy the original source pin.
    let script_copy = dir.join("selected.drift");
    let mut source = std::fs::read(script()).unwrap();
    std::fs::write(&script_copy, &source).unwrap();
    assert_eq!(
        inspect_retained_source_pinned_warmup(
            &selection,
            &script_copy,
            &instruments,
            &evidence,
            &path,
            &digest
        )
        .unwrap(),
        records.len()
    );
    source.push(b'\n');
    std::fs::write(&script_copy, &source).unwrap();
    assert!(matches!(
        inspect_no_order_warmup(&legacy, &script_copy, &instruments, &evidence, &records),
        Err(WarmupInspectionError::Mismatch)
    ));
    assert!(matches!(
        inspect_source_pinned_warmup(&selection, &script_copy, &instruments, &evidence, &records),
        Err(WarmupInspectionError::Strategy(
            apexes_strategy::StrategyError::Checkpoint(
                apexes_strategy::checkpoint::CheckpointError::Identity
            )
        ))
    ));
    assert!(matches!(
        inspect_retained_source_pinned_warmup(
            &selection,
            &script_copy,
            &instruments,
            &evidence,
            &path,
            &digest
        ),
        Err(WarmupInspectionError::Strategy(
            apexes_strategy::StrategyError::Checkpoint(
                apexes_strategy::checkpoint::CheckpointError::Identity
            )
        ))
    ));
    let mut changed = bytes;
    changed.push(b' ');
    let altered = dir.join("altered.json");
    std::fs::write(&altered, &changed).unwrap();
    let altered_digest = format!("{:x}", Sha256::digest(&changed));
    assert!(
        evidence
            .read_selected_timing_export(&altered, &altered_digest, owner, checkpoint, &scope)
            .is_err()
    );
    assert!(matches!(
        inspect_retained_source_pinned_warmup(
            &selection,
            Path::new("absent-script"),
            &instruments,
            &evidence,
            &altered,
            &altered_digest
        ),
        Err(WarmupInspectionError::Evidence(_))
    ));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn no_order_hook_refuses_nonempty_malformed_state_and_account_context() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = runtime.enter();
    let instruments = instruments();
    let records = [record(2, dec!(100), "BTCUSDT")];
    let (selection, _) = receipt(&records, &instruments, &script());
    for (price, expected) in [
        (dec!(998), WarmupError::NonemptyReturn),
        (dec!(999), WarmupError::NonemptyReturn),
        (dec!(997), WarmupError::State),
        (dec!(996), WarmupError::Callback),
    ] {
        let records = [record(2, price, "BTCUSDT")];
        let evidence = opening(selection.receipt(), &records, &instruments, "b");
        let result =
            inspect_no_order_warmup(&selection, &script(), &instruments, &evidence, &records);
        assert!(
            matches!(result, Err(WarmupInspectionError::Callback { ordinal: 2, error }) if error == expected),
            "{result:?}"
        );
    }
    let mut unscoped = DriftScriptStrategy::from_file(&script()).unwrap();
    assert_eq!(
        unscoped.warmup_observation(&records[0].event, records[0].cursor.observed_at),
        Err(WarmupError::Unsupported)
    );
}

#[test]
fn successive_global_checkpoints_reconstruct_from_their_complete_prefixes() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = runtime.enter();
    let instruments = instruments();
    let first_history = vec![
        record(2, dec!(100), "BTCUSDT"),
        record(3, dec!(200), "ETHUSDT"),
    ];
    let second_history = vec![
        first_history[0].clone(),
        first_history[1].clone(),
        record(4, dec!(105), "BTCUSDT"),
        record(5, dec!(198), "ETHUSDT"),
        record(6, dec!(107), "BTCUSDT"),
    ];
    let (first, first_opening) = global_receipt(&first_history, &instruments);
    let (second, second_opening) = global_receipt(&second_history, &instruments);

    assert_eq!(first.receipt().identity.payload_version, 2);
    assert_eq!(second.receipt().identity.payload_version, 2);
    assert_eq!(first.receipt().identity, second.receipt().identity);
    assert!(first.receipt().cursor.ordinal < second.receipt().cursor.ordinal);
    assert_ne!(
        first.receipt().envelope_sha256,
        second.receipt().envelope_sha256
    );

    // Both durable successors are independently reconstructed from the
    // same deterministic baseline and their complete cumulative histories.
    // Repeating either reconstruction must not inherit mutations from the
    // prior candidate or from an earlier inspection.
    for _ in 0..3 {
        assert_eq!(
            inspect_source_pinned_warmup(
                &first,
                &global_script(),
                &instruments,
                &first_opening,
                &first_history,
            )
            .unwrap(),
            first_history.len()
        );
        assert_eq!(
            inspect_source_pinned_warmup(
                &second,
                &global_script(),
                &instruments,
                &second_opening,
                &second_history,
            )
            .unwrap(),
            second_history.len()
        );
    }

    // A successor is not reconstructed from a suffix alone. The selected
    // checkpoint digest and its opening history bind the complete prefix.
    for suffix in [1, 2, 3, 4] {
        assert!(
            inspect_source_pinned_warmup(
                &second,
                &global_script(),
                &instruments,
                &second_opening,
                &second_history[suffix..],
            )
            .is_err()
        );
    }

    let mut cases = Vec::new();
    let mut omitted_prefix = second_history.clone();
    omitted_prefix.remove(0);
    cases.push(omitted_prefix);
    let mut omitted_middle = second_history.clone();
    omitted_middle.remove(2);
    cases.push(omitted_middle);
    let mut omitted_suffix = second_history.clone();
    omitted_suffix.pop();
    cases.push(omitted_suffix);
    let mut reordered = second_history.clone();
    reordered.swap(1, 2);
    cases.push(reordered);
    let mut duplicated = second_history.clone();
    duplicated[3] = duplicated[2].clone();
    cases.push(duplicated);
    let mut changed_price = second_history.clone();
    changed_price[2] = record(4, dec!(105.0001), "BTCUSDT");
    cases.push(changed_price);
    let mut changed_symbol = second_history.clone();
    changed_symbol[2] = record(4, dec!(105), "ETHUSDT");
    cases.push(changed_symbol);
    let mut changed_ordinal = second_history.clone();
    changed_ordinal[2].cursor.ordinal = 44;
    cases.push(changed_ordinal);
    let mut changed_timestamp = second_history.clone();
    if let MarketEvent::Trade(trade) = &mut changed_timestamp[2].event {
        trade.timestamp = cursor(40).observed_at;
    }
    cases.push(changed_timestamp);
    for malformed in cases {
        assert!(
            inspect_source_pinned_warmup(
                &second,
                &global_script(),
                &instruments,
                &second_opening,
                &malformed,
            )
            .is_err()
        );
    }

    let wrong_owner = opening(second.receipt(), &second_history, &instruments, "c");
    assert!(
        inspect_source_pinned_warmup(
            &second,
            &global_script(),
            &instruments,
            &wrong_owner,
            &second_history,
        )
        .is_err()
    );
    assert!(
        inspect_source_pinned_warmup(
            &second,
            &global_script(),
            &instruments[..1],
            &second_opening,
            &second_history,
        )
        .is_err()
    );

    let wrong_source = RecoverySelection::new_source_pinned(
        "b".repeat(64),
        second.receipt().clone(),
        second.initial_params(),
        "f".repeat(64),
    )
    .unwrap();
    assert!(
        inspect_source_pinned_warmup(
            &wrong_source,
            &global_script(),
            &instruments,
            &second_opening,
            &second_history,
        )
        .is_err()
    );
    let wrong_params = RecoverySelection::new_source_pinned(
        "b".repeat(64),
        second.receipt().clone(),
        HashMap::from([("factor".into(), dec!(4))]),
        second.source_sha256().unwrap().into(),
    )
    .unwrap();
    assert!(
        inspect_source_pinned_warmup(
            &wrong_params,
            &global_script(),
            &instruments,
            &second_opening,
            &second_history,
        )
        .is_err()
    );
}

#[test]
fn successive_global_checkpoint_exports_are_independently_bound_and_replayable() {
    use sha2::{Digest, Sha256};

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = runtime.enter();
    let instruments = instruments();
    let first_history = vec![
        record(2, dec!(100), "BTCUSDT"),
        record(3, dec!(200), "ETHUSDT"),
    ];
    let second_history = vec![
        first_history[0].clone(),
        first_history[1].clone(),
        record(4, dec!(105), "BTCUSDT"),
        record(5, dec!(198), "ETHUSDT"),
    ];
    let (first, first_opening) = global_receipt(&first_history, &instruments);
    let (second, second_opening) = global_receipt(&second_history, &instruments);
    let scope = instruments
        .iter()
        .map(|instrument| (instrument.venue, instrument.symbol.clone()))
        .collect::<Vec<_>>();
    let directory = std::env::temp_dir().join(format!(
        "apexes-successive-global-warmup-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir(&directory).unwrap();
    let first_path = directory.join("first.json");
    let second_path = directory.join("second.json");
    let owner = "b".repeat(64);
    let first_digest = first_opening
        .retain_selected_timing_export(&first_path, &owner, first.receipt(), &scope, &first_history)
        .unwrap();
    let second_digest = second_opening
        .retain_selected_timing_export(
            &second_path,
            &owner,
            second.receipt(),
            &scope,
            &second_history,
        )
        .unwrap();
    assert_ne!(first_digest, second_digest);
    assert_eq!(
        first_digest,
        format!("{:x}", Sha256::digest(std::fs::read(&first_path).unwrap()))
    );
    assert_eq!(
        second_digest,
        format!("{:x}", Sha256::digest(std::fs::read(&second_path).unwrap()))
    );

    for _ in 0..2 {
        assert_eq!(
            inspect_retained_source_pinned_warmup(
                &first,
                &global_script(),
                &instruments,
                &first_opening,
                &first_path,
                &first_digest,
            )
            .unwrap(),
            first_history.len()
        );
        assert_eq!(
            inspect_retained_source_pinned_warmup(
                &second,
                &global_script(),
                &instruments,
                &second_opening,
                &second_path,
                &second_digest,
            )
            .unwrap(),
            second_history.len()
        );
    }

    // Neither a correct digest for the other checkpoint nor a correct
    // checkpoint with a modified retained file may be substituted.
    assert!(
        inspect_retained_source_pinned_warmup(
            &second,
            &global_script(),
            &instruments,
            &second_opening,
            &first_path,
            &first_digest,
        )
        .is_err()
    );
    assert!(
        inspect_retained_source_pinned_warmup(
            &first,
            &global_script(),
            &instruments,
            &first_opening,
            &second_path,
            &second_digest,
        )
        .is_err()
    );
    assert!(
        inspect_retained_source_pinned_warmup(
            &second,
            &global_script(),
            &instruments,
            &second_opening,
            &second_path,
            &first_digest,
        )
        .is_err()
    );

    let original = std::fs::read(&second_path).unwrap();
    let mut malformed_exports = Vec::new();
    let mut noncanonical = original.clone();
    noncanonical.push(b' ');
    malformed_exports.push(noncanonical);
    let parsed: serde_json::Value = serde_json::from_slice(&original).unwrap();
    let mut unknown_field = parsed.clone();
    unknown_field["untrusted_completeness"] = serde_json::Value::Bool(true);
    malformed_exports.push(serde_json::to_vec(&unknown_field).unwrap());
    let mut wrong_version = parsed.clone();
    wrong_version["version"] = serde_json::Value::from(99);
    malformed_exports.push(serde_json::to_vec(&wrong_version).unwrap());
    let mut changed_history = parsed.clone();
    changed_history["records"][0]["cursor"]["ordinal"] = serde_json::Value::from(99);
    malformed_exports.push(serde_json::to_vec(&changed_history).unwrap());
    let mut changed_receipt = parsed;
    changed_receipt["receipt"]["through"]["ordinal"] = serde_json::Value::from(99);
    malformed_exports.push(serde_json::to_vec(&changed_receipt).unwrap());
    for tampered in malformed_exports {
        std::fs::write(&second_path, &tampered).unwrap();
        // Even a caller who re-hashes altered bytes cannot make a malformed
        // or semantically different export match the independent selection.
        let tampered_digest = format!("{:x}", Sha256::digest(&tampered));
        assert!(
            inspect_retained_source_pinned_warmup(
                &second,
                &global_script(),
                &instruments,
                &second_opening,
                &second_path,
                &tampered_digest,
            )
            .is_err()
        );
    }
    std::fs::write(&second_path, original).unwrap();
    assert_eq!(
        inspect_retained_source_pinned_warmup(
            &second,
            &global_script(),
            &instruments,
            &second_opening,
            &second_path,
            &second_digest,
        )
        .unwrap(),
        second_history.len()
    );
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn successive_warmup_contracts_do_not_cross_payload_schema_versions() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = runtime.enter();
    let instruments = instruments();
    let records = vec![
        record(2, dec!(100), "BTCUSDT"),
        record(3, dec!(200), "ETHUSDT"),
        record(4, dec!(105), "BTCUSDT"),
    ];
    let (scoped_v1, scoped_opening) = receipt(&records, &instruments, &script());
    let (global_v2, global_opening) = global_receipt(&records, &instruments);
    assert_eq!(scoped_v1.receipt().identity.payload_version, 1);
    assert_eq!(global_v2.receipt().identity.payload_version, 2);

    assert_eq!(
        inspect_source_pinned_warmup(
            &scoped_v1,
            &script(),
            &instruments,
            &scoped_opening,
            &records,
        )
        .unwrap(),
        records.len()
    );
    assert_eq!(
        inspect_source_pinned_warmup(
            &global_v2,
            &global_script(),
            &instruments,
            &global_opening,
            &records,
        )
        .unwrap(),
        records.len()
    );

    // A source file implementing one payload contract must not be used to
    // reconstruct a checkpoint written under the other contract, even when
    // market history, instrument scope and initial parameters are identical.
    assert!(
        inspect_source_pinned_warmup(
            &scoped_v1,
            &global_script(),
            &instruments,
            &scoped_opening,
            &records,
        )
        .is_err()
    );
    assert!(
        inspect_source_pinned_warmup(
            &global_v2,
            &script(),
            &instruments,
            &global_opening,
            &records,
        )
        .is_err()
    );

    let unknown_v3 = CheckpointReceipt {
        identity: StateIdentity {
            payload_version: 3,
            ..global_v2.receipt().identity.clone()
        },
        ..global_v2.receipt().clone()
    };
    let unknown_opening = opening(&unknown_v3, &records, &instruments, "b");
    let unknown = RecoverySelection::new_source_pinned(
        "b".repeat(64),
        unknown_v3,
        global_v2.initial_params(),
        global_v2.source_sha256().unwrap().into(),
    )
    .unwrap();
    assert!(matches!(
        inspect_source_pinned_warmup(
            &unknown,
            Path::new("missing-drift-source"),
            &instruments,
            &unknown_opening,
            &records,
        ),
        Err(WarmupInspectionError::Mismatch)
    ));
}

/// Exercise the actual operator binary using independently retained inputs,
/// not fabricated checkpoint or observation hashes.
struct ReviewFixture {
    directory: PathBuf,
    selection: RecoverySelection,
    arguments: Vec<String>,
}
impl Drop for ReviewFixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}
impl ReviewFixture {
    fn new(
        selection: RecoverySelection,
        evidence: OpeningObservationEvidence,
        instruments: &[Instrument],
        records: &[CompletedObservation],
        source: &Path,
    ) -> Self {
        use sha2::{Digest, Sha256};
        let directory =
            std::env::temp_dir().join(format!("apexes-review-warmup-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&directory).unwrap();
        let selected = directory.join("selection.json");
        selection.write_new(&selected).unwrap();
        let opening = directory.join("opening.json");
        let opening_pin = evidence.retain_selected_envelope(&opening).unwrap();
        let scope_path = directory.join("scope.json");
        std::fs::write(
            &scope_path,
            apexes_live_trading::warmup_review::encode_instruments(instruments).unwrap(),
        )
        .unwrap();
        let observations = directory.join("observations.json");
        let scope = instruments
            .iter()
            .map(|i| (i.venue, i.symbol.clone()))
            .collect::<Vec<_>>();
        let observation_pin = evidence
            .retain_selected_timing_export(
                &observations,
                &"b".repeat(64),
                selection.receipt(),
                &scope,
                records,
            )
            .unwrap();
        let script = directory.join("original.drift");
        std::fs::copy(source, &script).unwrap();
        let pin = |path: &Path| format!("{:x}", Sha256::digest(std::fs::read(path).unwrap()));
        let mut arguments = Vec::new();
        for (flag, path, digest) in [
            ("--selection", &selected, pin(&selected)),
            ("--opening", &opening, opening_pin),
            ("--instruments", &scope_path, pin(&scope_path)),
            ("--observations", &observations, observation_pin),
        ] {
            arguments.extend([
                flag.into(),
                path.to_str().unwrap().into(),
                format!("{flag}-sha256"),
                digest,
            ]);
        }
        arguments.extend(["--script".into(), script.to_str().unwrap().into()]);
        Self {
            directory,
            selection,
            arguments,
        }
    }

    fn execute(&self, arguments: &[String]) -> std::process::Output {
        std::process::Command::new(env!("CARGO_BIN_EXE_review-strategy-warmup"))
            .args(arguments)
            .output()
            .unwrap()
    }

    fn path(&self, name: &str) -> PathBuf {
        self.directory.join(name)
    }
    fn replace_arg(&self, flag: &str, value: &str) -> Vec<String> {
        let mut args = self.arguments.clone();
        let index = args.iter().position(|s| s == flag).unwrap() + 1;
        args[index] = value.into();
        args
    }
    fn refused(&self, args: &[String]) {
        let output = self.execute(args);
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        assert_eq!(output.stderr, b"Warm-up evidence review refused\n");
    }
    fn check_match(&self, records: usize, version: u32) {
        let output = self.execute(&self.arguments);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.stderr.is_empty());
        let actual: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(actual["schema_version"], 1);
        assert_eq!(actual["kind"], "offline_source_pinned_warmup_review");
        assert_eq!(actual["replayed_observations"], records);
        assert_eq!(actual["instrument_count"], 2);
        assert_eq!(
            actual["checkpoint"],
            serde_json::to_value(self.selection.receipt()).unwrap()
        );
        assert_eq!(actual["checkpoint"]["identity"]["payload_version"], version);
        assert_eq!(actual["checkpoint_matches"], true);
        assert_eq!(
            actual["source_sha256"],
            self.selection.source_sha256().unwrap()
        );
        for (field, flag) in [
            ("selection_sha256", "--selection-sha256"),
            ("opening_sha256", "--opening-sha256"),
            ("instruments_sha256", "--instruments-sha256"),
            ("observations_sha256", "--observations-sha256"),
        ] {
            assert_eq!(
                actual[field],
                self.arguments[self.arguments.iter().position(|a| a == flag).unwrap() + 1]
            );
        }
        for flag in [
            "source_completeness_verified",
            "source_authenticity_verified",
            "actual_runtime_continuity_verified",
            "database_replayed",
            "startup_authorized",
            "execution_authorized",
        ] {
            assert_eq!(actual[flag], false);
        }
        assert!(
            !String::from_utf8_lossy(&output.stdout).contains(self.directory.to_str().unwrap())
        );
        assert_eq!(self.execute(&self.arguments).stdout, output.stdout);
    }
}

#[test]
fn operator_review_replays_actual_v1_and_v2_checkpoints_with_exact_independent_pins() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = runtime.enter();
    let instruments = instruments();
    let records = vec![
        record(2, dec!(100), "BTCUSDT"),
        record(3, dec!(200), "ETHUSDT"),
        record(4, dec!(105), "BTCUSDT"),
    ];
    let (selected, opening) = receipt(&records, &instruments, &script());
    let v1 = ReviewFixture::new(selected, opening, &instruments, &records, &script());
    v1.check_match(records.len(), 1);
    let (selected, opening) = global_receipt(&records, &instruments);
    let v2 = ReviewFixture::new(selected, opening, &instruments, &records, &global_script());
    v2.check_match(records.len(), 2);
    // The selected V2 state cannot be reconstructed with the V1 source.
    v2.refused(&v2.replace_arg("--script", script().to_str().unwrap()));
    // The selected V1 opening envelope cannot be substituted for V2.
    let args = v2.replace_arg("--opening", v1.path("opening.json").to_str().unwrap());
    v2.refused(&args);
}

#[test]
fn operator_review_refuses_mutation_missing_pins_and_wrong_instrument_contract() {
    use sha2::{Digest, Sha256};
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = runtime.enter();
    let instruments = instruments();
    let records = vec![
        record(2, dec!(100), "BTCUSDT"),
        record(3, dec!(200), "ETHUSDT"),
    ];
    let (selected, opening) = global_receipt(&records, &instruments);
    let fixture = ReviewFixture::new(selected, opening, &instruments, &records, &global_script());
    for flag in [
        "--selection-sha256",
        "--opening-sha256",
        "--instruments-sha256",
        "--observations-sha256",
    ] {
        fixture.refused(&fixture.replace_arg(flag, &"0".repeat(64)));
        fixture.refused(&fixture.replace_arg(flag, &"A".repeat(64)));
        let mut args = fixture.arguments.clone();
        let index = args.iter().position(|a| a == flag).unwrap();
        args.drain(index..=index + 1);
        fixture.refused(&args);
    }
    let mut args = fixture.arguments.clone();
    args.extend([
        "--script".into(),
        fixture.path("original.drift").to_str().unwrap().into(),
    ]);
    fixture.refused(&args);
    args = fixture.arguments.clone();
    args.extend(["--database".into(), "never-connect".into()]);
    fixture.refused(&args);

    let scope_path = fixture.path("scope.json");
    let original = std::fs::read(&scope_path).unwrap();
    let mut changed = instruments.clone();
    changed[0].tick_size = dec!(0.02);
    let bytes = apexes_live_trading::warmup_review::encode_instruments(&changed).unwrap();
    std::fs::write(&scope_path, &bytes).unwrap();
    fixture.refused(&fixture.replace_arg(
        "--instruments-sha256",
        &format!("{:x}", Sha256::digest(&bytes)),
    ));
    std::fs::write(&scope_path, &original).unwrap();
    let path = fixture.path("selection.json");
    let bytes = std::fs::read(&path).unwrap();
    let mut appended = bytes.clone();
    appended.push(b'\n');
    std::fs::write(&path, &appended).unwrap();
    fixture.refused(&fixture.replace_arg(
        "--selection-sha256",
        &format!("{:x}", Sha256::digest(&appended)),
    ));
    std::fs::write(&path, bytes).unwrap();

    let oversized = fixture.path("oversized.drift");
    std::fs::File::create(&oversized)
        .unwrap()
        .set_len(4 * 1024 * 1024 + 1)
        .unwrap();
    fixture.refused(&fixture.replace_arg("--script", oversized.to_str().unwrap()));
    let source = fixture.path("original.drift");
    let original = std::fs::read(&source).unwrap();
    let mut changed = original.clone();
    changed.push(b'\n');
    std::fs::write(&source, changed).unwrap();
    fixture.refused(&fixture.arguments);
    std::fs::write(&source, original).unwrap();
    let observations = fixture.path("observations.json");
    let original = std::fs::read(&observations).unwrap();
    let mut changed = original.clone();
    changed.push(b'\n');
    std::fs::write(&observations, changed).unwrap();
    fixture.refused(&fixture.arguments);
    std::fs::write(&observations, original).unwrap();
    #[cfg(unix)]
    {
        let alias = fixture.path("scope-link");
        std::os::unix::fs::symlink(&scope_path, &alias).unwrap();
        fixture.refused(&fixture.replace_arg("--instruments", alias.to_str().unwrap()));
    }
    fixture.check_match(records.len(), 2);
}

#[test]
fn operator_review_refuses_legacy_selection_even_when_exact_bytes_are_pinned() {
    use sha2::{Digest, Sha256};
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = runtime.enter();
    let instruments = instruments();
    let records = vec![
        record(2, dec!(100), "BTCUSDT"),
        record(3, dec!(200), "ETHUSDT"),
    ];
    let (selected, opening) = receipt(&records, &instruments, &script());
    let fixture = ReviewFixture::new(selected, opening, &instruments, &records, &script());
    let legacy = RecoverySelection::new(
        "b".repeat(64),
        fixture.selection.receipt().clone(),
        fixture.selection.initial_params(),
    )
    .unwrap();
    let path = fixture.path("legacy.json");
    legacy.write_new(&path).unwrap();
    let mut args = fixture.replace_arg("--selection", path.to_str().unwrap());
    let index = args.iter().position(|a| a == "--selection-sha256").unwrap() + 1;
    args[index] = format!("{:x}", Sha256::digest(std::fs::read(path).unwrap()));
    fixture.refused(&args);
}

#[test]
fn runtime_warmup_review_receipt_matches_v1_v2_and_refuses_mismatch_or_missing() {
    use apexes_core::registry::Registry;
    use apexes_live_trading::{
        IndependentLaunchPolicy, StrategyRecoveryError, StrategyStartup, WarmupReviewReceipt,
        warmup_review::{SelectedFile, SelectedWarmup, encode_instruments, review_selected_warmup},
    };
    use sha2::{Digest, Sha256};

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = runtime.enter();
    let instruments = instruments();
    let records = vec![
        record(2, dec!(100), "BTCUSDT"),
        record(3, dec!(200), "ETHUSDT"),
    ];
    let policy_sha256 = "e".repeat(64);
    let database = apexes_oms::ConnectedDatabaseIdentity::from_sha256("c".repeat(64)).unwrap();

    for (use_global, script_path) in [(false, script()), (true, global_script())] {
        let (base_selection, opening) = if use_global {
            global_receipt(&records, &instruments)
        } else {
            receipt(&records, &instruments, &script_path)
        };
        let source_sha256 = base_selection.source_sha256().unwrap().to_string();
        let selection = RecoverySelection::new_database_pinned(
            "b".repeat(64),
            base_selection.receipt().clone(),
            base_selection.initial_params(),
            source_sha256.clone(),
            policy_sha256.clone(),
            &database,
        )
        .unwrap();
        let fixture = ReviewFixture::new(
            selection.clone(),
            opening,
            &instruments,
            &records,
            &script_path,
        );
        let sha256_of = |name: &str| {
            format!(
                "{:x}",
                Sha256::digest(std::fs::read(fixture.path(name)).unwrap())
            )
        };
        let sel_path = fixture.path("selection.json");
        let open_path = fixture.path("opening.json");
        let inst_path = fixture.path("scope.json");
        let obs_path = fixture.path("observations.json");
        let orig_path = fixture.path("original.drift");
        let sel_sha = sha256_of("selection.json");
        let open_sha = sha256_of("opening.json");
        let inst_sha = sha256_of("scope.json");
        let obs_sha = sha256_of("observations.json");
        let review = review_selected_warmup(SelectedWarmup {
            recovery: SelectedFile {
                path: &sel_path,
                sha256: &sel_sha,
            },
            opening: SelectedFile {
                path: &open_path,
                sha256: &open_sha,
            },
            instruments: SelectedFile {
                path: &inst_path,
                sha256: &inst_sha,
            },
            observations: SelectedFile {
                path: &obs_path,
                sha256: &obs_sha,
            },
            script: &orig_path,
        })
        .unwrap();
        let review_path = fixture.path("warmup-review.json");
        let review_bytes = serde_json::to_vec(&review).unwrap();
        std::fs::write(&review_path, &review_bytes).unwrap();
        let review_sha = format!("{:x}", Sha256::digest(&review_bytes));
        let loaded = WarmupReviewReceipt::read(&review_path).unwrap();
        assert_eq!(loaded, review);
        assert_eq!(
            WarmupReviewReceipt::read_selected(&review_path, &review_sha).unwrap(),
            review
        );

        let build_strategy = || {
            if use_global {
                DriftScriptStrategy::from_file_with_verified_scoped_global_checkpoints(
                    &orig_path,
                    selection.initial_params(),
                    &instruments,
                    &source_sha256,
                )
                .unwrap()
            } else {
                DriftScriptStrategy::from_file_with_verified_scoped_checkpoints(
                    &orig_path,
                    selection.initial_params(),
                    &instruments,
                    &source_sha256,
                )
                .unwrap()
            }
        };

        let registry = Registry::new();
        registry
            .register::<IndependentLaunchPolicy, ()>(
                (),
                IndependentLaunchPolicy::new(policy_sha256.clone()).unwrap(),
            )
            .unwrap();

        // 1. Exact match succeeds pre-claim verification.
        let startup = StrategyStartup::RestoreWithWarmupReview {
            active: build_strategy(),
            candidate: build_strategy(),
            selection: Box::new(selection.clone()),
            warmup_review: Box::new(loaded.clone()),
        };
        startup
            .verify_pre_claim_inputs(&instruments, &registry)
            .unwrap();

        // 2. Scope mismatch (different order or subset of instruments) refuses.
        let mut reversed = instruments.clone();
        reversed.reverse();
        assert!(matches!(
            startup.verify_pre_claim_inputs(&reversed, &registry),
            Err(StrategyRecoveryError::WarmupReviewMismatch)
        ));
        assert!(matches!(
            startup.verify_pre_claim_inputs(&instruments[..1], &registry),
            Err(StrategyRecoveryError::WarmupReviewMismatch)
        ));

        // 3. Policy mismatch or missing policy refuses before claim.
        let empty_registry = Registry::new();
        assert!(matches!(
            startup.verify_pre_claim_inputs(&instruments, &empty_registry),
            Err(StrategyRecoveryError::LaunchPolicyMismatch)
        ));
        let wrong_policy_registry = Registry::new();
        wrong_policy_registry
            .register::<IndependentLaunchPolicy, ()>(
                (),
                IndependentLaunchPolicy::new("a".repeat(64)).unwrap(),
            )
            .unwrap();
        assert!(matches!(
            startup.verify_pre_claim_inputs(&instruments, &wrong_policy_registry),
            Err(StrategyRecoveryError::LaunchPolicyMismatch)
        ));
        let policy_unpinned = StrategyStartup::RestoreWithWarmupReview {
            active: build_strategy(),
            candidate: build_strategy(),
            selection: Box::new(base_selection.clone()),
            warmup_review: Box::new(loaded.clone()),
        };
        assert!(matches!(
            policy_unpinned.verify_pre_claim_inputs(&instruments, &registry),
            Err(StrategyRecoveryError::LaunchPolicyMismatch)
        ));

        // 4. Provenance mismatch (selection digest, source digest, or non-authority flags) refuses.
        let mut wrong_selection_review = loaded.clone();
        wrong_selection_review.selection_sha256 = "0".repeat(64);
        assert!(matches!(
            StrategyStartup::RestoreWithWarmupReview {
                active: build_strategy(),
                candidate: build_strategy(),
                selection: Box::new(selection.clone()),
                warmup_review: Box::new(wrong_selection_review),
            }
            .verify_pre_claim_inputs(&instruments, &registry),
            Err(StrategyRecoveryError::WarmupReviewMismatch)
        ));

        let mut authority_tampered = loaded.clone();
        authority_tampered.startup_authorized = true;
        assert!(matches!(
            StrategyStartup::RestoreWithWarmupReview {
                active: build_strategy(),
                candidate: build_strategy(),
                selection: Box::new(selection.clone()),
                warmup_review: Box::new(authority_tampered),
            }
            .verify_pre_claim_inputs(&instruments, &registry),
            Err(StrategyRecoveryError::WarmupReviewMismatch)
        ));

        // 5. Missing, non-canonical, or symlinked receipt files refuse.
        let missing_path = fixture.path("missing-warmup-review.json");
        assert!(WarmupReviewReceipt::read(&missing_path).is_err());
        let mut noncanonical = review_bytes.clone();
        noncanonical.push(b'\n');
        let noncanonical_path = fixture.path("noncanonical-warmup-review.json");
        std::fs::write(&noncanonical_path, noncanonical).unwrap();
        assert!(WarmupReviewReceipt::read(&noncanonical_path).is_err());
        let mut tampered_json: serde_json::Value = serde_json::from_slice(&review_bytes).unwrap();
        tampered_json["startup_authorized"] = serde_json::json!(true);
        let tampered_path = fixture.path("tampered-warmup-review.json");
        std::fs::write(&tampered_path, serde_json::to_vec(&tampered_json).unwrap()).unwrap();
        assert!(WarmupReviewReceipt::read(&tampered_path).is_err());
        #[cfg(unix)]
        {
            let link_path = fixture.path("warmup-review-link.json");
            std::os::unix::fs::symlink(&review_path, &link_path).unwrap();
            assert!(WarmupReviewReceipt::read(&link_path).is_err());
        }
        assert!(encode_instruments(&instruments).is_ok());
    }
}
