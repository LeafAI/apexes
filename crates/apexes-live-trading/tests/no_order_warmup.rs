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
