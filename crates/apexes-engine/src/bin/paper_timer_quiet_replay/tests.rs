use super::*;
use apexes_core::{MarketEvent, TradeEvent};
use rust_decimal::Decimal;
use serde_json::{Value, json};

const SOURCE: &str = r#"
let apexes_timer_capacity = 2;
function on_timer_start(ctx) { return [{name:"first",after_ms:1000}]; }
function on_timer(observation,ctx) { return [{name:"next",after_ms:3000}]; }
function on_market_event(event,ctx) { return []; }
function on_timer_market(event,ctx) { return []; }
"#;

fn config() -> Value {
    json!({
        "version":1, "network":"testnet", "gateway_url":"ws://127.0.0.1:1234/market",
        "instruments":[{"symbol":"BTCUSDT","market_type":"Crypto","venue":"Binance",
            "asset_class":"Spot","base_currency":"BTC","quote_currency":"USDT",
            "tick_size":"0.01","lot_size":"0.0001","multiplier":"1"}],
        "initial_balances":{"USDT":"10000"}, "maker_bps":"1", "taker_bps":"2",
        "duration_secs":5, "max_event_age_secs":5
    })
}

fn select(f: &mut Fixture, cfg: &[u8], source: &[u8], replay: bool) {
    let config_path = f.dir.path().join("config.json");
    let source_path = f.dir.path().join("source.drift");
    fs::write(&config_path, cfg).unwrap();
    fs::write(&source_path, source).unwrap();
    let mut manifest = f.manifest();
    manifest.config_sha256 = digest(cfg);
    manifest.source_sha256 = digest(source);
    f.cli.config_sha256 = manifest.config_sha256.clone();
    f.cli.source_sha256 = manifest.source_sha256.clone();
    f.cli.config = Some(config_path);
    f.cli.source = Some(source_path);
    f.cli.qualify_quiet_replay = replay;
    f.replace_manifest(&manifest);
}

fn selected(replay: bool) -> Fixture {
    let mut f = Fixture::new();
    select(
        &mut f,
        &serde_json::to_vec(&config()).unwrap(),
        SOURCE.as_bytes(),
        replay,
    );
    f
}

fn capture(f: &Fixture) -> CapturedPendingTimers {
    let receipt: PendingTimerReceipt =
        serde_json::from_slice(&fs::read(f.dir.path().join("receipt.json")).unwrap()).unwrap();
    CapturedPendingTimers::decode_verified(
        &fs::read(f.dir.path().join("pending.json")).unwrap(),
        &receipt,
        &[(Venue::Binance, "BTCUSDT".into())],
    )
    .unwrap()
}

fn replace_capture(f: &mut Fixture, mut capture: CapturedPendingTimers) {
    let scope = [(Venue::Binance, "BTCUSDT".into())];
    let receipt = &capture.capture.receipt;
    capture.capture.receipt = TimerReceipt::build(
        receipt.started_at,
        receipt.capacity,
        &scope,
        &capture.capture.turns,
    )
    .unwrap();
    capture.receipt = PendingTimerReceipt::build(
        &capture.capture.receipt,
        &scope,
        &capture.capture.turns,
        &capture.pending,
    )
    .unwrap();
    let mut manifest = f.manifest();
    for (name, bytes) in [
        ("pending.json", capture.encode_durable(&scope).unwrap()),
        (
            "receipt.json",
            serde_json::to_vec(&capture.receipt).unwrap(),
        ),
    ] {
        fs::write(f.dir.path().join(name), &bytes).unwrap();
        manifest.files.insert(name.into(), digest(&bytes));
    }
    manifest.receipt_sha256 = capture.receipt.sha256;
    f.cli.receipt_sha256 = manifest.files["receipt.json"].clone();
    f.replace_manifest(&manifest);
}

#[test]
fn structural_review_does_not_claim_input_or_replay_verification() {
    let report = review(Fixture::new().cli).unwrap();
    assert!(!report.selected_input_bytes_verified);
    assert!(!report.quiet_timer_replay_verified);
}

#[test]
fn independently_selected_inputs_can_be_verified_without_executing_source() {
    let mut f = Fixture::new();
    select(
        &mut f,
        &serde_json::to_vec(&config()).unwrap(),
        b"not valid Drift source",
        false,
    );
    let report = review(f.cli).unwrap();
    assert!(report.selected_input_bytes_verified);
    assert!(!report.quiet_timer_replay_verified);
}

#[test]
fn quiet_replay_regenerates_pending_ids_deadlines_and_watermark() {
    let report = review(selected(true).cli).unwrap();
    assert!(report.selected_input_bytes_verified);
    assert!(report.quiet_timer_replay_verified);
    assert_eq!(report.observations, 1);
    assert!(!report.recovery_authorized);
    assert!(!report.real_execution);
    assert!(!report.upstream_coverage_attested);
    assert!(!report.external_custody_attested);
}

#[test]
fn quiet_replay_can_be_combined_with_exact_archive_review() {
    let mut f = selected(true);
    f.archive();
    let report = review(f.cli).unwrap();
    assert!(report.archive_bytes_match);
    assert!(report.quiet_timer_replay_verified);
    assert!(!report.external_custody_attested);
}

#[test]
fn source_and_config_path_selection_must_be_complete() {
    for mode in 0..3 {
        let mut f = selected(true);
        match mode {
            0 => f.cli.config = None,
            1 => f.cli.source = None,
            _ => {
                f.cli.config = None;
                f.cli.source = None;
            }
        }
        assert!(review(f.cli).is_err());
    }
}

#[test]
fn changed_or_missing_original_input_is_refused() {
    for source in [true, false] {
        let f = selected(false);
        let path = if source {
            f.cli.source.as_ref().unwrap()
        } else {
            f.cli.config.as_ref().unwrap()
        };
        fs::write(path, b"changed").unwrap();
        assert!(review(f.cli).is_err());
        let f = selected(true);
        let path = if source {
            f.cli.source.as_ref().unwrap()
        } else {
            f.cli.config.as_ref().unwrap()
        };
        fs::remove_file(path).unwrap();
        assert!(review(f.cli).is_err());
    }
}

#[test]
fn repinned_wrong_scope_refuses_even_without_replay() {
    let mut cfg = config();
    cfg["instruments"][0]["symbol"] = json!("ETHUSDT");
    cfg["instruments"][0]["base_currency"] = json!("ETH");
    let mut f = Fixture::new();
    select(
        &mut f,
        &serde_json::to_vec(&cfg).unwrap(),
        SOURCE.as_bytes(),
        false,
    );
    assert!(
        review(f.cli)
            .unwrap_err()
            .to_string()
            .contains("retained scope")
    );
}

#[test]
fn shared_producer_validation_refuses_repinned_unsupported_configs() {
    for (field, value) in [
        ("network", json!("mainnet")),
        ("gateway_url", json!("ws://example.com:1234/market")),
        ("duration_secs", json!(0)),
        ("max_event_age_secs", json!(301)),
        ("initial_balances", json!({})),
        ("maker_bps", json!("-1")),
        ("version", json!(2)),
        ("extra", json!(true)),
    ] {
        let mut cfg = config();
        cfg[field] = value;
        let mut f = Fixture::new();
        select(
            &mut f,
            &serde_json::to_vec(&cfg).unwrap(),
            SOURCE.as_bytes(),
            false,
        );
        assert!(review(f.cli).is_err(), "{field}");
    }
}

#[test]
fn oversized_and_non_utf8_sources_are_refused_before_replay() {
    for bytes in [vec![b'x'; 1024 * 1024 + 1], vec![0xff, 0xfe]] {
        let mut f = Fixture::new();
        select(
            &mut f,
            &serde_json::to_vec(&config()).unwrap(),
            &bytes,
            false,
        );
        assert!(review(f.cli).is_err());
    }
}

#[test]
fn invalid_or_timer_disabled_source_cannot_claim_replay() {
    for source in [
        "invalid source",
        "function on_market_event(event,ctx) { return []; }",
    ] {
        let mut f = Fixture::new();
        select(
            &mut f,
            &serde_json::to_vec(&config()).unwrap(),
            source.as_bytes(),
            true,
        );
        assert!(review(f.cli).is_err());
    }
}

#[test]
fn even_repinned_valid_source_with_wrong_capacity_or_timer_due_batch_refuses() {
    for source in [
        SOURCE.replace("capacity = 2", "capacity = 3"),
        SOURCE.replace("after_ms:1000", "after_ms:2000"),
        SOURCE.replace("after_ms:3000", "after_ms:4000"),
    ] {
        let mut f = Fixture::new();
        select(
            &mut f,
            &serde_json::to_vec(&config()).unwrap(),
            source.as_bytes(),
            true,
        );
        assert!(review(f.cli).is_err());
    }
}

#[test]
fn repinned_structurally_valid_but_wrong_pending_state_refuses_replay() {
    let mut f = selected(true);
    let mut captured = capture(&f);
    captured.pending.pending[0].deadline = DateTime::from_timestamp(6, 0).unwrap();
    replace_capture(&mut f, captured);
    assert!(review(f.cli).is_err());
}

#[test]
fn mixed_market_capture_is_not_replayed_with_a_synthetic_context() {
    for qualify in [false, true] {
        let mut f = selected(qualify);
        let mut captured = capture(&f);
        captured.capture.turns[0].market = Some(MarketEvent::Trade(TradeEvent {
            venue: Venue::Binance,
            symbol: "BTCUSDT".into(),
            timestamp: DateTime::from_timestamp(1, 0).unwrap(),
            price: Decimal::ONE,
            quantity: Decimal::ONE,
            side: None,
            trade_id: None,
        }));
        replace_capture(&mut f, captured);
        let report = review(f.cli);
        if qualify {
            assert!(
                report
                    .unwrap_err()
                    .to_string()
                    .contains("market-free transcript")
            );
        } else {
            let report = report.unwrap();
            assert!(report.selected_input_bytes_verified);
            assert!(!report.quiet_timer_replay_verified);
        }
    }
}

#[test]
fn explicit_replay_cli_requires_both_original_files() {
    let base = [
        "review",
        "--capture-dir",
        "/tmp/capture",
        "--manifest-sha256",
        "a",
        "--config-sha256",
        "b",
        "--source-sha256",
        "c",
        "--scope-sha256",
        "d",
        "--receipt-sha256",
        "e",
    ];
    assert!(Cli::try_parse_from(base).is_ok());
    let args = |tail: &[&str]| {
        base.iter()
            .copied()
            .chain(tail.iter().copied())
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    assert!(Cli::try_parse_from(args(&["--qualify-quiet-replay"])).is_err());
    assert!(Cli::try_parse_from(args(&["--config", "cfg"])).is_err());
    assert!(Cli::try_parse_from(args(&["--source", "src"])).is_err());
    assert!(
        Cli::try_parse_from(args(&[
            "--config",
            "cfg",
            "--source",
            "src",
            "--qualify-quiet-replay"
        ]))
        .is_ok()
    );
}
