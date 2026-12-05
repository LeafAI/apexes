use apexes_backtest::{
    bar_trade_review::{
        BarTradeReview, BarTradeScope, Difference, MAX_EXAMPLES, review_selected_bars,
    },
    historical_dataset::{
        DatasetDefinition, DatasetManifest, DatasetStream, StreamKind, seal_observation_dataset,
    },
    source_coverage::{CollectionWindow, SequenceContract, SourceCoverage, StreamCoverage},
};
use apexes_core::{Bar, BarInterval, MarketEvent, TradeEvent, Venue};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use sha2::{Digest, Sha256};
use std::process::Command;

fn at(seconds: i64) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
        .unwrap()
        .to_utc()
        + TimeDelta::seconds(seconds)
}

fn scope() -> BarTradeScope {
    BarTradeScope {
        venue: Venue::Binance,
        symbol: "BTCUSDT".into(),
        interval: BarInterval::OneMinute,
    }
}

fn trade(seconds: i64, price: Decimal, quantity: Decimal, id: usize) -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        venue: Venue::Binance,
        symbol: "BTCUSDT".into(),
        price,
        quantity,
        side: None,
        trade_id: Some(id.to_string()),
        timestamp: at(seconds),
    })
}

fn bar(
    seconds: i64,
    open: Decimal,
    high: Decimal,
    low: Decimal,
    close: Decimal,
    volume: Decimal,
) -> MarketEvent {
    MarketEvent::Bar(Bar {
        venue: Venue::Binance,
        symbol: "BTCUSDT".into(),
        interval: BarInterval::OneMinute,
        open_time: at(seconds),
        close_time: at(seconds + 60),
        open,
        high,
        low,
        close,
        volume,
    })
}

fn stream(kind: StreamKind) -> DatasetStream {
    DatasetStream {
        venue: Venue::Binance,
        symbol: "BTCUSDT".into(),
        kind,
    }
}

fn fixture() -> Vec<MarketEvent> {
    vec![
        trade(1, dec!(100), dec!(0.1), 1),
        trade(1, dec!(102), dec!(0.2), 2), // same source time: retained order matters
        trade(59, dec!(99), dec!(0.3), 3),
        bar(0, dec!(100), dec!(102), dec!(99), dec!(99), dec!(0.6)),
        trade(60, dec!(103), dec!(1), 4), // exactly at close belongs to next interval
        bar(60, dec!(103), dec!(103), dec!(103), dec!(103), dec!(1)),
    ]
}

fn definition() -> DatasetDefinition {
    DatasetDefinition {
        dataset_id: "bar-fixture".into(),
        version: "v2".into(),
        source_id: "synthetic".into(),
        start_day: at(0).date_naive(),
        end_day_exclusive: at(86400).date_naive(),
        streams: vec![stream(StreamKind::Trade), stream(StreamKind::Bar)],
    }
}

fn coverage(manifest: &DatasetManifest, events: &[MarketEvent]) -> SourceCoverage {
    let mut streams = Vec::new();
    for (kind, interval, name) in [
        (StreamKind::Trade, None, "trades"),
        (StreamKind::Bar, Some(BarInterval::OneMinute), "minutes"),
    ] {
        let count = events
            .iter()
            .filter(|e| match (kind, e) {
                (StreamKind::Trade, MarketEvent::Trade(t)) => {
                    t.symbol == "BTCUSDT" && t.venue == Venue::Binance
                }
                (StreamKind::Bar, MarketEvent::Bar(b)) => {
                    b.symbol == "BTCUSDT"
                        && b.venue == Venue::Binance
                        && Some(b.interval) == interval
                }
                _ => false,
            })
            .count();
        streams.push(StreamCoverage {
            stream: stream(kind),
            bar_interval: interval,
            sequence_contract: SequenceContract::Unavailable,
            windows: vec![CollectionWindow {
                receipt_id: name.into(),
                start: at(0),
                end_exclusive: at(86400),
                complete: true,
                expected_count: count as u64,
                sequence_range: None,
            }],
        });
    }
    SourceCoverage {
        schema_version: 2,
        dataset_id: manifest.definition.dataset_id.clone(),
        dataset_version: manifest.definition.version.clone(),
        source_id: manifest.definition.source_id.clone(),
        replay_sha256: manifest.replay_sha256.clone(),
        streams,
    }
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn selected(
    manifest: &DatasetManifest,
    events: &[MarketEvent],
    coverage: &SourceCoverage,
    scope: BarTradeScope,
) -> Result<BarTradeReview, String> {
    let manifest_bytes = manifest.encode_selected_manifest().unwrap();
    let coverage_bytes = serde_json::to_vec(coverage).unwrap();
    review_selected_bars(
        &manifest_bytes,
        &manifest.selected_manifest_sha256().unwrap(),
        events,
        &coverage_bytes,
        &digest(&coverage_bytes),
        scope,
    )
}

fn review(events: &[MarketEvent]) -> Result<BarTradeReview, String> {
    let manifest = seal_observation_dataset(definition(), events).unwrap();
    selected(&manifest, events, &coverage(&manifest, events), scope())
}

#[test]
fn exact_ohlcv_and_half_open_boundary() {
    let report = review(&fixture()).unwrap();
    assert_eq!(report.counts.trades, 4);
    assert_eq!(report.counts.bars, 2);
    assert_eq!(report.counts.trade_buckets, 2);
    assert_eq!(report.counts.matched, 2);
    assert!(report.nonempty_observed_buckets_agree);
    assert!(report.examples.is_empty());
    assert!(
        report.selected_manifest_verified
            && report.selected_coverage_verified
            && report.normalized_events_verified
            && report.collection_receipts_reconciled
    );
    assert!(
        !report.raw_source_verified
            && !report.trade_eligibility_verified
            && !report.upstream_completeness_verified
            && !report.independent_provenance_verified
            && !report.deployment_authorized
    );
}

#[test]
fn retained_equal_time_tie_order_is_not_sorted_by_trade_id() {
    let mut events = fixture();
    events.swap(0, 1);
    let result = review(&events).unwrap();
    assert_eq!(result.counts.matched, 1);
    assert_eq!(result.counts.mismatched, 1);
    assert_eq!(result.examples[0].differing_fields, ["open"]);
    assert!(!result.nonempty_observed_buckets_agree);
}

#[test]
fn mismatched_values_and_one_sided_buckets_report_separately() {
    let events = vec![
        trade(1, dec!(100), dec!(2), 1),
        trade(2, dec!(102), dec!(3), 2),
        bar(0, dec!(101), dec!(103), dec!(98), dec!(101), dec!(4)),
        trade(60, dec!(110), dec!(1), 3),
        bar(
            120,
            dec!(100),
            dec!(100),
            dec!(100),
            dec!(100),
            Decimal::ZERO,
        ),
    ];
    let report = review(&events).unwrap();
    assert_eq!(report.counts.mismatched, 1);
    assert_eq!(report.counts.trades_without_bar, 1);
    assert_eq!(report.counts.bars_without_trades, 1);
    assert_eq!(
        report.examples.iter().map(|v| v.kind).collect::<Vec<_>>(),
        [
            Difference::Mismatch,
            Difference::TradesWithoutBar,
            Difference::BarWithoutTrades
        ]
    );
    assert_eq!(
        report.examples[0].differing_fields,
        ["open", "high", "low", "close", "volume"]
    );
    assert_eq!(
        report.examples[0].reconstructed.as_ref().unwrap().volume,
        dec!(5)
    );
    assert!(report.examples[1].recorded.is_none());
    assert!(report.examples[2].reconstructed.is_none());
    assert!(!report.nonempty_observed_buckets_agree);
}

#[test]
fn empty_receipts_are_not_vacuous_positive_agreement() {
    let report = review(&[]).unwrap();
    assert_eq!(report.counts.bars, 0);
    assert_eq!(report.counts.trades, 0);
    assert!(!report.nonempty_observed_buckets_agree);
    assert!(report.examples.is_empty());
}

#[test]
fn selected_bar_requires_exact_grid_and_valid_ohlcv() {
    for event in [
        bar(1, dec!(1), dec!(1), dec!(1), dec!(1), dec!(1)),
        bar(0, dec!(2), dec!(1), dec!(1), dec!(1), dec!(1)),
        bar(0, dec!(1), dec!(1), dec!(0), dec!(1), dec!(1)),
        bar(0, dec!(1), dec!(1), dec!(1), dec!(1), dec!(-1)),
    ] {
        assert!(review(&[event]).is_err());
    }
    let mut event = bar(0, dec!(1), dec!(1), dec!(1), dec!(1), dec!(1));
    let MarketEvent::Bar(b) = &mut event else {
        unreachable!()
    };
    b.open_time += TimeDelta::nanoseconds(1);
    b.close_time += TimeDelta::nanoseconds(1);
    assert!(review(&[event]).is_err());
}

#[test]
fn rejects_nonpositive_trades_and_inexact_volume_sum() {
    for event in [
        trade(1, Decimal::ZERO, dec!(1), 1),
        trade(1, dec!(1), Decimal::ZERO, 1),
        trade(1, dec!(1), dec!(-1), 1),
    ] {
        assert!(review(&[event]).is_err());
    }
    for quantity in [dec!(1), dec!(0.0000000000000000000000000001)] {
        assert!(
            review(&[
                trade(1, dec!(1), Decimal::MAX, 1),
                trade(2, dec!(1), quantity, 2)
            ])
            .is_err()
        );
    }
    // Trailing zeros in the exact sum are removed before conversion.
    let events = vec![
        trade(1, dec!(1), dec!(7922816251426433759354395033.4), 1),
        trade(2, dec!(1), dec!(0.6), 2),
        bar(
            0,
            dec!(1),
            dec!(1),
            dec!(1),
            dec!(1),
            dec!(7922816251426433759354395034),
        ),
    ];
    assert!(review(&events).unwrap().nonempty_observed_buckets_agree);
}

#[test]
fn independently_selected_manifest_and_coverage_are_required() {
    let events = fixture();
    let manifest = seal_observation_dataset(definition(), &events).unwrap();
    let coverage = coverage(&manifest, &events);
    let bytes = manifest.encode_selected_manifest().unwrap();
    let sha = manifest.selected_manifest_sha256().unwrap();
    let receipts = serde_json::to_vec(&coverage).unwrap();
    let receipt_sha = digest(&receipts);
    assert!(
        review_selected_bars(
            &bytes,
            &"0".repeat(64),
            &events,
            &receipts,
            &receipt_sha,
            scope()
        )
        .is_err()
    );
    assert!(
        review_selected_bars(&bytes, &sha, &events, &receipts, &"0".repeat(64), scope()).is_err()
    );
    let mut changed = events.clone();
    changed.swap(0, 1);
    assert!(
        review_selected_bars(&bytes, &sha, &changed, &receipts, &receipt_sha, scope()).is_err()
    );
    let mut altered = coverage.clone();
    altered.streams[0].windows[0].expected_count += 1;
    assert!(selected(&manifest, &events, &altered, scope()).is_err());
    altered = coverage.clone();
    altered.streams[0].windows[0].complete = false;
    assert!(selected(&manifest, &events, &altered, scope()).is_err());
    altered = coverage.clone();
    altered.schema_version = 1;
    assert!(selected(&manifest, &events, &altered, scope()).is_err());
    altered = coverage;
    altered.streams.pop();
    assert!(selected(&manifest, &events, &altered, scope()).is_err());
}

#[test]
fn another_interval_and_market_never_enter_selected_aggregate() {
    let mut events = fixture();
    let mut other = bar(0, dec!(123), dec!(123), dec!(123), dec!(123), dec!(7));
    let MarketEvent::Bar(b) = &mut other else {
        unreachable!()
    };
    b.interval = BarInterval::FiveMinutes;
    b.close_time = at(300);
    events.push(other);
    let mut extra = trade(300, dec!(500), dec!(20), 1);
    let MarketEvent::Trade(t) = &mut extra else {
        unreachable!()
    };
    t.symbol = "ETHUSDT".into();
    events.push(extra);
    let mut def = definition();
    def.streams.push(DatasetStream {
        venue: Venue::Binance,
        symbol: "ETHUSDT".into(),
        kind: StreamKind::Trade,
    });
    let manifest = seal_observation_dataset(def, &events).unwrap();
    let mut receipts = coverage(&manifest, &events);
    let mut extra_interval = receipts.streams[1].clone();
    extra_interval.bar_interval = Some(BarInterval::FiveMinutes);
    extra_interval.windows[0].receipt_id = "five".into();
    extra_interval.windows[0].expected_count = 1;
    receipts.streams.push(extra_interval);
    let mut extra_trade = receipts.streams[0].clone();
    extra_trade.stream.symbol = "ETHUSDT".into();
    extra_trade.windows[0].receipt_id = "eth".into();
    extra_trade.windows[0].expected_count = 1;
    receipts.streams.push(extra_trade);
    let result = selected(&manifest, &events, &receipts, scope()).unwrap();
    assert_eq!(result.counts.matched, 2);
    assert_eq!(result.counts.trades, 4);
    let mut absent = scope();
    absent.interval = BarInterval::OneSecond;
    assert!(selected(&manifest, &events, &receipts, absent).is_err());
}

#[test]
fn mismatch_examples_are_bounded_and_chronological() {
    let events: Vec<_> = (0..MAX_EXAMPLES + 5)
        .map(|i| trade(i as i64 * 60, dec!(1), dec!(1), i))
        .collect();
    let result = review(&events).unwrap();
    assert_eq!(result.counts.trades_without_bar, MAX_EXAMPLES + 5);
    assert_eq!(result.examples.len(), MAX_EXAMPLES);
    assert_eq!(result.omitted_examples, 5);
    assert_eq!(result.examples[0].open_time, at(0));
    assert_eq!(
        result.examples[MAX_EXAMPLES - 1].open_time,
        at((MAX_EXAMPLES - 1) as i64 * 60)
    );
}

#[test]
fn command_reports_diagnostics_and_redacts_refusal() {
    let root = std::env::temp_dir().join(format!("bar-review-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root).unwrap();
    struct Cleanup(std::path::PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Cleanup(root.clone());
    let events = fixture();
    let manifest = seal_observation_dataset(definition(), &events).unwrap();
    let receipts = serde_json::to_vec(&coverage(&manifest, &events)).unwrap();
    let manifest_sha = manifest.selected_manifest_sha256().unwrap();
    let receipt_sha = digest(&receipts);
    let m = root.join("private-manifest");
    let e = root.join("private-events");
    let c = root.join("private-coverage");
    let s = root.join("private-scope");
    std::fs::write(&m, manifest.encode_selected_manifest().unwrap()).unwrap();
    std::fs::write(&e, serde_json::to_vec(&events).unwrap()).unwrap();
    std::fs::write(&c, receipts).unwrap();
    std::fs::write(&s, serde_json::to_vec(&scope()).unwrap()).unwrap();
    let command = || {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_review-bars"));
        cmd.arg(&m)
            .arg(&manifest_sha)
            .arg(&e)
            .arg(&c)
            .arg(&receipt_sha)
            .arg(&s);
        cmd
    };
    let result = command().output().unwrap();
    assert!(result.status.success());
    let report: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(report["counts"]["matched"], 2);
    std::fs::write(&c, b"private-marker").unwrap();
    let result = command().output().unwrap();
    assert!(!result.status.success());
    assert!(result.stdout.is_empty());
    let error = String::from_utf8(result.stderr).unwrap();
    assert!(!error.contains("private-marker"));
    assert!(!error.contains("private-coverage"));
}
