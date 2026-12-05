use apexes_backtest::{
    bar_trade_review::cross_interval::{
        CrossIntervalDifference, CrossIntervalReview, CrossIntervalScope, review_selected_intervals,
    },
    historical_dataset::{
        DatasetDefinition, DatasetManifest, DatasetStream, StreamKind, seal_observation_dataset,
    },
    source_coverage::{CollectionWindow, SequenceContract, SourceCoverage, StreamCoverage},
};
use apexes_core::{Bar, BarInterval, MarketEvent, Venue};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use sha2::{Digest, Sha256};
use std::process::Command;

fn at(seconds: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_767_225_600, 0).unwrap() + TimeDelta::seconds(seconds)
}

fn bar(start: i64, interval: BarInterval, values: [Decimal; 5]) -> MarketEvent {
    let duration = match interval {
        BarInterval::OneSecond => 1,
        BarInterval::OneMinute => 60,
        BarInterval::FiveMinutes => 300,
        BarInterval::FifteenMinutes => 900,
        BarInterval::OneHour => 3600,
        BarInterval::OneDay => 86400,
    };
    MarketEvent::Bar(Bar {
        venue: Venue::Binance,
        symbol: "BTCUSDT".into(),
        interval,
        open_time: at(start),
        close_time: at(start + duration),
        open: values[0],
        high: values[1],
        low: values[2],
        close: values[3],
        volume: values[4],
    })
}

fn scope() -> CrossIntervalScope {
    CrossIntervalScope {
        venue: Venue::Binance,
        symbol: "BTCUSDT".into(),
        fine: BarInterval::OneMinute,
        coarse: BarInterval::FiveMinutes,
    }
}

fn stream() -> DatasetStream {
    DatasetStream {
        venue: Venue::Binance,
        symbol: "BTCUSDT".into(),
        kind: StreamKind::Bar,
    }
}

fn fine(start: i64) -> Vec<MarketEvent> {
    (0..5)
        .map(|n| {
            let p = dec!(100) + Decimal::from(n);
            bar(
                start + n * 60,
                BarInterval::OneMinute,
                [p, p + dec!(2), p - dec!(1), p + dec!(1), dec!(0.1)],
            )
        })
        .collect()
}

fn coarse(start: i64) -> MarketEvent {
    bar(
        start,
        BarInterval::FiveMinutes,
        [dec!(100), dec!(106), dec!(99), dec!(105), dec!(0.5)],
    )
}

fn sort(events: &mut [MarketEvent]) {
    events.sort_by_key(|event| match event {
        MarketEvent::Bar(b) => b.close_time,
        _ => unreachable!(),
    });
}

fn fixture() -> Vec<MarketEvent> {
    let mut events = fine(0);
    events.push(coarse(0));
    sort(&mut events);
    events
}

fn seal(events: &[MarketEvent]) -> (DatasetManifest, SourceCoverage) {
    let manifest = seal_observation_dataset(
        DatasetDefinition {
            dataset_id: "cross-interval-fixture".into(),
            version: "v2".into(),
            source_id: "synthetic".into(),
            start_day: at(0).date_naive(),
            end_day_exclusive: at(86400).date_naive(),
            streams: vec![stream()],
        },
        events,
    )
    .unwrap();
    let streams = [BarInterval::OneMinute, BarInterval::FiveMinutes]
        .into_iter()
        .enumerate()
        .map(|(n, interval)| StreamCoverage {
            stream: stream(),
            bar_interval: Some(interval),
            sequence_contract: SequenceContract::Unavailable,
            windows: vec![CollectionWindow {
                receipt_id: format!("fixture-{n}"),
                start: at(0),
                end_exclusive: at(86400),
                complete: true,
                expected_count: events
                    .iter()
                    .filter(|e| matches!(e, MarketEvent::Bar(b) if b.interval == interval))
                    .count() as u64,
                sequence_range: None,
            }],
        })
        .collect();
    let coverage = SourceCoverage {
        schema_version: 2,
        dataset_id: manifest.definition.dataset_id.clone(),
        dataset_version: manifest.definition.version.clone(),
        source_id: manifest.definition.source_id.clone(),
        replay_sha256: manifest.replay_sha256.clone(),
        streams,
    };
    (manifest, coverage)
}

fn digest(raw: &[u8]) -> String {
    format!("{:x}", Sha256::digest(raw))
}

fn selected(
    m: &DatasetManifest,
    c: &SourceCoverage,
    events: &[MarketEvent],
    s: CrossIntervalScope,
) -> Result<CrossIntervalReview, String> {
    let raw = m.encode_selected_manifest().unwrap();
    let cov = serde_json::to_vec(c).unwrap();
    review_selected_intervals(
        &raw,
        &m.selected_manifest_sha256().unwrap(),
        events,
        &cov,
        &digest(&cov),
        s,
    )
}

fn review(events: &[MarketEvent]) -> Result<CrossIntervalReview, String> {
    let (m, c) = seal(events);
    selected(&m, &c, events, scope())
}

#[test]
fn complete_grid_exact_ohlcv_and_no_completeness_claim() {
    let r = review(&fixture()).unwrap();
    assert_eq!(r.fine_slots_per_coarse, 5);
    assert_eq!(r.counts.fine_bars, 5);
    assert_eq!(r.counts.coarse_bars, 1);
    assert_eq!(r.counts.matched, 1);
    assert_eq!(r.counts.observed_buckets, 1);
    assert!(r.all_observed_buckets_complete_and_agree);
    assert!(r.examples.is_empty());
    assert!(
        r.selected_manifest_verified
            && r.selected_coverage_verified
            && r.normalized_events_verified
            && r.collection_receipts_reconciled
    );
    assert!(
        !r.empty_unobserved_buckets_inferred
            && !r.upstream_completeness_verified
            && !r.independent_provenance_verified
            && !r.deployment_authorized
    );
}

#[test]
fn all_observed_bucket_categories_are_disjoint() {
    let mut events = fixture();
    let mut mismatch = fine(300);
    let MarketEvent::Bar(mut b) = coarse(300) else {
        unreachable!()
    };
    b.volume = dec!(0.6);
    mismatch.push(MarketEvent::Bar(b));
    events.extend(mismatch);
    events.extend(fine(600));
    events.push(coarse(900));
    events.extend(fine(1200).into_iter().take(2));
    events.push(coarse(1200));
    events.extend(fine(1500).into_iter().skip(2));
    sort(&mut events);
    let r = review(&events).unwrap();
    assert_eq!(r.counts.observed_buckets, 6);
    assert_eq!(r.counts.complete_fine_buckets, 3);
    assert_eq!(r.counts.partial_fine_buckets, 2);
    assert_eq!(r.counts.matched, 1);
    assert_eq!(r.counts.mismatched, 1);
    assert_eq!(r.counts.coarse_only, 1);
    assert_eq!(r.counts.complete_fine_only, 1);
    assert_eq!(r.counts.partial_fine_only, 1);
    assert_eq!(r.counts.partial_with_coarse, 1);
    assert!(!r.all_observed_buckets_complete_and_agree);
    assert_eq!(
        r.examples.iter().map(|x| &x.kind).collect::<Vec<_>>(),
        [
            &CrossIntervalDifference::Mismatch,
            &CrossIntervalDifference::CompleteFineOnly,
            &CrossIntervalDifference::CoarseOnly,
            &CrossIntervalDifference::PartialWithCoarse,
            &CrossIntervalDifference::PartialFineOnly,
        ]
    );
    assert_eq!(r.examples[0].differing_fields, ["volume"]);
    assert_eq!(
        r.examples[1].reconstructed_coarse.as_ref().unwrap().volume,
        dec!(0.5)
    );
    assert_eq!(r.examples[2].missing_fine_slots, 5);
    assert_eq!(r.examples[3].missing_fine_slots, 3);
    assert_eq!(r.examples[4].first_fine_open, Some(at(1620)));
    assert_eq!(r.examples[4].last_fine_open, Some(at(1740)));
    assert!(
        r.examples[2..]
            .iter()
            .all(|x| x.reconstructed_coarse.is_none() && x.differing_fields.is_empty())
    );
}

#[test]
fn missing_interior_fine_bar_cannot_be_counted_as_value_mismatch() {
    let mut events = fixture();
    events.remove(2);
    let r = review(&events).unwrap();
    assert_eq!(r.counts.partial_with_coarse, 1);
    assert_eq!(r.counts.mismatched, 0);
    assert_eq!(r.examples[0].missing_fine_slots, 1);
    assert!(r.examples[0].reconstructed_coarse.is_none());
}

#[test]
fn empty_receipt_scope_does_not_infer_unobserved_buckets() {
    let r = review(&[coarse(0)]).unwrap();
    assert_eq!(r.counts.coarse_only, 1);
    assert_eq!(r.counts.observed_buckets, 1);
    assert!(!r.all_observed_buckets_complete_and_agree);
}

#[test]
fn incorrect_grid_and_invalid_values_refused() {
    for case in 0..3 {
        let mut events = fixture();
        let MarketEvent::Bar(b) = &mut events[0] else {
            unreachable!()
        };
        match case {
            0 => {
                b.open_time += TimeDelta::seconds(1);
                b.close_time += TimeDelta::seconds(1);
            }
            1 => b.low = dec!(0),
            2 => b.volume = dec!(-1),
            _ => unreachable!(),
        }
        sort(&mut events);
        assert!(review(&events).is_err());
    }
}

#[test]
fn scope_and_receipt_mismatch_refused() {
    let events = fixture();
    let (m, mut c) = seal(&events);
    let mut s = scope();
    s.fine = s.coarse;
    assert!(selected(&m, &c, &events, s).is_err());
    c.streams.pop();
    assert!(selected(&m, &c, &events, scope()).is_err());
    let (_, mut c) = seal(&events);
    c.streams[0].windows[0].expected_count -= 1;
    assert!(selected(&m, &c, &events, scope()).is_err());
}

#[test]
fn selected_manifest_and_coverage_digest_and_replay_are_required() {
    let events = fixture();
    let (m, c) = seal(&events);
    let raw = m.encode_selected_manifest().unwrap();
    let cov = serde_json::to_vec(&c).unwrap();
    let zero = "0".repeat(64);
    assert!(review_selected_intervals(&raw, &zero, &events, &cov, &digest(&cov), scope()).is_err());
    assert!(
        review_selected_intervals(
            &raw,
            &m.selected_manifest_sha256().unwrap(),
            &events,
            &cov,
            &zero,
            scope()
        )
        .is_err()
    );
    assert!(selected(&m, &c, &events[1..], scope()).is_err());
}

#[test]
fn zero_volume_and_exact_decimal_capacity() {
    let mut events = fixture();
    for event in &mut events {
        let MarketEvent::Bar(b) = event else {
            unreachable!()
        };
        b.volume = Decimal::ZERO;
    }
    assert_eq!(review(&events).unwrap().counts.matched, 1);
    for event in &mut events {
        let MarketEvent::Bar(b) = event else {
            unreachable!()
        };
        if b.interval == BarInterval::OneMinute {
            b.volume = Decimal::MAX;
        }
    }
    assert!(review(&events).unwrap_err().contains("capacity"));
}

#[test]
fn example_budget_retains_full_counts() {
    let events: Vec<_> = (0..140).map(|n| coarse(n * 300)).collect();
    let r = review(&events).unwrap();
    assert_eq!(r.counts.coarse_only, 140);
    assert_eq!(r.examples.len(), 128);
    assert_eq!(r.omitted_examples, 12);
}

#[test]
fn cli_opt_in_returns_report_and_refuses_wrong_digest() {
    let events = fixture();
    let (m, c) = seal(&events);
    let root = std::env::temp_dir().join(format!("cross-bar-review-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root).unwrap();
    struct Cleanup(std::path::PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Cleanup(root.clone());
    let manifest = m.encode_selected_manifest().unwrap();
    let coverage = serde_json::to_vec(&c).unwrap();
    for (name, bytes) in [
        ("manifest", manifest.clone()),
        ("events", serde_json::to_vec(&events).unwrap()),
        ("coverage", coverage.clone()),
        ("scope", serde_json::to_vec(&scope()).unwrap()),
    ] {
        std::fs::write(root.join(name), bytes).unwrap();
    }
    let run = |sha: &str| {
        Command::new(env!("CARGO_BIN_EXE_review-bars"))
            .current_dir(&root)
            .args([
                "--cross-interval",
                "manifest",
                sha,
                "events",
                "coverage",
                &digest(&coverage),
                "scope",
            ])
            .output()
            .unwrap()
    };
    let output = run(&m.selected_manifest_sha256().unwrap());
    assert!(output.status.success(), "{:?}", output);
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["counts"]["matched"], 1);
    let refused = run(&"0".repeat(64));
    assert!(!refused.status.success());
    assert!(refused.stdout.is_empty());
}
