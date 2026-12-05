//! Fixed UTC-grid cross-interval consistency, not source attestation.
use super::{
    MAX_BUCKETS, MAX_COVERAGE_BYTES, MAX_EVENTS, MAX_EXAMPLES, Ohlcv, exact_sum, fields, seconds,
};
use crate::{
    historical_dataset::{DatasetManifest, OBSERVATION_SCHEMA, StreamKind},
    source_coverage::SourceCoverage,
};
use apexes_core::{Bar, BarInterval, MarketEvent, Venue};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CrossIntervalScope {
    pub venue: Venue,
    pub symbol: String,
    pub fine: BarInterval,
    pub coarse: BarInterval,
}

#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct CrossIntervalCounts {
    pub fine_bars: usize,
    pub coarse_bars: usize,
    pub observed_buckets: usize,
    pub complete_fine_buckets: usize,
    pub partial_fine_buckets: usize,
    pub coarse_only: usize,
    pub complete_fine_only: usize,
    pub partial_fine_only: usize,
    pub partial_with_coarse: usize,
    pub matched: usize,
    pub mismatched: usize,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CrossIntervalDifference {
    CoarseOnly,
    CompleteFineOnly,
    PartialFineOnly,
    PartialWithCoarse,
    Mismatch,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct CrossIntervalExample {
    pub open_time: DateTime<Utc>,
    pub kind: CrossIntervalDifference,
    pub fine_bars: usize,
    pub missing_fine_slots: usize,
    pub first_fine_open: Option<DateTime<Utc>>,
    pub last_fine_open: Option<DateTime<Utc>>,
    pub recorded_coarse: Option<Ohlcv>,
    /// Only present for a complete fine interval grid.
    pub reconstructed_coarse: Option<Ohlcv>,
    pub differing_fields: Vec<&'static str>,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct CrossIntervalReview {
    pub schema_version: u32,
    pub kind: &'static str,
    pub selected_manifest_sha256: String,
    pub selected_coverage_sha256: String,
    pub replay_sha256: String,
    pub scope: CrossIntervalScope,
    pub fine_slots_per_coarse: usize,
    pub counts: CrossIntervalCounts,
    pub examples: Vec<CrossIntervalExample>,
    pub omitted_examples: usize,
    pub all_observed_buckets_complete_and_agree: bool,
    pub selected_manifest_verified: bool,
    pub selected_coverage_verified: bool,
    pub normalized_events_verified: bool,
    pub collection_receipts_reconciled: bool,
    pub empty_unobserved_buckets_inferred: bool,
    pub upstream_completeness_verified: bool,
    pub independent_provenance_verified: bool,
    pub deployment_authorized: bool,
}

#[derive(Default)]
struct Bucket<'a> {
    fine: BTreeMap<i64, &'a Bar>,
    coarse: Option<Ohlcv>,
}

fn validate_bar(bar: &Bar, step: i64) -> Result<(), String> {
    if bar.open_time.timestamp_subsec_nanos() != 0
        || bar.close_time.timestamp_subsec_nanos() != 0
        || bar.open_time.timestamp().rem_euclid(step) != 0
        || bar.open_time.timestamp().checked_add(step) != Some(bar.close_time.timestamp())
        || !Ohlcv::from(bar).valid()
    {
        return Err("invalid selected UTC-grid bar".into());
    }
    Ok(())
}

fn reconstruct(fine: &BTreeMap<i64, &Bar>) -> Result<Ohlcv, String> {
    let mut rows = fine.values();
    let first = rows.next().ok_or("empty constituent bars")?;
    let mut result = Ohlcv::from(*first);
    for bar in rows {
        result.high = result.high.max(bar.high);
        result.low = result.low.min(bar.low);
        result.close = bar.close;
        result.volume = exact_sum(result.volume, bar.volume)?;
    }
    Ok(result)
}

fn aggregate<'a>(
    events: &'a [MarketEvent],
    scope: &CrossIntervalScope,
    fine_step: i64,
    coarse_step: i64,
) -> Result<BTreeMap<i64, Bucket<'a>>, String> {
    let mut buckets: BTreeMap<i64, Bucket<'a>> = BTreeMap::new();
    for event in events {
        let MarketEvent::Bar(bar) = event else {
            continue;
        };
        if bar.venue != scope.venue || bar.symbol != scope.symbol {
            continue;
        }
        let fine = bar.interval == scope.fine;
        if !fine && bar.interval != scope.coarse {
            continue;
        }
        validate_bar(bar, if fine { fine_step } else { coarse_step })?;
        let time = bar.open_time.timestamp();
        let key = time.div_euclid(coarse_step) * coarse_step;
        if buckets.len() >= MAX_BUCKETS && !buckets.contains_key(&key) {
            return Err("cross-interval bucket budget exceeded".into());
        }
        let bucket = buckets.entry(key).or_default();
        if fine {
            if bucket.fine.insert(time, bar).is_some() {
                return Err("duplicate fine bar".into());
            }
        } else if bucket.coarse.replace(Ohlcv::from(bar)).is_some() {
            return Err("duplicate coarse bar".into());
        }
    }
    Ok(buckets)
}

pub fn review_selected_intervals(
    manifest_bytes: &[u8],
    manifest_sha: &str,
    events: &[MarketEvent],
    coverage_bytes: &[u8],
    coverage_sha: &str,
    scope: CrossIntervalScope,
) -> Result<CrossIntervalReview, String> {
    let fine_step = seconds(scope.fine);
    let coarse_step = seconds(scope.coarse);
    if events.len() > MAX_EVENTS
        || coverage_bytes.is_empty()
        || coverage_bytes.len() > MAX_COVERAGE_BYTES
        || scope.symbol.is_empty()
        || scope.symbol.len() > 128
        || scope.symbol.trim() != scope.symbol
        || fine_step >= coarse_step
        || coarse_step % fine_step != 0
    {
        return Err("cross-interval review scope or bounds refused".into());
    }
    let slots = (coarse_step / fine_step) as usize;
    let manifest = DatasetManifest::decode_selected_manifest(manifest_bytes, manifest_sha)?;
    if manifest.schema_version != OBSERVATION_SCHEMA {
        return Err("observation-ordered manifest required".into());
    }
    if format!("{:x}", Sha256::digest(coverage_bytes)) != coverage_sha {
        return Err("selected coverage digest mismatch".into());
    }
    let coverage: SourceCoverage =
        serde_json::from_slice(coverage_bytes).map_err(|_| "invalid selected coverage JSON")?;
    if coverage.schema_version != 2 {
        return Err("interval-specific source coverage required".into());
    }
    for interval in [scope.fine, scope.coarse] {
        if !coverage.streams.iter().any(|s| {
            s.stream.venue == scope.venue
                && s.stream.symbol == scope.symbol
                && s.stream.kind == StreamKind::Bar
                && s.bar_interval == Some(interval)
        }) {
            return Err("both selected bar receipt scopes required".into());
        }
    }
    coverage.verify(&manifest, events)?;
    let mut counts = CrossIntervalCounts::default();
    let mut examples = Vec::new();
    let mut omitted_examples = 0;
    for (time, bucket) in aggregate(events, &scope, fine_step, coarse_step)? {
        let n = bucket.fine.len();
        if n > slots {
            return Err("too many constituent bars".into());
        }
        counts.observed_buckets += 1;
        counts.fine_bars += n;
        counts.coarse_bars += usize::from(bucket.coarse.is_some());
        let complete = n == slots;
        counts.complete_fine_buckets += usize::from(complete);
        counts.partial_fine_buckets += usize::from(n > 0 && !complete);
        let rebuilt = if complete {
            Some(reconstruct(&bucket.fine)?)
        } else {
            None
        };
        let mut differing_fields = Vec::new();
        let kind = match (&bucket.coarse, &rebuilt, n) {
            (Some(a), Some(b), _) => {
                differing_fields = fields(a, b);
                if differing_fields.is_empty() {
                    counts.matched += 1;
                    continue;
                }
                counts.mismatched += 1;
                CrossIntervalDifference::Mismatch
            }
            (None, Some(_), _) => {
                counts.complete_fine_only += 1;
                CrossIntervalDifference::CompleteFineOnly
            }
            (Some(_), None, 0) => {
                counts.coarse_only += 1;
                CrossIntervalDifference::CoarseOnly
            }
            (Some(_), None, _) => {
                counts.partial_with_coarse += 1;
                CrossIntervalDifference::PartialWithCoarse
            }
            (None, None, _) if n > 0 => {
                counts.partial_fine_only += 1;
                CrossIntervalDifference::PartialFineOnly
            }
            _ => return Err("empty observed cross-interval bucket".into()),
        };
        if examples.len() == MAX_EXAMPLES {
            omitted_examples += 1;
            continue;
        }
        examples.push(CrossIntervalExample {
            open_time: DateTime::from_timestamp(time, 0).ok_or("invalid bucket time")?,
            kind,
            fine_bars: n,
            missing_fine_slots: slots - n,
            first_fine_open: bucket.fine.first_key_value().map(|(_, bar)| bar.open_time),
            last_fine_open: bucket.fine.last_key_value().map(|(_, bar)| bar.open_time),
            recorded_coarse: bucket.coarse,
            reconstructed_coarse: rebuilt,
            differing_fields,
        });
    }
    let agree = counts.matched > 0 && counts.matched == counts.observed_buckets;
    Ok(CrossIntervalReview {
        schema_version: 1,
        kind: "selected_cross_interval_bar_review",
        selected_manifest_sha256: manifest_sha.into(),
        selected_coverage_sha256: coverage_sha.into(),
        replay_sha256: manifest.replay_sha256,
        scope,
        fine_slots_per_coarse: slots,
        counts,
        examples,
        omitted_examples,
        all_observed_buckets_complete_and_agree: agree,
        selected_manifest_verified: true,
        selected_coverage_verified: true,
        normalized_events_verified: true,
        collection_receipts_reconciled: true,
        empty_unobserved_buckets_inferred: false,
        upstream_completeness_verified: false,
        independent_provenance_verified: false,
        deployment_authorized: false,
    })
}
