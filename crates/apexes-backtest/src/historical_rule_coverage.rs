//! Offline coverage of a sealed Spot observation export against an explicitly
//! selected partition of independently pinned historical rule archives.
//! This verifies supplied inputs, not venue provenance or replay execution.
use crate::{
    historical_dataset::{DatasetManifest, OBSERVATION_SCHEMA},
    historical_rule_evidence::HistoricalRuleSelection,
    historical_rule_source::VerifiedHistoricalRuleArchive,
    market_data_source::observation_timestamp,
};
use apexes_core::{Instrument, MarketEvent};
use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;

pub const MAX_SLICES: usize = 32;
pub const MAX_EVENTS: usize = 1_000_000;
pub const MAX_EVENT_BYTES: usize = 128 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoverageSlicePin {
    pub rule_sha256: String,
    pub declaration_sha256: String,
    pub response_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuleCoverageSelection {
    pub schema_version: u32,
    pub symbol: String,
    pub base_currency: String,
    pub quote_currency: String,
    pub manifest_sha256: String,
    pub events_sha256: String,
    pub from: DateTime<Utc>,
    pub until_exclusive: DateTime<Utc>,
    pub slices: Vec<CoverageSlicePin>,
}

fn digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl RuleCoverageSelection {
    pub fn validate(&self) -> Result<(), String> {
        let asset = |s: &str| {
            !s.is_empty()
                && s.len() <= 32
                && s.bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        };
        if self.schema_version != 1
            || !asset(&self.base_currency)
            || !asset(&self.quote_currency)
            || self.base_currency == self.quote_currency
            || self.symbol != format!("{}{}", self.base_currency, self.quote_currency)
            || self.from >= self.until_exclusive
            || !digest(&self.manifest_sha256)
            || !digest(&self.events_sha256)
            || self.slices.is_empty()
            || self.slices.len() > MAX_SLICES
        {
            return Err("invalid historical coverage selection".into());
        }
        let mut rules = HashSet::new();
        if self.slices.iter().any(|p| {
            !digest(&p.rule_sha256)
                || !digest(&p.declaration_sha256)
                || !digest(&p.response_sha256)
                || !rules.insert(&p.rule_sha256)
        }) {
            return Err("invalid or duplicate coverage slice pin".into());
        }
        Ok(())
    }

    fn matches_instrument(&self, instrument: &Instrument) -> bool {
        instrument.symbol == self.symbol
            && instrument.base_currency.as_deref() == Some(self.base_currency.as_str())
            && instrument.quote_currency.as_deref() == Some(self.quote_currency.as_str())
    }
}

pub struct CoverageSlice<'a> {
    pub selection: &'a HistoricalRuleSelection,
    pub archive: &'a VerifiedHistoricalRuleArchive,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SliceCoverage {
    pub rule_sha256: String,
    pub declaration_sha256: String,
    pub response_sha256: String,
    pub from: DateTime<Utc>,
    pub until_exclusive: DateTime<Utc>,
    pub event_count: usize,
    pub first_observation_at: DateTime<Utc>,
    pub last_observation_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuleCoverageReport {
    pub schema_version: u32,
    pub kind: String,
    pub symbol: String,
    pub base_currency: String,
    pub quote_currency: String,
    pub manifest_sha256: String,
    pub events_sha256: String,
    pub replay_sha256: String,
    pub from: DateTime<Utc>,
    pub until_exclusive: DateTime<Utc>,
    pub event_count: usize,
    pub empty_dataset_partitions: usize,
    pub slices: Vec<SliceCoverage>,
    pub selected_dataset_integrity_verified: bool,
    pub selected_archive_rule_comparisons_verified: bool,
    pub declared_interval_partition_verified: bool,
    pub selected_observation_rule_coverage_verified: bool,
    pub upstream_completeness_verified: bool,
    pub archive_origin_authenticated: bool,
    pub effective_interval_continuity_authenticated: bool,
    pub execution_recomputed: bool,
    pub feature_closure_authorized: bool,
    pub trading_authorization: bool,
}

/// Pin the original serialized event bytes before decoding and verify their
/// ordered native manifest.
/// Every slice must contain at least one observation. No inferred coverage
/// of an empty interval, or of events missing from the sealed export.
pub fn verify_rule_coverage(
    selected: &RuleCoverageSelection,
    manifest: &DatasetManifest,
    raw_events: &[u8],
    archives: &[CoverageSlice<'_>],
) -> Result<RuleCoverageReport, String> {
    selected.validate()?;
    if raw_events.is_empty()
        || raw_events.len() > MAX_EVENT_BYTES
        || format!("{:x}", Sha256::digest(raw_events)) != selected.events_sha256
    {
        return Err("selected event bytes digest or capacity mismatch".into());
    }
    let events: Vec<MarketEvent> =
        serde_json::from_slice(raw_events).map_err(|_| "invalid selected event JSON")?;
    if manifest.schema_version != OBSERVATION_SCHEMA
        || manifest.selected_manifest_sha256()? != selected.manifest_sha256
        || events.is_empty()
        || events.len() > MAX_EVENTS
        || archives.len() != selected.slices.len()
    {
        return Err("wrong selected observation manifest or coverage capacity".into());
    }
    // The declared dataset day inventory must be the minimal UTC-day
    // envelope of the selected interval, not an unrelated larger export.
    let end_day = selected
        .until_exclusive
        .checked_sub_signed(TimeDelta::nanoseconds(1))
        .and_then(|at| at.date_naive().succ_opt())
        .ok_or("selected interval cannot be represented as dataset days")?;
    let range = selected.from.date_naive()..end_day;
    let dataset = manifest.verify(&events)?;
    let mut cursor = selected.from;
    let mut offset = 0;
    let mut reports = Vec::with_capacity(archives.len());
    for (slice, pin) in archives.iter().zip(&selected.slices) {
        let selection = slice.selection;
        let archive = slice.archive.review();
        let scope = selection
            .evidence
            .instrument_scope
            .as_ref()
            .ok_or("historical V2 instrument scope required")?;
        // Explicitly restrict this qualifier to one selected pair; do not
        // silently cover an archive or export containing a second instrument.
        if scope.len() != 1
            || !selected.matches_instrument(&scope[0])
            || !slice.archive.matches_selection(selection)
            || selection.expected_sha256 != pin.rule_sha256
            || archive.historical_rule_sha256 != pin.rule_sha256
            || archive.archive_declaration_sha256 != pin.declaration_sha256
            || archive.response_sha256 != pin.response_sha256
            || !archive.selected_modeled_rules_match
            || archive.declared_effective_from != cursor
            || archive.declared_effective_until_exclusive > selected.until_exclusive
            || archive.declared_effective_until_exclusive <= cursor
        {
            return Err("archive pin, scope or declared interval mismatch".into());
        }
        manifest.verify_scope(scope, &range)?;
        let stop = archive.declared_effective_until_exclusive;
        // The native observation manifest has already checked causal
        // order. Partition in place without sorting or duplicating events.
        let begin = offset;
        while offset < events.len() && observation_timestamp(&events[offset]) < stop {
            let event = &events[offset];
            if observation_timestamp(event) < cursor {
                return Err("observation precedes selected rule interval".into());
            }
            // A bar spanning a rule change is not a single-regime
            // historical observation, even if its close is in the slice.
            if let MarketEvent::Bar(bar) = event
                && bar.open_time < cursor
            {
                return Err("bar crosses historical rule boundary".into());
            }
            offset += 1;
        }
        let batch = &events[begin..offset];
        selection.verify(scope, &selection.evidence.execution, batch)?;
        let first = batch.first().ok_or("empty historical rule slice")?;
        let last = batch.last().ok_or("empty historical rule slice")?;
        reports.push(SliceCoverage {
            rule_sha256: pin.rule_sha256.clone(),
            declaration_sha256: pin.declaration_sha256.clone(),
            response_sha256: pin.response_sha256.clone(),
            from: cursor,
            until_exclusive: stop,
            event_count: batch.len(),
            first_observation_at: observation_timestamp(first),
            last_observation_at: observation_timestamp(last),
        });
        cursor = stop;
    }
    if cursor != selected.until_exclusive || offset != events.len() {
        return Err("uncovered observations or declared interval".into());
    }
    Ok(RuleCoverageReport {
        schema_version: 1,
        kind: "selected_spot_rule_observation_coverage".into(),
        symbol: selected.symbol.clone(),
        base_currency: selected.base_currency.clone(),
        quote_currency: selected.quote_currency.clone(),
        manifest_sha256: selected.manifest_sha256.clone(),
        events_sha256: selected.events_sha256.clone(),
        replay_sha256: manifest.replay_sha256.clone(),
        from: selected.from,
        until_exclusive: selected.until_exclusive,
        event_count: events.len(),
        empty_dataset_partitions: dataset.empty_partitions,
        slices: reports,
        selected_dataset_integrity_verified: true,
        selected_archive_rule_comparisons_verified: true,
        declared_interval_partition_verified: true,
        selected_observation_rule_coverage_verified: true,
        upstream_completeness_verified: false,
        archive_origin_authenticated: false,
        effective_interval_continuity_authenticated: false,
        execution_recomputed: false,
        feature_closure_authorized: false,
        trading_authorization: false,
    })
}

#[cfg(test)]
mod tests;
