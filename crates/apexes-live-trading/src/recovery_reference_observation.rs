//! Independently selected supplied reference records, not source provenance.
use crate::{
    OpeningHistoryAgreementReceiptSelection, OpeningHistoryOverlapReceiptSelection,
    SeededFirstEquitySelection, SeededRiskSequenceReceiptSelection, SeededRiskSequenceRun,
    SeededRiskSuccessorReceiptSelection, SeededRiskSuccessorRun, StrategyRecoveryError,
    SuccessorContinuityError, SuccessorInspectionError,
    recovery_collection_receipt::digest,
    requalify_opening_history_sequence_agreement_receipt,
    requalify_opening_history_successor_agreement_receipt,
    strategy_recovery::{digest_valid, read_bounded_receipt_file, write_receipt_file},
};
use apexes_backtest::observation_receipt::{
    CapturedObservations, CompletedObservation, ObservationClock, ObservationReceipt,
};
use apexes_core::{Instrument, Venue};
use apexes_oms::CoherentCheckpointReceipt;
use apexes_strategy::{Strategy, checkpoint::StateCursor};
use serde::{Deserialize, Serialize};
use std::path::Path;

const DOMAIN: &[u8] = b"apexes-reference-observation-v1:";
const MAX_BYTES: usize = 64 * 1024;
type Scope = Vec<(Venue, String)>;

fn canonical_scope(mut scope: Scope) -> Scope {
    scope.sort_by(|a, b| {
        format!("{:?}", a.0)
            .cmp(&format!("{:?}", b.0))
            .then_with(|| a.1.cmp(&b.1))
    });
    scope
}
fn valid_scope_members(scope: &[(Venue, String)]) -> bool {
    !scope.is_empty()
        && scope.len() <= 128
        && scope.iter().all(|(_, symbol)| {
            !symbol.is_empty() && symbol.len() <= 128 && !symbol.chars().any(char::is_control)
        })
}
fn instrument_scope_matches(instruments: &[Instrument], expected: &[(Venue, String)]) -> bool {
    if instruments.len() != expected.len() || !valid_scope_members(expected) {
        return false;
    }
    // Bound every caller-supplied symbol before cloning it.
    if instruments.iter().any(|i| {
        i.symbol.is_empty() || i.symbol.len() > 128 || i.symbol.chars().any(char::is_control)
    }) {
        return false;
    }
    canonical_scope(
        instruments
            .iter()
            .map(|i| (i.venue, i.symbol.clone()))
            .collect(),
    ) == expected
}

fn capture_scope_matches(scope: &[(Venue, String)], expected: &[(Venue, String)]) -> bool {
    scope.len() == expected.len()
        && valid_scope_members(scope)
        && canonical_scope(scope.to_vec()) == expected
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Body {
    version: u32,
    owner_fingerprint: String,
    scope: Scope,
    history: ObservationReceipt,
}

/// Independently retained digest of caller-supplied reference observations.
/// Construction and reading establish no actual market-source provenance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceObservationReceipt {
    body: Body,
    sha256: String,
}
#[derive(Clone, Copy)]
pub struct ReferenceObservationSelection<'a> {
    pub receipt: &'a ReferenceObservationReceipt,
    pub sha256: &'a str,
    pub records: &'a [CompletedObservation],
}
impl ReferenceObservationReceipt {
    pub fn new(
        owner_fingerprint: String,
        scope: &[(Venue, String)],
        history: ObservationReceipt,
        records: &[CompletedObservation],
    ) -> Result<Self, StrategyRecoveryError> {
        if !digest_valid(&owner_fingerprint) || !valid_scope_members(scope) {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        let canonical = canonical_scope(scope.to_vec());
        if canonical.windows(2).any(|w| w[0] == w[1]) {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        history
            .verify(scope, records)
            .map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        let body = Body {
            version: 1,
            owner_fingerprint,
            scope: canonical,
            history,
        };
        let sha256 = digest(DOMAIN, &body)?;
        let receipt = Self { body, sha256 };
        receipt.encode()?;
        Ok(receipt)
    }
    pub(crate) fn encode(&self) -> Result<Vec<u8>, StrategyRecoveryError> {
        let b = &self.body;
        if b.version != 1
            || !digest_valid(&b.owner_fingerprint)
            || b.history.validate().is_err()
            || !valid_scope_members(&b.scope)
            || canonical_scope(b.scope.clone()) != b.scope
            || b.scope.windows(2).any(|w| w[0] == w[1])
            || self.sha256 != digest(DOMAIN, b)?
        {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        let bytes = serde_json::to_vec(self).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if bytes.len() > MAX_BYTES {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(bytes)
    }
    pub(crate) fn scope(&self) -> &[(Venue, String)] {
        &self.body.scope
    }
    pub(crate) fn history(&self) -> &ObservationReceipt {
        &self.body.history
    }
    pub(crate) fn owner_fingerprint(&self) -> &str {
        &self.body.owner_fingerprint
    }
    pub fn sha256(&self) -> &str {
        &self.sha256
    }
    pub fn write_new(&self, path: &Path) -> Result<(), StrategyRecoveryError> {
        write_receipt_file(path, &self.encode()?)
    }
    pub fn read(path: &Path, selected: &str) -> Result<Self, StrategyRecoveryError> {
        if !digest_valid(selected) {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        let bytes = read_bounded_receipt_file(path, MAX_BYTES)?;
        let receipt: Self =
            serde_json::from_slice(&bytes).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if receipt.sha256 != selected || receipt.encode()? != bytes {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(receipt)
    }
}

/// Original selections, in addition to the independently selected reference.
#[derive(Clone, Copy)]
pub struct ReferenceSequenceSelection<'a> {
    pub source: SeededRiskSequenceReceiptSelection<'a>,
    pub overlap: OpeningHistoryOverlapReceiptSelection<'a>,
    pub agreement: OpeningHistoryAgreementReceiptSelection<'a>,
}
#[derive(Clone, Copy)]
pub struct ReferenceSuccessorSelection<'a> {
    pub source: SeededRiskSuccessorReceiptSelection<'a>,
    pub overlap: OpeningHistoryOverlapReceiptSelection<'a>,
    pub agreement: OpeningHistoryAgreementReceiptSelection<'a>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceRunCoverage {
    pub boundary: CoherentCheckpointReceipt,
    pub opening_mark_sha256: String,
    pub execution_sha256: String,
    pub opening_history_sha256: String,
    pub opening: ObservationReceipt,
    pub capture: ObservationReceipt,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceOnlyRange {
    pub predecessor: StateCursor,
    pub through: StateCursor,
    pub count: usize,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceObservationQualification {
    pub agreement_sha256: String,
    pub reference_sha256: String,
    pub clock: ObservationClock,
    pub runs: Vec<ReferenceRunCoverage>,
    pub distinct_covered_observations: usize,
    pub reference_only: Vec<ReferenceOnlyRange>,
}

struct Comparator<'a> {
    reference: ReferenceObservationSelection<'a>,
    covered: Vec<bool>,
    runs: Vec<ReferenceRunCoverage>,
}
impl<'a> Comparator<'a> {
    fn new(reference: ReferenceObservationSelection<'a>) -> Result<Self, SuccessorInspectionError> {
        if !digest_valid(reference.sha256) || reference.sha256 != reference.receipt.sha256() {
            return Err(StrategyRecoveryError::InvalidReceipt.into());
        }
        reference.receipt.encode()?;
        let b = &reference.receipt.body;
        if b.history.verify(&b.scope, reference.records).is_err() {
            return Err(StrategyRecoveryError::InvalidReceipt.into());
        }
        Ok(Self {
            reference,
            covered: vec![false; b.history.count],
            runs: Vec::new(),
        })
    }
    fn cursor(&self, index: usize) -> StateCursor {
        if index == 0 {
            self.reference.receipt.body.history.predecessor
        } else {
            self.reference.records[index - 1].cursor
        }
    }
    fn compare(
        &mut self,
        history: &ObservationReceipt,
        records: &[CompletedObservation],
    ) -> Result<(), SuccessorInspectionError> {
        use SuccessorContinuityError::OpeningHistory as E;
        let b = &self.reference.receipt.body;
        let index = |c: StateCursor| -> Option<usize> {
            usize::try_from(c.ordinal.checked_sub(b.history.predecessor.ordinal)?)
                .ok()
                .filter(|i| *i <= b.history.count)
        };
        let start = index(history.predecessor).ok_or(E)?;
        let end = index(history.through).ok_or(E)?;
        if start >= end
            || history.clock != b.history.clock
            || self.cursor(start) != history.predecessor
            || self.cursor(end) != history.through
            || end - start != records.len()
            || history
                .verify(&b.scope, &self.reference.records[start..end])
                .is_err()
        {
            return Err(E.into());
        }
        for (a, b) in records.iter().zip(&self.reference.records[start..end]) {
            if serde_json::to_vec(a).map_err(|_| E)? != serde_json::to_vec(b).map_err(|_| E)? {
                return Err(E.into());
            }
        }
        self.covered[start..end].fill(true);
        Ok(())
    }
    fn run(
        &mut self,
        boundary: &CoherentCheckpointReceipt,
        owner: &str,
        instruments: &[Instrument],
        seed: SeededFirstEquitySelection<'_>,
        execution: &str,
        capture: &CapturedObservations,
    ) -> Result<(), SuccessorInspectionError> {
        use SuccessorContinuityError::OpeningHistory as E;
        let b = &self.reference.receipt.body;
        if owner != b.owner_fingerprint
            || !instrument_scope_matches(instruments, &b.scope)
            || !capture_scope_matches(&capture.scope, &b.scope)
            || capture.receipt.through != boundary.checkpoint.cursor
        {
            return Err(E.into());
        }
        let opening = seed.history.history_receipt();
        self.compare(opening, seed.records)?;
        self.compare(&capture.receipt, &capture.records)?;
        self.runs.push(ReferenceRunCoverage {
            boundary: boundary.clone(),
            opening_mark_sha256: seed.receipt_sha256.into(),
            execution_sha256: execution.into(),
            opening_history_sha256: digest(b"apexes-opening-mark-history-v1:", seed.history)?,
            opening: opening.clone(),
            capture: capture.receipt.clone(),
        });
        Ok(())
    }
    fn finish(self, agreement: &str) -> ReferenceObservationQualification {
        let mut reference_only = Vec::new();
        let mut i = 0;
        while i < self.covered.len() {
            if self.covered[i] {
                i += 1;
                continue;
            }
            let start = i;
            while i < self.covered.len() && !self.covered[i] {
                i += 1;
            }
            reference_only.push(ReferenceOnlyRange {
                predecessor: self.cursor(start),
                through: self.cursor(i),
                count: i - start,
            });
        }
        ReferenceObservationQualification {
            agreement_sha256: agreement.into(),
            reference_sha256: self.reference.sha256.into(),
            clock: self.reference.receipt.body.history.clock,
            distinct_covered_observations: self.covered.iter().filter(|c| **c).count(),
            runs: self.runs,
            reference_only,
        }
    }
}

pub async fn inspect_reference_observation_sequence<S: Strategy>(
    runs: &mut [SeededRiskSequenceRun<'_>],
    links: &[SeededRiskSuccessorReceiptSelection<'_>],
    strategies: impl FnMut(usize) -> ((S, S), (S, S)),
    selected: ReferenceSequenceSelection<'_>,
    reference: ReferenceObservationSelection<'_>,
) -> Result<ReferenceObservationQualification, SuccessorInspectionError> {
    let mut comparator = Comparator::new(reference)?;
    Box::pin(requalify_opening_history_sequence_agreement_receipt(
        runs,
        links,
        strategies,
        selected.source,
        selected.overlap,
        selected.agreement,
    ))
    .await?;
    for run in runs.iter_mut() {
        let capture = run
            .selection
            .inspect_durable_capture(run.store, run.ems_postgres_url)
            .await?;
        comparator.run(
            run.selection.receipt(),
            &run.selected.combined.receipt.projection().owner_fingerprint,
            run.evidence.transition.instruments,
            run.evidence.seed,
            run.evidence.execution.sha256,
            &capture,
        )?;
    }
    Ok(comparator.finish(selected.agreement.sha256))
}

pub async fn inspect_reference_observation_successor<S: Strategy, T: Strategy>(
    prior: SeededRiskSuccessorRun<'_, S>,
    next: SeededRiskSuccessorRun<'_, T>,
    selected: ReferenceSuccessorSelection<'_>,
    reference: ReferenceObservationSelection<'_>,
) -> Result<ReferenceObservationQualification, SuccessorInspectionError> {
    let mut comparator = Comparator::new(reference)?;
    // Read-only comparisons before complete qualification; no result can
    // escape until every independently selected original receipt qualifies.
    let a = prior
        .selection
        .inspect_durable_capture(prior.store, prior.ems_postgres_url)
        .await?;
    comparator.run(
        prior.selection.receipt(),
        &prior
            .selected
            .combined
            .receipt
            .projection()
            .owner_fingerprint,
        prior.evidence.transition.instruments,
        prior.evidence.seed,
        prior.evidence.execution.sha256,
        &a,
    )?;
    let b = next
        .selection
        .inspect_durable_capture(next.store, next.ems_postgres_url)
        .await?;
    comparator.run(
        next.selection.receipt(),
        &next
            .selected
            .combined
            .receipt
            .projection()
            .owner_fingerprint,
        next.evidence.transition.instruments,
        next.evidence.seed,
        next.evidence.execution.sha256,
        &b,
    )?;
    Box::pin(requalify_opening_history_successor_agreement_receipt(
        prior,
        next,
        selected.source,
        selected.overlap,
        selected.agreement,
    ))
    .await?;
    Ok(comparator.finish(selected.agreement.sha256))
}

#[cfg(test)]
mod scope_preflight_tests {
    use super::*;

    #[test]
    fn malformed_reference_selection_is_refused_before_file_access() {
        let absent = std::env::temp_dir()
            .join(format!("apexes-reference-{}", uuid::Uuid::new_v4()))
            .join("absent.json");
        for malformed in [
            String::new(),
            "a".repeat(63),
            "A".repeat(64),
            "g".repeat(64),
            "a".repeat(65),
        ] {
            assert!(matches!(
                ReferenceObservationReceipt::read(&absent, &malformed),
                Err(StrategyRecoveryError::InvalidReceipt)
            ));
        }
        assert!(matches!(
            ReferenceObservationReceipt::read(&absent, &"a".repeat(64)),
            Err(StrategyRecoveryError::ReceiptIo)
        ));
    }

    #[test]
    fn scope_comparison_is_order_independent_and_bounded() {
        use apexes_core::{AssetClass, MarketType};
        use rust_decimal::Decimal;
        let expected = vec![
            (Venue::Binance, "BTCUSDT".into()),
            (Venue::Binance, "ETHUSDT".into()),
        ];
        let reversed = vec![expected[1].clone(), expected[0].clone()];
        assert!(capture_scope_matches(&reversed, &expected));
        assert!(!capture_scope_matches(&reversed[..1], &expected));
        let duplicate = vec![expected[0].clone(), expected[0].clone()];
        assert!(!capture_scope_matches(&duplicate, &expected));
        let oversized = vec![expected[0].clone(), (Venue::Binance, "X".repeat(129))];
        assert!(!capture_scope_matches(&oversized, &expected));
        let instrument = |symbol: &str| {
            Instrument::new(
                symbol,
                MarketType::Crypto,
                Venue::Binance,
                AssetClass::Spot,
                None,
                None,
                Decimal::ONE,
                Decimal::ONE,
                Decimal::ONE,
            )
            .unwrap()
        };
        let mut instruments = vec![instrument("ETHUSDT"), instrument("BTCUSDT")];
        assert!(instrument_scope_matches(&instruments, &expected));
        assert!(!instrument_scope_matches(&instruments[..1], &expected));
        instruments[0].symbol = "X".repeat(129);
        assert!(!instrument_scope_matches(&instruments, &expected));
        instruments[0].symbol = "BTCUSDT".into();
        assert!(!instrument_scope_matches(&instruments, &expected));
    }

    #[test]
    fn scope_member_capacity_and_symbol_bounds_are_exact() {
        let scope: Scope = (0..128)
            .map(|n| (Venue::Binance, format!("SYMBOL{n}")))
            .collect();
        assert!(valid_scope_members(&scope));
        let mut over = scope.clone();
        over.push((Venue::Binance, "EXTRA".into()));
        assert!(!valid_scope_members(&over));
        assert!(!valid_scope_members(&[]));
        assert!(valid_scope_members(&[(Venue::Binance, "X".repeat(128))]));
        for bad in [String::new(), "X".repeat(129), "BTC\nUSDT".into()] {
            assert!(!valid_scope_members(&[(Venue::Binance, bad)]));
        }
    }
}
