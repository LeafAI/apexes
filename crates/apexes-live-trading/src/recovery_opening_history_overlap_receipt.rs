//! F04.05: seal only the retained opening-history overlap, not proof of
//! gap-free source history, actual causal equity or restoration authority.
use crate::{
    OpeningHistoryOverlap, SeededFirstEquitySelection, SeededRiskSequenceReceipt,
    SeededRiskSequenceReceiptSelection, SeededRiskSequenceRun, SeededRiskSuccessorReceipt,
    SeededRiskSuccessorReceiptSelection, SeededRiskSuccessorRun, StrategyRecoveryError,
    SuccessorInspectionError,
    recovery_collection_receipt::digest,
    recovery_seeded_risk_sequence::MAX_RUNS,
    recovery_seeded_risk_sequence_receipt::qualify_sequence_with_overlaps,
    recovery_seeded_risk_successor_receipt::qualify_successor_with_overlap,
    strategy_recovery::{digest_valid, read_bounded_receipt_file, write_receipt_file},
};
use apexes_strategy::{Strategy, checkpoint::StateCursor};
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, path::Path};

const DOMAIN: &[u8] = b"apexes-opening-history-overlap-receipt-v1:";
const MAX_BYTES: usize = 4 * 1024 * 1024;
const MAX_RECORDS: u64 = 8192;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct History {
    pub(crate) predecessor: StateCursor,
    pub(crate) through: StateCursor,
    pub(crate) sha256: String,
}
impl History {
    pub(crate) fn selected(
        seed: SeededFirstEquitySelection<'_>,
    ) -> Result<Self, StrategyRecoveryError> {
        let history = seed.history.history_receipt();
        Ok(Self {
            predecessor: history.predecessor,
            through: history.through,
            sha256: digest(b"apexes-opening-mark-history-v1:", seed.history)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum Source {
    Successor(Box<SeededRiskSuccessorReceipt>),
    Sequence(Box<SeededRiskSequenceReceipt>),
}
impl Source {
    fn links(&self) -> &[SeededRiskSuccessorReceipt] {
        match self {
            Self::Successor(r) => std::slice::from_ref(r),
            Self::Sequence(r) => r.successor_receipts(),
        }
    }

    fn validate(&self) -> Result<(), StrategyRecoveryError> {
        match self {
            Self::Successor(r) => r.encode()?,
            Self::Sequence(r) => r.encode()?,
        };
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Body {
    version: u32,
    source: Source,
    // One declared history range per later run, even when an older run
    // lies outside it. Makes omission of a nonempty intersection detectable.
    histories: Vec<History>,
    overlaps: Vec<OpeningHistoryOverlap>,
}

impl Body {
    fn valid_overlaps(&self) -> bool {
        let links = self.source.links();
        if links.is_empty() || links.len() >= MAX_RUNS || links.len() != self.histories.len() {
            return false;
        }
        let contexts = std::iter::once(links[0].prior_context())
            .chain(links.iter().map(|l| l.next_context()))
            .collect::<Vec<_>>();
        let mut digests = HashSet::new();
        for (history, context) in self.histories.iter().zip(&contexts[1..]) {
            if history.through != context.predecessor.cursor
                || history.predecessor.ordinal == 0
                || !history
                    .through
                    .ordinal
                    .checked_sub(history.predecessor.ordinal)
                    .is_some_and(|n| (1..=MAX_RECORDS).contains(&n))
                || history.predecessor.observed_at >= history.through.observed_at
                || !digest_valid(&history.sha256)
                || !digests.insert(&history.sha256)
            {
                return false;
            }
        }
        let mut rows = self.overlaps.iter();
        for (i, older) in contexts.iter().enumerate() {
            let end = older.boundary.checkpoint.cursor;
            for (j, later) in contexts.iter().enumerate().skip(i + 1) {
                let history = &self.histories[j - 1];
                let start = older.predecessor.cursor;
                let h = history.predecessor;
                if end.ordinal <= h.ordinal {
                    if j == i + 1
                        || (end.ordinal == h.ordinal && end != h)
                        || (end.ordinal < h.ordinal && end.observed_at >= h.observed_at)
                    {
                        return false;
                    }
                    continue;
                }
                let Some(row) = rows.next() else {
                    return false;
                };
                let anchor = if h.ordinal >= start.ordinal { h } else { start };
                if (h.ordinal == start.ordinal && h != start)
                    || row.prior_boundary != older.boundary
                    || row.predecessor != anchor
                    || row.through != end
                    || anchor.observed_at < start.observed_at
                    || anchor.observed_at < h.observed_at
                    || anchor.observed_at > end.observed_at
                    || !end.ordinal.checked_sub(anchor.ordinal).is_some_and(|n| {
                        (1..=MAX_RECORDS).contains(&n) && usize::try_from(n).ok() == Some(row.count)
                    })
                    || row.opening_history_sha256 != history.sha256
                    || row.opening_mark_sha256 != later.opening_mark_sha256
                    || row.execution_sha256 != later.execution_sha256
                    || !digest_valid(&row.observations_sha256)
                {
                    return false;
                }
            }
        }
        rows.next().is_none()
    }
}

/// Canonical reference witness; original independent evidence remains
/// mandatory for fresh qualification. Read alone proves only structure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpeningHistoryOverlapReceipt {
    body: Body,
    sha256: String,
}
#[derive(Clone, Copy)]
pub struct OpeningHistoryOverlapReceiptSelection<'a> {
    pub receipt: &'a OpeningHistoryOverlapReceipt,
    pub sha256: &'a str,
}
impl OpeningHistoryOverlapReceipt {
    fn issue(body: Body) -> Result<Self, StrategyRecoveryError> {
        let sha256 = digest(DOMAIN, &body)?;
        let receipt = Self { body, sha256 };
        receipt.encode()?;
        Ok(receipt)
    }
    pub(crate) fn encode(&self) -> Result<Vec<u8>, StrategyRecoveryError> {
        let b = &self.body;
        b.source.validate()?;
        if b.version != 1 || !b.valid_overlaps() || self.sha256 != digest(DOMAIN, b)? {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        let bytes = serde_json::to_vec(self).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if bytes.len() > MAX_BYTES {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(bytes)
    }
    pub(crate) fn histories(&self) -> &[History] {
        &self.body.histories
    }
    pub(crate) fn links(&self) -> &[SeededRiskSuccessorReceipt] {
        self.body.source.links()
    }

    pub fn sha256(&self) -> &str {
        &self.sha256
    }
    pub fn overlaps(&self) -> &[OpeningHistoryOverlap] {
        &self.body.overlaps
    }
    pub fn source_sha256(&self) -> &str {
        match &self.body.source {
            Source::Successor(r) => r.sha256(),
            Source::Sequence(r) => r.sha256(),
        }
    }
    pub fn write_new(&self, path: &Path) -> Result<(), StrategyRecoveryError> {
        write_receipt_file(path, &self.encode()?)
    }
    pub fn read(path: &Path, selected_sha256: &str) -> Result<Self, StrategyRecoveryError> {
        let bytes = read_bounded_receipt_file(path, MAX_BYTES)?;
        let receipt: Self =
            serde_json::from_slice(&bytes).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if receipt.sha256 != selected_sha256 || receipt.encode()? != bytes {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(receipt)
    }
}

pub async fn inspect_opening_history_successor_receipt<S: Strategy, T: Strategy>(
    prior: SeededRiskSuccessorRun<'_, S>,
    next: SeededRiskSuccessorRun<'_, T>,
    selected: SeededRiskSuccessorReceiptSelection<'_>,
) -> Result<OpeningHistoryOverlapReceipt, SuccessorInspectionError> {
    selected.receipt.encode()?;
    if selected.sha256 != selected.receipt.sha256() {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    let history = History::selected(next.evidence.seed)?;
    let (receipt, overlap) = Box::pin(qualify_successor_with_overlap(prior, next)).await?;
    if &receipt != selected.receipt {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    Ok(OpeningHistoryOverlapReceipt::issue(Body {
        version: 1,
        source: Source::Successor(Box::new(receipt)),
        histories: vec![history],
        overlaps: vec![overlap],
    })?)
}

pub async fn requalify_opening_history_successor_receipt<S: Strategy, T: Strategy>(
    prior: SeededRiskSuccessorRun<'_, S>,
    next: SeededRiskSuccessorRun<'_, T>,
    source: SeededRiskSuccessorReceiptSelection<'_>,
    selected: OpeningHistoryOverlapReceiptSelection<'_>,
) -> Result<(), SuccessorInspectionError> {
    selected.receipt.encode()?;
    if selected.sha256 != selected.receipt.sha256()
        || *selected.receipt
            != Box::pin(inspect_opening_history_successor_receipt(
                prior, next, source,
            ))
            .await?
    {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    Ok(())
}

pub async fn inspect_opening_history_sequence_receipt<S: Strategy>(
    runs: &mut [SeededRiskSequenceRun<'_>],
    links: &[SeededRiskSuccessorReceiptSelection<'_>],
    strategies: impl FnMut(usize) -> ((S, S), (S, S)),
    selected: SeededRiskSequenceReceiptSelection<'_>,
) -> Result<OpeningHistoryOverlapReceipt, SuccessorInspectionError> {
    selected.receipt.encode()?;
    if selected.sha256 != selected.receipt.sha256() || !(3..=MAX_RUNS).contains(&runs.len()) {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    let histories = runs
        .iter()
        .skip(1)
        .map(|r| History::selected(r.evidence.seed))
        .collect::<Result<Vec<_>, _>>()?;
    let (receipt, overlaps) =
        Box::pin(qualify_sequence_with_overlaps(runs, links, strategies)).await?;
    if &receipt != selected.receipt {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    Ok(OpeningHistoryOverlapReceipt::issue(Body {
        version: 1,
        source: Source::Sequence(Box::new(receipt)),
        histories,
        overlaps,
    })?)
}

pub async fn requalify_opening_history_sequence_receipt<S: Strategy>(
    runs: &mut [SeededRiskSequenceRun<'_>],
    links: &[SeededRiskSuccessorReceiptSelection<'_>],
    strategies: impl FnMut(usize) -> ((S, S), (S, S)),
    source: SeededRiskSequenceReceiptSelection<'_>,
    selected: OpeningHistoryOverlapReceiptSelection<'_>,
) -> Result<(), SuccessorInspectionError> {
    selected.receipt.encode()?;
    if selected.sha256 != selected.receipt.sha256()
        || *selected.receipt
            != Box::pin(inspect_opening_history_sequence_receipt(
                runs, links, strategies, source,
            ))
            .await?
    {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    Ok(())
}
