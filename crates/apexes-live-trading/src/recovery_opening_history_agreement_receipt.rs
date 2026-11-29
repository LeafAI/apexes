//! F04.05: durable agreement of supplied histories, not authenticated
//! market-source provenance or restoration authority.
use crate::{
    OpeningHistoryAgreement, OpeningHistoryOverlapReceipt, OpeningHistoryOverlapReceiptSelection,
    SeededRiskSequenceReceiptSelection, SeededRiskSequenceRun, SeededRiskSuccessorReceiptSelection,
    SeededRiskSuccessorRun, StrategyRecoveryError, SuccessorInspectionError,
    inspect_opening_history_sequence_receipt, inspect_opening_history_successor_receipt,
    recovery_collection_receipt::digest,
    recovery_opening_history_overlap::compare_opening_histories,
    recovery_opening_history_overlap_receipt::History,
    recovery_seeded_risk_sequence::MAX_RUNS,
    strategy_recovery::{digest_valid, read_bounded_receipt_file, write_receipt_file},
};
use apexes_strategy::Strategy;
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, path::Path};

const DOMAIN: &[u8] = b"apexes-opening-history-agreement-receipt-v1:";
const MAX_BYTES: usize = 8 * 1024 * 1024;
const MAX_RECORDS: u64 = 8192;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Body {
    version: u32,
    source: OpeningHistoryOverlapReceipt,
    // Include the earliest supplied history, absent from the capture
    // overlap receipt because there is no earlier acknowledged capture.
    histories: Vec<History>,
    agreements: Vec<OpeningHistoryAgreement>,
}

impl Body {
    fn valid_agreements(&self) -> bool {
        let links = self.source.links();
        if links.is_empty()
            || links.len() >= MAX_RUNS
            || self.histories.len() != links.len() + 1
            || self.histories[1..] != *self.source.histories()
        {
            return false;
        }
        let contexts = std::iter::once(links[0].prior_context())
            .chain(links.iter().map(|l| l.next_context()))
            .collect::<Vec<_>>();
        let mut digests = HashSet::new();
        for (h, c) in self.histories.iter().zip(&contexts) {
            if h.through != c.predecessor.cursor
                || h.predecessor.ordinal == 0
                || !h
                    .through
                    .ordinal
                    .checked_sub(h.predecessor.ordinal)
                    .is_some_and(|n| (1..=MAX_RECORDS).contains(&n))
                || h.predecessor.observed_at >= h.through.observed_at
                || !digest_valid(&h.sha256)
                || !digests.insert(&h.sha256)
            {
                return false;
            }
        }
        let mut rows = self.agreements.iter();
        for (i, a) in self.histories.iter().enumerate() {
            for (j, b) in self.histories.iter().enumerate().skip(i + 1) {
                let end = a.through;
                let start = a.predecessor;
                let h = b.predecessor;
                if end.ordinal <= h.ordinal {
                    if (end.ordinal == h.ordinal && end != h)
                        || (end.ordinal < h.ordinal && end.observed_at >= h.observed_at)
                    {
                        return false;
                    }
                    continue;
                }
                let anchor = if h.ordinal >= start.ordinal { h } else { start };
                let Some(row) = rows.next() else {
                    return false;
                };
                if (h.ordinal == start.ordinal && h != start)
                    || anchor.observed_at < start.observed_at
                    || anchor.observed_at < h.observed_at
                    || anchor.observed_at > end.observed_at
                    || row.predecessor != anchor
                    || row.through != end
                    || !end.ordinal.checked_sub(anchor.ordinal).is_some_and(|n| {
                        (1..=MAX_RECORDS).contains(&n) && usize::try_from(n).ok() == Some(row.count)
                    })
                    || row.earlier_history_sha256 != a.sha256
                    || row.later_history_sha256 != b.sha256
                    || row.earlier_opening_mark_sha256 != contexts[i].opening_mark_sha256
                    || row.later_opening_mark_sha256 != contexts[j].opening_mark_sha256
                    || row.earlier_execution_sha256 != contexts[i].execution_sha256
                    || row.later_execution_sha256 != contexts[j].execution_sha256
                    || !digest_valid(&row.observations_sha256)
                {
                    return false;
                }
            }
        }
        rows.next().is_none()
    }
}

/// Canonical reference witness of agreement between supplied histories.
/// Reading is structural validation only; fresh independent qualification
/// of all original selections remains mandatory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpeningHistoryAgreementReceipt {
    body: Body,
    sha256: String,
}

#[derive(Clone, Copy)]
pub struct OpeningHistoryAgreementReceiptSelection<'a> {
    pub receipt: &'a OpeningHistoryAgreementReceipt,
    pub sha256: &'a str,
}

impl OpeningHistoryAgreementReceipt {
    fn issue(body: Body) -> Result<Self, StrategyRecoveryError> {
        let sha256 = digest(DOMAIN, &body)?;
        let receipt = Self { body, sha256 };
        receipt.encode()?;
        Ok(receipt)
    }
    pub(crate) fn encode(&self) -> Result<Vec<u8>, StrategyRecoveryError> {
        let b = &self.body;
        b.source.encode()?;
        if b.version != 1 || !b.valid_agreements() || self.sha256 != digest(DOMAIN, b)? {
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
    pub(crate) fn links(&self) -> &[crate::SeededRiskSuccessorReceipt] {
        self.body.source.links()
    }
    pub fn sha256(&self) -> &str {
        &self.sha256
    }
    pub fn source_sha256(&self) -> &str {
        self.body.source.sha256()
    }
    pub fn agreements(&self) -> &[OpeningHistoryAgreement] {
        &self.body.agreements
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

pub async fn inspect_opening_history_successor_agreement_receipt<S: Strategy, T: Strategy>(
    prior: SeededRiskSuccessorRun<'_, S>,
    next: SeededRiskSuccessorRun<'_, T>,
    source: SeededRiskSuccessorReceiptSelection<'_>,
    overlap: OpeningHistoryOverlapReceiptSelection<'_>,
) -> Result<OpeningHistoryAgreementReceipt, SuccessorInspectionError> {
    overlap.receipt.encode()?;
    if overlap.sha256 != overlap.receipt.sha256() {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    let (a, b) = (prior.evidence.seed, next.evidence.seed);
    let (ae, be) = (
        prior.evidence.execution.sha256,
        next.evidence.execution.sha256,
    );
    let fresh = Box::pin(inspect_opening_history_successor_receipt(
        prior, next, source,
    ))
    .await?;
    if &fresh != overlap.receipt {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    let histories = vec![History::selected(a)?, History::selected(b)?];
    let agreements = compare_opening_histories(a, ae, b, be)?
        .into_iter()
        .collect();
    Ok(OpeningHistoryAgreementReceipt::issue(Body {
        version: 1,
        source: fresh,
        histories,
        agreements,
    })?)
}

pub async fn requalify_opening_history_successor_agreement_receipt<S: Strategy, T: Strategy>(
    prior: SeededRiskSuccessorRun<'_, S>,
    next: SeededRiskSuccessorRun<'_, T>,
    source: SeededRiskSuccessorReceiptSelection<'_>,
    overlap: OpeningHistoryOverlapReceiptSelection<'_>,
    selected: OpeningHistoryAgreementReceiptSelection<'_>,
) -> Result<(), SuccessorInspectionError> {
    selected.receipt.encode()?;
    if selected.sha256 != selected.receipt.sha256()
        || *selected.receipt
            != Box::pin(inspect_opening_history_successor_agreement_receipt(
                prior, next, source, overlap,
            ))
            .await?
    {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    Ok(())
}

pub async fn inspect_opening_history_sequence_agreement_receipt<S: Strategy>(
    runs: &mut [SeededRiskSequenceRun<'_>],
    links: &[SeededRiskSuccessorReceiptSelection<'_>],
    strategies: impl FnMut(usize) -> ((S, S), (S, S)),
    source: SeededRiskSequenceReceiptSelection<'_>,
    overlap: OpeningHistoryOverlapReceiptSelection<'_>,
) -> Result<OpeningHistoryAgreementReceipt, SuccessorInspectionError> {
    overlap.receipt.encode()?;
    if overlap.sha256 != overlap.receipt.sha256() || !(3..=MAX_RUNS).contains(&runs.len()) {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    let fresh = Box::pin(inspect_opening_history_sequence_receipt(
        runs, links, strategies, source,
    ))
    .await?;
    if &fresh != overlap.receipt {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    let histories = runs
        .iter()
        .map(|r| History::selected(r.evidence.seed))
        .collect::<Result<Vec<_>, _>>()?;
    let mut agreements = Vec::new();
    for (i, a) in runs.iter().enumerate() {
        for b in &runs[i + 1..] {
            if let Some(row) = compare_opening_histories(
                a.evidence.seed,
                a.evidence.execution.sha256,
                b.evidence.seed,
                b.evidence.execution.sha256,
            )? {
                agreements.push(row);
            }
        }
    }
    Ok(OpeningHistoryAgreementReceipt::issue(Body {
        version: 1,
        source: fresh,
        histories,
        agreements,
    })?)
}

pub async fn requalify_opening_history_sequence_agreement_receipt<S: Strategy>(
    runs: &mut [SeededRiskSequenceRun<'_>],
    links: &[SeededRiskSuccessorReceiptSelection<'_>],
    strategies: impl FnMut(usize) -> ((S, S), (S, S)),
    source: SeededRiskSequenceReceiptSelection<'_>,
    overlap: OpeningHistoryOverlapReceiptSelection<'_>,
    selected: OpeningHistoryAgreementReceiptSelection<'_>,
) -> Result<(), SuccessorInspectionError> {
    selected.receipt.encode()?;
    if selected.sha256 != selected.receipt.sha256()
        || *selected.receipt
            != Box::pin(inspect_opening_history_sequence_agreement_receipt(
                runs, links, strategies, source, overlap,
            ))
            .await?
    {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    Ok(())
}
