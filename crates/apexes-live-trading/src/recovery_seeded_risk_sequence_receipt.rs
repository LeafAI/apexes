//! F04.05: durable ordered reference witness of fully qualified flat
//! seeded-risk sequences. Reading is not independent qualification.
use crate::{
    SeededRiskSequenceRun, SeededRiskSuccessorReceipt, SeededRiskSuccessorReceiptSelection,
    SeededRunExecutionIdentity, StrategyRecoveryError, SuccessorInspectionError,
    inspect_seeded_risk_sequence,
    recovery_collection_receipt::digest,
    recovery_seeded_risk_sequence::{MAX_RECORDS_PER_RUN, MAX_RUNS},
    recovery_seeded_risk_successor_receipt::validate_sequence_links,
    strategy_recovery::{digest_valid, read_bounded_receipt_file, write_receipt_file},
};
use apexes_oms::CoherentCheckpointReceipt;
use apexes_strategy::Strategy;
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, path::Path};

const DOMAIN: &[u8] = b"apexes-seeded-risk-sequence-v1:";
const MAX_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Body {
    version: u32,
    // The original canonical links contain all run references and actual
    // handoff chronology; never embed the full counterfactual projections.
    links: Vec<SeededRiskSuccessorReceipt>,
    execution_identities: Vec<SeededRunExecutionIdentity>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeededRiskSequenceReceipt {
    body: Body,
    sha256: String,
}

#[derive(Clone, Copy)]
pub struct SeededRiskSequenceReceiptSelection<'a> {
    pub receipt: &'a SeededRiskSequenceReceipt,
    pub sha256: &'a str,
}

impl SeededRiskSequenceReceipt {
    pub(crate) fn encode(&self) -> Result<Vec<u8>, StrategyRecoveryError> {
        let b = &self.body;
        if b.version != 1
            || !(2..MAX_RUNS).contains(&b.links.len())
            || b.execution_identities.len() != b.links.len() + 1
        {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        let links = b
            .links
            .iter()
            .map(|r| SeededRiskSuccessorReceiptSelection {
                receipt: r,
                sha256: r.sha256(),
            })
            .collect::<Vec<_>>();
        validate_sequence_links(&links)?;
        let mut digests = HashSet::new();
        for (identity, boundary) in b.execution_identities.iter().zip(
            std::iter::once(b.links[0].prior_boundary())
                .chain(b.links.iter().map(|r| r.next_boundary())),
        ) {
            if !(1..=MAX_RECORDS_PER_RUN).contains(&boundary.order_count)
                || !(1..=MAX_RECORDS_PER_RUN).contains(&boundary.fill_count)
                || usize::try_from(boundary.order_count).ok() != Some(identity.order_count)
                || usize::try_from(boundary.fill_count).ok() != Some(identity.fill_count)
                || identity.exchange_order_count == 0
                || identity.exchange_order_count > identity.order_count
                || identity.trade_count != identity.fill_count
                || !digest_valid(&identity.sha256)
                || !digests.insert(&identity.sha256)
            {
                return Err(StrategyRecoveryError::InvalidReceipt);
            }
        }
        if self.sha256 != digest(DOMAIN, b)? {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        let bytes = serde_json::to_vec(self).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if bytes.len() > MAX_BYTES {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(bytes)
    }

    pub fn sha256(&self) -> &str {
        &self.sha256
    }

    pub fn boundaries(&self) -> impl Iterator<Item = &CoherentCheckpointReceipt> {
        self.body
            .links
            .first()
            .map(|r| r.prior_boundary())
            .into_iter()
            .chain(self.body.links.iter().map(|r| r.next_boundary()))
    }

    pub fn execution_identities(&self) -> &[SeededRunExecutionIdentity] {
        &self.body.execution_identities
    }

    pub fn successor_receipts(&self) -> &[SeededRiskSuccessorReceipt] {
        &self.body.links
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

/// Seal only fresh complete sequence qualification, including the union
/// of execution identities across nonadjacent runs.
pub async fn inspect_seeded_risk_sequence_receipt<S: Strategy>(
    runs: &mut [SeededRiskSequenceRun<'_>],
    links: &[SeededRiskSuccessorReceiptSelection<'_>],
    strategies: impl FnMut(usize) -> ((S, S), (S, S)),
) -> Result<SeededRiskSequenceReceipt, SuccessorInspectionError> {
    Ok(
        Box::pin(qualify_sequence_with_overlaps(runs, links, strategies))
            .await?
            .0,
    )
}

pub(crate) async fn qualify_sequence_with_overlaps<S: Strategy>(
    runs: &mut [SeededRiskSequenceRun<'_>],
    links: &[SeededRiskSuccessorReceiptSelection<'_>],
    strategies: impl FnMut(usize) -> ((S, S), (S, S)),
) -> Result<(SeededRiskSequenceReceipt, Vec<crate::OpeningHistoryOverlap>), SuccessorInspectionError>
{
    let qualification = Box::pin(inspect_seeded_risk_sequence(runs, links, strategies)).await?;
    let body = Body {
        version: 1,
        links: links.iter().map(|l| l.receipt.clone()).collect(),
        execution_identities: qualification.execution_identities,
    };
    let sha256 = digest(DOMAIN, &body)?;
    let receipt = SeededRiskSequenceReceipt { body, sha256 };
    receipt.encode()?;
    Ok((receipt, qualification.opening_history_overlaps))
}

/// Original runs and independently selected links are mandatory, even
/// though the receipt embeds the original canonical link references.
pub async fn requalify_seeded_risk_sequence_receipt<S: Strategy>(
    runs: &mut [SeededRiskSequenceRun<'_>],
    links: &[SeededRiskSuccessorReceiptSelection<'_>],
    strategies: impl FnMut(usize) -> ((S, S), (S, S)),
    selected: SeededRiskSequenceReceiptSelection<'_>,
) -> Result<(), SuccessorInspectionError> {
    selected.receipt.encode()?;
    if selected.sha256 != selected.receipt.sha256()
        || *selected.receipt
            != Box::pin(inspect_seeded_risk_sequence_receipt(
                runs, links, strategies,
            ))
            .await?
    {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    Ok(())
}
