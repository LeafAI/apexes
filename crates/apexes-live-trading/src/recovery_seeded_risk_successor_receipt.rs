//! F04.05: durable reference witness of independently qualified flat
//! seeded-risk continuity. No runnable risk or startup authority.
use crate::{
    SeededRiskSuccessorRun, StrategyRecoveryError, SuccessorInspectionError,
    inspect_seeded_risk_successor,
    recovery_collection_receipt::digest,
    strategy_recovery::{
        MAX_RECEIPT_FILE_BYTES, digest_valid, read_receipt_file, write_receipt_file,
    },
};
use apexes_oms::CoherentCheckpointReceipt;
use apexes_strategy::{Strategy, checkpoint::CheckpointReceipt};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::Path};

const DOMAIN: &[u8] = b"apexes-seeded-risk-successor-v1:";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Run {
    pub(crate) predecessor: CheckpointReceipt,
    pub(crate) boundary: CoherentCheckpointReceipt,
    remaining_sha256: String,
    combined_sha256: String,
    market_sha256: String,
    circuit_sha256: String,
    pub(crate) execution_sha256: String,
    transition_sha256: String,
    pub(crate) opening_mark_sha256: String,
    opening_risk_sha256: String,
    closing_risk_sha256: String,
    opening_collection_sha256: String,
    closing_collection_sha256: String,
    opening_started_at: DateTime<Utc>,
    opening_collected_at: DateTime<Utc>,
    closing_collected_at: DateTime<Utc>,
}

impl Run {
    fn selected<S>(run: &SeededRiskSuccessorRun<'_, S>) -> Self {
        let e = &run.evidence;
        let p = run.selected.combined.receipt.projection();
        Self {
            predecessor: p.predecessor,
            boundary: p.boundary,
            remaining_sha256: run.remaining.sha256.into(),
            combined_sha256: run.selected.combined.sha256.into(),
            market_sha256: run.selected.components.market.sha256.into(),
            circuit_sha256: run.selected.components.circuit.sha256.into(),
            execution_sha256: e.execution.sha256.into(),
            transition_sha256: p.circuit.transition_sha256,
            opening_mark_sha256: e.seed.receipt_sha256.into(),
            opening_risk_sha256: e.handoffs.opening.sha256.into(),
            closing_risk_sha256: e.handoffs.closing.sha256.into(),
            opening_collection_sha256: e.transition.collections.opening_sha256.into(),
            closing_collection_sha256: e.transition.collections.closing_sha256.into(),
            opening_started_at: e.transition.collections.opening.collection_started_at(),
            opening_collected_at: e.transition.collections.opening.collected_at(),
            closing_collected_at: e.transition.collections.closing.collected_at(),
        }
    }

    fn digests(&self) -> [&str; 11] {
        [
            &self.remaining_sha256,
            &self.combined_sha256,
            &self.market_sha256,
            &self.circuit_sha256,
            &self.execution_sha256,
            &self.transition_sha256,
            &self.opening_mark_sha256,
            &self.opening_risk_sha256,
            &self.closing_risk_sha256,
            &self.opening_collection_sha256,
            &self.closing_collection_sha256,
        ]
    }

    fn valid(&self) -> bool {
        let b = &self.boundary;
        let a = &self.predecessor;
        b.version == 1
            && !b.run_scope.is_nil()
            && a.identity == b.checkpoint.identity
            && a.cursor.ordinal > 0
            && a.cursor.ordinal < b.checkpoint.cursor.ordinal
            && a.cursor.observed_at <= self.opening_started_at
            && self.opening_started_at <= self.opening_collected_at
            && self.opening_collected_at < b.checkpoint.cursor.observed_at
            && b.checkpoint.cursor.observed_at <= self.closing_collected_at
            && b.order_count > 0
            && b.fill_count > 0
            && digest_valid(&a.envelope_sha256)
            && digest_valid(&b.checkpoint.envelope_sha256)
            && digest_valid(&b.journal_sha256)
            && b.capture_sha256.as_ref().is_some_and(|s| digest_valid(s))
            && self.digests().iter().all(|d| digest_valid(d))
            && self
                .digests()
                .into_iter()
                .collect::<std::collections::HashSet<_>>()
                .len()
                == 11
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Body {
    version: u32,
    owner_fingerprint: String,
    configuration_sha256: String,
    prior: Run,
    next: Run,
    actual_handoff_state_sha256: String,
    prior_closing_captured_at: DateTime<Utc>,
    prior_closing_retained_at: DateTime<Utc>,
    next_opening_captured_at: DateTime<Utc>,
}

/// Compact reference receipt. The independently selected original
/// witnesses and evidence remain mandatory during fresh requalification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeededRiskSuccessorReceipt {
    body: Body,
    sha256: String,
}

#[derive(Clone, Copy)]
pub struct SeededRiskSuccessorReceiptSelection<'a> {
    pub receipt: &'a SeededRiskSuccessorReceipt,
    pub sha256: &'a str,
}

impl SeededRiskSuccessorReceipt {
    pub(crate) fn encode(&self) -> Result<Vec<u8>, StrategyRecoveryError> {
        let b = &self.body;
        if b.version != 1
            || !b.prior.valid()
            || !b.next.valid()
            || b.prior.boundary.checkpoint != b.next.predecessor
            || b.prior.boundary.run_scope == b.next.boundary.run_scope
            || b.prior
                .digests()
                .iter()
                .any(|d| b.next.digests().contains(d))
            || !digest_valid(&b.owner_fingerprint)
            || !digest_valid(&b.configuration_sha256)
            || !digest_valid(&b.actual_handoff_state_sha256)
            || b.prior.opening_collected_at > b.prior_closing_captured_at
            || b.prior_closing_captured_at > b.prior_closing_retained_at
            || b.prior_closing_retained_at > b.prior.closing_collected_at
            || b.prior.closing_collected_at > b.next.opening_started_at
            || b.next.opening_collected_at > b.next_opening_captured_at
            || b.next_opening_captured_at > b.next.closing_collected_at
            || self.sha256 != digest(DOMAIN, &self.body)?
        {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        let bytes = serde_json::to_vec(self).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if bytes.len() > MAX_RECEIPT_FILE_BYTES {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(bytes)
    }

    pub(crate) fn prior_context(&self) -> &Run {
        &self.body.prior
    }
    pub(crate) fn next_context(&self) -> &Run {
        &self.body.next
    }

    pub(crate) fn owner_fingerprint(&self) -> &str {
        &self.body.owner_fingerprint
    }
    pub fn sha256(&self) -> &str {
        &self.sha256
    }
    pub fn prior_boundary(&self) -> &CoherentCheckpointReceipt {
        &self.body.prior.boundary
    }
    pub fn next_boundary(&self) -> &CoherentCheckpointReceipt {
        &self.body.next.boundary
    }
    pub fn write_new(&self, path: &Path) -> Result<(), StrategyRecoveryError> {
        write_receipt_file(path, &self.encode()?)
    }
    pub fn read(path: &Path, selected_sha256: &str) -> Result<Self, StrategyRecoveryError> {
        let bytes = read_receipt_file(path)?;
        let receipt: Self =
            serde_json::from_slice(&bytes).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if receipt.sha256 != selected_sha256 || receipt.encode()? != bytes {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(receipt)
    }
}

/// Validate exact middle-run references before touching either store.
pub(crate) fn validate_sequence_links(
    links: &[SeededRiskSuccessorReceiptSelection<'_>],
) -> Result<(), StrategyRecoveryError> {
    use std::collections::HashSet;
    let mut receipts = HashSet::new();
    let mut scopes = HashSet::new();
    let mut digests = HashSet::new();
    let mut previous: Option<&Body> = None;
    for link in links {
        let receipt = link.receipt;
        receipt.encode()?;
        let b = &receipt.body;
        if link.sha256 != receipt.sha256() || !receipts.insert(link.sha256) {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        if let Some(a) = previous {
            if a.next != b.prior
                || a.owner_fingerprint != b.owner_fingerprint
                || a.configuration_sha256 != b.configuration_sha256
                || a.next_opening_captured_at > b.prior_closing_captured_at
            {
                return Err(StrategyRecoveryError::InvalidReceipt);
            }
        } else {
            scopes.insert(b.prior.boundary.run_scope);
            digests.extend(b.prior.digests());
        }
        if !scopes.insert(b.next.boundary.run_scope)
            || b.next.digests().into_iter().any(|d| !digests.insert(d))
        {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        previous = Some(b);
    }
    Ok(())
}

/// Issue only after complete fresh qualification of both selected runs.
/// Configuration is hashed canonically, with sorted initial parameters.
pub async fn inspect_seeded_risk_successor_receipt<S: Strategy, T: Strategy>(
    prior: SeededRiskSuccessorRun<'_, S>,
    next: SeededRiskSuccessorRun<'_, T>,
) -> Result<SeededRiskSuccessorReceipt, SuccessorInspectionError> {
    Ok(Box::pin(qualify_successor_with_overlap(prior, next))
        .await?
        .0)
}

pub(crate) async fn qualify_successor_with_overlap<S: Strategy, T: Strategy>(
    prior: SeededRiskSuccessorRun<'_, S>,
    next: SeededRiskSuccessorRun<'_, T>,
) -> Result<(SeededRiskSuccessorReceipt, crate::OpeningHistoryOverlap), SuccessorInspectionError> {
    let a = Run::selected(&prior);
    let n = Run::selected(&next);
    let e = prior.evidence.transition;
    let params = prior
        .selection
        .initial_params()
        .into_iter()
        .collect::<BTreeMap<_, _>>();
    let configuration_sha256 = digest(
        b"apexes-seeded-risk-successor-config-v1:",
        &(
            params,
            e.instruments,
            &e.conversion.instruments,
            e.registered_risk,
            e.market_monitor,
            e.margin_tiers,
        ),
    )?;
    let qualified = Box::pin(inspect_seeded_risk_successor(prior, next)).await?;
    let actual_handoff_state_sha256 = digest(
        b"apexes-seeded-risk-successor-actual-state-v1:",
        &(
            &qualified.prior_closing.registered_risk,
            &qualified.prior_closing.market_monitor,
            &qualified.prior_closing.margin_tiers,
        ),
    )?;
    let body = Body {
        version: 1,
        owner_fingerprint: qualified.prior.owner_fingerprint,
        configuration_sha256,
        prior: a,
        next: n,
        actual_handoff_state_sha256,
        prior_closing_captured_at: qualified.prior_closing.captured_at,
        prior_closing_retained_at: qualified.prior_closing_retained_at,
        next_opening_captured_at: qualified.next_opening.captured_at,
    };
    let sha256 = digest(DOMAIN, &body)?;
    let receipt = SeededRiskSuccessorReceipt { body, sha256 };
    receipt.encode()?;
    Ok((receipt, qualified.opening_history_overlap))
}

pub async fn requalify_seeded_risk_successor_receipt<S: Strategy, T: Strategy>(
    prior: SeededRiskSuccessorRun<'_, S>,
    next: SeededRiskSuccessorRun<'_, T>,
    selected: SeededRiskSuccessorReceiptSelection<'_>,
) -> Result<(), SuccessorInspectionError> {
    selected.receipt.encode()?;
    if selected.sha256 != selected.receipt.sha256()
        || *selected.receipt != Box::pin(inspect_seeded_risk_successor_receipt(prior, next)).await?
    {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    Ok(())
}
