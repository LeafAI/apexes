//! F04.05 detached candidate integrity and historical extension comparison.
//! Neither an independent digest nor a comparison creates startup authority.
use crate::{observation_receipt::CapturedObservations, periodic_capture::PeriodicCandidate};
use apexes_strategy::checkpoint::{CheckpointReceipt, StateCursor, verify_checkpoint};
use serde::Serialize;
use sha2::{Digest, Sha256};

const DOMAIN: &[u8] = b"apexes-periodic-candidate-v1:";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeriodicCommitmentError {
    Invalid,
    Digest,
    Extension,
    FreshInspection,
}

#[derive(Serialize)]
struct Body<'a> {
    version: u32,
    predecessor: &'a CheckpointReceipt,
    cursor: StateCursor,
    envelope_sha256: String,
    capture_sha256: String,
    execution: &'a apexes_strategy::PeriodicExecutionPrefix,
}

/// The caller retains the digest separately from the detached candidate.
#[derive(Clone, Copy)]
pub struct PeriodicCandidateSelection<'a> {
    pub candidate: &'a PeriodicCandidate,
    pub sha256: &'a str,
}

impl PeriodicCandidate {
    /// Recompute the canonical commitment to the complete detached evidence.
    /// This does not prove when the bytes were collected.
    pub fn commitment_sha256(&self) -> Result<String, PeriodicCommitmentError> {
        self.commitment().map(|(sha256, _)| sha256)
    }

    pub(crate) fn commitment(&self) -> Result<(String, usize), PeriodicCommitmentError> {
        use PeriodicCommitmentError::Invalid;
        if self
            .envelope
            .len()
            .saturating_add(self.observation_bytes.len())
            > crate::periodic_capture::MAX_RETAINED_BYTES
            || self.cursor.ordinal <= self.predecessor.cursor.ordinal
            || self.cursor.observed_at < self.predecessor.cursor.observed_at
            || self.predecessor.cursor.ordinal == 0
            || self.predecessor.envelope_sha256.len() != 64
            || !self
                .predecessor
                .envelope_sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || !self.execution.valid_rows()
        {
            return Err(Invalid);
        }
        verify_checkpoint(&self.envelope, &self.predecessor.identity, self.cursor)
            .map_err(|_| Invalid)?;
        let capture = CapturedObservations::decode_durable(
            &self.observation_bytes,
            self.predecessor.cursor,
            self.cursor,
        )
        .map_err(|_| Invalid)?;
        if capture.opening_risk.is_none()
            || capture.closing_risk_captured_at.is_none()
            || capture.equity_observations.is_none()
            || capture.order_acceptances.is_none()
            || capture.risk_fill_observations.is_none()
            || capture.margin_ticks.is_none()
        {
            return Err(Invalid);
        }
        let prefixes = capture.fill_observation_prefixes.as_ref().ok_or(Invalid)?;
        let mut rows = self.execution.rows.fills.iter().collect::<Vec<_>>();
        rows.sort_unstable_by_key(|r| r.delivery_sequence);
        if prefixes.len() != rows.len()
            || !prefixes.iter().zip(rows).all(|(p, r)| p.fill_id.0 == r.id)
        {
            return Err(Invalid);
        }
        let body = Body {
            version: 1,
            predecessor: &self.predecessor,
            cursor: self.cursor,
            envelope_sha256: format!("{:x}", Sha256::digest(&self.envelope)),
            capture_sha256: format!("{:x}", Sha256::digest(&self.observation_bytes)),
            execution: &self.execution,
        };
        let mut hash = Sha256::new();
        hash.update(DOMAIN);
        let encoded = serde_json::to_vec(&body).map_err(|_| Invalid)?;
        if encoded
            .len()
            .saturating_add(self.envelope.len())
            .saturating_add(self.observation_bytes.len())
            > crate::periodic_capture::MAX_RETAINED_BYTES
        {
            return Err(Invalid);
        }
        hash.update(&encoded);
        Ok((format!("{:x}", hash.finalize()), encoded.len()))
    }
}

impl PeriodicCandidateSelection<'_> {
    pub fn verify(&self) -> Result<(), PeriodicCommitmentError> {
        if self.candidate.commitment_sha256()? != self.sha256 {
            return Err(PeriodicCommitmentError::Digest);
        }
        Ok(())
    }
}

/// Compare separately selected historical evidence. This is only
/// structural extension; callers requiring current database provenance
/// must additionally obtain a fresh locked inspection of the later prefix.
pub fn compare_periodic_extension(
    earlier: PeriodicCandidateSelection<'_>,
    later: PeriodicCandidateSelection<'_>,
) -> Result<(), PeriodicCommitmentError> {
    use PeriodicCommitmentError::Extension;
    earlier.verify()?;
    later.verify()?;
    let a = earlier.candidate;
    let b = later.candidate;
    if a.predecessor != b.predecessor
        || a.cursor.ordinal >= b.cursor.ordinal
        || a.cursor.observed_at > b.cursor.observed_at
        || !b.execution.extends_rows(&a.execution)
    {
        return Err(Extension);
    }
    let ac =
        CapturedObservations::decode_durable(&a.observation_bytes, a.predecessor.cursor, a.cursor)
            .map_err(|_| Extension)?;
    let bc =
        CapturedObservations::decode_durable(&b.observation_bytes, b.predecessor.cursor, b.cursor)
            .map_err(|_| Extension)?;
    fn extends<T: PartialEq>(a: &Option<Vec<T>>, b: &Option<Vec<T>>) -> bool {
        match (a, b) {
            (Some(a), Some(b)) => b.starts_with(a),
            (None, None) => true,
            _ => false,
        }
    }
    let a_fees = ac
        .ledger
        .as_ref()
        .and_then(|l| l.fee_valuation.as_ref())
        .and_then(|f| f.decisions.as_ref());
    let b_fees = bc
        .ledger
        .as_ref()
        .and_then(|l| l.fee_valuation.as_ref())
        .and_then(|f| f.decisions.as_ref());
    if !match (a_fees, b_fees) {
        (Some(a), Some(b)) => b.starts_with(a),
        _ => false,
    } || ac.receipt.clock != bc.receipt.clock
        || ac.margin_tiers != bc.margin_tiers
        || ac.market_monitor_unqualified != bc.market_monitor_unqualified
        || ac.margin_monitor_unqualified != bc.margin_monitor_unqualified
        || ac.scope != bc.scope
        || ac.opening_risk != bc.opening_risk
        || ac.opening_ledger != bc.opening_ledger
        || !bc.records.starts_with(&ac.records)
        || !extends(&ac.fill_observation_prefixes, &bc.fill_observation_prefixes)
        || !extends(&ac.equity_observations, &bc.equity_observations)
        || !extends(&ac.order_acceptances, &bc.order_acceptances)
        || !extends(&ac.risk_fill_observations, &bc.risk_fill_observations)
        || !extends(&ac.margin_ticks, &bc.margin_ticks)
    {
        return Err(Extension);
    }
    Ok(())
}
