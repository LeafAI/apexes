//! F04.05 durable detached periodic evidence, never a recovery permit.
use crate::{
    StrategyRecoveryError,
    periodic_extension::qualify_periodic_extension,
    strategy_recovery::{read_bounded_receipt_file, write_receipt_file},
};
use apexes_backtest::{
    periodic_capture::PeriodicCandidate,
    periodic_commitment::{
        PeriodicCandidateSelection, PeriodicCommitmentError, compare_periodic_extension,
    },
};
use apexes_oms::OrderManager;
use apexes_strategy::{
    PeriodicExecutionPrefix,
    checkpoint::{CheckpointReceipt, StateCursor},
};
use serde::{Deserialize, Serialize};
use std::path::Path;

const MAGIC: &[u8; 8] = b"APXPC001";
const FRAME_BYTES: usize = 20;
const MAX_BYTES: usize = 32 * 1024 * 1024;
const MAX_HEADER_BYTES: usize = 4 * 1024 * 1024;

type Result<T> = std::result::Result<T, StrategyRecoveryError>;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    version: u32,
    predecessor: CheckpointReceipt,
    cursor: StateCursor,
    execution: PeriodicExecutionPrefix,
    sha256: String,
}

/// The file contains both exact canonical payloads. Its digest is the
/// existing candidate commitment, not a new acknowledged checkpoint.
#[derive(Debug, Clone)]
pub struct PeriodicCandidateReceipt {
    candidate: PeriodicCandidate,
    sha256: String,
}

#[derive(Clone, Copy)]
pub struct PeriodicCandidateReceiptSelection<'a> {
    pub receipt: &'a PeriodicCandidateReceipt,
    pub sha256: &'a str,
}

impl PeriodicCandidateReceipt {
    /// Seal only a candidate whose separately selected commitment verifies.
    /// This does not establish the provenance of caller-supplied evidence.
    pub fn seal(selected: PeriodicCandidateSelection<'_>) -> Result<Self> {
        selected
            .verify()
            .map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        let receipt = Self {
            candidate: selected.candidate.clone(),
            sha256: selected.sha256.to_owned(),
        };
        receipt.encode()?;
        Ok(receipt)
    }

    pub fn sha256(&self) -> &str {
        &self.sha256
    }
    pub fn candidate(&self) -> &PeriodicCandidate {
        &self.candidate
    }

    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        use StrategyRecoveryError::InvalidReceipt;
        PeriodicCandidateSelection {
            candidate: &self.candidate,
            sha256: &self.sha256,
        }
        .verify()
        .map_err(|_| InvalidReceipt)?;
        let c = &self.candidate;
        let header = serde_json::to_vec(&Header {
            version: 1,
            predecessor: c.predecessor.clone(),
            cursor: c.cursor,
            execution: c.execution.clone(),
            sha256: self.sha256.clone(),
        })
        .map_err(|_| InvalidReceipt)?;
        let sizes = [header.len(), c.envelope.len(), c.observation_bytes.len()];
        let total = sizes
            .iter()
            .try_fold(FRAME_BYTES, |n, size| n.checked_add(*size))
            .ok_or(InvalidReceipt)?;
        if header.len() > MAX_HEADER_BYTES || total > MAX_BYTES {
            return Err(InvalidReceipt);
        }
        let mut bytes = Vec::with_capacity(total);
        bytes.extend_from_slice(MAGIC);
        for size in sizes {
            bytes.extend_from_slice(
                &u32::try_from(size)
                    .map_err(|_| InvalidReceipt)?
                    .to_be_bytes(),
            );
        }
        bytes.extend_from_slice(&header);
        bytes.extend_from_slice(&c.envelope);
        bytes.extend_from_slice(&c.observation_bytes);
        Ok(bytes)
    }

    /// No overwrite, fsync the file and containing directory.
    pub fn write_new(&self, path: &Path) -> Result<()> {
        write_receipt_file(path, &self.encode()?)
    }

    /// Reopen only the exact selected digest, strict framing and canonical
    /// header and payloads. No database or startup claim is changed.
    pub fn read(path: &Path, selected_sha256: &str) -> Result<Self> {
        let bytes = read_bounded_receipt_file(path, MAX_BYTES)?;
        Self::decode(&bytes, selected_sha256)
    }

    fn decode(bytes: &[u8], selected_sha256: &str) -> Result<Self> {
        use StrategyRecoveryError::InvalidReceipt;
        if bytes.len() < FRAME_BYTES || bytes.len() > MAX_BYTES || !bytes.starts_with(MAGIC) {
            return Err(InvalidReceipt);
        }
        let length = |offset: usize| -> Result<usize> {
            let field: [u8; 4] = bytes
                .get(offset..offset + 4)
                .ok_or(InvalidReceipt)?
                .try_into()
                .map_err(|_| InvalidReceipt)?;
            usize::try_from(u32::from_be_bytes(field)).map_err(|_| InvalidReceipt)
        };
        let header_len = length(8)?;
        let envelope_len = length(12)?;
        let capture_len = length(16)?;
        if header_len == 0 || header_len > MAX_HEADER_BYTES || envelope_len == 0 || capture_len == 0
        {
            return Err(InvalidReceipt);
        }
        let header_end = FRAME_BYTES.checked_add(header_len).ok_or(InvalidReceipt)?;
        let envelope_end = header_end.checked_add(envelope_len).ok_or(InvalidReceipt)?;
        if envelope_end.checked_add(capture_len) != Some(bytes.len()) {
            return Err(InvalidReceipt);
        }
        let header: Header =
            serde_json::from_slice(&bytes[FRAME_BYTES..header_end]).map_err(|_| InvalidReceipt)?;
        if header.version != 1
            || header.sha256 != selected_sha256
            || serde_json::to_vec(&header).map_err(|_| InvalidReceipt)?
                != bytes[FRAME_BYTES..header_end]
        {
            return Err(InvalidReceipt);
        }
        let receipt = Self {
            candidate: PeriodicCandidate {
                predecessor: header.predecessor,
                cursor: header.cursor,
                execution: header.execution,
                envelope: bytes[header_end..envelope_end].to_vec(),
                observation_bytes: bytes[envelope_end..].to_vec(),
            },
            sha256: header.sha256,
        };
        PeriodicCandidateSelection {
            candidate: &receipt.candidate,
            sha256: selected_sha256,
        }
        .verify()
        .map_err(|_| InvalidReceipt)?;
        Ok(receipt)
    }
}

impl<'a> PeriodicCandidateReceiptSelection<'a> {
    fn selected(
        self,
    ) -> std::result::Result<PeriodicCandidateSelection<'a>, PeriodicCommitmentError> {
        if self.receipt.sha256() != self.sha256 {
            return Err(PeriodicCommitmentError::Digest);
        }
        Ok(PeriodicCandidateSelection {
            candidate: self.receipt.candidate(),
            sha256: self.sha256,
        })
    }
}

/// Offline exact extension only. Separately selected digests do not
/// certify collection time or external source provenance.
pub fn compare_periodic_receipt_extension(
    earlier: PeriodicCandidateReceiptSelection<'_>,
    later: PeriodicCandidateReceiptSelection<'_>,
) -> std::result::Result<(), PeriodicCommitmentError> {
    compare_periodic_extension(earlier.selected()?, later.selected()?)
}

/// Reopened receipt comparison plus fresh locked later-execution
/// qualification of the still-running original manager.
pub async fn qualify_periodic_receipt_extension(
    manager: &mut OrderManager,
    earlier: PeriodicCandidateReceiptSelection<'_>,
    later: PeriodicCandidateReceiptSelection<'_>,
) -> std::result::Result<(), PeriodicCommitmentError> {
    qualify_periodic_extension(manager, earlier.selected()?, later.selected()?).await
}
