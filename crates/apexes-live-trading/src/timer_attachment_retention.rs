//! Exclusive durable prepublication selection for a managed timer stop.
//! The file records an independently retained *proposal*, never commit
//! acknowledgement or restart authority.
use crate::timer_checkpoint_attachment::{
    MAX_ATTACHMENT_BYTES, TimerAttachmentError, TimerAttachmentSelection, attachment_sha256,
    decode_attachment, proposed_boundary,
};
use apexes_backtest::supplemental_timer_evidence::SupplementalTimerReceipt;
use apexes_core::Venue;
use apexes_oms::CoherentCheckpointReceipt;
use apexes_strategy::{PeriodicExecutionPrefix, checkpoint::CheckpointReceipt};
use serde::{Deserialize, Serialize};
use std::path::Path;

const MAGIC: &[u8; 8] = b"APXTR001";
const FRAME: usize = 12;
const MAX_HEADER: usize = 4 * 1024 * 1024;
const MAX_FILE: usize = FRAME + MAX_HEADER + MAX_ATTACHMENT_BYTES;

#[derive(Debug, thiserror::Error)]
pub enum TimerRetentionError {
    #[error("timer selection framing, digest, capacity or canonical encoding refused")]
    Encoding,
    #[error("independent timer attachment refused: {0}")]
    Attachment(#[from] TimerAttachmentError),
    #[error("timer selection file refused: {0}")]
    File(#[from] crate::StrategyRecoveryError),
}
type Result<T> = std::result::Result<T, TimerRetentionError>;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    version: u32,
    predecessor: CheckpointReceipt,
    closing: CheckpointReceipt,
    execution: PeriodicExecutionPrefix,
    timer: SupplementalTimerReceipt,
    scope: Vec<(Venue, String)>,
    proposed: CoherentCheckpointReceipt,
}

impl Header {
    fn selection(&self) -> TimerAttachmentSelection<'_> {
        TimerAttachmentSelection {
            predecessor: &self.predecessor,
            closing: &self.closing,
            execution: &self.execution,
            timer: &self.timer,
            scope: &self.scope,
        }
    }

    fn verify(&self, attachment: &[u8]) -> Result<()> {
        if self.version != 1
            || proposed_boundary(&self.selection(), &attachment_sha256(attachment))?
                != self.proposed
        {
            return Err(TimerRetentionError::Encoding);
        }
        decode_attachment(
            attachment,
            &attachment_sha256(attachment),
            &self.selection(),
        )?;
        Ok(())
    }
}

/// Independent proposal and exact bytes, verified against an externally
/// retained digest. The caller must still inspect the committed database.
pub struct RetainedTimerAttachment {
    file_sha256: String,
    header: Header,
    attachment: Vec<u8>,
}

impl RetainedTimerAttachment {
    /// Exact independently selected canonical proposal file digest.
    pub fn file_sha256(&self) -> &str {
        &self.file_sha256
    }
    pub fn selection(&self) -> TimerAttachmentSelection<'_> {
        self.header.selection()
    }
    pub fn proposed(&self) -> &CoherentCheckpointReceipt {
        &self.header.proposed
    }
    pub fn attachment(&self) -> &[u8] {
        &self.attachment
    }

    /// Bound input before decoding, require the original independent file
    /// digest, then verify canonical metadata and the selected attachment.
    pub fn read_verified(path: &Path, expected_sha256: &str) -> Result<Self> {
        use TimerRetentionError::Encoding;
        let bytes = crate::strategy_recovery::read_bounded_receipt_file(path, MAX_FILE)?;
        if bytes.len() < FRAME
            || &bytes[..8] != MAGIC
            || attachment_sha256(&bytes) != expected_sha256
        {
            return Err(Encoding);
        }
        let n = u32::from_be_bytes(bytes[8..FRAME].try_into().map_err(|_| Encoding)?) as usize;
        if n == 0 || n > MAX_HEADER {
            return Err(Encoding);
        }
        let end = FRAME.checked_add(n).ok_or(Encoding)?;
        let raw_header = bytes.get(FRAME..end).ok_or(Encoding)?;
        let attachment = bytes.get(end..).ok_or(Encoding)?;
        if attachment.is_empty() || attachment.len() > MAX_ATTACHMENT_BYTES {
            return Err(Encoding);
        }
        let header: Header = serde_json::from_slice(raw_header).map_err(|_| Encoding)?;
        if serde_json::to_vec(&header).map_err(|_| Encoding)? != raw_header {
            return Err(Encoding);
        }
        header.verify(attachment)?;
        Ok(Self {
            file_sha256: expected_sha256.to_owned(),
            header,
            attachment: attachment.to_vec(),
        })
    }
}

/// Verify all independently selected inputs before opening a new private
/// file; sync its contents and parent directory. Return the exact file
/// digest for independent retention. A failed write may leave a partial
/// new file, never overwrite/retry it as if acknowledged.
pub fn retain_proposed_timer_attachment(
    path: &Path,
    selected: &TimerAttachmentSelection<'_>,
    attachment: &[u8],
    proposed: &CoherentCheckpointReceipt,
) -> Result<String> {
    use TimerRetentionError::Encoding;
    if attachment.is_empty() || attachment.len() > MAX_ATTACHMENT_BYTES {
        return Err(Encoding);
    }
    if selected.scope.len() > 128 || !selected.execution.valid_rows() {
        return Err(Encoding);
    }
    let header = Header {
        version: 1,
        predecessor: selected.predecessor.clone(),
        closing: selected.closing.clone(),
        execution: selected.execution.clone(),
        timer: selected.timer.clone(),
        scope: selected.scope.to_vec(),
        proposed: proposed.clone(),
    };
    header.verify(attachment)?;
    let encoded = serde_json::to_vec(&header).map_err(|_| Encoding)?;
    if encoded.len() > MAX_HEADER {
        return Err(Encoding);
    }
    let mut bytes = Vec::with_capacity(FRAME + encoded.len() + attachment.len());
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(
        &u32::try_from(encoded.len())
            .map_err(|_| Encoding)?
            .to_be_bytes(),
    );
    bytes.extend_from_slice(&encoded);
    bytes.extend_from_slice(attachment);
    let digest = attachment_sha256(&bytes);
    crate::strategy_recovery::write_receipt_file(path, &bytes)?;
    Ok(digest)
}
