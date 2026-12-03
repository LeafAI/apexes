//! Portable historical journal integrity evidence. Not release authorization.
use super::{
    Decision, PromotionError, PromotionSnapshot, invalid,
    journal::{Command, Entry},
    label,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    io::{Read, Write},
};

pub(super) const MAX_ROWS: i64 = 10_000;
pub(super) const MAX_RAW_BYTES: usize = 32 * 1024 * 1024;
pub const MAX_AUDIT_WIRE_BYTES: usize = 128 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuditSelection {
    pub strategy: String,
    pub sequence: i64,
    pub sha256: String,
}
impl AuditSelection {
    pub fn validate(&self) -> Result<(), PromotionError> {
        if !label(&self.strategy)
            || !(0..=MAX_ROWS).contains(&self.sequence)
            || self.sha256.len() != 64
            || !self
                .sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(invalid("invalid audit selection"));
        }
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromotionAudit {
    pub(super) schema_version: u32,
    pub(super) strategy: String,
    pub(super) rows: Vec<(i64, String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuditReport {
    pub selection: AuditSelection,
    pub applied: usize,
    pub refused: usize,
    pub historical_snapshot: PromotionSnapshot,
}

impl PromotionAudit {
    pub(super) fn replay(&self) -> Result<AuditReport, PromotionError> {
        if self.schema_version != 1 || !label(&self.strategy) || self.rows.len() > MAX_ROWS as usize
        {
            return Err(invalid("invalid audit scope"));
        }
        let mut raw = 0usize;
        let mut digest = Sha256::new();
        digest.update(b"apexes-promotion-audit-v1\0");
        let frame = |digest: &mut Sha256, bytes: &[u8]| {
            digest.update((bytes.len() as u64).to_be_bytes());
            digest.update(bytes);
        };
        frame(&mut digest, self.strategy.as_bytes());
        let mut snapshot = PromotionSnapshot::default();
        let mut operations = BTreeSet::new();
        let mut applied = 0;
        for (i, (ordinal, operation, encoded)) in self.rows.iter().enumerate() {
            raw = raw
                .saturating_add(operation.len())
                .saturating_add(encoded.len());
            if raw > MAX_RAW_BYTES
                || *ordinal != i as i64 + 1
                || !label(operation)
                || !operations.insert(operation)
            {
                return Err(invalid(
                    "invalid audit journal sequence, identity or capacity",
                ));
            }
            let entry: Entry = serde_json::from_str(encoded)?;
            let binding = match &entry.command {
                Command::Approve { approval } => &approval.release,
                Command::Activate { release, .. } => release,
            };
            if binding.strategy != self.strategy
                || snapshot.apply(&entry.command, entry.at_ms) != entry.decision
            {
                return Err(invalid("audit journal replay mismatch"));
            }
            if entry.decision == Decision::Applied {
                applied += 1;
            }
            digest.update(ordinal.to_be_bytes());
            frame(&mut digest, operation.as_bytes());
            frame(&mut digest, encoded.as_bytes());
        }
        Ok(AuditReport {
            selection: AuditSelection {
                strategy: self.strategy.clone(),
                sequence: self.rows.len() as i64,
                sha256: format!("{:x}", digest.finalize()),
            },
            applied,
            refused: self.rows.len() - applied,
            historical_snapshot: snapshot,
        })
    }
    pub fn verify(&self, selected: &AuditSelection) -> Result<AuditReport, PromotionError> {
        selected.validate()?;
        let report = self.replay()?;
        if &report.selection != selected {
            return Err(invalid("audit selection mismatch"));
        }
        Ok(report)
    }
    /// Serialize only an independently selected, verified audit. Bound the
    /// output including JSON escaping, not just the raw journal text.
    pub fn encode(&self, selected: &AuditSelection) -> Result<Vec<u8>, PromotionError> {
        self.verify(selected)?;
        let mut writer = BoundedWriter(Vec::new());
        serde_json::to_writer(&mut writer, self)?;
        Ok(writer.0)
    }

    pub fn decode(reader: impl Read, selected: &AuditSelection) -> Result<Self, PromotionError> {
        selected.validate()?;
        let mut bytes = Vec::new();
        reader
            .take(MAX_AUDIT_WIRE_BYTES as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| invalid("audit read failed"))?;
        if bytes.len() > MAX_AUDIT_WIRE_BYTES {
            return Err(invalid("audit wire capacity exceeded"));
        }
        let audit: Self = serde_json::from_slice(&bytes)?;
        audit.verify(selected)?;
        Ok(audit)
    }
}

struct BoundedWriter(Vec<u8>);
impl Write for BoundedWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > MAX_AUDIT_WIRE_BYTES.saturating_sub(self.0.len()) {
            return Err(std::io::Error::other("audit wire capacity exceeded"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
