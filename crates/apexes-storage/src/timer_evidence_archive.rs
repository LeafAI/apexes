//! Closed timer-evidence archive. This preserves opaque canonical evidence
//! bytes; the engine independently validates their receipt and causal ordering.
//! It is not a checkpoint, a timer scheduler, or a recovery authority.
use crate::StorageError;
use clickhouse::{Client, Row};
use serde::{Deserialize, Serialize};

const TABLE: &str = "timer_evidence_archive";
const DDL: &str = "
CREATE TABLE IF NOT EXISTS timer_evidence_archive
(
    session_id String,
    evidence_kind String,
    receipt_sha256 String,
    capture_json String
)
ENGINE = MergeTree
ORDER BY (session_id, evidence_kind)
";
pub const MAX_TIMER_EVIDENCE_BYTES: usize = 96 * 1024 * 1024;
const MAX_RESULT_BYTES: &str = "202375168"; // two bounded records plus framing

fn failure(reason: &str) -> StorageError {
    StorageError::QueryFailed {
        reason: reason.into(),
    }
}

fn key(session: &str, kind: &str) -> Result<(), StorageError> {
    if session.is_empty()
        || session.len() > 64
        || !session
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
        || !matches!(kind, "turns" | "pending" | "supplemental")
    {
        return Err(failure("invalid timer archive identity"));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct TimerEvidenceRecord {
    pub session_id: String,
    pub evidence_kind: String,
    pub receipt_sha256: String,
    pub capture_json: String,
}

impl TimerEvidenceRecord {
    pub fn validate(&self) -> Result<(), StorageError> {
        key(&self.session_id, &self.evidence_kind)?;
        if self.receipt_sha256.len() != 64
            || !self
                .receipt_sha256
                .bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
            || self.capture_json.is_empty()
            || self.capture_json.len() > MAX_TIMER_EVIDENCE_BYTES
        {
            return Err(failure("invalid timer archive record bounds"));
        }
        Ok(())
    }
}

/// A caller-selected database and login. Read-only credentials are required
/// for independent export; the client also requests readonly mode.
pub struct TimerEvidenceArchive {
    client: Client,
    readonly: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimerPublishOutcome {
    Inserted,
    AlreadyPresent,
}

impl TimerEvidenceArchive {
    pub fn open(url: &str, database: &str, user: &str, password: &str, readonly: bool) -> Self {
        let mut client = Client::default()
            .with_url(url)
            .with_database(database)
            .with_user(user)
            .with_password(password)
            .with_setting("max_execution_time", "30")
            .with_setting("max_result_bytes", MAX_RESULT_BYTES)
            .with_setting("result_overflow_mode", "throw");
        if readonly {
            client = client.with_setting("readonly", "1");
        } else {
            client = client.with_setting("async_insert", "0");
        }
        Self { client, readonly }
    }

    /// Only an explicitly authorized administrator provisions the table.
    /// Publication and export never implicitly create or repair it.
    pub async fn provision(&self) -> Result<(), StorageError> {
        if self.readonly {
            return Err(failure("read-only timer archive cannot provision"));
        }
        self.client
            .query(DDL)
            .execute()
            .await
            .map_err(|_| failure("timer archive provision failed"))
    }

    /// Read the entire selected record or refuse ambiguous physical rows.
    /// No DISTINCT, FINAL, timestamp preference, or fallback to another key.
    pub async fn read(
        &self,
        session: &str,
        kind: &str,
    ) -> Result<Option<TimerEvidenceRecord>, StorageError> {
        key(session, kind)?;
        let mut rows = self.client.query(
            "SELECT session_id, evidence_kind, receipt_sha256, capture_json FROM timer_evidence_archive WHERE session_id = ? AND evidence_kind = ? LIMIT 2"
        ).bind(session).bind(kind).fetch_all::<TimerEvidenceRecord>().await
            .map_err(|_| failure("timer archive read failed"))?;
        if rows.len() > 1 {
            return Err(failure("duplicate timer archive identity"));
        }
        if let Some(row) = rows.first() {
            row.validate()?;
            if row.session_id != session || row.evidence_kind != kind {
                return Err(failure("unexpected timer archive identity"));
            }
        }
        Ok(rows.pop())
    }

    /// Single writer per selected session/kind. Exact existing rows are
    /// idempotent; a failed/ambiguous insert is never retried here.
    pub async fn publish(
        &self,
        row: &TimerEvidenceRecord,
    ) -> Result<TimerPublishOutcome, StorageError> {
        if self.readonly {
            return Err(failure("read-only timer archive cannot publish"));
        }
        row.validate()?;
        if let Some(existing) = self.read(&row.session_id, &row.evidence_kind).await? {
            return if existing == *row {
                Ok(TimerPublishOutcome::AlreadyPresent)
            } else {
                Err(failure("timer archive conflicts with selected record"))
            };
        }
        let mut insert = self
            .client
            .insert::<TimerEvidenceRecord>(TABLE)
            .await
            .map_err(|_| failure("timer archive insert could not start"))?;
        insert
            .write(row)
            .await
            .map_err(|_| failure("timer archive insert failed"))?;
        insert
            .end()
            .await
            .map_err(|_| failure("timer archive insert acknowledgement failed"))?;
        if self
            .read(&row.session_id, &row.evidence_kind)
            .await?
            .as_ref()
            != Some(row)
        {
            return Err(failure("timer archive record not verified after insert"));
        }
        Ok(TimerPublishOutcome::Inserted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row() -> TimerEvidenceRecord {
        TimerEvidenceRecord {
            session_id: "session_1-a".into(),
            evidence_kind: "pending".into(),
            receipt_sha256: "a".repeat(64),
            capture_json: "{}".into(),
        }
    }

    #[test]
    fn archive_record_refuses_foreign_identity_and_out_of_bounds_payloads() {
        assert!(row().validate().is_ok());
        for bad in ["", "space name", "é", "../session", "s/1"] {
            let mut record = row();
            record.session_id = bad.into();
            assert!(record.validate().is_err());
        }
        let mut record = row();
        record.session_id = "a".repeat(65);
        assert!(record.validate().is_err());
        let mut record = row();
        record.evidence_kind = "checkpoint".into();
        assert!(record.validate().is_err());
        for bad in ["A".repeat(64), "g".repeat(64), "a".repeat(63)] {
            let mut record = row();
            record.receipt_sha256 = bad;
            assert!(record.validate().is_err());
        }
        let mut record = row();
        record.capture_json.clear();
        assert!(record.validate().is_err());
        record.capture_json = "a".repeat(MAX_TIMER_EVIDENCE_BYTES + 1);
        assert!(record.validate().is_err());
    }

    #[test]
    fn accepts_only_named_evidence_kinds() {
        for kind in ["turns", "pending", "supplemental"] {
            let mut record = row();
            record.evidence_kind = kind.into();
            assert!(record.validate().is_ok());
        }
    }
}
