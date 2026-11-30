//! 1.1.2: opt-in lossless archive of acknowledged finalized DEX batches.
//! Logical identity is source + ordinal, not a legacy trade-table row.
use crate::StorageError;
use clickhouse::{Client, Row};
use serde::{Deserialize, Serialize};

const TABLE: &str = "finalized_dex_batches";
const DDL: &str = "
CREATE TABLE IF NOT EXISTS finalized_dex_batches
(
    source_id String,
    batch_index UInt64,
    batch_json String
)
ENGINE = MergeTree
ORDER BY (source_id, batch_index)
";
const MAX_SOURCE_BYTES: usize = 16 * 1024;
const MAX_BATCH_BYTES: usize = 8 * 1024 * 1024;

fn failure(reason: &str) -> StorageError {
    StorageError::QueryFailed {
        reason: reason.into(),
    }
}

fn validate_key(source_id: &str, batch_index: u64) -> Result<(), StorageError> {
    if source_id.is_empty() || source_id.len() > MAX_SOURCE_BYTES || batch_index >= 1024 {
        return Err(failure("invalid finalized DEX batch identity"));
    }
    Ok(())
}

/// Opaque exact journal record. Chain/source validation belongs to the
/// journal producer; this store preserves bytes and detects conflicts.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct FinalizedDexBatchRecord {
    pub source_id: String,
    pub batch_index: u64,
    pub batch_json: String,
}

impl FinalizedDexBatchRecord {
    fn validate(&self) -> Result<(), StorageError> {
        validate_key(&self.source_id, self.batch_index)?;
        if self.batch_json.is_empty() || self.batch_json.len() > MAX_BATCH_BYTES {
            return Err(failure("invalid finalized DEX batch payload size"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DexPublishOutcome {
    Inserted,
    AlreadyPresent,
}

/// Single-endpoint, caller-serialized publication. Exact physical replay
/// rows are logically identical; distinct payloads for one key fail closed.
/// No multiwriter exclusion, cross-replica consistency or automatic retry.
pub struct FinalizedDexStore {
    client: Client,
}

impl FinalizedDexStore {
    pub async fn new(url: &str) -> Result<Self, StorageError> {
        let store = Self::open_existing(url);
        store.client.query(DDL).execute().await?;
        Ok(store)
    }

    /// Open a pre-existing archive without issuing DDL. Callers requiring
    /// read-only access must also use read-only ClickHouse credentials.
    pub fn open_existing(url: &str) -> Self {
        let client = Client::default()
            .with_url(url)
            .with_setting("async_insert", "0")
            .with_setting("max_execution_time", "30")
            .with_setting("max_result_bytes", "33554432")
            .with_setting("result_overflow_mode", "throw");
        Self { client }
    }

    /// Return the sole logical record, rejecting conflicting payloads.
    /// Exact duplicate physical rows collapse only at this read boundary.
    pub async fn read_batch(
        &self,
        source_id: &str,
        batch_index: u64,
    ) -> Result<Option<FinalizedDexBatchRecord>, StorageError> {
        validate_key(source_id, batch_index)?;
        let mut rows = self.client.query(
            "SELECT DISTINCT source_id, batch_index, batch_json FROM finalized_dex_batches WHERE source_id = ? AND batch_index = ? LIMIT 2"
        ).bind(source_id).bind(batch_index).fetch_all::<FinalizedDexBatchRecord>().await?;
        if rows.len() > 1 {
            return Err(failure("conflicting finalized DEX batch payloads"));
        }
        if let Some(row) = rows.first() {
            row.validate()?;
            if row.source_id != source_id || row.batch_index != batch_index {
                return Err(failure("unexpected finalized DEX batch identity"));
            }
        }
        Ok(rows.pop())
    }

    /// Avoid a second insert when an exact record is already visible.
    /// An ambiguous write returns an error; the caller must reconcile
    /// against the same endpoint before explicitly attempting replay.
    pub async fn publish(
        &self,
        record: &FinalizedDexBatchRecord,
    ) -> Result<DexPublishOutcome, StorageError> {
        record.validate()?;
        if let Some(existing) = self
            .read_batch(&record.source_id, record.batch_index)
            .await?
        {
            return if existing == *record {
                Ok(DexPublishOutcome::AlreadyPresent)
            } else {
                Err(failure(
                    "finalized DEX batch conflicts with archived record",
                ))
            };
        }
        let mut insert = self.client.insert::<FinalizedDexBatchRecord>(TABLE).await?;
        insert.write(record).await?;
        insert.end().await?;
        if self
            .read_batch(&record.source_id, record.batch_index)
            .await?
            .as_ref()
            != Some(record)
        {
            return Err(failure("finalized DEX batch not verified after insert"));
        }
        Ok(DexPublishOutcome::Inserted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_bounds_are_checked_before_use() {
        let mut record = FinalizedDexBatchRecord {
            source_id: "source".into(),
            batch_index: 0,
            batch_json: "[]".into(),
        };
        assert!(record.validate().is_ok());
        record.batch_index = 1024;
        assert!(record.validate().is_err());
        record.batch_index = 0;
        record.batch_json.clear();
        assert!(record.validate().is_err());
        record.batch_json = "[]".into();
        record.source_id = "x".repeat(MAX_SOURCE_BYTES + 1);
        assert!(record.validate().is_err());
    }
}

#[cfg(test)]
mod live_tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires isolated ClickHouse at localhost:8123"]
    async fn exact_replay_does_not_insert_again_and_conflicting_rows_are_refused() {
        let store = FinalizedDexStore::new("http://localhost:8123")
            .await
            .unwrap();
        let source_id = format!(
            "dex-store-test-{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap()
        );
        let record = FinalizedDexBatchRecord {
            source_id: source_id.clone(),
            batch_index: 0,
            batch_json: r#"{"quantity":"0.002949523577358361","headers":[1],"events":[]}"#.into(),
        };
        assert!(store.read_batch(&source_id, 0).await.unwrap().is_none());
        assert_eq!(
            store.publish(&record).await.unwrap(),
            DexPublishOutcome::Inserted
        );
        assert_eq!(
            store.publish(&record).await.unwrap(),
            DexPublishOutcome::AlreadyPresent
        );
        let physical_count = || async {
            store.client.query("SELECT count() FROM finalized_dex_batches WHERE source_id = ? AND batch_index = 0")
                .bind(&source_id).fetch_one::<u64>().await.unwrap()
        };
        assert_eq!(physical_count().await, 1);
        let mut conflict = record.clone();
        conflict.batch_json = "{}".into();
        assert!(store.publish(&conflict).await.is_err());
        assert_eq!(physical_count().await, 1);
        // Simulate the observable aftermath of an ambiguous identical insert.
        let mut insert = store
            .client
            .insert::<FinalizedDexBatchRecord>(TABLE)
            .await
            .unwrap();
        insert.write(&record).await.unwrap();
        insert.end().await.unwrap();
        assert_eq!(physical_count().await, 2);
        assert_eq!(
            store.read_batch(&source_id, 0).await.unwrap(),
            Some(record.clone())
        );
        assert_eq!(
            store.publish(&record).await.unwrap(),
            DexPublishOutcome::AlreadyPresent
        );
        assert_eq!(physical_count().await, 2);
        // A distinct payload cannot be silently collapsed by the read path.
        let mut insert = store
            .client
            .insert::<FinalizedDexBatchRecord>(TABLE)
            .await
            .unwrap();
        insert.write(&conflict).await.unwrap();
        insert.end().await.unwrap();
        assert!(store.read_batch(&source_id, 0).await.is_err());
        assert!(store.publish(&record).await.is_err());
        assert_eq!(physical_count().await, 3);
    }
}
