//! 1.1.2: explicit, bounded export and verified historical reads of committed journal records.
use crate::{
    FinalizedTradeJournal, FinalizedV3EventBatch,
    journal::{MAX_BATCHES, MAX_BYTES, decode_archive_prefix},
};
use apexes_storage::FinalizedDexStore;
use std::time::Duration;

/// Copy up to 16 batches to the exact ClickHouse archive. Returns the
/// next offset only after every requested batch is read-back verified.
/// On error restart from the original offset after reconciliation; exact
/// visible records are acknowledged without another insert. No journal
/// cursor is advanced or pruned by export. Start at zero for a new sink.
pub async fn archive_finalized_dex(
    journal: &mut FinalizedTradeJournal,
    store: &FinalizedDexStore,
    start: usize,
    max_batches: u8,
) -> Result<usize, String> {
    let records = journal.archive_records(start, max_batches)?;
    for record in &records {
        tokio::time::timeout(Duration::from_secs(60), store.publish(record))
            .await
            .map_err(|_| {
                format!(
                    "DEX archive batch {} timed out; reconciliation required",
                    record.batch_index
                )
            })?
            .map_err(|_| {
                format!(
                    "DEX archive batch {} not verified; reconciliation required",
                    record.batch_index
                )
            })?;
    }
    Ok(start + records.len())
}

/// Read an explicitly sized, contiguous archive prefix from ordinal zero.
/// No partial result on missing/conflicting batches, malformed payloads,
/// discontinuous headers or duplicate IDs. The requested count is caller
/// knowledge, not a proof of the archive tail or upstream completeness.
/// Use the same single endpoint as the writer. No inserts or journal access.
pub async fn read_finalized_dex_prefix(
    store: &FinalizedDexStore,
    source_id: &str,
    batch_count: u16,
) -> Result<Vec<FinalizedV3EventBatch>, String> {
    if batch_count == 0 || usize::from(batch_count) > MAX_BATCHES || source_id.len() > 16 * 1024 {
        return Err("invalid DEX archive read budget".into());
    }
    // Validate source before any network requests (empty prefix is internal only).
    decode_archive_prefix(source_id, Vec::new())?;
    tokio::time::timeout(Duration::from_secs(120), async {
        let mut records = Vec::with_capacity(usize::from(batch_count));
        let mut bytes = 0usize;
        for index in 0..u64::from(batch_count) {
            let record = store
                .read_batch(source_id, index)
                .await
                .map_err(|_| format!("DEX archive batch {index} not verified"))?
                .ok_or_else(|| format!("DEX archive batch {index} missing"))?;
            bytes = bytes
                .checked_add(record.batch_json.len())
                .ok_or("DEX archive size overflow")?;
            if bytes as u64 > MAX_BYTES {
                return Err("DEX archive prefix exceeds byte bound".into());
            }
            records.push(record);
        }
        decode_archive_prefix(source_id, records)
    })
    .await
    .map_err(|_| "DEX archive read timed out")?
}
