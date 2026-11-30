//! 1.1.2: explicit, bounded downstream export of committed journal records.
use crate::FinalizedTradeJournal;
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
