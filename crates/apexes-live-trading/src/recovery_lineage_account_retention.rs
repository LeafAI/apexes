//! F04.02: bounded canonical retention and independently selected
//! historical inspection of the lineage-bound account query bracket.
//! Readback does not assert that the account is still quiescent.
use crate::{
    recovery_lineage_account::{LineageAccountReceipt, LineageAccountSelection, refused},
    recovery_lineage_inspection::inspect_recovery_lineage,
    strategy_recovery::{read_bounded_receipt_file, write_receipt_file},
};
use apexes_core::{ApexesError, MarketEvent};
use apexes_oms::OrderStore;
use apexes_strategy::Strategy;
use chrono::{DateTime, Utc};
use std::path::Path;

const MAX_BYTES: usize = 16 * 1024 * 1024;

impl LineageAccountReceipt {
    fn encode(&self) -> Result<Vec<u8>, ApexesError> {
        self.validate()?;
        let bytes = serde_json::to_vec(self).map_err(refused)?;
        if bytes.len() > MAX_BYTES {
            return Err(refused("receipt capacity"));
        }
        Ok(bytes)
    }

    /// Create a new private synced file, never overwrite. Retain sha256()
    /// independently of the file and the selected recovery database.
    pub fn write_new(&self, path: &Path) -> Result<(), ApexesError> {
        write_receipt_file(path, &self.encode()?).map_err(refused)
    }

    pub fn read_verified(path: &Path, expected_sha256: &str) -> Result<Self, ApexesError> {
        let bytes = read_bounded_receipt_file(path, MAX_BYTES).map_err(refused)?;
        Self::decode_verified(&bytes, expected_sha256)
    }

    pub fn decode_verified(bytes: &[u8], expected_sha256: &str) -> Result<Self, ApexesError> {
        if bytes.is_empty() || bytes.len() > MAX_BYTES {
            return Err(refused("receipt capacity"));
        }
        let receipt: Self = serde_json::from_slice(bytes).map_err(refused)?;
        if receipt.sha256() != expected_sha256 || receipt.encode()? != bytes {
            return Err(refused("independent digest or canonical encoding mismatch"));
        }
        Ok(receipt)
    }
}

/// Compare the historical account evidence at its original observation
/// time, not the present host clock. Reverify both exact lineage segments,
/// the selected instrument scope and the actual committed database.
/// This function never calls an exchange or alters startup authority.
pub async fn inspect_lineage_account<S: Strategy>(
    store: &mut OrderStore,
    ems_postgres_url: &str,
    selected: &LineageAccountSelection<'_>,
    receipt: &LineageAccountReceipt,
    independently_selected_sha256: &str,
    candidate: S,
    market: impl FnMut(&mut S, &MarketEvent, DateTime<Utc>) -> Result<(), ApexesError>,
) -> Result<(), ApexesError> {
    inspect_account_evidence(
        store,
        ems_postgres_url,
        selected,
        receipt,
        independently_selected_sha256,
    )
    .await?;
    inspect_recovery_lineage(
        store,
        ems_postgres_url,
        selected.original,
        selected.lineage,
        candidate,
        market,
    )
    .await?;
    store
        .verify_recovery_inventory_lease(
            selected.database,
            &selected.lineage.receipt().owner_sha256,
        )
        .await
        .map_err(refused)
}

pub(crate) async fn inspect_account_evidence(
    store: &mut OrderStore,
    ems_postgres_url: &str,
    selected: &LineageAccountSelection<'_>,
    receipt: &LineageAccountReceipt,
    independently_selected_sha256: &str,
) -> Result<crate::CollectedSpotEvidence, ApexesError> {
    selected.verify()?;
    receipt.validate()?;
    store
        .verify_recovery_inventory_lease(
            selected.database,
            &selected.lineage.receipt().owner_sha256,
        )
        .await
        .map_err(refused)?;
    if receipt.sha256() != independently_selected_sha256
        || receipt.body.lineage_sha256 != selected.lineage.receipt().sha256
        || receipt.body.database_sha256 != selected.database.sha256()
    {
        return Err(refused("account receipt selection mismatch"));
    }
    let evidence = selected
        .boundary
        .inspect_spot_collection_receipt(
            store,
            ems_postgres_url,
            selected.instruments,
            &receipt.body.collection,
            receipt.body.collection.sha256(),
        )
        .await
        .map_err(refused)?;
    selected.compare_wallet(&evidence)?;
    if evidence.window.terminal_window.started_at
        < selected
            .lineage
            .continuation()
            .timers
            .pending
            .pending
            .watermark
        || receipt
            .body
            .inspected_at
            .signed_duration_since(evidence.window.terminal_window.started_at)
            > crate::recovery_evidence_window::MAX_EVIDENCE_AGE
    {
        return Err(refused(
            "account evidence outside lineage observation window",
        ));
    }
    Ok(evidence)
}
