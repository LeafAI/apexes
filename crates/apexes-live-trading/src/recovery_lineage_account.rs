//! F04.02: read-only account evidence selected against an exact detached
//! timer lineage. A historical bracket is not exchange fencing, continuous
//! quiescence, funding provenance, or live recovery authority.
use crate::{
    CoherentRecoverySelection, CollectedSpotEvidence, EvidenceWindow, SpotCollectionReceipt,
    recovery_collection_receipt::digest,
    recovery_lineage_inspection::{basic_ledger, inspect_recovery_lineage},
    recovery_lineage_retention::RetainedRecoveryLineage,
    timer_attachment_retention::RetainedTimerAttachment,
};
use apexes_core::{ApexesError, AssetClass, Instrument, MarketEvent, Venue};
use apexes_oms::{ConnectedDatabaseIdentity, OrderStore, SpotEvidenceSource};
use apexes_strategy::Strategy;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashSet,
    time::{Duration, Instant},
};

pub(crate) fn refused(error: impl std::fmt::Display) -> ApexesError {
    ApexesError::InvalidBacktestConfig {
        reason: format!("recovery lineage account: {error}"),
    }
}

/// Independently selected inputs, including original constructor overrides
/// and exact instrument definitions rather than a discovered database head.
pub struct LineageAccountSelection<'a> {
    pub boundary: &'a CoherentRecoverySelection,
    pub original: &'a RetainedTimerAttachment,
    pub lineage: &'a RetainedRecoveryLineage,
    pub instruments: &'a [Instrument],
    pub database: &'a ConnectedDatabaseIdentity,
}

impl LineageAccountSelection<'_> {
    pub(crate) fn verify(&self) -> Result<(), ApexesError> {
        self.boundary.encode().map_err(refused)?;
        if let Ok(original) = self.boundary.predecessor.connected_database_identity()
            && &original != self.database
        {
            return Err(refused(
                "selected database differs from original pinned selection",
            ));
        }
        let r = self.lineage.receipt();
        r.verify().map_err(refused)?;
        let original = self.original.selection();
        let scope: HashSet<_> = original.scope.iter().collect();
        let actual: HashSet<_> = self
            .instruments
            .iter()
            .map(|i| (i.venue, i.symbol.clone()))
            .collect();
        if self.boundary.receipt() != self.original.proposed()
            || &r.previous != self.boundary.receipt()
            || &r.original_claim != self.boundary.predecessor.receipt()
            || r.owner_sha256 != self.boundary.predecessor.owner_fingerprint()
            || r.owner_sha256 != original.execution.owner_sha256
            || self.instruments.len() != original.scope.len()
            || actual.len() != scope.len()
            || actual.iter().collect::<HashSet<_>>() != scope
            || self.instruments.iter().any(|i| {
                i.venue != Venue::Binance
                    || i.asset_class != AssetClass::Spot
                    || i.base_currency == i.quote_currency
            })
        {
            return Err(refused("owner, boundary or instrument selection mismatch"));
        }
        basic_ledger(&self.lineage.continuation().market)?;
        Ok(())
    }

    pub(crate) fn compare_wallet(
        &self,
        evidence: &CollectedSpotEvidence,
    ) -> Result<(), ApexesError> {
        let ledger = basic_ledger(&self.lineage.continuation().market)?;
        if ledger.balances.is_empty()
            || ledger.balances.iter().any(|(asset, amount)| {
                evidence
                    .wallet
                    .balances
                    .get(asset)
                    .is_none_or(|b| b.free != *amount || !b.locked.is_zero())
            })
        {
            return Err(refused(
                "tracked ledger balances differ from complete account wallet",
            ));
        }
        // Explicitly tracked base and quote amounts, including zero, are
        // required. Untracked account holdings are not strategy funding.
        for i in self.instruments {
            for asset in [&i.base_currency, &i.quote_currency] {
                if asset
                    .as_ref()
                    .is_none_or(|a| !ledger.balances.iter().any(|(key, _)| key == a))
                {
                    return Err(refused("missing scoped tracked asset"));
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AccountBody {
    pub version: u32,
    pub lineage_sha256: String,
    pub database_sha256: String,
    pub collection: SpotCollectionReceipt,
    pub open_after: EvidenceWindow,
    pub inspected_at: DateTime<Utc>,
}

/// Exact historical account collection and trailing open-order observation.
/// Never a permission to trade or proof that no order appeared between reads.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LineageAccountReceipt {
    pub(crate) body: AccountBody,
    pub(crate) sha256: String,
}

impl LineageAccountReceipt {
    pub fn sha256(&self) -> &str {
        &self.sha256
    }

    pub(crate) fn validate(&self) -> Result<(), ApexesError> {
        let b = &self.body;
        b.collection.encode().map_err(refused)?;
        if b.version != 1
            || !crate::strategy_recovery::digest_valid(&b.lineage_sha256)
            || !crate::strategy_recovery::digest_valid(&b.database_sha256)
            || b.open_after.started_at < b.collection.collected_at()
            || b.open_after.finished_at < b.open_after.started_at
            || b.inspected_at < b.open_after.finished_at
            || b.inspected_at
                .signed_duration_since(b.collection.started_at())
                > crate::recovery_evidence_window::MAX_EVIDENCE_AGE
            || self.sha256 != digest(b"apexes-lineage-account-v1:", b).map_err(refused)?
        {
            return Err(refused("invalid historical receipt"));
        }
        Ok(())
    }
}

/// Replay selected original and next state before network collection,
/// then compare complete wallet and bracket with an additional account-wide
/// open-order query. Recheck the original bound database after queries.
#[allow(clippy::too_many_arguments)]
pub async fn collect_lineage_account<S: Strategy>(
    store: &mut OrderStore,
    ems_postgres_url: &str,
    selected: &LineageAccountSelection<'_>,
    candidate: S,
    market: impl FnMut(&mut S, &MarketEvent, DateTime<Utc>) -> Result<(), ApexesError>,
    source: &dyn SpotEvidenceSource,
    strategy_ref: &serde_json::Value,
) -> Result<LineageAccountReceipt, ApexesError> {
    selected.verify()?;
    if source
        .owner_fingerprint(strategy_ref, selected.instruments)
        .map_err(|_| refused("owner unavailable"))?
        != selected.lineage.receipt().owner_sha256
    {
        return Err(refused("authenticated owner mismatch"));
    }
    store
        .verify_recovery_inventory_lease(
            selected.database,
            &selected.lineage.receipt().owner_sha256,
        )
        .await
        .map_err(refused)?;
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
        .map_err(refused)?;
    let started = Instant::now();
    let evidence = selected
        .boundary
        .collect_spot_evidence(
            store,
            ems_postgres_url,
            source,
            strategy_ref,
            selected.instruments,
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
    {
        return Err(refused(
            "account evidence precedes continued timer boundary",
        ));
    }
    let after_started = Utc::now();
    if after_started < evidence.inspected_at {
        return Err(refused("clock regressed"));
    }
    let remaining = Duration::from_secs(60)
        .checked_sub(started.elapsed())
        .ok_or_else(|| refused("deadline"))?;
    let after_open_orders = tokio::time::timeout(
        remaining,
        crate::inspect_account_open_orders(
            store,
            ems_postgres_url,
            selected.boundary,
            source,
            strategy_ref,
            selected.instruments,
        ),
    )
    .await
    .map_err(refused)?
    .map_err(refused)?;
    if !after_open_orders.is_exact() || !after_open_orders.exchange_open_orders.is_empty() {
        return Err(refused("account not quiescent after wallet"));
    }
    let after_finished = Utc::now();
    if after_finished < after_started
        || source
            .owner_fingerprint(strategy_ref, selected.instruments)
            .map_err(|_| refused("owner unavailable"))?
            != selected.lineage.receipt().owner_sha256
    {
        return Err(refused("owner or clock changed"));
    }
    store
        .inspect_coherent_recovery(
            &selected.lineage.receipt().original_claim,
            &selected.lineage.receipt().previous,
            &selected.lineage.receipt().owner_sha256,
            ems_postgres_url,
        )
        .await
        .map_err(refused)?;
    store
        .verify_recovery_inventory_lease(
            selected.database,
            &selected.lineage.receipt().owner_sha256,
        )
        .await
        .map_err(refused)?;
    let inspected_at = Utc::now();
    if inspected_at < after_finished
        || started.elapsed() > Duration::from_secs(60)
        || inspected_at.signed_duration_since(evidence.window.terminal_window.started_at)
            > crate::recovery_evidence_window::MAX_EVIDENCE_AGE
    {
        return Err(refused("deadline or clock regression"));
    }
    let body = AccountBody {
        version: 1,
        lineage_sha256: selected.lineage.receipt().sha256.clone(),
        database_sha256: selected.database.sha256().into(),
        collection: SpotCollectionReceipt::issue(selected.boundary, selected.instruments, evidence)
            .map_err(refused)?,
        open_after: EvidenceWindow {
            started_at: after_started,
            finished_at: after_finished,
        },
        inspected_at,
    };
    let receipt = LineageAccountReceipt {
        sha256: digest(b"apexes-lineage-account-v1:", &body).map_err(refused)?,
        body,
    };
    receipt.validate()?;
    Ok(receipt)
}
