//! F04.02: distinguish historical replay from recent account evidence.
//! Freshness is an observation bound, never a recovery or execution permit.
use crate::recovery_lineage_account::{LineageAccountReceipt, refused};
use apexes_core::ApexesError;
use chrono::{DateTime, TimeDelta, Utc};
use std::time::Instant;

/// An independently chosen maximum age, bounded by the existing
/// conservative account observation ceiling.
#[derive(Debug, Clone, Copy)]
pub struct LineageEvidenceAge(TimeDelta);

impl LineageEvidenceAge {
    pub fn new(maximum: TimeDelta) -> Result<Self, ApexesError> {
        if maximum <= TimeDelta::zero()
            || maximum > crate::recovery_evidence_window::MAX_EVIDENCE_AGE
        {
            return Err(refused("invalid evidence age ceiling"));
        }
        Ok(Self(maximum))
    }

    fn verify(
        self,
        started: DateTime<Utc>,
        completed: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<(), ApexesError> {
        if completed < started || now < completed || now.signed_duration_since(started) > self.0 {
            return Err(refused("account observation is stale or future-dated"));
        }
        Ok(())
    }
}

impl LineageAccountReceipt {
    /// Historical inspection does not call this check. A recent evidence
    /// check must use an independently obtained current wall clock.
    pub fn verify_recent_at(
        &self,
        age: LineageEvidenceAge,
        now: DateTime<Utc>,
    ) -> Result<(), ApexesError> {
        self.validate()?;
        age.verify(
            self.body.collection.started_at(),
            self.body.inspected_at,
            now,
        )
    }
}

/// Bracket a local qualification with both wall and monotonic clocks.
/// Reject clock regression or a budget exceeded on either clock.
pub(crate) struct FreshnessGuard {
    start: DateTime<Utc>,
    elapsed: Instant,
    age: LineageEvidenceAge,
}

impl FreshnessGuard {
    pub(crate) fn begin(age: LineageEvidenceAge) -> Self {
        Self {
            start: Utc::now(),
            elapsed: Instant::now(),
            age,
        }
    }

    pub(crate) fn check(&self, receipt: &LineageAccountReceipt) -> Result<(), ApexesError> {
        let now = Utc::now();
        self.age.verify(self.start, self.start, now)?;
        if self.elapsed.elapsed() > self.age.0.to_std().map_err(refused)? {
            return Err(refused("monotonic evidence deadline exceeded"));
        }
        receipt.verify_recent_at(self.age, now)
    }

    pub(crate) fn started_at(&self) -> DateTime<Utc> {
        self.start
    }
}

/// Requalify a recent independently selected historical receipt against
/// the database and replay, with a bounded age at both entry and exit.
/// This does not refresh the receipt or make exchange observations.
#[allow(clippy::too_many_arguments)]
pub async fn inspect_recent_lineage_account<S: apexes_strategy::Strategy>(
    store: &mut apexes_oms::OrderStore,
    ems_postgres_url: &str,
    selected: &crate::recovery_lineage_account::LineageAccountSelection<'_>,
    receipt: &LineageAccountReceipt,
    independently_selected_sha256: &str,
    candidate: S,
    market: impl FnMut(&mut S, &apexes_core::MarketEvent, DateTime<Utc>) -> Result<(), ApexesError>,
    age: LineageEvidenceAge,
) -> Result<(), ApexesError> {
    let guard = FreshnessGuard::begin(age);
    receipt.verify_recent_at(age, guard.started_at())?;
    crate::recovery_lineage_account_retention::inspect_lineage_account(
        store,
        ems_postgres_url,
        selected,
        receipt,
        independently_selected_sha256,
        candidate,
        market,
    )
    .await?;
    guard.check(receipt)
}

/// Two separately retained observations. Neither receipt is a substitute
/// for the other, and equality is not proof of continuous quiescence.
pub struct SelectedAccountObservation<'a> {
    pub receipt: &'a LineageAccountReceipt,
    pub sha256: &'a str,
}

/// Compare two nonoverlapping recent observation brackets, including
/// every account wallet row (not only strategy-tracked assets).
/// Replays the selected original and continued strategy once.
#[allow(clippy::too_many_arguments)]
pub async fn inspect_stable_lineage_account_pair<S: apexes_strategy::Strategy>(
    store: &mut apexes_oms::OrderStore,
    ems_postgres_url: &str,
    selected: &crate::recovery_lineage_account::LineageAccountSelection<'_>,
    earlier: SelectedAccountObservation<'_>,
    later: SelectedAccountObservation<'_>,
    candidate: S,
    market: impl FnMut(&mut S, &apexes_core::MarketEvent, DateTime<Utc>) -> Result<(), ApexesError>,
    age: LineageEvidenceAge,
) -> Result<(), ApexesError> {
    use crate::recovery_lineage_account_retention::inspect_account_evidence;
    let guard = FreshnessGuard::begin(age);
    for observation in [&earlier, &later] {
        observation
            .receipt
            .verify_recent_at(age, guard.started_at())?;
        if observation.receipt.sha256() != observation.sha256 {
            return Err(refused("independent account observation mismatch"));
        }
    }
    if earlier.sha256 == later.sha256
        || earlier.receipt.body.inspected_at >= later.receipt.body.collection.started_at()
    {
        return Err(refused("account observations overlap or repeat"));
    }
    let first = inspect_account_evidence(
        store,
        ems_postgres_url,
        selected,
        earlier.receipt,
        earlier.sha256,
    )
    .await?;
    let second = inspect_account_evidence(
        store,
        ems_postgres_url,
        selected,
        later.receipt,
        later.sha256,
    )
    .await?;
    if first.wallet.balances != second.wallet.balances {
        return Err(refused("complete wallet changed between observations"));
    }
    crate::recovery_lineage_inspection::inspect_recovery_lineage(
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
    guard.check(earlier.receipt)?;
    guard.check(later.receipt)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entire_observation_interval_counts_toward_age() {
        let start = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        let end = start + TimeDelta::seconds(8);
        let age = LineageEvidenceAge::new(TimeDelta::seconds(10)).unwrap();
        assert!(
            age.verify(start, end, start + TimeDelta::seconds(10))
                .is_ok()
        );
        assert!(
            age.verify(start, end, start + TimeDelta::seconds(11))
                .is_err()
        );
        assert!(
            age.verify(start, end, start + TimeDelta::seconds(7))
                .is_err()
        );
        assert!(age.verify(end, start, end).is_err());
        assert!(LineageEvidenceAge::new(TimeDelta::zero()).is_err());
        assert!(LineageEvidenceAge::new(TimeDelta::seconds(61)).is_err());
    }
}
