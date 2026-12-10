//! Bind isolated callback observations to their actual acquisition windows.
//! The receipt remains redacted: this proves native predicates, not source
//! authentication or independently replayable private response contents.
use apexes_core::AssetClass;
use apexes_strategy::{
    OPEN_ORDER_QUERY_MAX_AGE_MS, OpenOrderQueryHealth, OpenOrderQueryObservation,
    OpenOrderQueryOutcome,
};
use chrono::{DateTime, TimeDelta, Utc};
use serde::Serialize;

/// Redacted timestamps and elapsed counters only. No identity or payload.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct TransportInterval {
    pub outcome: &'static str,
    pub started_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
    pub sampled_at: DateTime<Utc>,
    pub age_ms: u32,
    pub elapsed_ms: u64,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct ResponseInterval {
    pub requested_at: DateTime<Utc>,
    pub received_at: DateTime<Utc>,
}

impl From<(DateTime<Utc>, DateTime<Utc>)> for ResponseInterval {
    fn from((requested_at, received_at): (DateTime<Utc>, DateTime<Utc>)) -> Self {
        Self {
            requested_at,
            received_at,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct SourceWindow {
    pub(super) started: DateTime<Utc>,
    pub(super) decision: DateTime<Utc>,
}

impl SourceWindow {
    pub(super) fn contains(self, at: DateTime<Utc>) -> bool {
        self.started <= at && at <= self.decision
    }

    pub(super) fn contains_interval(
        self,
        requested: DateTime<Utc>,
        received: DateTime<Utc>,
    ) -> bool {
        self.contains(requested) && requested <= received && self.contains(received)
    }

    pub(super) fn fresh(self, at: DateTime<Utc>, max: TimeDelta) -> bool {
        self.contains(at) && self.decision - at <= max
    }

    // The producer tracks conservative monotonic and wall elapsed times.
    // Reject a stale detached health sample even when its stored age was
    // valid at capture. Do not rewrite the timestamps or age.
    fn query(
        self,
        group: Option<OpenOrderQueryHealth>,
        product: AssetClass,
    ) -> Option<OpenOrderQueryObservation> {
        let group = group?;
        let (row, other) = match product {
            AssetClass::Spot => (group.spot, group.perpetual),
            AssetClass::Perpetual => (group.perpetual, group.spot),
            _ => return None,
        };
        if other.is_some() {
            return None;
        }
        let row = row?;
        if !self.contains_interval(row.started_at, row.sampled_at) {
            return None;
        }
        let anchor = match (row.outcome, row.completed_at) {
            (OpenOrderQueryOutcome::Pending, None) => row.started_at,
            (OpenOrderQueryOutcome::Pending, Some(_)) | (_, None) => return None,
            (_, Some(completed)) if row.started_at <= completed && completed <= row.sampled_at => {
                completed
            }
            _ => return None,
        };
        let max = TimeDelta::milliseconds(i64::from(OPEN_ORDER_QUERY_MAX_AGE_MS));
        let conservative = TimeDelta::milliseconds(i64::from(row.age_ms))
            .checked_add(&(self.decision - row.sampled_at))?;
        // Wall age is independently checked, including submillisecond
        // portions discarded by the transport receipt's integer age_ms.
        if conservative > max || self.decision - anchor > max {
            return None;
        }
        let elapsed_anchor = row.completed_at.unwrap_or(row.sampled_at);
        let wall_elapsed = (elapsed_anchor - row.started_at).num_milliseconds();
        let wall_age = (row.sampled_at - anchor).num_milliseconds();
        if u64::try_from(wall_elapsed).ok()? > row.elapsed_ms
            || u32::try_from(wall_age).ok()? > row.age_ms
        {
            return None;
        }
        Some(row)
    }

    /// A success is qualified only if the associated retained data was
    /// actually acquired during that same completed transport attempt.
    /// Failed/pending/cancelled outcomes remain useful diagnostic labels,
    /// but cannot promote an unrelated cached response to a success.
    pub(super) fn transport_interval(
        self,
        group: Option<OpenOrderQueryHealth>,
        product: AssetClass,
        data: Option<(DateTime<Utc>, DateTime<Utc>)>,
    ) -> Option<TransportInterval> {
        let row = self.query(group, product)?;
        let outcome = match row.outcome {
            OpenOrderQueryOutcome::Succeeded => {
                let (requested, received) = data?;
                if !self.contains_interval(requested, received)
                    || requested < row.started_at
                    || received > row.completed_at?
                {
                    return None;
                }
                "succeeded"
            }
            OpenOrderQueryOutcome::Pending => "pending",
            OpenOrderQueryOutcome::NotFound => "not_found",
            OpenOrderQueryOutcome::Failed => "failed",
            OpenOrderQueryOutcome::Cancelled => "cancelled",
        };
        Some(TransportInterval {
            outcome,
            started_at: row.started_at,
            completed_at: row.completed_at,
            sampled_at: row.sampled_at,
            age_ms: row.age_ms,
            elapsed_ms: row.elapsed_ms,
        })
    }

    #[cfg(test)]
    pub(super) fn transport(
        self,
        group: Option<OpenOrderQueryHealth>,
        product: AssetClass,
        data: Option<(DateTime<Utc>, DateTime<Utc>)>,
    ) -> Option<&'static str> {
        self.transport_interval(group, product, data)
            .map(|r| r.outcome)
    }
}

#[cfg(test)]
mod tests;
