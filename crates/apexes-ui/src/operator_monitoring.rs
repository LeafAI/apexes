//! Read-only monitoring projection. Receipt time and market snapshot time
//! are deliberately separate: a responsive server may have a stalled feed.

use std::time::{Duration, Instant};

use apexes_backtest::{SessionIdentity, SessionSnapshot, order_log::REJECTED};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;

/// Local display thresholds only, never engine readiness or trading authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MonitoringThresholds {
    heartbeat_secs: u16,
    snapshot_secs: u16,
}

impl Default for MonitoringThresholds {
    fn default() -> Self {
        Self {
            heartbeat_secs: 5,
            snapshot_secs: 5,
        }
    }
}

impl MonitoringThresholds {
    pub fn new(heartbeat_secs: u16, snapshot_secs: u16) -> Option<Self> {
        // The server emits status every two seconds; allow at least one
        // additional second for transport and scheduling overhead.
        ((3..=60).contains(&heartbeat_secs) && (1..=60).contains(&snapshot_secs)).then_some(Self {
            heartbeat_secs,
            snapshot_secs,
        })
    }
    pub fn heartbeat_secs(self) -> u16 {
        self.heartbeat_secs
    }
    pub fn snapshot_secs(self) -> u16 {
        self.snapshot_secs
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotFreshness {
    Offline,
    Waiting,
    FutureDated,
    Stale,
    Fresh,
}

impl SnapshotFreshness {
    pub fn message(self) -> &'static str {
        match self {
            Self::Offline => "Snapshot last known - engine disconnected",
            Self::Waiting => "Waiting for a snapshot from this connection",
            Self::FutureDated => "Snapshot future-dated - check engine and workstation clocks",
            Self::Stale => "Snapshot stale - inspect trading-loop progress and data feed",
            Self::Fresh => "Snapshot current",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Heartbeat {
    Offline,
    Waiting,
    Fresh,
    Stale,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PnlChange {
    pub account: Decimal,
    pub strategy: Decimal,
}

#[derive(Debug)]
struct Sample {
    identity: SessionIdentity,
    timestamp: DateTime<Utc>,
    account: Decimal,
    strategy: Decimal,
}

#[derive(Debug, Default)]
pub struct OperatorMonitoring {
    thresholds: MonitoringThresholds,
    last_status: Option<Instant>,
    observed_snapshot: bool,
    baseline: Option<Sample>,
    change: Option<PnlChange>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct MonitoringView {
    pub heartbeat: Heartbeat,
    pub snapshot_stale: bool,
    pub snapshot_freshness: SnapshotFreshness,
    pub heartbeat_age: Option<Duration>,
    pub snapshot_age_ms: Option<i64>,
    pub valuation_unavailable: bool,
    /// Count in the bounded recent-order window, not a lifetime counter.
    pub rejected_orders: usize,
    pub latest_rejection: Option<String>,
    pub exhausted_limits: Vec<String>,
    pub pnl_change: Option<PnlChange>,
}

impl OperatorMonitoring {
    pub fn reset(&mut self) {
        *self = Self {
            thresholds: self.thresholds,
            ..Self::default()
        };
    }

    pub fn thresholds(&self) -> MonitoringThresholds {
        self.thresholds
    }

    pub fn set_thresholds(&mut self, thresholds: MonitoringThresholds) {
        self.thresholds = thresholds;
    }

    pub fn observe_status(&mut self, now: Instant) {
        self.last_status = Some(now);
    }

    pub fn observe_snapshot(&mut self, snapshot: &SessionSnapshot) {
        self.observed_snapshot = true;
        let (Some(identity), Some(evaluation)) = (&snapshot.identity, &snapshot.evaluation) else {
            self.baseline = None;
            self.change = None;
            return;
        };
        if !snapshot.equity_priced || identity.session_id.is_empty() {
            self.baseline = None;
            self.change = None;
            return;
        }

        if let Some(previous) = &self.baseline
            && previous.identity == *identity
            && snapshot.timestamp <= previous.timestamp
        {
            // A duplicate has no new information. A regressing sample
            // cannot be used to compute a valid interval.
            if snapshot.timestamp < previous.timestamp
                || previous.account != evaluation.total_pnl
                || previous.strategy != evaluation.strategy_pnl
            {
                self.baseline = None;
                self.change = None;
            }
            return;
        }

        self.change = self.baseline.as_ref().and_then(|previous| {
            if previous.identity != *identity {
                return None;
            }
            Some(PnlChange {
                account: evaluation.total_pnl.checked_sub(previous.account)?,
                strategy: evaluation.strategy_pnl.checked_sub(previous.strategy)?,
            })
        });
        self.baseline = Some(Sample {
            identity: identity.clone(),
            timestamp: snapshot.timestamp,
            account: evaluation.total_pnl,
            strategy: evaluation.strategy_pnl,
        });
    }

    pub fn view(
        &self,
        connected: bool,
        snapshot: Option<&SessionSnapshot>,
        now: Instant,
        wall_time: DateTime<Utc>,
    ) -> MonitoringView {
        let heartbeat = if !connected {
            Heartbeat::Offline
        } else {
            match self.last_status {
                None => Heartbeat::Waiting,
                Some(last)
                    if now.saturating_duration_since(last)
                        > Duration::from_secs(self.thresholds.heartbeat_secs.into()) =>
                {
                    Heartbeat::Stale
                }
                Some(_) => Heartbeat::Fresh,
            }
        };
        let heartbeat_age = self
            .last_status
            .map(|last| now.saturating_duration_since(last));
        let snapshot_age_ms = snapshot.map(|s| (wall_time - s.timestamp).num_milliseconds());
        let snapshot_freshness = match (connected, self.observed_snapshot, snapshot) {
            (false, _, _) => SnapshotFreshness::Offline,
            (_, false, _) | (_, _, None) => SnapshotFreshness::Waiting,
            (_, _, Some(s)) if s.timestamp > wall_time => SnapshotFreshness::FutureDated,
            (_, _, Some(s))
                if wall_time - s.timestamp
                    > chrono::Duration::seconds(self.thresholds.snapshot_secs.into()) =>
            {
                SnapshotFreshness::Stale
            }
            _ => SnapshotFreshness::Fresh,
        };
        let snapshot_stale = snapshot_freshness != SnapshotFreshness::Fresh;
        let valuation_unavailable =
            snapshot.is_none_or(|s| !s.equity_priced || s.evaluation.is_none());
        let mut rejected_orders = 0;
        let mut latest_rejection = None;
        let mut exhausted_limits = Vec::new();
        if let Some(snapshot) = snapshot {
            for order in &snapshot.recent_orders {
                if order.status != REJECTED {
                    continue;
                }
                rejected_orders += 1;
                if latest_rejection.is_none() {
                    latest_rejection = Some(format!(
                        "{}: {}",
                        order.symbol,
                        order.detail.as_deref().unwrap_or("reason unavailable")
                    ));
                }
            }
            if let Some(evaluation) = &snapshot.evaluation {
                for usage in &evaluation.limit_usage {
                    if usage.limit > Decimal::ZERO && usage.used >= usage.limit {
                        exhausted_limits.push(usage.name.clone());
                    }
                }
            }
        }
        MonitoringView {
            heartbeat,
            snapshot_stale,
            snapshot_freshness,
            heartbeat_age,
            snapshot_age_ms,
            valuation_unavailable,
            rejected_orders,
            latest_rejection,
            exhausted_limits,
            pnl_change: if heartbeat == Heartbeat::Fresh
                && !snapshot_stale
                && !valuation_unavailable
            {
                self.change
            } else {
                None
            },
        }
    }
}
