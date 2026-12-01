//! Read-only monitoring projection. Receipt time and market snapshot time
//! are deliberately separate: a responsive server may have a stalled feed.

use std::time::{Duration, Instant};

use apexes_backtest::{SessionIdentity, SessionSnapshot, order_log::REJECTED};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;

const HEARTBEAT_DEADLINE: Duration = Duration::from_secs(5);
const SNAPSHOT_DEADLINE_MS: i64 = 5_000;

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
    last_status: Option<Instant>,
    observed_snapshot: bool,
    baseline: Option<Sample>,
    change: Option<PnlChange>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct MonitoringView {
    pub heartbeat: Heartbeat,
    pub snapshot_stale: bool,
    pub valuation_unavailable: bool,
    /// Count in the bounded recent-order window, not a lifetime counter.
    pub rejected_orders: usize,
    pub latest_rejection: Option<String>,
    pub exhausted_limits: Vec<String>,
    pub pnl_change: Option<PnlChange>,
}

impl OperatorMonitoring {
    pub fn reset(&mut self) {
        *self = Self::default();
    }

    pub fn observe_status(&mut self, now: Instant) {
        self.last_status = Some(now);
    }

    pub fn observe_snapshot(&mut self, snapshot: &SessionSnapshot) {
        self.observed_snapshot = true;
        let (Some(identity), Some(evaluation)) =
            (&snapshot.identity, &snapshot.evaluation)
        else {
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
            if snapshot.timestamp < previous.timestamp {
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
                Some(last) if now.saturating_duration_since(last) > HEARTBEAT_DEADLINE => {
                    Heartbeat::Stale
                }
                Some(_) => Heartbeat::Fresh,
            }
        };
        let snapshot_stale = !connected
            || !self.observed_snapshot
            || snapshot.is_none_or(|s| {
                let age = (wall_time - s.timestamp).num_milliseconds();
                !(0..=SNAPSHOT_DEADLINE_MS).contains(&age)
            });
        let valuation_unavailable = snapshot.is_none_or(|s| {
            !s.equity_priced || s.evaluation.is_none()
        });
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
