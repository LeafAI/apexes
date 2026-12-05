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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MonitoringAlert {
    /// Stable while this condition remains active; changes when the source
    /// event changes (for example, a different rejected order).
    pub id: String,
    pub message: String,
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

impl MonitoringView {
    /// Build acknowledgement identities from the current projection. IDs are
    /// session-scoped and condition-specific so a cleared alert can be raised
    /// again later without inheriting an old acknowledgement.
    pub fn alerts(
        &self,
        session_scope: &str,
        snapshot: Option<&SessionSnapshot>,
    ) -> Vec<MonitoringAlert> {
        let scope = if session_scope.trim().is_empty() {
            "unknown-session"
        } else {
            session_scope
        };
        let mut alerts = Vec::new();
        match self.heartbeat {
            Heartbeat::Offline => alerts.push(MonitoringAlert {
                id: format!("{scope}:heartbeat:offline"),
                message: "Engine disconnected; inspect the session connection".into(),
            }),
            Heartbeat::Stale => alerts.push(MonitoringAlert {
                id: format!("{scope}:heartbeat:stale"),
                message: "Heartbeat stale; inspect engine progress and connectivity".into(),
            }),
            Heartbeat::Waiting | Heartbeat::Fresh => {}
        }
        match self.snapshot_freshness {
            SnapshotFreshness::Stale => alerts.push(MonitoringAlert {
                id: format!("{scope}:snapshot:stale"),
                message: "Snapshot stale; inspect the market feed and trading loop".into(),
            }),
            SnapshotFreshness::FutureDated => alerts.push(MonitoringAlert {
                id: format!("{scope}:snapshot:future"),
                message: "Snapshot is future-dated; check workstation and engine clocks".into(),
            }),
            SnapshotFreshness::Offline | SnapshotFreshness::Waiting | SnapshotFreshness::Fresh => {}
        }
        if self.valuation_unavailable && snapshot.is_some() {
            alerts.push(MonitoringAlert {
                id: format!("{scope}:valuation:unavailable"),
                message: "Valuation incomplete; inspect missing asset prices".into(),
            });
        }
        if let Some(order) = snapshot.and_then(|snapshot| {
            snapshot
                .recent_orders
                .iter()
                .find(|order| order.status == REJECTED)
        }) {
            alerts.push(MonitoringAlert {
                id: format!("{scope}:rejection:{}", order.id),
                message: format!(
                    "{} recent order(s) rejected; latest {}: {}",
                    self.rejected_orders,
                    order.symbol,
                    order.detail.as_deref().unwrap_or("reason unavailable")
                ),
            });
        }
        for limit in &self.exhausted_limits {
            alerts.push(MonitoringAlert {
                id: format!("{scope}:limit:{limit}"),
                message: format!("Risk limit reached: {limit}; review exposure before resuming"),
            });
        }
        alerts
    }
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

#[cfg(test)]
mod alert_tests {
    use super::*;

    #[test]
    fn alerts_are_session_scoped_and_condition_specific() {
        let view = MonitoringView {
            heartbeat: Heartbeat::Stale,
            snapshot_stale: true,
            snapshot_freshness: SnapshotFreshness::Stale,
            heartbeat_age: None,
            snapshot_age_ms: None,
            valuation_unavailable: false,
            rejected_orders: 0,
            latest_rejection: None,
            exhausted_limits: vec!["daily-loss".into()],
            pnl_change: None,
        };
        let first = view.alerts("session-a", None);
        let second = view.alerts("session-a", None);
        let other = view.alerts("session-b", None);
        assert_eq!(first, second);
        assert_ne!(first, other);
        assert_eq!(first.len(), 3);
        assert!(
            first
                .iter()
                .any(|alert| alert.id == "session-a:heartbeat:stale")
        );
        assert!(
            first
                .iter()
                .any(|alert| alert.id == "session-a:snapshot:stale")
        );
        assert!(
            first
                .iter()
                .any(|alert| alert.id == "session-a:limit:daily-loss")
        );
    }

    #[test]
    fn rejection_alert_identity_tracks_the_specific_order() {
        use apexes_backtest::{SessionIdentity, SessionSnapshot, order_log::OrderRecord};

        let mut snapshot = SessionSnapshot {
            positions: Default::default(),
            balances: Default::default(),
            equity: Decimal::ZERO,
            realized_pnl: Default::default(),
            margin_status: Default::default(),
            params: Default::default(),
            paused: false,
            open_orders: Vec::new(),
            identity: Some(SessionIdentity {
                session_id: "session-a".into(),
                network: Some("testnet".into()),
                mode: "live".into(),
                strategy: "momentum".into(),
                fee_label: None,
                equity_currency: Some("USDT".to_string()),
            }),
            evaluation: None,
            equity_history: Vec::new(),
            recent_orders: vec![OrderRecord {
                id: "order-1".into(),
                at: Utc::now(),
                symbol: "BTCUSDT".into(),
                side: "Buy".into(),
                order_type: "Market".into(),
                quantity: Decimal::ONE,
                limit_price: None,
                filled_quantity: Decimal::ZERO,
                avg_fill_price: None,
                status: REJECTED.into(),
                detail: Some("insufficient balance".into()),
            }],
            price_history: Default::default(),
            equity_priced: true,
            risk_limits: None,
            operator_notice: None,
            timestamp: Utc::now(),
        };
        let view = MonitoringView {
            heartbeat: Heartbeat::Fresh,
            snapshot_stale: false,
            snapshot_freshness: SnapshotFreshness::Fresh,
            heartbeat_age: Some(Duration::from_secs(1)),
            snapshot_age_ms: Some(1000),
            valuation_unavailable: false,
            rejected_orders: 1,
            latest_rejection: Some("BTCUSDT: insufficient balance".into()),
            exhausted_limits: Vec::new(),
            pnl_change: None,
        };
        let first = view.alerts("session-a", Some(&snapshot));
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].id, "session-a:rejection:order-1");
        assert!(first[0].message.contains("insufficient balance"));

        snapshot.recent_orders[0].id = "order-2".into();
        let next = view.alerts("session-a", Some(&snapshot));
        assert_eq!(next[0].id, "session-a:rejection:order-2");
    }

    #[test]
    fn recovered_conditions_produce_no_active_alerts() {
        let view = MonitoringView {
            heartbeat: Heartbeat::Fresh,
            snapshot_stale: false,
            snapshot_freshness: SnapshotFreshness::Fresh,
            heartbeat_age: Some(Duration::from_secs(1)),
            snapshot_age_ms: Some(1000),
            valuation_unavailable: false,
            rejected_orders: 0,
            latest_rejection: None,
            exhausted_limits: Vec::new(),
            pnl_change: None,
        };
        assert!(view.alerts("session-a", None).is_empty());
    }
}
