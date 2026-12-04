//! Read-only projection of open consoles with fresh-only, currency-bounded subtotals.
use crate::{
    operator::OperatorState,
    operator_monitoring::{Heartbeat, SnapshotFreshness},
};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use std::{collections::BTreeMap, time::Instant};

#[derive(Debug, Clone, PartialEq)]
pub struct SessionOverview {
    pub tab_id: String,
    pub engine_identity: Option<String>,
    pub environment: Option<String>,
    pub strategy: Option<String>,
    /// Currency declared by the engine for its priced equity/P&L.
    pub equity_currency: Option<String>,
    pub heartbeat: Heartbeat,
    pub freshness: SnapshotFreshness,
    pub halted: Option<bool>,
    pub health: Option<String>,
    pub resume_blocked: Option<bool>,
    pub equity: Option<Decimal>,
    pub account_pnl: Option<Decimal>,
    pub strategy_pnl: Option<Decimal>,
    pub recent_rejections: Option<usize>,
    pub active_alerts: usize,
    pub unacknowledged_alerts: usize,
}

impl SessionOverview {
    pub fn from_state(id: &str, state: &OperatorState, now: Instant, wall: DateTime<Utc>) -> Self {
        let monitoring =
            state
                .monitoring
                .view(state.connected(), state.snapshot.as_ref(), now, wall);
        let status = state
            .status
            .as_ref()
            .filter(|_| monitoring.heartbeat == Heartbeat::Fresh);
        let snapshot = state.snapshot.as_ref().filter(|_| {
            status.is_some() && monitoring.snapshot_freshness == SnapshotFreshness::Fresh
        });
        // Currency is metadata from the last observed session identity. It
        // may still classify an omitted stale row, but never makes its values
        // eligible for a fresh subtotal.
        let reported_identity = state
            .snapshot
            .as_ref()
            .and_then(|s| s.identity.as_ref())
            .filter(|i| !i.session_id.is_empty());
        let identity = snapshot
            .and_then(|s| s.identity.as_ref())
            .filter(|i| !i.session_id.is_empty());
        let priced = snapshot.filter(|s| s.equity_priced && identity.is_some());
        let evaluation = priced.and_then(|s| s.evaluation.as_ref());
        let alerts = monitoring.alerts(id, state.snapshot.as_ref());
        let active_alerts = alerts.len();
        let unacknowledged_alerts = alerts
            .iter()
            .filter(|alert| !state.acknowledged_alerts.contains(&alert.id))
            .count();
        Self {
            tab_id: id.to_owned(),
            engine_identity: identity.map(|i| i.session_id.clone()),
            environment: identity.map(|i| match &i.network {
                Some(n) => format!("{} / {}", i.mode, n),
                None => format!("{} / network unreported", i.mode),
            }),
            strategy: identity.map(|i| i.strategy.clone()),
            equity_currency: reported_identity
                .and_then(|i| i.equity_currency.clone())
                .filter(|currency| !currency.trim().is_empty()),
            heartbeat: monitoring.heartbeat,
            freshness: monitoring.snapshot_freshness,
            halted: status.map(|s| s.halted),
            health: status.and_then(|s| s.health_state.clone()),
            resume_blocked: status.map(|s| s.resume_blocked),
            equity: priced.map(|s| s.equity),
            account_pnl: evaluation.map(|e| e.total_pnl),
            strategy_pnl: evaluation.map(|e| e.strategy_pnl),
            recent_rejections: snapshot.map(|_| monitoring.rejected_orders),
            active_alerts,
            unacknowledged_alerts,
        }
    }
}

/// A fresh-only subtotal for sessions whose engine-reported equity currency
/// is identical. No exchange-rate conversion or mixed-currency arithmetic.
#[derive(Debug, Clone, PartialEq)]
pub struct CurrencyAggregate {
    pub currency: String,
    pub fresh_sessions: usize,
    pub omitted_sessions: usize,
    pub equity: Option<Decimal>,
    pub account_pnl: Option<Decimal>,
    pub strategy_pnl: Option<Decimal>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OverviewAggregate {
    pub currencies: Vec<CurrencyAggregate>,
    /// Sessions with no trustworthy currency declaration cannot be summed.
    pub unknown_currency_sessions: usize,
    pub health: SessionHealthAggregate,
}

/// Independent cross-session health counts. These categories are deliberately
/// counts, not a single synthetic health score; one session may be both halted
/// and stale, and unknown state is never interpreted as healthy.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SessionHealthAggregate {
    pub sessions: usize,
    pub fresh_heartbeats: usize,
    pub stale_heartbeats: usize,
    pub offline_heartbeats: usize,
    pub waiting_heartbeats: usize,
    pub fresh_snapshots: usize,
    pub stale_snapshots: usize,
    pub offline_snapshots: usize,
    pub halted: usize,
    pub resume_blocked: usize,
    pub unknown_halt_state: usize,
    pub unpriced: usize,
    pub active_alerts: usize,
    pub unacknowledged_alerts: usize,
    pub sessions_with_alerts: usize,
}

/// Sums only sessions with a known quote currency and fresh, priced equity.
/// If a component overflows or any eligible session lacks a P&L component,
/// that component is unavailable rather than silently partial.
pub fn aggregate(rows: &[SessionOverview]) -> OverviewAggregate {
    #[derive(Default)]
    struct Bucket<'a> {
        fresh: Vec<&'a SessionOverview>,
        omitted: usize,
    }
    let mut buckets: BTreeMap<String, Bucket> = BTreeMap::new();
    let mut unknown_currency_sessions = 0;
    let mut health = SessionHealthAggregate {
        sessions: rows.len(),
        ..SessionHealthAggregate::default()
    };
    for row in rows {
        match row.heartbeat {
            Heartbeat::Fresh => health.fresh_heartbeats += 1,
            Heartbeat::Stale => health.stale_heartbeats += 1,
            Heartbeat::Offline => health.offline_heartbeats += 1,
            Heartbeat::Waiting => health.waiting_heartbeats += 1,
        }
        match row.freshness {
            SnapshotFreshness::Fresh => health.fresh_snapshots += 1,
            SnapshotFreshness::Stale | SnapshotFreshness::FutureDated => {
                health.stale_snapshots += 1
            }
            SnapshotFreshness::Offline => health.offline_snapshots += 1,
            SnapshotFreshness::Waiting => {}
        }
        match row.halted {
            Some(true) => health.halted += 1,
            Some(false) => {}
            None => health.unknown_halt_state += 1,
        }
        if row.resume_blocked == Some(true) {
            health.resume_blocked += 1;
        }
        if row.freshness == SnapshotFreshness::Fresh && row.equity.is_none() {
            health.unpriced += 1;
        }
        health.active_alerts += row.active_alerts;
        health.unacknowledged_alerts += row.unacknowledged_alerts;
        if row.active_alerts > 0 {
            health.sessions_with_alerts += 1;
        }
        let Some(currency) = row.equity_currency.as_ref() else {
            unknown_currency_sessions += 1;
            continue;
        };
        let bucket = buckets.entry(currency.clone()).or_default();
        if row.equity.is_some() {
            bucket.fresh.push(row);
        } else {
            bucket.omitted += 1;
        }
    }
    let currencies = buckets
        .into_iter()
        .map(|(currency, bucket)| {
            let sum = |value: fn(&SessionOverview) -> Option<Decimal>| {
                let mut total = Decimal::ZERO;
                for row in &bucket.fresh {
                    total = total.checked_add(value(row)?)?;
                }
                Some(total)
            };
            let complete = |value: fn(&SessionOverview) -> Option<Decimal>| {
                (!bucket.fresh.is_empty() && bucket.fresh.iter().all(|row| value(row).is_some()))
                    .then(|| sum(value))
                    .flatten()
            };
            CurrencyAggregate {
                currency,
                fresh_sessions: bucket.fresh.len(),
                omitted_sessions: bucket.omitted,
                equity: complete(|row| row.equity),
                account_pnl: complete(|row| row.account_pnl),
                strategy_pnl: complete(|row| row.strategy_pnl),
            }
        })
        .collect();
    OverviewAggregate {
        currencies,
        unknown_currency_sessions,
        health,
    }
}

/// Only returns a navigation target. No engine commands are produced.
pub fn show(ui: &mut egui::Ui, rows: &[SessionOverview]) -> Option<String> {
    let mut focus = None;
    ui.label("Open sessions — read-only. Fresh-only subtotals are grouped by the engine-reported equity currency; no FX conversion is performed.");
    if rows.is_empty() {
        ui.label("No open sessions to monitor");
        return None;
    }
    let summary = aggregate(rows);
    ui.label("Subtotals include only connected sessions with a fresh heartbeat, fresh snapshot and priced equity. Stale, offline and unpriced sessions are counted as omitted; unknown-currency sessions are never summed. These are open-console subtotals, not a consolidated account or complete portfolio.");
    ui.label(format!(
        "Session health: {} total · {} fresh / {} stale / {} offline heartbeats · {} halted · {} resume blocked · {} unknown halt state · {} unpriced · {} active alerts ({} unacknowledged across {} sessions)",
        summary.health.sessions,
        summary.health.fresh_heartbeats,
        summary.health.stale_heartbeats,
        summary.health.offline_heartbeats,
        summary.health.halted,
        summary.health.resume_blocked,
        summary.health.unknown_halt_state,
        summary.health.unpriced,
        summary.health.active_alerts,
        summary.health.unacknowledged_alerts,
        summary.health.sessions_with_alerts,
    ));
    for bucket in &summary.currencies {
        ui.horizontal_wrapped(|ui| {
            ui.strong(format!("{} subtotal", bucket.currency));
            ui.label(format!(
                "{} fresh / {} omitted",
                bucket.fresh_sessions, bucket.omitted_sessions
            ));
            ui.label(format!(
                "Equity {}",
                bucket
                    .equity
                    .map_or_else(|| "Unavailable".into(), |v| v.to_string())
            ));
            ui.label(format!(
                "Account P&L {}",
                bucket
                    .account_pnl
                    .map_or_else(|| "Unavailable".into(), |v| v.to_string())
            ));
            ui.label(format!(
                "Strategy P&L {}",
                bucket
                    .strategy_pnl
                    .map_or_else(|| "Unavailable".into(), |v| v.to_string())
            ));
        });
    }
    if summary.unknown_currency_sessions > 0 {
        ui.label(format!(
            "{} session(s) not aggregated: equity currency unknown",
            summary.unknown_currency_sessions
        ));
    }
    egui::ScrollArea::both()
        .id_salt("session-overview-scroll")
        .max_height(240.0)
        .show(ui, |ui| {
            egui::Grid::new("session-overview-grid")
                .striped(true)
                .show(ui, |ui| {
                    for title in [
                        "Console",
                        "Engine identity",
                        "Environment / strategy",
                        "Heartbeat / snapshot",
                        "Reported health",
                        "Equity",
                        "Account P&L",
                        "Strategy P&L",
                        "Recent rejections",
                    ] {
                        ui.strong(title);
                    }
                    ui.end_row();
                    for r in rows {
                        if ui.button(format!("Inspect {}", r.tab_id)).clicked() {
                            focus = Some(r.tab_id.clone());
                        }
                        ui.label(r.engine_identity.as_deref().unwrap_or("Unknown"));
                        ui.vertical(|ui| {
                            ui.label(r.environment.as_deref().unwrap_or("Unknown"));
                            ui.label(r.strategy.as_deref().unwrap_or("Unknown"));
                        });
                        ui.vertical(|ui| {
                            ui.label(format!("Heartbeat {:?}", r.heartbeat));
                            ui.label(r.freshness.message());
                        });
                        ui.vertical(|ui| {
                            ui.label(match r.halted {
                                Some(true) => "HALTED (reported)",
                                Some(false) => "Not halted (reported)",
                                None => "Halt state unknown",
                            });
                            ui.label(r.health.as_deref().unwrap_or("Health unknown"));
                            if r.resume_blocked == Some(true) {
                                ui.label("Resume blocked");
                            }
                        });
                        for value in [r.equity, r.account_pnl, r.strategy_pnl] {
                            ui.label(value.map_or_else(|| "Unavailable".into(), |v| v.to_string()));
                        }
                        ui.label(
                            r.recent_rejections
                                .map_or_else(|| "Unavailable".into(), |v| v.to_string()),
                        );
                        ui.end_row();
                    }
                });
        });
    focus
}

#[cfg(test)]
mod aggregate_tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn row(
        currency: Option<&str>,
        equity: Option<Decimal>,
        pnl: Option<Decimal>,
    ) -> SessionOverview {
        SessionOverview {
            tab_id: "session".into(),
            engine_identity: Some("engine-session".into()),
            environment: Some("live / testnet".into()),
            strategy: Some("demo".into()),
            equity_currency: currency.map(str::to_string),
            heartbeat: Heartbeat::Fresh,
            freshness: if equity.is_some() {
                SnapshotFreshness::Fresh
            } else {
                SnapshotFreshness::Stale
            },
            halted: Some(false),
            health: Some("healthy".into()),
            resume_blocked: Some(false),
            equity,
            account_pnl: pnl,
            strategy_pnl: pnl,
            recent_rejections: Some(0),
            active_alerts: 0,
            unacknowledged_alerts: 0,
        }
    }

    #[test]
    fn empty_overview_has_no_synthetic_currency_or_health() {
        let result = aggregate(&[]);
        assert!(result.currencies.is_empty());
        assert_eq!(result.unknown_currency_sessions, 0);
        assert_eq!(result.health.sessions, 0);
        assert_eq!(result.health.active_alerts, 0);
        assert_eq!(result.health.unknown_halt_state, 0);
    }

    #[test]
    fn aggregates_only_fresh_values_and_never_combines_currencies() {
        let mut fresh_unpriced = row(Some("USDT"), None, None);
        fresh_unpriced.freshness = SnapshotFreshness::Fresh;
        let rows = vec![
            row(Some("USDT"), Some(dec!(100)), Some(dec!(10))),
            row(Some("USDT"), Some(dec!(50)), Some(dec!(-2))),
            fresh_unpriced,
            row(Some("USD"), Some(dec!(200)), Some(dec!(20))),
            row(None, Some(dec!(500)), Some(dec!(50))),
        ];
        let result = aggregate(&rows);
        assert_eq!(result.unknown_currency_sessions, 1);
        assert_eq!(result.health.sessions, 5);
        assert_eq!(result.health.fresh_heartbeats, 5);
        assert_eq!(result.health.fresh_snapshots, 5);
        assert_eq!(result.health.unknown_halt_state, 0);
        assert_eq!(result.health.sessions_with_alerts, 0);
        assert_eq!(result.health.unpriced, 1);
        assert_eq!(result.health.active_alerts, 0);
        assert_eq!(result.currencies.len(), 2);
        assert_eq!(
            result
                .currencies
                .iter()
                .map(|bucket| bucket.currency.as_str())
                .collect::<Vec<_>>(),
            vec!["USD", "USDT"]
        );
        let usdt = result
            .currencies
            .iter()
            .find(|b| b.currency == "USDT")
            .unwrap();
        assert_eq!(usdt.fresh_sessions, 2);
        assert_eq!(usdt.omitted_sessions, 1);
        assert_eq!(usdt.equity, Some(dec!(150)));
        assert_eq!(usdt.account_pnl, Some(dec!(8)));
        let usd = result
            .currencies
            .iter()
            .find(|b| b.currency == "USD")
            .unwrap();
        assert_eq!(usd.equity, Some(dec!(200)));
        assert_eq!(
            usdt.equity.unwrap() + usd.equity.unwrap(),
            dec!(350),
            "the unknown-currency row is intentionally excluded"
        );
    }

    #[test]
    fn stale_offline_waiting_and_unknown_halt_states_remain_distinct() {
        let mut stale = row(Some("USDT"), None, None);
        stale.heartbeat = Heartbeat::Stale;
        stale.freshness = SnapshotFreshness::FutureDated;
        stale.halted = None;
        stale.resume_blocked = Some(true);
        stale.active_alerts = 2;
        stale.unacknowledged_alerts = 1;
        let mut offline = row(None, None, None);
        offline.heartbeat = Heartbeat::Offline;
        offline.freshness = SnapshotFreshness::Offline;
        offline.halted = None;
        let mut waiting = row(None, None, None);
        waiting.heartbeat = Heartbeat::Waiting;
        waiting.freshness = SnapshotFreshness::Waiting;
        waiting.halted = None;

        let result = aggregate(&[stale, offline, waiting]);
        assert_eq!(result.unknown_currency_sessions, 2);
        assert_eq!(result.health.sessions, 3);
        assert_eq!(result.health.fresh_heartbeats, 0);
        assert_eq!(result.health.stale_heartbeats, 1);
        assert_eq!(result.health.offline_heartbeats, 1);
        assert_eq!(result.health.waiting_heartbeats, 1);
        assert_eq!(result.health.stale_snapshots, 1);
        assert_eq!(result.health.offline_snapshots, 1);
        assert_eq!(result.health.halted, 0);
        assert_eq!(result.health.unknown_halt_state, 3);
        assert_eq!(result.health.resume_blocked, 1);
        assert_eq!(result.health.unpriced, 0);
        assert_eq!(result.health.active_alerts, 2);
        assert_eq!(result.health.unacknowledged_alerts, 1);
        assert_eq!(result.currencies[0].fresh_sessions, 0);
        assert_eq!(result.currencies[0].omitted_sessions, 1);
        assert_eq!(result.currencies[0].equity, None);
    }

    #[test]
    fn missing_component_or_decimal_overflow_never_produces_a_partial_total() {
        let missing = vec![
            row(Some("USDT"), Some(dec!(100)), Some(dec!(10))),
            row(Some("USDT"), Some(dec!(50)), None),
        ];
        let result = aggregate(&missing);
        let bucket = &result.currencies[0];
        assert_eq!(bucket.equity, Some(dec!(150)));
        assert_eq!(bucket.account_pnl, None);
        let overflow = vec![
            row(Some("USDT"), Some(Decimal::MAX), Some(dec!(1))),
            row(Some("USDT"), Some(Decimal::MAX), Some(dec!(1))),
        ];
        assert_eq!(aggregate(&overflow).currencies[0].equity, None);
        let pnl_overflow = vec![
            row(Some("USDT"), Some(dec!(1)), Some(Decimal::MAX)),
            row(Some("USDT"), Some(dec!(1)), Some(Decimal::MAX)),
        ];
        let pnl_bucket = &aggregate(&pnl_overflow).currencies[0];
        assert_eq!(pnl_bucket.equity, Some(dec!(2)));
        assert_eq!(pnl_bucket.account_pnl, None);
        assert_eq!(pnl_bucket.strategy_pnl, None);
    }
}
