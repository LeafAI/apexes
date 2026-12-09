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
    /// Current identity only; never present an old identity as live.
    pub engine_identity: Option<String>,
    /// Last retained snapshot identity, used solely to exclude ambiguous
    /// aliases across the open console set. Cleared by transport reset.
    pub reported_engine_identity: Option<String>,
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
            .filter(|i| valid_identity(&i.session_id));
        let identity = snapshot
            .and_then(|s| s.identity.as_ref())
            .filter(|i| valid_identity(&i.session_id));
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
            reported_engine_identity: reported_identity.map(|i| i.session_id.clone()),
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

pub(crate) fn valid_identity(id: &str) -> bool {
    !id.trim().is_empty() && !id.chars().any(char::is_control)
}

/// A shared conservative alias check for financial and metrics projections.
/// Count each row at most once per reported identity, including retained
/// stale identities; never choose a winner by timestamp or endpoint.
pub(crate) struct IdentityCoverage<'a> {
    counts: BTreeMap<&'a str, usize>,
}

impl<'a> IdentityCoverage<'a> {
    pub(crate) fn new(rows: impl IntoIterator<Item = &'a SessionOverview>) -> Self {
        let mut counts = BTreeMap::new();
        for row in rows {
            let current = row
                .engine_identity
                .as_deref()
                .filter(|id| valid_identity(id));
            let retained = row
                .reported_engine_identity
                .as_deref()
                .filter(|id| valid_identity(id));
            if let Some(id) = current {
                *counts.entry(id).or_insert(0) += 1;
            }
            if let Some(id) = retained.filter(|id| Some(*id) != current) {
                *counts.entry(id).or_insert(0) += 1;
            }
        }
        Self { counts }
    }

    pub(crate) fn duplicate(&self, row: &SessionOverview) -> bool {
        [
            row.engine_identity.as_deref(),
            row.reported_engine_identity.as_deref(),
        ]
        .into_iter()
        .flatten()
        .any(|id| self.counts.get(id).is_some_and(|count| *count > 1))
    }

    pub(crate) fn current<'b>(&self, row: &'b SessionOverview) -> Option<&'b str> {
        let id = row
            .engine_identity
            .as_deref()
            .filter(|id| valid_identity(id))?;
        // Current and retained must describe the same exact selection.
        (row.reported_engine_identity.as_deref() == Some(id)
            && row.heartbeat == Heartbeat::Fresh
            && row.freshness == SnapshotFreshness::Fresh)
            .then_some(id)
    }
}

/// Why a console does not contribute a financial observation. This is
/// independent of its health and navigation availability.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FinancialExclusion {
    DuplicateIdentity,
    MissingCurrentIdentity,
    UnknownCurrency,
    Unpriced,
}

impl FinancialExclusion {
    fn label(self) -> &'static str {
        match self {
            Self::DuplicateIdentity => "Duplicate engine identity",
            Self::MissingCurrentIdentity => "No current engine identity",
            Self::UnknownCurrency => "Unknown equity currency",
            Self::Unpriced => "Equity unavailable",
        }
    }
}

fn financial_exclusion(
    row: &SessionOverview,
    identities: &IdentityCoverage<'_>,
) -> Option<FinancialExclusion> {
    if identities.duplicate(row) {
        Some(FinancialExclusion::DuplicateIdentity)
    } else if identities.current(row).is_none() {
        Some(FinancialExclusion::MissingCurrentIdentity)
    } else if row
        .equity_currency
        .as_deref()
        .is_none_or(|currency| currency.trim().is_empty())
    {
        Some(FinancialExclusion::UnknownCurrency)
    } else if row.equity.is_none() {
        Some(FinancialExclusion::Unpriced)
    } else {
        None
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
    /// Counts open console rows, not distinct engines or accounts.
    pub health: SessionHealthAggregate,
    pub duplicate_identity_sessions: usize,
    pub missing_current_identity_sessions: usize,
    /// Source-row aligned classification, independent of currency buckets.
    pub exclusions: Vec<Option<FinancialExclusion>>,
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
    let identities = IdentityCoverage::new(rows);
    let mut exclusions = Vec::with_capacity(rows.len());
    let mut duplicate_identity_sessions = 0;
    let mut missing_current_identity_sessions = 0;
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
        let exclusion = financial_exclusion(row, &identities);
        match exclusion {
            Some(FinancialExclusion::DuplicateIdentity) => duplicate_identity_sessions += 1,
            Some(FinancialExclusion::MissingCurrentIdentity) => {
                missing_current_identity_sessions += 1
            }
            _ => {}
        }
        exclusions.push(exclusion);
        let Some(currency) = row
            .equity_currency
            .as_ref()
            .filter(|c| !c.trim().is_empty())
        else {
            unknown_currency_sessions += 1;
            continue;
        };
        let bucket = buckets.entry(currency.clone()).or_default();
        if exclusion.is_none() {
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
        duplicate_identity_sessions,
        missing_current_identity_sessions,
        exclusions,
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
    ui.label("Subtotals include only uniquely identified consoles with a fresh heartbeat, fresh snapshot and priced equity. Every duplicate engine identity is excluded, including aliases with a retained stale identity. Unknown-currency rows are never summed. Health counts are per console, not distinct engines. These are not consolidated account or portfolio totals.");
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
    if summary.duplicate_identity_sessions > 0 || summary.missing_current_identity_sessions > 0 {
        ui.label(format!(
            "Identity exclusions: {} duplicate / {} without current identity",
            summary.duplicate_identity_sessions, summary.missing_current_identity_sessions,
        ));
    }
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
                        "Subtotal admission",
                    ] {
                        ui.strong(title);
                    }
                    ui.end_row();
                    for (r, exclusion) in rows.iter().zip(&summary.exclusions) {
                        if ui.button(format!("Inspect {}", r.tab_id)).clicked() {
                            focus = Some(r.tab_id.clone());
                        }
                        ui.vertical(|ui| {
                            ui.label(r.engine_identity.as_deref().unwrap_or("Unknown"));
                            if r.engine_identity.is_none()
                                && let Some(last) = &r.reported_engine_identity
                            {
                                ui.label(format!("Last reported: {last}"));
                            }
                        });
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
                        ui.label(exclusion.map_or("Included", FinancialExclusion::label));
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
        id: &str,
        currency: Option<&str>,
        equity: Option<Decimal>,
        pnl: Option<Decimal>,
    ) -> SessionOverview {
        SessionOverview {
            tab_id: id.into(),
            engine_identity: Some(id.into()),
            reported_engine_identity: Some(id.into()),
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
        let mut fresh_unpriced = row("fixture-1", Some("USDT"), None, None);
        fresh_unpriced.freshness = SnapshotFreshness::Fresh;
        let rows = vec![
            row("fixture-2", Some("USDT"), Some(dec!(100)), Some(dec!(10))),
            row("fixture-3", Some("USDT"), Some(dec!(50)), Some(dec!(-2))),
            fresh_unpriced,
            row("fixture-4", Some("USD"), Some(dec!(200)), Some(dec!(20))),
            row("fixture-5", None, Some(dec!(500)), Some(dec!(50))),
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
        let mut stale = row("fixture-6", Some("USDT"), None, None);
        stale.heartbeat = Heartbeat::Stale;
        stale.freshness = SnapshotFreshness::FutureDated;
        stale.halted = None;
        stale.resume_blocked = Some(true);
        stale.active_alerts = 2;
        stale.unacknowledged_alerts = 1;
        let mut offline = row("fixture-7", None, None, None);
        offline.heartbeat = Heartbeat::Offline;
        offline.freshness = SnapshotFreshness::Offline;
        offline.halted = None;
        let mut waiting = row("fixture-8", None, None, None);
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
    fn alert_counts_are_aggregated_without_losing_per_session_health_or_currency_scope() {
        let mut alpha = row("fixture-11", Some("USDT"), Some(dec!(100)), Some(dec!(10)));
        alpha.heartbeat = Heartbeat::Stale;
        alpha.freshness = SnapshotFreshness::Stale;
        alpha.halted = Some(true);
        alpha.active_alerts = 2;
        alpha.unacknowledged_alerts = 1;

        let mut beta = row("fixture-12", Some("USDT"), Some(dec!(50)), Some(dec!(5)));
        beta.active_alerts = 1;
        beta.unacknowledged_alerts = 1;

        let mut gamma = row("fixture-13", Some("USD"), Some(dec!(200)), Some(dec!(20)));
        gamma.halted = Some(false);

        let result = aggregate(&[alpha, beta, gamma]);
        assert_eq!(result.health.sessions, 3);
        assert_eq!(result.health.stale_heartbeats, 1);
        assert_eq!(result.health.halted, 1);
        assert_eq!(result.health.active_alerts, 3);
        assert_eq!(result.health.unacknowledged_alerts, 2);
        assert_eq!(result.health.sessions_with_alerts, 2);

        let usdt = result
            .currencies
            .iter()
            .find(|bucket| bucket.currency == "USDT")
            .unwrap();
        // Alpha remains visible in health/alert counts but its stale financial
        // observation must not contribute to current currency totals.
        assert_eq!(usdt.fresh_sessions, 1);
        assert_eq!(usdt.equity, Some(dec!(50)));
        assert_eq!(usdt.account_pnl, Some(dec!(5)));
        let usd = result
            .currencies
            .iter()
            .find(|bucket| bucket.currency == "USD")
            .unwrap();
        assert_eq!(usd.equity, Some(dec!(200)));
        assert_eq!(usd.account_pnl, Some(dec!(20)));
    }

    #[test]
    fn missing_component_or_decimal_overflow_never_produces_a_partial_total() {
        let missing = vec![
            row("fixture-9", Some("USDT"), Some(dec!(100)), Some(dec!(10))),
            row("fixture-10", Some("USDT"), Some(dec!(50)), None),
        ];
        let result = aggregate(&missing);
        let bucket = &result.currencies[0];
        assert_eq!(bucket.equity, Some(dec!(150)));
        assert_eq!(bucket.account_pnl, None);
        let overflow = vec![
            row(
                "fixture-11",
                Some("USDT"),
                Some(Decimal::MAX),
                Some(dec!(1)),
            ),
            row(
                "fixture-12",
                Some("USDT"),
                Some(Decimal::MAX),
                Some(dec!(1)),
            ),
        ];
        assert_eq!(aggregate(&overflow).currencies[0].equity, None);
        let pnl_overflow = vec![
            row(
                "fixture-13",
                Some("USDT"),
                Some(dec!(1)),
                Some(Decimal::MAX),
            ),
            row(
                "fixture-14",
                Some("USDT"),
                Some(dec!(1)),
                Some(Decimal::MAX),
            ),
        ];
        let pnl_bucket = &aggregate(&pnl_overflow).currencies[0];
        assert_eq!(pnl_bucket.equity, Some(dec!(2)));
        assert_eq!(pnl_bucket.account_pnl, None);
        assert_eq!(pnl_bucket.strategy_pnl, None);
    }
    fn priced(id: &str, currency: &str, equity: Decimal) -> SessionOverview {
        row(id, Some(currency), Some(equity), Some(dec!(5)))
    }

    fn bucket<'a>(summary: &'a OverviewAggregate, currency: &str) -> &'a CurrencyAggregate {
        summary
            .currencies
            .iter()
            .find(|b| b.currency == currency)
            .unwrap()
    }

    #[test]
    fn same_engine_on_different_tabs_is_never_counted_twice_or_arbitrarily_selected() {
        let a = priced("engine-a", "USDT", dec!(100));
        let mut alias = a.clone();
        alias.tab_id = "another-console".into();
        alias.equity = Some(dec!(120));
        alias.account_pnl = Some(dec!(7));
        alias.halted = Some(true);
        alias.active_alerts = 2;
        alias.unacknowledged_alerts = 1;
        let unique = priced("unique", "USDT", dec!(25));
        let rows = [a, alias, unique];
        for order in [[0, 1, 2], [2, 0, 1], [1, 2, 0], [1, 0, 2]] {
            let reordered = order.map(|i| rows[i].clone());
            let summary = aggregate(&reordered);
            assert_eq!(summary.duplicate_identity_sessions, 2);
            assert_eq!(summary.missing_current_identity_sessions, 0);
            assert_eq!(summary.health.sessions, 3);
            assert_eq!(summary.health.halted, 1);
            assert_eq!(summary.health.active_alerts, 2);
            assert_eq!(summary.health.unacknowledged_alerts, 1);
            let b = bucket(&summary, "USDT");
            assert_eq!(b.fresh_sessions, 1);
            assert_eq!(b.omitted_sessions, 2);
            assert_eq!(b.equity, Some(dec!(25)));
            assert_eq!(b.account_pnl, Some(dec!(5)));
            assert_eq!(b.strategy_pnl, Some(dec!(5)));
            for (index, original) in order.into_iter().enumerate() {
                assert_eq!(
                    summary.exclusions[index],
                    (original != 2).then_some(FinancialExclusion::DuplicateIdentity)
                );
            }
        }
    }

    #[test]
    fn duplicate_identities_conflict_across_currency_environment_and_unpriced_rows() {
        let a = priced("same", "USDT", dec!(100));
        let mut b = priced("same", "USD", dec!(200));
        b.tab_id = "different-environment".into();
        b.environment = Some("live / mainnet".into());
        let mut c = row("same", None, None, None);
        c.tab_id = "unknown-currency-alias".into();
        c.freshness = SnapshotFreshness::Fresh;
        let summary = aggregate(&[a, b, c]);
        assert_eq!(summary.duplicate_identity_sessions, 3);
        assert_eq!(summary.unknown_currency_sessions, 1);
        assert_eq!(
            summary.exclusions,
            vec![Some(FinancialExclusion::DuplicateIdentity); 3]
        );
        for currency in ["USD", "USDT"] {
            let b = bucket(&summary, currency);
            assert_eq!(b.fresh_sessions, 0);
            assert_eq!(b.omitted_sessions, 1);
            assert_eq!(b.equity, None);
            assert_eq!(b.account_pnl, None);
            assert_eq!(b.strategy_pnl, None);
        }
    }

    #[test]
    fn retained_alias_blocks_fresh_row_until_removed_or_transport_state_is_cleared() {
        let a = priced("same", "USDT", dec!(100));
        let mut stale = a.clone();
        stale.tab_id = "stale".into();
        stale.engine_identity = None;
        stale.heartbeat = Heartbeat::Offline;
        stale.freshness = SnapshotFreshness::Offline;
        stale.equity = None;
        stale.account_pnl = None;
        stale.strategy_pnl = None;
        let summary = aggregate(&[a.clone(), stale.clone()]);
        assert_eq!(summary.duplicate_identity_sessions, 2);
        assert_eq!(bucket(&summary, "USDT").equity, None);
        stale.reported_engine_identity = None;
        let summary = aggregate(&[a.clone(), stale]);
        assert_eq!(summary.duplicate_identity_sessions, 0);
        assert_eq!(summary.missing_current_identity_sessions, 1);
        assert_eq!(bucket(&summary, "USDT").equity, Some(dec!(100)));
        let summary = aggregate(&[a]);
        assert_eq!(bucket(&summary, "USDT").fresh_sessions, 1);
        assert_eq!(summary.exclusions, vec![None]);
    }

    #[test]
    fn stale_or_inconsistent_projection_cannot_admit_retained_financial_values() {
        let mut cases = Vec::new();
        let mut stale = priced("stale", "USDT", dec!(100));
        stale.heartbeat = Heartbeat::Stale;
        cases.push(stale);
        let mut future = priced("future", "USDT", dec!(100));
        future.freshness = SnapshotFreshness::FutureDated;
        cases.push(future);
        let mut mismatch = priced("current", "USDT", dec!(100));
        mismatch.reported_engine_identity = Some("different".into());
        cases.push(mismatch);
        let mut missing = priced("missing", "USDT", dec!(100));
        missing.engine_identity = None;
        cases.push(missing);
        let mut absent = priced("absent", "USDT", dec!(100));
        absent.reported_engine_identity = None;
        cases.push(absent);
        let summary = aggregate(&cases);
        assert_eq!(summary.missing_current_identity_sessions, cases.len());
        assert_eq!(summary.duplicate_identity_sessions, 0);
        assert_eq!(
            summary.exclusions,
            vec![Some(FinancialExclusion::MissingCurrentIdentity); cases.len()]
        );
        let b = bucket(&summary, "USDT");
        assert_eq!(b.equity, None);
        assert_eq!(b.omitted_sessions, cases.len());
        assert_eq!(b.fresh_sessions, 0);
    }

    #[test]
    fn malformed_identity_and_blank_currency_do_not_create_aggregation_keys() {
        let mut rows = Vec::new();
        for (n, id) in ["", " ", "\t", "a\nb"].into_iter().enumerate() {
            let mut item = priced(id, "USDT", dec!(100));
            item.tab_id = format!("invalid-{n}");
            rows.push(item);
        }
        let blank_currency = priced("valid", " \t", dec!(100));
        rows.push(blank_currency);
        let summary = aggregate(&rows);
        assert_eq!(summary.missing_current_identity_sessions, 4);
        assert_eq!(summary.duplicate_identity_sessions, 0);
        assert_eq!(summary.unknown_currency_sessions, 1);
        assert_eq!(summary.currencies.len(), 1);
        assert_eq!(bucket(&summary, "USDT").equity, None);
        assert_eq!(
            summary.exclusions[4],
            Some(FinancialExclusion::UnknownCurrency)
        );
    }

    #[test]
    fn contradictory_retained_identity_blocks_both_claimed_alias_groups() {
        let a = priced("a", "USDT", dec!(100));
        let b = priced("b", "USDT", dec!(200));
        let mut inconsistent = a.clone();
        inconsistent.tab_id = "inconsistent".into();
        inconsistent.reported_engine_identity = Some("b".into());
        let summary = aggregate(&[a, b, inconsistent]);
        assert_eq!(summary.duplicate_identity_sessions, 3);
        assert_eq!(
            summary.exclusions,
            vec![Some(FinancialExclusion::DuplicateIdentity); 3]
        );
        assert_eq!(bucket(&summary, "USDT").equity, None);
    }

    #[test]
    fn duplicate_exclusion_is_not_a_blanket_rejection_of_other_currencies_or_zero_values() {
        let first = priced("a", "USDT", dec!(100));
        let duplicate = first.clone();
        let mut zero = priced("zero", "USDT", Decimal::ZERO);
        zero.account_pnl = Some(Decimal::ZERO);
        zero.strategy_pnl = Some(Decimal::ZERO);
        let usd = priced("other", "USD", dec!(25));
        let summary = aggregate(&[first, duplicate, zero, usd]);
        assert_eq!(bucket(&summary, "USDT").equity, Some(Decimal::ZERO));
        assert_eq!(bucket(&summary, "USDT").account_pnl, Some(Decimal::ZERO));
        assert_eq!(bucket(&summary, "USD").equity, Some(dec!(25)));
    }

    #[test]
    fn alias_removal_does_not_carry_forward_previous_aggregate_exclusions() {
        let first = priced("engine", "USDT", dec!(100));
        let mut alias = first.clone();
        alias.tab_id = "alias".into();
        let excluded = aggregate(&[first.clone(), alias.clone()]);
        assert_eq!(excluded.duplicate_identity_sessions, 2);
        alias.engine_identity = Some("replacement".into());
        alias.reported_engine_identity = alias.engine_identity.clone();
        let admitted = aggregate(&[first, alias]);
        assert_eq!(admitted.duplicate_identity_sessions, 0);
        assert_eq!(bucket(&admitted, "USDT").equity, Some(dec!(200)));
    }
}
