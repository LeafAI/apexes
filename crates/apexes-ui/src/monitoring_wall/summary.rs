//! Causal, read-only wall projections. No financial or order authority.
use super::WallSession;
use crate::{
    metrics_monitor::{MetricsFreshness, MetricsSnapshot, UserStreamStatus},
    operator_monitoring::{Heartbeat, SnapshotFreshness},
    session_overview::{IdentityCoverage, valid_identity},
};
use std::{collections::BTreeMap, time::Instant};

pub(super) const PAGE_SIZE: usize = 12;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Exclusion {
    MissingIdentity,
    DuplicateIdentity,
    UnavailableObservation,
}

/// Never use retained historical values as current metrics. In particular
/// a fresh scrape cannot substitute for a disconnected or stale console.
pub(super) fn current_sample(session: &WallSession, now: Instant) -> Option<&MetricsSnapshot> {
    let overview = &session.overview;
    if overview.heartbeat != Heartbeat::Fresh
        || overview.freshness != SnapshotFreshness::Fresh
        || session.metrics.freshness(now) != MetricsFreshness::Fresh
    {
        return None;
    }
    session
        .metrics
        .last_success
        .as_ref()
        .filter(|s| s.scraped_at <= now)
}

fn known(value: Option<&str>) -> Option<&str> {
    value.filter(|v| !v.trim().is_empty())
}

fn environment(session: &WallSession) -> Option<&str> {
    // The overview explicitly marks missing network metadata. Such a row
    // remains visible but cannot silently combine with a known network.
    known(session.overview.environment.as_deref()).filter(|v| !v.ends_with(" / network unreported"))
}

/// One independent coverage denominator for each metric. Invalid samples
/// never become zero. Sum overflow yields no value rather than infinity.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(super) struct Measure {
    pub value: Option<f64>,
    pub contributors: usize,
    overflow: bool,
}

impl Measure {
    fn add(&mut self, value: Option<f64>, maximum: Option<f64>, sum: bool) {
        let Some(value) =
            value.filter(|v| v.is_finite() && *v >= 0.0 && maximum.is_none_or(|max| *v <= max))
        else {
            return;
        };
        self.contributors += 1;
        if self.overflow {
            return;
        }
        let previous = self.value.unwrap_or(0.0);
        let next = if sum {
            previous + value
        } else {
            previous.max(value)
        };
        if next.is_finite() {
            self.value = Some(next);
        } else {
            self.value = None;
            self.overflow = true;
        }
    }
}

#[derive(Debug, Default, PartialEq)]
pub(super) struct ScopeSummary {
    pub sessions: usize,
    pub eligible: usize,
    pub orders: Measure,
    pub fills: Measure,
    pub worst_submit_p95: Measure,
    pub worst_order_error: Measure,
    pub worst_rest_error: Measure,
}

impl ScopeSummary {
    fn observe(&mut self, sample: &MetricsSnapshot) {
        self.eligible += 1;
        self.orders.add(sample.orders_per_second, None, true);
        self.fills.add(sample.fills_per_second, None, true);
        // Neither quantiles nor unweighted percentages can be merged into
        // a fleet percentile/error rate. Display the maximum observed
        // per-session value explicitly, not a pooled population statistic.
        self.worst_submit_p95
            .add(sample.p95_submit_latency_ms, None, false);
        self.worst_order_error
            .add(sample.order_error_rate_percent, Some(100.0), false);
        self.worst_rest_error
            .add(sample.rest_error_rate_percent, Some(100.0), false);
    }
}

#[derive(Debug, Default, PartialEq)]
pub(super) struct Summary<'a> {
    pub scopes: BTreeMap<&'a str, ScopeSummary>,
    pub selected: usize,
    pub eligible: usize,
    pub missing_identity: usize,
    pub duplicate_identity: usize,
    pub unavailable: usize,
    /// Indexed by the source row, before display filtering or pagination.
    pub excluded: Vec<Option<Exclusion>>,
}

pub(super) fn summarize(sessions: &[WallSession], now: Instant) -> Summary<'_> {
    let identities = IdentityCoverage::new(sessions.iter().map(|session| &session.overview));
    let mut result = Summary {
        selected: sessions.len(),
        excluded: Vec::with_capacity(sessions.len()),
        ..Summary::default()
    };
    for session in sessions {
        let scope = environment(session).map(|scope| result.scopes.entry(scope).or_default());
        let mut scope = scope;
        if let Some(row) = scope.as_mut() {
            row.sessions += 1;
        }
        let reason = if identities.duplicate(&session.overview) {
            Some(Exclusion::DuplicateIdentity)
        } else if let Some(row) = scope {
            if identities.current(&session.overview).is_none() {
                // A known but unavailable observation is distinct from
                // an unidentified console.
                if session
                    .overview
                    .reported_engine_identity
                    .as_deref()
                    .is_some_and(valid_identity)
                {
                    Some(Exclusion::UnavailableObservation)
                } else {
                    Some(Exclusion::MissingIdentity)
                }
            } else if let Some(sample) = current_sample(session, now) {
                row.observe(sample);
                result.eligible += 1;
                None
            } else {
                Some(Exclusion::UnavailableObservation)
            }
        } else {
            Some(Exclusion::MissingIdentity)
        };
        match reason {
            Some(Exclusion::MissingIdentity) => result.missing_identity += 1,
            Some(Exclusion::DuplicateIdentity) => result.duplicate_identity += 1,
            Some(Exclusion::UnavailableObservation) => result.unavailable += 1,
            None => {}
        }
        result.excluded.push(reason);
    }
    result
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum Filter {
    #[default]
    All,
    Attention,
    Current,
}

#[derive(Debug, Clone, Default)]
pub(super) struct Page {
    pub filter: Filter,
    pub index: usize,
}

/// This is an operator display classification, not engine readiness.
pub(super) fn attention(session: &WallSession, excluded: Option<Exclusion>, now: Instant) -> bool {
    let overview = &session.overview;
    excluded.is_some()
        || overview.halted != Some(false)
        || overview.resume_blocked != Some(false)
        || overview.active_alerts > 0
        || current_sample(session, now).is_some_and(|s| {
            s.kill_switch_engaged == Some(true)
                || s.market_data_idle_seconds.is_some_and(|v| v > 5.0)
                || matches!(
                    s.user_stream_status,
                    Some(UserStreamStatus::Partial | UserStreamStatus::Disconnected)
                )
        })
}

pub(super) fn selected_indices(
    sessions: &[WallSession],
    summary: &Summary<'_>,
    filter: Filter,
    now: Instant,
) -> Vec<usize> {
    let mut selected: Vec<_> = sessions
        .iter()
        .enumerate()
        .filter_map(|(i, s)| {
            let needs_attention = attention(s, summary.excluded[i], now);
            match filter {
                Filter::All => Some(i),
                Filter::Attention if needs_attention => Some(i),
                Filter::Current if !needs_attention => Some(i),
                _ => None,
            }
        })
        .collect();
    // Stable order independent of sampling order, so a new scrape cannot
    // shuffle unrelated cards between screens.
    selected.sort_by(|a, b| sessions[*a].id.cmp(&sessions[*b].id).then(a.cmp(b)));
    selected
}

impl Page {
    pub(super) fn bounds(&mut self, count: usize) -> (usize, usize, usize) {
        let pages = count.div_ceil(PAGE_SIZE).max(1);
        self.index = self.index.min(pages - 1);
        let start = self.index * PAGE_SIZE;
        (start, (start + PAGE_SIZE).min(count), pages)
    }
    pub(super) fn change_filter(&mut self, filter: Filter) {
        if self.filter != filter {
            self.filter = filter;
            self.index = 0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        metrics_monitor::{MetricsError, MetricsState},
        session_overview::SessionOverview,
    };
    use std::time::Duration;

    fn row(id: &str, engine: Option<&str>, scope: Option<&str>, now: Instant) -> WallSession {
        WallSession {
            id: id.into(),
            overview: SessionOverview {
                tab_id: id.into(),
                engine_identity: engine.map(str::to_owned),
                reported_engine_identity: engine.map(str::to_owned),
                environment: scope.map(str::to_owned),
                strategy: None,
                equity_currency: None,
                heartbeat: Heartbeat::Fresh,
                freshness: SnapshotFreshness::Fresh,
                halted: Some(false),
                health: None,
                resume_blocked: Some(false),
                equity: None,
                account_pnl: None,
                strategy_pnl: None,
                recent_rejections: None,
                active_alerts: 0,
                unacknowledged_alerts: 0,
            },
            metrics: MetricsState {
                last_success: Some(MetricsSnapshot {
                    scraped_at: now,
                    orders_per_second: Some(3.0),
                    fills_per_second: Some(0.0),
                    order_error_rate_percent: Some(2.0),
                    rest_error_rate_percent: Some(4.0),
                    p95_submit_latency_ms: Some(10.0),
                    market_data_idle_seconds: Some(0.0),
                    user_stream_status: Some(UserStreamStatus::Connected),
                    user_stream_reconnects: None,
                    rest_rate_limited: None,
                    open_orders: None,
                    open_positions: None,
                    kill_switch_engaged: Some(false),
                }),
                last_error: None,
            },
        }
    }

    fn sample(row: &mut WallSession) -> &mut MetricsSnapshot {
        row.metrics.last_success.as_mut().unwrap()
    }

    #[test]
    fn scope_separates_live_paper_and_networks_and_preserves_zero() {
        let now = Instant::now();
        let rows = [
            row("a", Some("a"), Some("Live / Testnet"), now),
            row("b", Some("b"), Some("Live / Mainnet"), now),
            row("c", Some("c"), Some("Paper / Testnet"), now),
            row("d", Some("d"), Some("Live / Testnet"), now),
        ];
        let result = summarize(&rows, now);
        assert_eq!(result.selected, 4);
        assert_eq!(result.eligible, 4);
        assert_eq!(result.scopes.len(), 3);
        let scope = &result.scopes["Live / Testnet"];
        assert_eq!(scope.sessions, 2);
        assert_eq!(scope.orders.value, Some(6.0));
        assert_eq!(scope.orders.contributors, 2);
        assert_eq!(scope.fills.value, Some(0.0));
        assert_eq!(scope.fills.contributors, 2);
        assert_eq!(result.scopes["Live / Mainnet"].orders.value, Some(3.0));
    }

    #[test]
    fn duplicate_engine_identity_excludes_every_occurrence_even_across_scopes() {
        let now = Instant::now();
        let mut rows = [
            row("a", Some("same"), Some("Live / Testnet"), now),
            row("b", Some("same"), Some("Paper / Testnet"), now),
            row("c", Some("unique"), Some("Live / Testnet"), now),
            row("d", Some("same"), None, now),
        ];
        rows[1].metrics.last_error = Some(MetricsError::Unauthorized);
        let result = summarize(&rows, now);
        assert_eq!(result.duplicate_identity, 3);
        assert_eq!(result.eligible, 1);
        assert_eq!(result.scopes["Live / Testnet"].sessions, 2);
        assert_eq!(result.scopes["Live / Testnet"].orders.value, Some(3.0));
        assert_eq!(result.scopes["Paper / Testnet"].orders.value, None);
        assert_eq!(
            result.excluded,
            vec![
                Some(Exclusion::DuplicateIdentity),
                Some(Exclusion::DuplicateIdentity),
                None,
                Some(Exclusion::DuplicateIdentity)
            ]
        );
    }

    #[test]
    fn stale_future_disconnected_and_degraded_samples_are_not_current() {
        let now = Instant::now();
        let mut rows: Vec<_> = (0..7)
            .map(|n| {
                row(
                    &n.to_string(),
                    Some(&n.to_string()),
                    Some("Live / Testnet"),
                    now,
                )
            })
            .collect();
        sample(&mut rows[0]).scraped_at = now - Duration::from_secs(7);
        sample(&mut rows[1]).scraped_at = now + Duration::from_nanos(1);
        rows[2].overview.heartbeat = Heartbeat::Offline;
        rows[3].overview.freshness = SnapshotFreshness::FutureDated;
        rows[4].metrics.last_error = Some(MetricsError::Unauthorized);
        rows[5].metrics.last_success = None;
        sample(&mut rows[6]).scraped_at = now - Duration::from_secs(6);
        let result = summarize(&rows, now);
        assert_eq!(result.unavailable, 6);
        assert_eq!(result.eligible, 1);
        assert_eq!(result.scopes["Live / Testnet"].sessions, 7);
        for r in &rows[..6] {
            assert!(current_sample(r, now).is_none());
        }
        assert!(current_sample(&rows[6], now).is_some());
    }

    #[test]
    fn unknown_engine_or_network_not_assumed_eligible() {
        let now = Instant::now();
        let rows = [
            row("a", None, Some("Live / Testnet"), now),
            row("b", Some("b"), Some("Live / network unreported"), now),
            row("c", Some(" "), Some("Paper / Testnet"), now),
            row("d", Some("d"), None, now),
            row("e", Some("e"), Some(" "), now),
        ];
        let result = summarize(&rows, now);
        assert_eq!(result.missing_identity, 5);
        assert_eq!(result.eligible, 0);
        assert_eq!(result.scopes.len(), 2);
        assert_eq!(result.scopes["Live / Testnet"].orders.value, None);
    }

    #[test]
    fn missing_invalid_and_partial_metric_coverage_are_independent() {
        let now = Instant::now();
        let mut rows = [
            row("a", Some("a"), Some("scope"), now),
            row("b", Some("b"), Some("scope"), now),
            row("c", Some("c"), Some("scope"), now),
        ];
        sample(&mut rows[0]).orders_per_second = None;
        sample(&mut rows[1]).fills_per_second = Some(f64::NAN);
        sample(&mut rows[2]).orders_per_second = Some(-1.0);
        sample(&mut rows[2]).order_error_rate_percent = Some(101.0);
        sample(&mut rows[2]).rest_error_rate_percent = Some(f64::INFINITY);
        sample(&mut rows[0]).p95_submit_latency_ms = Some(40.0);
        sample(&mut rows[1]).order_error_rate_percent = Some(50.0);
        let result = summarize(&rows, now);
        let s = &result.scopes["scope"];
        assert_eq!(s.eligible, 3);
        assert_eq!((s.orders.value, s.orders.contributors), (Some(3.0), 1));
        assert_eq!((s.fills.value, s.fills.contributors), (Some(0.0), 2));
        assert_eq!(
            (s.worst_submit_p95.value, s.worst_submit_p95.contributors),
            (Some(40.0), 3)
        );
        assert_eq!(
            (s.worst_order_error.value, s.worst_order_error.contributors),
            (Some(50.0), 2)
        );
        assert_eq!(
            (s.worst_rest_error.value, s.worst_rest_error.contributors),
            (Some(4.0), 2)
        );
    }

    #[test]
    fn sum_overflow_never_displays_infinity_or_later_partial_total() {
        let now = Instant::now();
        let mut rows = [
            row("a", Some("a"), Some("scope"), now),
            row("b", Some("b"), Some("scope"), now),
            row("c", Some("c"), Some("scope"), now),
        ];
        sample(&mut rows[0]).orders_per_second = Some(f64::MAX);
        sample(&mut rows[1]).orders_per_second = Some(f64::MAX);
        let result = summarize(&rows, now);
        let m = result.scopes["scope"].orders;
        assert_eq!(m.value, None);
        assert_eq!(m.contributors, 3);
    }

    #[test]
    fn attention_filter_accounts_for_exclusions_and_observed_risk_signals() {
        let now = Instant::now();
        let mut rows: Vec<_> = (0..9)
            .map(|n| row(&n.to_string(), Some(&n.to_string()), Some("scope"), now))
            .collect();
        rows[0].overview.halted = Some(true);
        rows[1].overview.resume_blocked = Some(true);
        rows[2].overview.active_alerts = 1;
        sample(&mut rows[3]).kill_switch_engaged = Some(true);
        sample(&mut rows[4]).market_data_idle_seconds = Some(5.1);
        sample(&mut rows[5]).user_stream_status = Some(UserStreamStatus::Disconnected);
        sample(&mut rows[6]).user_stream_status = Some(UserStreamStatus::Partial);
        rows[7].metrics.last_error = Some(MetricsError::Unauthorized);
        let result = summarize(&rows, now);
        assert_eq!(
            selected_indices(&rows, &result, Filter::Attention, now),
            (0..8).collect::<Vec<_>>()
        );
        assert_eq!(
            selected_indices(&rows, &result, Filter::Current, now),
            vec![8]
        );
    }

    #[test]
    fn stable_order_and_bounded_pages_and_filter_reset() {
        let now = Instant::now();
        let rows: Vec<_> = (0..37)
            .rev()
            .map(|n| {
                let id = format!("{n:02}");
                row(&id, Some(&id), Some("scope"), now)
            })
            .collect();
        let summary = summarize(&rows, now);
        let selected = selected_indices(&rows, &summary, Filter::All, now);
        assert_eq!(selected, (0..37).rev().collect::<Vec<_>>());
        let mut page = Page {
            filter: Filter::All,
            index: usize::MAX,
        };
        assert_eq!(page.bounds(37), (36, 37, 4));
        assert_eq!(page.bounds(12), (0, 12, 1));
        assert_eq!(page.bounds(0), (0, 0, 1));
        page.index = 3;
        page.change_filter(Filter::Attention);
        assert_eq!(page.index, 0);
        assert_eq!(page.bounds(37), (0, PAGE_SIZE, 4));
    }
    #[test]
    fn retained_offline_alias_excludes_fresh_metrics_even_without_environment() {
        let now = Instant::now();
        let fresh = row("a", Some("engine"), Some("Live / Testnet"), now);
        let mut stale = row("alias", Some("engine"), None, now);
        stale.overview.engine_identity = None;
        stale.overview.heartbeat = Heartbeat::Offline;
        stale.overview.freshness = SnapshotFreshness::Offline;
        let unique = row("unique", Some("unique"), Some("Live / Testnet"), now);
        let mut rows = [fresh, stale, unique];
        let result = summarize(&rows, now);
        assert_eq!(result.duplicate_identity, 2);
        assert_eq!(result.eligible, 1);
        assert_eq!(result.scopes["Live / Testnet"].orders.value, Some(3.0));
        assert_eq!(
            result.excluded,
            vec![
                Some(Exclusion::DuplicateIdentity),
                Some(Exclusion::DuplicateIdentity),
                None
            ]
        );

        rows[1].overview.reported_engine_identity = None;
        let result = summarize(&rows, now);
        assert_eq!(result.duplicate_identity, 0);
        assert_eq!(result.eligible, 2);
        assert_eq!(result.scopes["Live / Testnet"].orders.value, Some(6.0));
    }

    #[test]
    fn conflicting_identity_cannot_contribute_even_with_fresh_scrape_and_scope() {
        let now = Instant::now();
        let mut inconsistent = row("a", Some("current"), Some("Live / Testnet"), now);
        inconsistent.overview.reported_engine_identity = Some("different".into());
        let rows = [inconsistent];
        let result = summarize(&rows, now);
        assert_eq!(result.eligible, 0);
        assert_eq!(result.unavailable, 1);
        assert_eq!(result.scopes["Live / Testnet"].orders.value, None);
        assert_eq!(
            result.excluded,
            vec![Some(Exclusion::UnavailableObservation)]
        );
    }
}
