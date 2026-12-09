//! Multi-session monitoring wall. All values are read-only observations;
//! absent, unauthorized and stale scrape data are rendered as degraded states.

use crate::{
    metrics_monitor::{MetricsFreshness, MetricsState, UserStreamStatus},
    session_overview::SessionOverview,
    theme,
};

pub struct WallSession {
    pub id: String,
    pub overview: SessionOverview,
    pub metrics: MetricsState,
}

#[path = "monitoring_wall/summary.rs"]
mod summary;
use summary::{Exclusion, Filter, Measure, Page, Summary};

pub fn show(ui: &mut egui::Ui, sessions: &[WallSession]) {
    show_at(ui, sessions, std::time::Instant::now());
}

pub fn show_at(ui: &mut egui::Ui, sessions: &[WallSession], now: std::time::Instant) {
    ui.heading("System monitoring wall");
    ui.label("Read-only engine telemetry. Missing or stale samples are not treated as zero.");
    if sessions.is_empty() {
        ui.weak("No open engine sessions. Launch or open a session to populate the wall.");
        return;
    }
    let summary = summary::summarize(sessions, now);
    show_summary(ui, &summary);
    let id = ui.make_persistent_id("apexes-monitoring-wall-page");
    let mut page = ui
        .data_mut(|data| data.get_temp::<Page>(id))
        .unwrap_or_default();
    ui.horizontal_wrapped(|ui| {
        for (filter, label) in [
            (Filter::All, "All sessions"),
            (Filter::Attention, "Needs attention"),
            (Filter::Current, "No flagged condition"),
        ] {
            if ui.selectable_label(page.filter == filter, label).clicked() {
                page.change_filter(filter);
            }
        }
    });
    let selected = summary::selected_indices(sessions, &summary, page.filter, now);
    let (_, _, pages) = page.bounds(selected.len());
    ui.horizontal(|ui| {
        if ui
            .add_enabled(page.index > 0, egui::Button::new("Previous"))
            .clicked()
        {
            page.index -= 1;
        }
        if ui
            .add_enabled(page.index + 1 < pages, egui::Button::new("Next"))
            .clicked()
        {
            page.index += 1;
        }
        let (start, end, _) = page.bounds(selected.len());
        ui.label(format!(
            "Page {} / {} · {} of {} sessions",
            page.index + 1,
            pages,
            end.saturating_sub(start),
            selected.len()
        ));
    });
    let (start, end, _) = page.bounds(selected.len());
    ui.data_mut(|data| data.insert_temp(id, page));
    if selected.is_empty() {
        ui.weak("No sessions match this filter.");
        return;
    }
    let columns = ((ui.available_width() / 360.0).floor() as usize).clamp(1, 4);
    egui::ScrollArea::vertical()
        .auto_shrink([false, true])
        .show(ui, |ui| {
            egui::Grid::new("apexes-monitoring-wall")
                .num_columns(columns)
                .spacing([12.0, 12.0])
                .show(ui, |ui| {
                    for (index, source) in selected[start..end].iter().copied().enumerate() {
                        ui.push_id(&sessions[source].id, |ui| {
                            session_card(ui, &sessions[source], summary.excluded[source], now);
                        });
                        if (index + 1) % columns == 0 {
                            ui.end_row();
                        }
                    }
                });
        });
}

fn coverage(value: Measure, count: usize, suffix: &str) -> String {
    let shown = value
        .value
        .map_or_else(|| "—".into(), |v| format_number(v, suffix));
    format!("{shown} ({} / {count})", value.contributors)
}

fn show_summary(ui: &mut egui::Ui, summary: &Summary<'_>) {
    ui.label(format!(
        "Current scoped observations: {} / {} tabs",
        summary.eligible, summary.selected
    ));
    ui.weak(format!(
        "Excluded: {} unknown identity/scope · {} duplicate engine identity · {} unavailable",
        summary.missing_identity, summary.duplicate_identity, summary.unavailable
    ));
    ui.collapsing("Current scope metrics and coverage", |ui| {
        ui.weak("Observed per-session rate subtotals only. Coverage is metric contributors / scoped tabs. Worst session statistics are not pooled rates or percentiles.");
        for (name, scope) in &summary.scopes {
            ui.strong(format!("{name} · {} / {} current", scope.eligible, scope.sessions));
            egui::Grid::new(("wall-scope-coverage", *name)).num_columns(2).show(ui, |ui| {
                for (label, measure, suffix) in [
                    ("Observed orders / sec", scope.orders, " /s"),
                    ("Observed fills / sec", scope.fills, " /s"),
                    ("Worst session interval submit p95", scope.worst_submit_p95, " ms"),
                    ("Worst session interval order error", scope.worst_order_error, "%"),
                    ("Worst session interval REST error", scope.worst_rest_error, "%"),
                ] {
                    metric_row(ui, label, Some(coverage(measure, scope.sessions, suffix)));
                }
            });
        }
    });
}

fn session_card(
    ui: &mut egui::Ui,
    session: &WallSession,
    excluded: Option<Exclusion>,
    now: std::time::Instant,
) {
    let future = session
        .metrics
        .last_success
        .as_ref()
        .is_some_and(|s| s.scraped_at > now);
    let freshness = if future {
        MetricsFreshness::Degraded
    } else {
        session.metrics.freshness(now)
    };
    let sample = summary::current_sample(session, now);
    let age = session
        .metrics
        .last_success
        .as_ref()
        .and_then(|s| now.checked_duration_since(s.scraped_at));
    let palette = theme::palette_of(ui.ctx());
    ui.group(|ui| {
        ui.vertical(|ui| {
            ui.set_width(340.0);
            ui.horizontal(|ui| {
                ui.strong(&session.id);
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    status_label(
                        ui,
                        freshness_label(freshness),
                        freshness_color(ui, &palette, freshness),
                    );
                });
            });
            ui.label(format!(
                "{} · {}",
                session.overview.heartbeat_label(),
                session.overview.freshness_label()
            ));
            if let Some(reason) = excluded {
                ui.weak(match reason {
                    Exclusion::MissingIdentity => {
                        "Excluded from scope metrics: unknown identity/scope"
                    }
                    Exclusion::DuplicateIdentity => {
                        "Excluded from scope metrics: duplicate engine identity"
                    }
                    Exclusion::UnavailableObservation => {
                        "Excluded from scope metrics: observation unavailable"
                    }
                });
            }
            if future {
                ui.weak("Scrape timestamp is in the future.");
            }
            if sample.is_none() && session.metrics.last_success.is_some() {
                ui.weak("Retained scrape is historical; current metric values unavailable.");
            }
            ui.separator();
            egui::Grid::new(format!("metrics-{}", session.id))
                .num_columns(2)
                .show(ui, |ui| {
                    metric_row(
                        ui,
                        "Interval submit p95",
                        sample
                            .and_then(|s| s.p95_submit_latency_ms)
                            .map(|v| format_number(v, " ms")),
                    );
                    metric_row(
                        ui,
                        "Orders / sec",
                        sample
                            .and_then(|s| s.orders_per_second)
                            .map(|v| format_number(v, " /s")),
                    );
                    metric_row(
                        ui,
                        "Fills / sec",
                        sample
                            .and_then(|s| s.fills_per_second)
                            .map(|v| format_number(v, " /s")),
                    );
                    metric_row(
                        ui,
                        "Interval order error rate",
                        sample
                            .and_then(|s| s.order_error_rate_percent)
                            .map(|v| format_number(v, "%")),
                    );
                    metric_row(
                        ui,
                        "Interval REST error rate",
                        sample
                            .and_then(|s| s.rest_error_rate_percent)
                            .map(|v| format_number(v, "%")),
                    );
                    metric_row(
                        ui,
                        "Market-data idle",
                        sample
                            .and_then(|s| s.market_data_idle_seconds)
                            .map(|v| format_number(v, " s")),
                    );
                    metric_row(
                        ui,
                        "User stream",
                        sample.and_then(|s| s.user_stream_status).map(stream_label),
                    );
                    metric_row(
                        ui,
                        "Stream reconnects",
                        sample
                            .and_then(|s| s.user_stream_reconnects)
                            .map(|v| format_number(v, "")),
                    );
                    metric_row(
                        ui,
                        "REST rate limits",
                        sample
                            .and_then(|s| s.rest_rate_limited)
                            .map(|v| format_number(v, "")),
                    );
                    metric_row(
                        ui,
                        "Open orders",
                        sample
                            .and_then(|s| s.open_orders)
                            .map(|v| format_number(v, "")),
                    );
                    metric_row(
                        ui,
                        "Open positions",
                        sample
                            .and_then(|s| s.open_positions)
                            .map(|v| format_number(v, "")),
                    );
                    metric_row(
                        ui,
                        "Kill switch",
                        sample
                            .and_then(|s| s.kill_switch_engaged)
                            .map(|v| if v { "ENGAGED".into() } else { "Clear".into() }),
                    );
                });
            if let Some(age) = age {
                ui.weak(format!("Last scrape {:.1}s ago", age.as_secs_f64()));
            }
            if freshness != MetricsFreshness::Fresh {
                let message = session
                    .metrics
                    .last_error
                    .as_ref()
                    .map(|error| error.message())
                    .unwrap_or_else(|| freshness_label(freshness).to_string());
                ui.colored_label(palette.warn, message);
            }
            if session.overview.freshness == crate::operator_monitoring::SnapshotFreshness::Fresh
                && sample
                    .and_then(|s| s.market_data_idle_seconds)
                    .is_some_and(|idle| idle > 5.0)
            {
                ui.colored_label(palette.warn, "Market-data feed idle > 5 seconds");
            }
            if sample.and_then(|s| s.kill_switch_engaged) == Some(true) {
                ui.colored_label(palette.danger, "Kill switch engaged");
            }
            if sample.and_then(|s| s.user_stream_status) == Some(UserStreamStatus::Partial) {
                ui.colored_label(palette.warn, "Only some user-data streams are connected");
            }
            if sample.and_then(|s| s.user_stream_status) == Some(UserStreamStatus::Disconnected) {
                ui.colored_label(palette.danger, "User-data streams disconnected");
            }
            if session.overview.active_alerts > 0 {
                ui.colored_label(
                    palette.danger,
                    format!(
                        "{} active operator alert(s), {} unacknowledged",
                        session.overview.active_alerts, session.overview.unacknowledged_alerts
                    ),
                );
            }
        });
    });
}

fn metric_row(ui: &mut egui::Ui, name: &str, value: Option<String>) {
    ui.label(name);
    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
        ui.strong(value.unwrap_or_else(|| "—".into()));
    });
    ui.end_row();
}

fn format_number(value: f64, suffix: &str) -> String {
    if value.abs() >= 1000.0 {
        format!("{value:.0}{suffix}")
    } else if value.abs() >= 10.0 {
        format!("{value:.1}{suffix}")
    } else {
        format!("{value:.2}{suffix}")
    }
}

fn stream_label(status: UserStreamStatus) -> String {
    match status {
        UserStreamStatus::Connected => "Connected".into(),
        UserStreamStatus::Partial => "Partial".into(),
        UserStreamStatus::Disconnected => "Disconnected".into(),
    }
}

fn freshness_label(freshness: MetricsFreshness) -> &'static str {
    match freshness {
        MetricsFreshness::Waiting => "Metrics waiting",
        MetricsFreshness::Fresh => "Metrics fresh",
        MetricsFreshness::Degraded => "Metrics degraded",
        MetricsFreshness::Stale => "Metrics stale",
        MetricsFreshness::Unauthorized => "Metrics unauthorized",
        MetricsFreshness::Unavailable => "Metrics unavailable",
    }
}

fn freshness_color(
    ui: &egui::Ui,
    palette: &theme::Palette,
    freshness: MetricsFreshness,
) -> egui::Color32 {
    match freshness {
        MetricsFreshness::Fresh => ui.visuals().text_color(),
        MetricsFreshness::Waiting => ui.visuals().weak_text_color(),
        MetricsFreshness::Degraded
        | MetricsFreshness::Stale
        | MetricsFreshness::Unauthorized
        | MetricsFreshness::Unavailable => palette.warn,
    }
}

fn status_label(ui: &mut egui::Ui, label: &str, color: egui::Color32) {
    ui.colored_label(color, label);
}

impl SessionOverview {
    fn heartbeat_label(&self) -> &'static str {
        match self.heartbeat {
            crate::operator_monitoring::Heartbeat::Offline => "Engine offline",
            crate::operator_monitoring::Heartbeat::Waiting => "Heartbeat waiting",
            crate::operator_monitoring::Heartbeat::Fresh => "Heartbeat fresh",
            crate::operator_monitoring::Heartbeat::Stale => "Heartbeat stale",
        }
    }

    fn freshness_label(&self) -> &'static str {
        match self.freshness {
            crate::operator_monitoring::SnapshotFreshness::Offline => "snapshot offline",
            crate::operator_monitoring::SnapshotFreshness::Waiting => "snapshot waiting",
            crate::operator_monitoring::SnapshotFreshness::FutureDated => "snapshot future-dated",
            crate::operator_monitoring::SnapshotFreshness::Stale => "snapshot stale",
            crate::operator_monitoring::SnapshotFreshness::Fresh => "snapshot fresh",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics_monitor::{MetricsError, MetricsSnapshot};
    use egui_kittest::kittest::Queryable;
    use std::time::{Duration, Instant};

    fn overview(id: &str) -> SessionOverview {
        SessionOverview {
            tab_id: id.into(),
            engine_identity: Some(format!("engine-{id}")),
            reported_engine_identity: Some(format!("engine-{id}")),
            environment: Some("Live / Binance Spot Testnet".into()),
            strategy: Some("demo".into()),
            equity_currency: Some("USDT".into()),
            heartbeat: crate::operator_monitoring::Heartbeat::Fresh,
            freshness: crate::operator_monitoring::SnapshotFreshness::Fresh,
            halted: Some(false),
            health: Some("healthy".into()),
            resume_blocked: Some(false),
            equity: None,
            account_pnl: None,
            strategy_pnl: None,
            recent_rejections: Some(0),
            active_alerts: 0,
            unacknowledged_alerts: 0,
        }
    }

    #[test]
    fn wall_renders_multiple_sessions_and_never_turns_missing_metrics_into_zero() {
        let mut harness = egui_kittest::Harness::builder().build_ui(|ui| {
            let sessions = vec![
                WallSession {
                    id: "alpha".into(),
                    overview: overview("alpha"),
                    metrics: MetricsState::default(),
                },
                WallSession {
                    id: "beta".into(),
                    overview: overview("beta"),
                    metrics: MetricsState {
                        last_success: Some(MetricsSnapshot {
                            scraped_at: Instant::now(),
                            orders_per_second: Some(2.0),
                            fills_per_second: Some(1.0),
                            order_error_rate_percent: Some(0.5),
                            rest_error_rate_percent: Some(0.0),
                            p95_submit_latency_ms: Some(25.0),
                            market_data_idle_seconds: Some(0.2),
                            user_stream_status: Some(UserStreamStatus::Connected),
                            user_stream_reconnects: Some(1.0),
                            rest_rate_limited: Some(0.0),
                            open_orders: Some(3.0),
                            open_positions: Some(1.0),
                            kill_switch_engaged: Some(false),
                        }),
                        last_error: None,
                    },
                },
            ];
            show(ui, &sessions);
        });
        harness.step();
        assert!(
            harness
                .query_all_by_label_contains("System monitoring wall")
                .next()
                .is_some()
        );
        assert!(
            harness
                .query_all_by_label_contains("alpha")
                .next()
                .is_some()
        );
        assert!(harness.query_all_by_label_contains("beta").next().is_some());
        assert!(
            harness
                .query_all_by_label_contains("Metrics waiting")
                .next()
                .is_some()
        );
        assert!(
            harness
                .query_all_by_label_contains("Interval submit p95")
                .next()
                .is_some()
        );
        assert!(harness.query_all_by_label_contains("—").next().is_some());
    }

    #[test]
    fn wall_keeps_alert_counts_and_halt_states_isolated_per_session() {
        let now = Instant::now();
        let mut alpha = overview("alpha");
        alpha.heartbeat = crate::operator_monitoring::Heartbeat::Stale;
        alpha.freshness = crate::operator_monitoring::SnapshotFreshness::Stale;
        alpha.halted = Some(true);
        alpha.active_alerts = 2;
        alpha.unacknowledged_alerts = 1;

        let mut beta = overview("beta");
        beta.halted = Some(false);
        beta.active_alerts = 1;
        beta.unacknowledged_alerts = 0;

        let sessions = vec![
            WallSession {
                id: "alpha".into(),
                overview: alpha,
                metrics: MetricsState::default(),
            },
            WallSession {
                id: "beta".into(),
                overview: beta,
                metrics: MetricsState::default(),
            },
        ];
        let mut harness = egui_kittest::Harness::builder().build_ui(|ui| {
            show_at(ui, &sessions, now);
        });
        harness.step();
        assert!(
            harness
                .query_all_by_label_contains("alpha")
                .next()
                .is_some()
        );
        assert!(harness.query_all_by_label_contains("beta").next().is_some());
        assert!(
            harness
                .query_all_by_label_contains("2 active operator alert(s), 1 unacknowledged")
                .next()
                .is_some()
        );
        assert!(
            harness
                .query_all_by_label_contains("1 active operator alert(s), 0 unacknowledged")
                .next()
                .is_some()
        );
        assert!(
            harness
                .query_all_by_label_contains("Heartbeat stale · snapshot stale")
                .next()
                .is_some()
        );
        assert!(
            harness
                .query_all_by_label_contains("Heartbeat fresh · snapshot fresh")
                .next()
                .is_some()
        );
    }

    #[test]
    fn attention_filter_keeps_stale_halted_sessions_separate_from_healthy_sessions() {
        let now = Instant::now();
        let mut attention = overview("needs-attention");
        attention.heartbeat = crate::operator_monitoring::Heartbeat::Stale;
        attention.freshness = crate::operator_monitoring::SnapshotFreshness::Stale;
        attention.halted = Some(true);
        attention.active_alerts = 1;
        let healthy = overview("healthy-session");
        let sessions = vec![
            WallSession {
                id: "needs-attention".into(),
                overview: attention,
                metrics: MetricsState::default(),
            },
            WallSession {
                id: "healthy-session".into(),
                overview: healthy,
                metrics: MetricsState {
                    last_success: Some(MetricsSnapshot {
                        scraped_at: now,
                        orders_per_second: Some(1.0),
                        fills_per_second: Some(1.0),
                        order_error_rate_percent: Some(0.0),
                        rest_error_rate_percent: Some(0.0),
                        p95_submit_latency_ms: Some(1.0),
                        market_data_idle_seconds: Some(0.1),
                        user_stream_status: Some(UserStreamStatus::Connected),
                        user_stream_reconnects: Some(0.0),
                        rest_rate_limited: Some(0.0),
                        open_orders: Some(0.0),
                        open_positions: Some(0.0),
                        kill_switch_engaged: Some(false),
                    }),
                    last_error: None,
                },
            },
        ];
        let mut harness = egui_kittest::Harness::builder().build_ui(|ui| {
            show_at(ui, &sessions, now);
        });
        harness.step();
        assert!(
            harness
                .query_all_by_label_contains("needs-attention")
                .next()
                .is_some()
        );
        assert!(
            harness
                .query_all_by_label_contains("healthy-session")
                .next()
                .is_some()
        );

        harness.get_by_label("Needs attention").click();
        harness.step();
        assert!(
            harness
                .query_all_by_label_contains("needs-attention")
                .next()
                .is_some()
        );
        assert!(
            harness
                .query_all_by_label_contains("healthy-session")
                .next()
                .is_none()
        );

        harness.get_by_label("All sessions").click();
        harness.step();
        assert!(
            harness
                .query_all_by_label_contains("needs-attention")
                .next()
                .is_some()
        );
        assert!(
            harness
                .query_all_by_label_contains("healthy-session")
                .next()
                .is_some()
        );
    }

    #[test]
    fn stale_values_are_not_displayed_as_current() {
        let now = Instant::now();
        let mut harness = egui_kittest::Harness::builder().build_ui(|ui| {
            let sessions = [WallSession {
                id: "stale-engine".into(),
                overview: overview("stale-engine"),
                metrics: MetricsState {
                    last_success: Some(MetricsSnapshot {
                        scraped_at: now - Duration::from_secs(8),
                        orders_per_second: Some(789.0),
                        fills_per_second: Some(321.0),
                        order_error_rate_percent: Some(11.0),
                        rest_error_rate_percent: Some(12.0),
                        p95_submit_latency_ms: Some(987.0),
                        market_data_idle_seconds: Some(99.0),
                        user_stream_status: Some(UserStreamStatus::Partial),
                        user_stream_reconnects: Some(123.0),
                        rest_rate_limited: Some(321.0),
                        open_orders: Some(456.0),
                        open_positions: Some(654.0),
                        kill_switch_engaged: Some(true),
                    }),
                    last_error: None,
                },
            }];
            show_at(ui, &sessions, now);
        });
        harness.step();
        assert!(
            harness
                .query_all_by_label_contains("Retained scrape is historical")
                .next()
                .is_some()
        );
        assert!(
            harness
                .query_all_by_label_contains("Metrics stale")
                .next()
                .is_some()
        );
        assert!(harness.query_all_by_label_contains("789").next().is_none());
        assert!(harness.query_all_by_label_contains("987").next().is_none());
        assert!(
            harness
                .query_all_by_label_contains("Kill switch engaged")
                .next()
                .is_none()
        );
    }

    #[test]
    fn bounded_page_keeps_all_selected_tabs_in_summary() {
        let now = Instant::now();
        let mut harness = egui_kittest::Harness::builder().build_ui(|ui| {
            let rows: Vec<_> = (0..25)
                .rev()
                .map(|index| {
                    let id = format!("wall-tab-{index:02}");
                    WallSession {
                        overview: overview(&id),
                        id,
                        metrics: MetricsState::default(),
                    }
                })
                .collect();
            show_at(ui, &rows, now);
        });
        harness.step();
        assert!(
            harness
                .query_all_by_label_contains("Current scoped observations: 0 / 25 tabs")
                .next()
                .is_some()
        );
        assert!(
            harness
                .query_all_by_label_contains("Page 1 / 3")
                .next()
                .is_some()
        );
        assert!(
            harness
                .query_all_by_label_contains("wall-tab-00")
                .next()
                .is_some()
        );
        assert!(
            harness
                .query_all_by_label_contains("wall-tab-24")
                .next()
                .is_none()
        );
    }

    #[test]
    fn unauthorized_and_stale_scrapes_are_visible_degraded_states() {
        let now = Instant::now();
        let mut state = MetricsState {
            last_success: None,
            last_error: Some(MetricsError::Unauthorized),
        };
        assert_eq!(state.freshness(now), MetricsFreshness::Unauthorized);
        state.last_success = Some(MetricsSnapshot {
            scraped_at: now - Duration::from_secs(10),
            orders_per_second: None,
            fills_per_second: None,
            order_error_rate_percent: None,
            rest_error_rate_percent: None,
            p95_submit_latency_ms: None,
            market_data_idle_seconds: None,
            user_stream_status: None,
            user_stream_reconnects: None,
            rest_rate_limited: None,
            open_orders: None,
            open_positions: None,
            kill_switch_engaged: None,
        });
        assert_eq!(state.freshness(now), MetricsFreshness::Stale);
    }

    #[test]
    fn wall_renders_light_and_dark_themes_and_disconnected_stream_warning() {
        let now = Instant::now();
        for choice in [theme::ThemeChoice::Light, theme::ThemeChoice::Dark] {
            let mut harness = egui_kittest::Harness::builder()
                .with_size(egui::vec2(1200.0, 800.0))
                .build_ui(|ui| {
                    theme::apply(ui.ctx(), choice);
                    let mut alert_overview = overview("flagged");
                    alert_overview.active_alerts = 2;
                    alert_overview.unacknowledged_alerts = 1;
                    let sessions = [WallSession {
                        id: "flagged".into(),
                        overview: alert_overview,
                        metrics: MetricsState {
                            last_success: Some(MetricsSnapshot {
                                scraped_at: now,
                                orders_per_second: Some(4.0),
                                fills_per_second: Some(2.0),
                                order_error_rate_percent: Some(1.5),
                                rest_error_rate_percent: Some(0.5),
                                p95_submit_latency_ms: Some(18.0),
                                market_data_idle_seconds: Some(7.5),
                                user_stream_status: Some(UserStreamStatus::Disconnected),
                                user_stream_reconnects: Some(3.0),
                                rest_rate_limited: Some(1.0),
                                open_orders: Some(2.0),
                                open_positions: Some(1.0),
                                kill_switch_engaged: Some(true),
                            }),
                            last_error: None,
                        },
                    }];
                    show_at(ui, &sessions, now);
                });
            harness.step();
            assert!(
                harness
                    .query_all_by_label_contains("User-data streams disconnected")
                    .next()
                    .is_some()
            );
            assert!(
                harness
                    .query_all_by_label_contains("Kill switch engaged")
                    .next()
                    .is_some()
            );
            assert!(
                harness
                    .query_all_by_label_contains("Market-data feed idle > 5 seconds")
                    .next()
                    .is_some()
            );
            assert!(
                harness
                    .query_all_by_label_contains("2 active operator alert(s), 1 unacknowledged")
                    .next()
                    .is_some()
            );
            let header = harness.get_by_label("flagged").rect();
            let status = harness.get_by_label("Metrics fresh").rect();
            let heartbeat = harness
                .get_by_label("Heartbeat fresh · snapshot fresh")
                .rect();
            let first_metric = harness.get_by_label("Interval submit p95").rect();
            let last_scrape = harness.get_by_label("Last scrape 0.0s ago").rect();
            assert!(
                status.left() > header.right() && status.right() <= 400.0,
                "card header should stay bounded: header={header:?}, status={status:?}"
            );
            assert!(
                heartbeat.top() >= header.bottom() - 1.0,
                "heartbeat should be below header: header={header:?}, heartbeat={heartbeat:?}"
            );
            assert!(
                first_metric.top() >= heartbeat.bottom() - 1.0,
                "metrics should not overlap heartbeat: heartbeat={heartbeat:?}, first_metric={first_metric:?}"
            );
            assert!(
                last_scrape.top() > first_metric.bottom(),
                "last scrape should appear below metrics: first_metric={first_metric:?}, last_scrape={last_scrape:?}"
            );
        }
    }

    #[test]
    fn filter_and_pagination_controls_switch_visible_sessions() {
        let now = Instant::now();
        let mut sessions = vec![WallSession {
            id: "healthy-alpha".into(),
            overview: overview("healthy-alpha"),
            metrics: MetricsState {
                last_success: Some(MetricsSnapshot {
                    scraped_at: now,
                    orders_per_second: Some(1.0),
                    fills_per_second: Some(1.0),
                    order_error_rate_percent: Some(0.0),
                    rest_error_rate_percent: Some(0.0),
                    p95_submit_latency_ms: Some(10.0),
                    market_data_idle_seconds: Some(0.1),
                    user_stream_status: Some(UserStreamStatus::Connected),
                    user_stream_reconnects: Some(0.0),
                    rest_rate_limited: Some(0.0),
                    open_orders: Some(0.0),
                    open_positions: Some(0.0),
                    kill_switch_engaged: Some(false),
                }),
                last_error: None,
            },
        }];
        for index in 0..13 {
            let id = format!("flagged-{index:02}");
            sessions.push(WallSession {
                overview: overview(&id),
                id,
                metrics: MetricsState::default(),
            });
        }
        let mut harness = egui_kittest::Harness::builder().build_ui(move |ui| {
            show_at(ui, &sessions, now);
        });
        harness.step();
        assert!(
            harness
                .query_all_by_label_contains("Page 1 / 2")
                .next()
                .is_some()
        );
        harness.get_by_label("Next").click();
        harness.step();
        assert!(
            harness
                .query_all_by_label_contains("Page 2 / 2")
                .next()
                .is_some()
        );
        harness.get_by_label("No flagged condition").click();
        harness.step();
        assert!(
            harness
                .query_all_by_label_contains("healthy-alpha")
                .next()
                .is_some()
        );
        assert!(
            harness
                .query_all_by_label_contains("flagged-00")
                .next()
                .is_none()
        );
    }
}
