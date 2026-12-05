//! Multi-session monitoring wall. All values are read-only observations;
//! absent, unauthorized and stale scrape data are rendered as degraded states.

use crate::{
    metrics_monitor::{MetricsFreshness, MetricsState, UserStreamStatus},
    session_overview::SessionOverview,
};

pub struct WallSession {
    pub id: String,
    pub overview: SessionOverview,
    pub metrics: MetricsState,
}

pub fn show(ui: &mut egui::Ui, sessions: &[WallSession]) {
    ui.heading("System monitoring wall");
    ui.label("Read-only engine telemetry. Missing or stale samples are not treated as zero.");
    if sessions.is_empty() {
        ui.weak("No open engine sessions. Launch or open a session to populate the wall.");
        return;
    }
    let columns = ((ui.available_width() / 360.0).floor() as usize).clamp(1, 4);
    egui::Grid::new("apexes-monitoring-wall")
        .num_columns(columns)
        .spacing([12.0, 12.0])
        .show(ui, |ui| {
            for (index, session) in sessions.iter().enumerate() {
                session_card(ui, session);
                if (index + 1) % columns == 0 {
                    ui.end_row();
                }
            }
        });
}

fn session_card(ui: &mut egui::Ui, session: &WallSession) {
    let now = std::time::Instant::now();
    let freshness = session.metrics.freshness(now);
    let sample = session.metrics.last_success.as_ref();
    let age = session.metrics.sample_age(now);
    ui.group(|ui| {
        ui.set_min_width(320.0);
        ui.horizontal(|ui| {
            ui.strong(&session.id);
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                status_label(
                    ui,
                    freshness_label(freshness),
                    freshness_color(ui, freshness),
                );
            });
        });
        ui.label(format!(
            "{} · {}",
            session.overview.heartbeat_label(),
            session.overview.freshness_label()
        ));
        ui.separator();
        egui::Grid::new(format!("metrics-{}", session.id))
            .num_columns(2)
            .show(ui, |ui| {
                metric_row(
                    ui,
                    "Submit p95",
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
                    "Order error rate",
                    sample
                        .and_then(|s| s.order_error_rate_percent)
                        .map(|v| format_number(v, "%")),
                );
                metric_row(
                    ui,
                    "REST error rate",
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
            ui.colored_label(egui::Color32::from_rgb(205, 145, 45), message);
        }
        if session.overview.freshness == crate::operator_monitoring::SnapshotFreshness::Fresh
            && sample
                .and_then(|s| s.market_data_idle_seconds)
                .is_some_and(|idle| idle > 5.0)
        {
            ui.colored_label(
                egui::Color32::from_rgb(205, 145, 45),
                "Market-data feed idle > 5 seconds",
            );
        }
        if sample.and_then(|s| s.kill_switch_engaged) == Some(true) {
            ui.colored_label(egui::Color32::from_rgb(205, 100, 75), "Kill switch engaged");
        }
        if sample.and_then(|s| s.user_stream_status) == Some(UserStreamStatus::Partial) {
            ui.colored_label(
                egui::Color32::from_rgb(205, 145, 45),
                "Only some user-data streams are connected",
            );
        }
        if session.overview.active_alerts > 0 {
            ui.colored_label(
                egui::Color32::from_rgb(205, 100, 75),
                format!(
                    "{} active operator alert(s), {} unacknowledged",
                    session.overview.active_alerts, session.overview.unacknowledged_alerts
                ),
            );
        }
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

fn freshness_color(ui: &egui::Ui, freshness: MetricsFreshness) -> egui::Color32 {
    match freshness {
        MetricsFreshness::Fresh => ui.visuals().text_color(),
        MetricsFreshness::Waiting => ui.visuals().weak_text_color(),
        MetricsFreshness::Degraded
        | MetricsFreshness::Stale
        | MetricsFreshness::Unauthorized
        | MetricsFreshness::Unavailable => egui::Color32::from_rgb(205, 145, 45),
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
                .query_all_by_label_contains("Submit p95")
                .next()
                .is_some()
        );
        assert!(harness.query_all_by_label_contains("—").next().is_some());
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
}
