//! Read-only projection of open consoles. Never aggregate values across sessions.
use crate::{
    operator::OperatorState,
    operator_monitoring::{Heartbeat, SnapshotFreshness},
};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use std::time::Instant;

#[derive(Debug, Clone, PartialEq)]
pub struct SessionOverview {
    pub tab_id: String,
    pub engine_identity: Option<String>,
    pub environment: Option<String>,
    pub strategy: Option<String>,
    pub heartbeat: Heartbeat,
    pub freshness: SnapshotFreshness,
    pub halted: Option<bool>,
    pub health: Option<String>,
    pub resume_blocked: Option<bool>,
    pub equity: Option<Decimal>,
    pub account_pnl: Option<Decimal>,
    pub strategy_pnl: Option<Decimal>,
    pub recent_rejections: Option<usize>,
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
        let identity = snapshot
            .and_then(|s| s.identity.as_ref())
            .filter(|i| !i.session_id.is_empty());
        let priced = snapshot.filter(|s| s.equity_priced && identity.is_some());
        let evaluation = priced.and_then(|s| s.evaluation.as_ref());
        Self {
            tab_id: id.to_owned(),
            engine_identity: identity.map(|i| i.session_id.clone()),
            environment: identity.map(|i| match &i.network {
                Some(n) => format!("{} / {}", i.mode, n),
                None => format!("{} / network unreported", i.mode),
            }),
            strategy: identity.map(|i| i.strategy.clone()),
            heartbeat: monitoring.heartbeat,
            freshness: monitoring.snapshot_freshness,
            halted: status.map(|s| s.halted),
            health: status.and_then(|s| s.health_state.clone()),
            resume_blocked: status.map(|s| s.resume_blocked),
            equity: priced.map(|s| s.equity),
            account_pnl: evaluation.map(|e| e.total_pnl),
            strategy_pnl: evaluation.map(|e| e.strategy_pnl),
            recent_rejections: snapshot.map(|_| monitoring.rejected_orders),
        }
    }
}

/// Only returns a navigation target. No engine commands are produced.
pub fn show(ui: &mut egui::Ui, rows: &[SessionOverview]) -> Option<String> {
    let mut focus = None;
    ui.label("Open sessions — read-only, no cross-session totals. Values are in each session's reported units.");
    if rows.is_empty() {
        ui.label("No open sessions to monitor");
        return None;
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
