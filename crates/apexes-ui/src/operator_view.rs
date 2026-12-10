//! Rendering of the operator console (egui) and the `eframe` app around it.
//!
//! [`show`] is a pure function of an [`OperatorState`]: it draws, and returns
//! the commands the operator's clicks produced. All decisions (what needs
//! confirming, who may command) live in `crate::operator`.

use std::time::{Duration, Instant};

use apexes_backtest::SessionCommand;
use apexes_core::{OrderType, Side};
use chrono::Utc;
use egui::Color32;
use tokio::sync::{mpsc, watch};

use crate::client::ConnectionStatus;
use crate::number_format;
use crate::operator::{OperatorAction, OperatorState, Requested};
use crate::operator_monitoring::{Heartbeat, MonitoringThresholds};
use crate::orders_view::{self, Placement};
use crate::theme::palette_of;

const REPAINT_INTERVAL: Duration = Duration::from_millis(250);

fn dash(value: Option<impl ToString>) -> String {
    value.map_or_else(|| "-".to_string(), |v| v.to_string())
}

/// Draws the console; returns the commands to send to the engine.
///
/// Top to bottom: the environment banner, one status line with the controls,
/// the key figures, the equity chart, then cards that sit side by side when
/// the window is wide enough and stack when it is not. The recent-orders panel
/// takes the whitespace on the right (or goes under the cards when narrow).
/// Half the gap between the main column and the orders panel, in points. Each
/// side pads this much, so the panel's resize handle sits in the middle.
const COLUMN_GAP_HALF: i8 = 6;

pub fn show(ui: &mut egui::Ui, state: &mut OperatorState) -> Vec<SessionCommand> {
    show_with_alerts(ui, state, None)
}

fn show_with_alerts(
    ui: &mut egui::Ui,
    state: &mut OperatorState,
    shared_alerts: Option<&mut crate::shared_alert_console::SharedAlertConsole>,
) -> Vec<SessionCommand> {
    let mut out = Vec::new();
    let palette = palette_of(ui.ctx());

    // The environment comes first and from the engine's own report: it is
    // the last thing an operator checks before trusting what follows.
    crate::evaluation_view::banner(
        ui,
        &crate::evaluation_view::environment_banner(
            state.snapshot.as_ref().and_then(|s| s.identity.as_ref()),
        ),
    );
    ui.add_space(6.0);
    status_bar(ui, state, &mut out);
    if state
        .snapshot
        .as_ref()
        .and_then(|snapshot| snapshot.identity.as_ref())
        .is_some_and(|identity| identity.mode == "live")
    {
        crate::widgets::card(ui, &palette, |ui| risk_limits_editor(ui, state));
    }
    confirmation(ui, state, &mut out);
    if let Some(notice) = state.notice.clone() {
        ui.colored_label(palette.warn, notice);
    }
    ui.add_space(4.0);

    // The recent-orders panel sits in the whitespace beside the cards when
    // the window is wide, and under them when it is not. Never a modal: HALT
    // must stay reachable, and this keeps it in view in both layouts.
    let placement = orders_view::placement(ui.available_width());
    if placement == Placement::Side {
        egui::Panel::right("recent_orders_panel")
            .resizable(true)
            // The cards carry their own borders, so a full-height rule beside
            // them only adds a line. egui still draws it while the edge is
            // hovered or dragged, which is when it tells you it is a handle.
            .show_separator_line(false)
            .default_size(orders_view::SIDE_PANEL_DEFAULT_WIDTH)
            .size_range(orders_view::SIDE_PANEL_MIN_WIDTH..=orders_view::SIDE_PANEL_MAX_WIDTH)
            // egui draws the resize handle on the panel's outer edge. Padding
            // the whole gap inside the panel put the handle on the left
            // cards' right border; half the gap goes here and half on the
            // body's right side (below), so the handle falls in the middle.
            .frame(egui::Frame::new().inner_margin(egui::Margin {
                left: COLUMN_GAP_HALF,
                right: 0,
                top: 0,
                bottom: 0,
            }))
            .show(ui, |ui| {
                // The column is as tall as the window and holds three cards,
                // so it scrolls (its bar hidden, like the page's, because a
                // scroll bar's handle reads as a stray line between columns).
                egui::ScrollArea::vertical()
                    .id_salt("recent_orders_scroll")
                    .scroll_bar_visibility(egui::scroll_area::ScrollBarVisibility::AlwaysHidden)
                    .auto_shrink([false, false])
                    .show(ui, |ui| side_column(ui, state, &palette, &mut out));
            });
    }

    // The body's half of the gap beside the orders panel (see above).
    let body_right = if placement == Placement::Side {
        f32::from(COLUMN_GAP_HALF)
    } else {
        0.0
    };
    egui::ScrollArea::vertical()
        .scroll_bar_visibility(egui::scroll_area::ScrollBarVisibility::AlwaysHidden)
        .auto_shrink([false, false])
        .show(ui, |ui| {
            let mut rect = ui.max_rect();
            rect.max.x -= body_right;
            ui.scope_builder(egui::UiBuilder::new().max_rect(rect), |ui| {
                if let Some(alerts) = shared_alerts {
                    alerts.render(ui, state);
                }
                body(ui, state, placement, &mut out);
            });
        });
    out
}

/// Everything under the status bar, in the main column.
fn body(
    ui: &mut egui::Ui,
    state: &mut OperatorState,
    placement: Placement,
    out: &mut Vec<SessionCommand>,
) {
    let palette = palette_of(ui.ctx());
    let Some(snapshot) = state.snapshot.clone() else {
        ui.label(crate::widgets::caption(
            &palette,
            "waiting for the first snapshot...",
        ));
        return;
    };
    let width = ui.available_width();
    let tiles = crate::evaluation_view::key_tiles(
        snapshot.equity,
        snapshot.equity_priced,
        snapshot.evaluation.as_ref(),
    );
    let layout = crate::console_layout::layout(width, tiles.len());
    let risk_current = risk_evidence_current(state, &snapshot);

    key_figures(ui, &palette, &tiles, layout.tiles_per_row);
    monitoring_summary(ui, state, &palette);
    ui.collapsing("Inspect reported open orders", |ui| {
        let monitoring = state.monitoring.view(
            state.connected(),
            Some(&snapshot),
            std::time::Instant::now(),
            Utc::now(),
        );
        crate::order_inspection::show(
            ui,
            &snapshot,
            monitoring.heartbeat == crate::operator_monitoring::Heartbeat::Fresh
                && !monitoring.snapshot_stale,
        );
    });
    ui.add_space(crate::widgets::GAP);
    crate::chart_view::chart_card(ui, &mut state.chart, &snapshot);
    ui.add_space(crate::widgets::GAP);
    manual_order_entry(ui, state, out);
    ui.add_space(crate::widgets::GAP);

    // Wide window: the main column is Details, and everything else about what
    // the session holds and is bound by lives in the right-hand panel under the
    // orders (positions, limits, balances). Narrow window: there is no side
    // panel, so the body keeps two columns of its own, details and positions on
    // the left, limits and balances on the right (one column when very narrow).
    let details = |ui: &mut egui::Ui| match &snapshot.evaluation {
        Some(evaluation) => crate::evaluation_view::details_card(ui, evaluation),
        None => no_evaluation(ui, &palette, snapshot.equity_priced),
    };
    if placement == Placement::Side {
        details(ui);
    } else {
        two_up(
            ui,
            layout.split_cards,
            crate::console_layout::CARDS_LEFT_SHARE,
            |ui| {
                details(ui);
                ui.add_space(crate::widgets::GAP);
                positions_card(ui, &palette, &snapshot);
            },
            |ui| limits_and_balances(ui, &palette, &snapshot, risk_current),
        );
    }

    if placement == Placement::Below {
        ui.add_space(crate::widgets::GAP);
        crate::widgets::card(ui, &palette, |ui| {
            orders_view::show(ui, &snapshot);
        });
        ui.add_space(crate::widgets::GAP);
        open_orders_card(ui, &palette, &snapshot, state, out);
    }
    ui.add_space(crate::widgets::GAP);
    crate::widgets::card(ui, &palette, |ui| {
        params(ui, state, layout.param_columns, out);
    });
    ui.add_space(crate::widgets::GAP);
}

fn manual_order_entry(ui: &mut egui::Ui, state: &mut OperatorState, out: &mut Vec<SessionCommand>) {
    if !state.can_command() {
        return;
    }
    let Some(snapshot) = state.snapshot.as_ref() else {
        return;
    };
    if !snapshot
        .identity
        .as_ref()
        .is_some_and(|identity| identity.mode == "live")
    {
        return;
    }
    crate::widgets::card(ui, &crate::theme::palette_of(ui.ctx()), |ui| {
        ui.heading("Manual order entry");
        ui.weak("Orders are sent through the live OMS and the session's exchange/risk checks. Every submission requires confirmation.");
        egui::Grid::new("manual_order_entry")
            .num_columns(2)
            .show(ui, |ui| {
                ui.label("Symbol");
                ui.text_edit_singleline(&mut state.manual_order_symbol);
                ui.end_row();
                ui.label("Side");
                egui::ComboBox::from_id_salt("manual_order_side")
                    .selected_text(if state.manual_order_side == "Sell" {
                        "Sell"
                    } else {
                        "Buy"
                    })
                    .show_ui(ui, |ui| {
                        ui.selectable_value(&mut state.manual_order_side, "Buy".into(), "Buy");
                        ui.selectable_value(&mut state.manual_order_side, "Sell".into(), "Sell");
                    });
                ui.end_row();
                ui.label("Type");
                egui::ComboBox::from_id_salt("manual_order_type")
                    .selected_text(match state.manual_order_type.as_str() {
                        "Limit" => "Limit",
                        "LimitMaker" => "Limit Maker (post-only)",
                        _ => "Market",
                    })
                    .show_ui(ui, |ui| {
                        ui.selectable_value(
                            &mut state.manual_order_type,
                            "Market".into(),
                            "Market",
                        );
                        ui.selectable_value(&mut state.manual_order_type, "Limit".into(), "Limit");
                        ui.selectable_value(
                            &mut state.manual_order_type,
                            "LimitMaker".into(),
                            "Limit Maker (post-only)",
                        );
                    });
                ui.end_row();
                ui.label("Quantity");
                ui.text_edit_singleline(&mut state.manual_order_quantity);
                ui.end_row();
                if matches!(state.manual_order_type.as_str(), "Limit" | "LimitMaker") {
                    ui.label(if state.manual_order_type == "LimitMaker" {
                        "Maximum execution price"
                    } else {
                        "Limit price"
                    });
                    ui.text_edit_singleline(&mut state.manual_order_price);
                    ui.end_row();
                }
            });
        if ui.button("Review manual order…").clicked() {
            let quantity = state
                .manual_order_quantity
                .trim()
                .parse::<rust_decimal::Decimal>();
            let price = if matches!(state.manual_order_type.as_str(), "Limit" | "LimitMaker") {
                state
                    .manual_order_price
                    .trim()
                    .parse::<rust_decimal::Decimal>()
                    .ok()
            } else {
                None
            };
            match quantity {
                Ok(quantity) => {
                    let side = if state.manual_order_side == "Sell" {
                        Side::Sell
                    } else {
                        Side::Buy
                    };
                    let order_type = match state.manual_order_type.as_str() {
                        "Limit" => OrderType::Limit,
                        "LimitMaker" => OrderType::LimitMaker,
                        _ => OrderType::Market,
                    };
                    let symbol = state.manual_order_symbol.clone();
                    match state.request_manual_order(&symbol, side, order_type, quantity, price) {
                        crate::operator::Requested::Send(command) => out.push(command),
                        crate::operator::Requested::NeedsConfirmation
                        | crate::operator::Requested::Refused(_) => {}
                    }
                }
                Err(_) => state.notice = Some("quantity must be a positive decimal".into()),
            }
        }
    });
}

fn risk_limit_editor_pairs_per_row(available_width: f32) -> usize {
    if available_width >= 960.0 {
        3
    } else if available_width >= 600.0 {
        2
    } else {
        1
    }
}

fn risk_limits_editor(ui: &mut egui::Ui, state: &mut OperatorState) {
    if !state.can_command() {
        ui.heading("Live risk limits");
        ui.weak("Risk-limit editing is available only to authenticated operators.");
        return;
    }
    let Some(limits) = state
        .snapshot
        .as_ref()
        .and_then(|snapshot| snapshot.risk_limits.clone())
    else {
        ui.heading("Live risk limits");
        ui.weak("No live risk policy is available from this session.");
        return;
    };
    let defaults = [
        (
            "max_order_quantity",
            limits
                .max_order_quantity
                .map(|v| v.to_string())
                .unwrap_or_default(),
        ),
        (
            "max_order_notional",
            limits
                .max_order_notional
                .map(|v| v.to_string())
                .unwrap_or_default(),
        ),
        (
            "max_position_per_symbol",
            limits
                .max_position_per_symbol
                .map(|v| v.to_string())
                .unwrap_or_default(),
        ),
        (
            "max_daily_trade_count",
            limits
                .max_daily_trade_count
                .map(|v| v.to_string())
                .unwrap_or_default(),
        ),
        (
            "min_account_equity",
            limits
                .min_account_equity
                .map(|v| v.to_string())
                .unwrap_or_default(),
        ),
        (
            "max_daily_volume",
            limits
                .max_daily_volume
                .map(|v| v.to_string())
                .unwrap_or_default(),
        ),
    ];
    for (key, value) in defaults {
        state.risk_limit_edits.entry(key.into()).or_insert(value);
    }
    ui.horizontal_wrapped(|ui| {
        ui.heading("Edit live risk limits");
        ui.weak("Core limits must stay positive. Updates take effect in the running engine only after confirmation and validation.");
    });
    let fields = [
        ("max_order_quantity", "Max order quantity"),
        ("max_order_notional", "Max order notional"),
        ("max_position_per_symbol", "Max position / symbol"),
        ("max_daily_trade_count", "Max accepted orders / UTC day"),
        ("min_account_equity", "Minimum balance floor (optional)"),
        ("max_daily_volume", "Max daily volume (optional)"),
    ];
    let pairs_per_row = risk_limit_editor_pairs_per_row(ui.available_width());
    let input_width = if pairs_per_row > 1 { 110.0 } else { 160.0 };
    egui::Grid::new(("live_risk_limit_editor", pairs_per_row))
        .num_columns(pairs_per_row * 2)
        .spacing([12.0, 6.0])
        .show(ui, |ui| {
            for row in fields.chunks(pairs_per_row) {
                for (key, label) in row {
                    ui.label(*label);
                    ui.add(
                        egui::TextEdit::singleline(
                            state.risk_limit_edits.entry((*key).into()).or_default(),
                        )
                        .desired_width(input_width),
                    );
                }
                ui.end_row();
            }
        });
    if ui.button("Review risk-limit changes…").clicked() {
        let decimal = |key: &str| {
            state
                .risk_limit_edits
                .get(key)
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .map(str::parse::<rust_decimal::Decimal>)
                .transpose()
        };
        let count = state
            .risk_limit_edits
            .get("max_daily_trade_count")
            .map(|s| s.trim().parse::<u32>())
            .transpose();
        match (decimal("max_order_quantity"), decimal("max_order_notional"), decimal("max_position_per_symbol"), count, decimal("min_account_equity"), decimal("max_daily_volume")) {
            (Ok(Some(max_order_quantity)), Ok(Some(max_order_notional)), Ok(Some(max_position_per_symbol)), Ok(Some(max_daily_trade_count)), Ok(min_account_equity), Ok(max_daily_volume)) => {
                let next = apexes_risk::RiskLimits { max_order_quantity: Some(max_order_quantity), max_order_notional: Some(max_order_notional), max_position_per_symbol: Some(max_position_per_symbol), max_daily_trade_count: Some(max_daily_trade_count), min_account_equity, max_daily_volume };
                let _ = state.request_risk_limit_update(next);
            }
            _ => state.notice = Some("risk limits must be valid decimals; required limits and daily count cannot be blank".into()),
        }
    }
}

/// What the session holds: its current positions.
fn positions_card(
    ui: &mut egui::Ui,
    palette: &crate::theme::Palette,
    snapshot: &apexes_backtest::SessionSnapshot,
) {
    crate::widgets::card(ui, palette, |ui| positions(ui, snapshot));
}

fn open_orders_card(
    ui: &mut egui::Ui,
    palette: &crate::theme::Palette,
    snapshot: &apexes_backtest::SessionSnapshot,
    state: &mut OperatorState,
    out: &mut Vec<SessionCommand>,
) {
    crate::widgets::card(ui, palette, |ui| open_orders(ui, snapshot, state, out));
}

fn risk_evidence_current(
    state: &OperatorState,
    snapshot: &apexes_backtest::SessionSnapshot,
) -> bool {
    let monitoring = state.monitoring.view(
        state.connected(),
        Some(snapshot),
        std::time::Instant::now(),
        Utc::now(),
    );
    snapshot.identity.is_some()
        && monitoring.heartbeat == crate::operator_monitoring::Heartbeat::Fresh
        && !monitoring.snapshot_stale
}

/// Risk limits, then balances: what constrains the session and what it holds.
fn limits_and_balances(
    ui: &mut egui::Ui,
    palette: &crate::theme::Palette,
    snapshot: &apexes_backtest::SessionSnapshot,
    current: bool,
) {
    if let Some(evaluation) = &snapshot.evaluation {
        crate::evaluation_view::limits_card(ui, &evaluation.limit_usage, current);
        ui.add_space(crate::widgets::GAP);
    }
    crate::widgets::card(ui, palette, |ui| balances(ui, snapshot));
}

/// The right-hand column of a wide window, top to bottom: recent orders,
/// open orders, editable risk limits, positions, balances.
fn side_column(
    ui: &mut egui::Ui,
    state: &mut OperatorState,
    palette: &crate::theme::Palette,
    out: &mut Vec<SessionCommand>,
) {
    let Some(snapshot) = state.snapshot.clone() else {
        crate::widgets::card(ui, palette, |ui| {
            ui.label(crate::widgets::caption(
                palette,
                "waiting for the first snapshot...",
            ));
        });
        return;
    };
    crate::widgets::card(ui, palette, |ui| {
        orders_view::show(ui, &snapshot);
    });
    ui.add_space(crate::widgets::GAP);
    open_orders_card(ui, palette, &snapshot, state, out);
    ui.add_space(crate::widgets::GAP);
    positions_card(ui, palette, &snapshot);
    ui.add_space(crate::widgets::GAP);
    limits_and_balances(
        ui,
        palette,
        &snapshot,
        risk_evidence_current(state, &snapshot),
    );
    ui.add_space(crate::widgets::GAP);
}

/// Why the details card is empty: a session still waiting for a price of an
/// asset it holds is not an engine that lacks the feature.
pub fn no_evaluation_text(priced: bool) -> &'static str {
    if priced {
        "no evaluation data from this engine yet"
    } else {
        "waiting for a price of a held asset before measuring PnL"
    }
}

fn no_evaluation(ui: &mut egui::Ui, palette: &crate::theme::Palette, priced: bool) {
    crate::widgets::card(ui, palette, |ui| {
        ui.label(crate::widgets::caption(palette, no_evaluation_text(priced)));
    });
}

/// Two columns side by side (`split`) or stacked, so the narrow layout loses
/// nothing. The left one takes `left_share` of the row.
///
/// Each card is given an exact width and clipped to it: a `Ui` that is only
/// offered a width will take as much as its contents ask for, and a long row of
/// numbers made the left card wider than its column and pushed the right one
/// out under the orders panel.
fn two_up(
    ui: &mut egui::Ui,
    split: bool,
    left_share: f32,
    left: impl FnOnce(&mut egui::Ui),
    right: impl FnOnce(&mut egui::Ui),
) {
    if !split {
        left(ui);
        ui.add_space(crate::widgets::GAP);
        right(ui);
        return;
    }
    let (left_width, right_width) =
        crate::console_layout::two_columns(ui.available_width(), left_share);
    let top = ui.cursor().min;
    let gap = crate::widgets::GAP;
    let left_rect = egui::Rect::from_min_size(top, egui::vec2(left_width, 0.0));
    let right_rect = egui::Rect::from_min_size(
        egui::pos2(top.x + left_width + gap, top.y),
        egui::vec2(right_width, 0.0),
    );
    let mut left_ui = ui.new_child(egui::UiBuilder::new().max_rect(left_rect));
    left(&mut left_ui);
    let mut right_ui = ui.new_child(egui::UiBuilder::new().max_rect(right_rect));
    right(&mut right_ui);
    // The row is as tall as its taller card; reserve that in the parent.
    let bottom = left_ui.min_rect().max.y.max(right_ui.min_rect().max.y);
    ui.advance_cursor_after_rect(egui::Rect::from_min_max(
        top,
        egui::pos2(top.x + left_width + gap + right_width, bottom),
    ));
}

/// The key-figure tiles, wrapped into balanced rows.
fn key_figures(
    ui: &mut egui::Ui,
    palette: &crate::theme::Palette,
    tiles: &[crate::evaluation_view::Tile],
    per_row: usize,
) {
    let neutral = ui.visuals().text_color();
    let width = ui.available_width();
    let tile_width = crate::widgets::tile_width(width, per_row);
    for (row, chunk) in tiles.chunks(per_row.max(1)).enumerate() {
        if row > 0 {
            ui.add_space(crate::widgets::GAP);
        }
        ui.horizontal_top(|ui| {
            ui.spacing_mut().item_spacing.x = crate::widgets::GAP;
            for tile in chunk {
                let color = tile
                    .sign
                    .map(|sign| crate::widgets::sign_color(palette, sign, neutral));
                crate::widgets::kpi_tile(
                    ui,
                    palette,
                    tile_width,
                    tile.label,
                    &tile.value,
                    color,
                    tile.note.as_deref(),
                );
            }
        });
    }
}

/// One line: the connection, who is connected, how fresh the data is, and the
/// controls. HALT is red and always first, so it is never hunted for.
fn status_bar(ui: &mut egui::Ui, state: &mut OperatorState, out: &mut Vec<SessionCommand>) {
    let palette = palette_of(ui.ctx());
    ui.horizontal_wrapped(|ui| {
        let (text, color) = match state.connection {
            ConnectionStatus::Connected => ("Connected", palette.good),
            ConnectionStatus::Reconnecting => ("Reconnecting...", palette.warn),
            ConnectionStatus::Disconnected => ("Disconnected", palette.danger),
        };
        crate::theme::status_dot(ui, color);
        let connection = ui.label(text);
        if !state.engine_url.is_empty() {
            connection.on_hover_text(format!("engine: {}", state.engine_url));
        }
        if let Some(status) = &state.status {
            ui.label(crate::widgets::caption(
                &palette,
                &format!("{} ({})", status.actor, status.role),
            ));
        }
        ui.separator();
        run_state_pill(ui, state, &palette);
        freshness(ui, state, &palette);
        ui.separator();
        controls(ui, state, out);
    });

    // The one thing an operator must never have to hunt for.
    if !state.connected() {
        banner(
            ui,
            palette.warn,
            "NO CONNECTION - state below may be out of date",
        );
    } else if let Some(status) = &state.status
        && let Some(health) = status.health_state.as_deref()
        && health != "Running"
    {
        let reason = status.health_reason.as_deref().unwrap_or_default();
        banner(
            ui,
            if status.halted {
                palette.danger
            } else {
                palette.warn
            },
            &format!(
                "{health}: {reason}{}",
                if status.halted && status.resume_blocked {
                    " — reconcile and restart required"
                } else {
                    ""
                }
            ),
        );
    } else if state.halted() {
        let reason = state
            .status
            .as_ref()
            .and_then(|s| s.halt_reason.clone())
            .unwrap_or_default();
        let flatten = state.status.as_ref().is_some_and(|s| s.flatten_requested);
        let suffix = if flatten {
            "  [flattening positions]"
        } else {
            ""
        };
        banner(
            ui,
            palette.danger,
            &format!("TRADING HALTED: {reason}{suffix}"),
        );
    }
}

/// What the session is doing, as a word on a tinted pill.
pub fn run_state(state: &OperatorState) -> (&'static str, RunTone) {
    if !state.connected() {
        ("OFFLINE", RunTone::Warn)
    } else if let Some(health) = state
        .status
        .as_ref()
        .and_then(|s| s.health_state.as_deref())
        && health != "Running"
    {
        match health {
            "Initializing" => ("INITIALIZING", RunTone::Warn),
            "Reconciling" => ("RECONCILING", RunTone::Warn),
            "Degraded" => ("DEGRADED", RunTone::Bad),
            "Halted" => ("HALTED", RunTone::Bad),
            _ => ("UNKNOWN", RunTone::Warn),
        }
    } else if state.halted() {
        ("HALTED", RunTone::Bad)
    } else if state.paused() {
        ("PAUSED", RunTone::Warn)
    } else {
        ("TRADING", RunTone::Good)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunTone {
    Good,
    Warn,
    Bad,
}

fn run_state_pill(ui: &mut egui::Ui, state: &OperatorState, palette: &crate::theme::Palette) {
    let (word, tone) = run_state(state);
    let color = match tone {
        RunTone::Good => palette.good,
        RunTone::Warn => palette.warn,
        RunTone::Bad => palette.danger,
    };
    crate::widgets::pill(ui, word, palette.banner_fill(color), palette.on_banner);
    if word == "PAUSED" {
        ui.label(crate::widgets::caption(palette, "orders still live"));
    }
}

fn freshness(ui: &mut egui::Ui, state: &OperatorState, palette: &crate::theme::Palette) {
    let wall_time = Utc::now();
    let view = state.monitoring.view(
        state.connected(),
        state.snapshot.as_ref(),
        Instant::now(),
        wall_time,
    );
    match view.heartbeat {
        Heartbeat::Offline => {}
        Heartbeat::Waiting => {
            ui.colored_label(palette.warn, "Waiting for heartbeat");
        }
        Heartbeat::Fresh => {
            ui.label(crate::widgets::caption(palette, "Heartbeat OK"));
        }
        Heartbeat::Stale => {
            ui.colored_label(palette.danger, "Heartbeat stale - check engine connection");
        }
    }
    match &state.snapshot {
        Some(snapshot) => {
            let age = (wall_time - snapshot.timestamp).num_seconds();
            if view.snapshot_stale {
                ui.colored_label(
                    palette.warn,
                    format!("{} ({age}s)", view.snapshot_freshness.message()),
                );
            } else {
                ui.label(crate::widgets::caption(
                    palette,
                    &format!("snapshot {age}s old"),
                ));
            }
        }
        None => {
            ui.label(crate::widgets::caption(
                palette,
                "waiting for the first snapshot...",
            ));
        }
    }
}

fn monitoring_summary(
    ui: &mut egui::Ui,
    state: &mut OperatorState,
    palette: &crate::theme::Palette,
) {
    ui.collapsing("Monitoring thresholds (local display only)", |ui| {
        let policy = state.monitoring.thresholds();
        let mut heartbeat = policy.heartbeat_secs();
        let mut snapshot = policy.snapshot_secs();
        ui.add(egui::Slider::new(&mut heartbeat, 3..=60).text("Heartbeat seconds"));
        ui.add(egui::Slider::new(&mut snapshot, 1..=60).text("Snapshot seconds"));
        if let Some(policy) = MonitoringThresholds::new(heartbeat, snapshot) {
            state.monitoring.set_thresholds(policy);
        }
        if ui.button("Restore monitoring defaults").clicked() {
            state
                .monitoring
                .set_thresholds(MonitoringThresholds::default());
        }
        ui.label("Does not change engine health, risk policy or command authorization.");
    });
    let view = state.monitoring.view(
        state.connected(),
        state.snapshot.as_ref(),
        Instant::now(),
        Utc::now(),
    );
    let current = view.heartbeat == Heartbeat::Fresh && !view.snapshot_stale;
    ui.collapsing("Freshness diagnostics", |ui| {
        ui.label(format!(
            "Status receipt age: {}",
            view.heartbeat_age.map_or_else(
                || "Unavailable".into(),
                |age| format!("{} ms", age.as_millis())
            )
        ));
        ui.label(format!(
            "Snapshot timestamp age: {}",
            view.snapshot_age_ms
                .map_or_else(|| "Unavailable".into(), |age| format!("{age} ms"))
        ));
        ui.label(view.snapshot_freshness.message());
    });
    if let Some(change) = view.pnl_change {
        ui.label(crate::widgets::caption(
            palette,
            &format!(
                "Since previous snapshot: account PnL {} / strategy PnL {}",
                change.account.normalize(),
                change.strategy.normalize()
            ),
        ));
    }
    let session_scope = state
        .snapshot
        .as_ref()
        .and_then(|snapshot| snapshot.identity.as_ref())
        .map(|identity| identity.session_id.as_str())
        .filter(|session_id| !session_id.is_empty())
        .unwrap_or(&state.engine_url);
    let alerts = view.alerts(session_scope, state.snapshot.as_ref());
    let active_ids: std::collections::BTreeSet<_> =
        alerts.iter().map(|alert| alert.id.as_str()).collect();
    state.retain_active_alerts(&active_ids);
    if !alerts.is_empty() {
        ui.collapsing("Actionable alerts (local acknowledgement only)", |ui| {
            for alert in &alerts {
                ui.horizontal(|ui| {
                    ui.colored_label(palette.warn, &alert.message);
                    if state.acknowledged_alerts.contains(&alert.id) {
                        ui.label("Acknowledged");
                    } else if ui.button("Acknowledge").clicked() {
                        state.acknowledge_alert(alert.id.clone());
                    }
                });
            }
        });
    }
    // Keep the compact at-a-glance warnings visible even while the detailed
    // acknowledgement panel is collapsed.
    let prefix = if current { "" } else { "Last known: " };
    if let Some(reason) = view.latest_rejection {
        ui.colored_label(
            palette.warn,
            format!(
                "{prefix}{} rejected in recent orders; latest: {reason}",
                view.rejected_orders
            ),
        );
    }
    if !view.exhausted_limits.is_empty() {
        ui.colored_label(
            palette.warn,
            format!(
                "{prefix}Limits reached: {} - review exposure before resuming",
                view.exhausted_limits.join(", ")
            ),
        );
    }
    if view.valuation_unavailable && state.snapshot.as_ref().is_some_and(|s| !s.equity_priced) {
        ui.colored_label(
            palette.warn,
            "Valuation incomplete - check missing asset prices",
        );
    }
}

fn banner(ui: &mut egui::Ui, color: Color32, text: &str) {
    let palette = palette_of(ui.ctx());
    crate::theme::banner(ui, &palette, color, text);
}

fn controls(ui: &mut egui::Ui, state: &mut OperatorState, out: &mut Vec<SessionCommand>) {
    let enabled = state.can_command();
    let halted = state.halted();
    let resume_blocked = state.status.as_ref().is_some_and(|s| s.resume_blocked);
    let paused = state.paused();
    let cancel_and_stop = state.can_cancel_and_stop();
    let palette = palette_of(ui.ctx());
    let mut act =
        |ui: &mut egui::Ui, label: &str, hint: &str, action: OperatorAction, urgent: bool| {
            let mut text = egui::RichText::new(label);
            let mut button = egui::Button::new(text.clone());
            if urgent {
                // HALT is the one control that is red: it is the one an operator
                // reaches for in a hurry.
                text = text.strong().color(palette.on_banner);
                button = egui::Button::new(text).fill(palette.banner_fill(palette.danger));
            }
            let response = ui.add_enabled(enabled, button).on_disabled_hover_text(hint);
            if response.clicked() {
                handle(state, action, out);
            }
        };
    let hint = "needs a connection with an operator token";
    if halted && resume_blocked {
        ui.label("Reconcile and restart to resume");
    } else if halted {
        act(
            ui,
            "Resume trading...",
            hint,
            OperatorAction::ResumeTrading,
            false,
        );
    } else {
        act(ui, "HALT TRADING", hint, OperatorAction::Halt, true);
    }
    act(
        ui,
        "Halt + flatten...",
        hint,
        OperatorAction::HaltAndFlatten,
        false,
    );
    if paused {
        act(
            ui,
            "Resume strategy",
            hint,
            OperatorAction::ResumeStrategy,
            false,
        );
    } else {
        act(
            ui,
            "Pause strategy",
            hint,
            OperatorAction::PauseStrategy,
            false,
        );
    }
    if cancel_and_stop {
        act(
            ui,
            "Cancel + stop...",
            hint,
            OperatorAction::StopAndCancel,
            false,
        );
    }
    act(ui, "Stop session...", hint, OperatorAction::Stop, false);
}

fn handle(state: &mut OperatorState, action: OperatorAction, out: &mut Vec<SessionCommand>) {
    if let Requested::Send(command) = state.request(action) {
        out.push(command);
    }
}

fn confirmation(ui: &mut egui::Ui, state: &mut OperatorState, out: &mut Vec<SessionCommand>) {
    let Some(pending) = state.pending.clone() else {
        return;
    };
    egui::Frame::group(ui.style()).show(ui, |ui| {
        ui.colored_label(palette_of(ui.ctx()).warn, pending.warning());
        ui.horizontal(|ui| {
            if ui.button("Confirm").clicked()
                && let Some(command) = state.confirm()
            {
                out.push(command);
            }
            if ui.button("Cancel").clicked() {
                state.cancel();
            }
        });
    });
}

/// Positions that still hold something, by symbol.
pub fn open_positions(
    snapshot: &apexes_backtest::SessionSnapshot,
) -> Vec<&apexes_backtest::Position> {
    let mut rows: Vec<_> = snapshot
        .positions
        .values()
        .filter(|p| !p.quantity.is_zero())
        .collect();
    rows.sort_by(|a, b| a.symbol.cmp(&b.symbol));
    rows
}

fn positions(ui: &mut egui::Ui, s: &apexes_backtest::SessionSnapshot) {
    let palette = palette_of(ui.ctx());
    crate::widgets::section_title(ui, "Positions");
    // A position closed back to zero stays in the ledger with its old entry
    // price; showing it as a row reads as still holding something.
    let rows = open_positions(s);
    if rows.is_empty() {
        ui.label(crate::widgets::caption(&palette, "flat"));
        return;
    }
    let width = ui.available_width();
    egui::ScrollArea::horizontal()
        .id_salt("positions_table_horizontal")
        .max_width(width)
        .auto_shrink([false, false])
        .show(ui, |ui| {
            egui::Grid::new("positions")
                .striped(true)
                .spacing([18.0, 5.0])
                .show(ui, |ui| {
                    for h in [
                        "Symbol",
                        "Qty",
                        "Entry",
                        "Leverage",
                        "Margin ratio",
                        "Liq. price",
                    ] {
                        ui.label(crate::widgets::caption(&palette, h));
                    }
                    ui.end_row();
                    for p in rows {
                        let margin = s.margin_status.get(&p.symbol);
                        ui.label(&p.symbol);
                        ui.label(
                            egui::RichText::new(number_format::amount(p.quantity)).monospace(),
                        );
                        ui.label(
                            egui::RichText::new(number_format::price(p.average_entry_price))
                                .monospace(),
                        );
                        ui.label(dash(p.leverage));
                        ui.label(dash(margin.and_then(|m| m.margin_ratio)));
                        ui.label(dash(margin.and_then(|m| m.liquidation_price)));
                        ui.end_row();
                    }
                });
        });
}

fn open_orders(
    ui: &mut egui::Ui,
    s: &apexes_backtest::SessionSnapshot,
    state: &mut OperatorState,
    out: &mut Vec<SessionCommand>,
) {
    let palette = palette_of(ui.ctx());
    crate::widgets::section_title(ui, &format!("Open orders ({})", s.open_orders.len()));
    if s.open_orders.is_empty() {
        ui.label(crate::widgets::caption(&palette, "none working"));
        return;
    }
    let width = ui.available_width();
    egui::ScrollArea::horizontal()
        .id_salt("open_orders_table_horizontal")
        .max_width(width)
        .auto_shrink([false, false])
        .show(ui, |ui| {
            egui::Grid::new("open_orders")
                .striped(true)
                .spacing([18.0, 5.0])
                .show(ui, |ui| {
                    for h in [
                        "", "Symbol", "Side", "Type", "Qty", "Filled", "Price", "Status", "Age",
                    ] {
                        ui.label(crate::widgets::caption(&palette, h));
                    }
                    ui.end_row();
                    for o in &s.open_orders {
                        let age = (Utc::now() - o.created_at).num_seconds().max(0);
                        let live_session = s
                            .identity
                            .as_ref()
                            .is_some_and(|identity| identity.mode == "live");
                        if state.can_command()
                            && live_session
                            && ui.small_button("Cancel").clicked()
                        {
                            match state.request_cancel_order(&o.id) {
                                crate::operator::Requested::Send(command) => out.push(command),
                                crate::operator::Requested::NeedsConfirmation
                                | crate::operator::Requested::Refused(_) => {}
                            }
                        } else {
                            ui.label("");
                        }
                        ui.label(&o.symbol);
                        ui.label(&o.side);
                        ui.label(&o.order_type);
                        ui.label(
                            egui::RichText::new(number_format::amount(o.quantity)).monospace(),
                        );
                        ui.label(
                            egui::RichText::new(number_format::amount(o.filled_quantity))
                                .monospace(),
                        );
                        ui.label(
                            o.price
                                .map_or_else(|| "-".to_string(), number_format::price),
                        );
                        ui.label(&o.status);
                        ui.label(format!("{age}s"));
                        ui.end_row();
                    }
                });
        });
}

fn balances(ui: &mut egui::Ui, s: &apexes_backtest::SessionSnapshot) {
    let palette = palette_of(ui.ctx());
    crate::widgets::section_title(ui, "Balances");
    let mut rows: Vec<_> = s.balances.iter().filter(|(_, v)| !v.is_zero()).collect();
    rows.sort_by(|a, b| a.0.cmp(b.0));
    if rows.is_empty() {
        ui.label(crate::widgets::caption(&palette, "none"));
        return;
    }
    let width = ui.available_width();
    for (asset, amount) in rows {
        crate::widgets::pair_row(
            ui,
            &palette,
            width,
            asset,
            &number_format::amount(*amount),
            crate::widgets::LabelStyle::Normal,
        );
    }
}

/// The strategy's parameters, in as many columns as the width allows. Each is
/// its name, its current value (what the strategy is using now), a box to type
/// a new one and a Set button.
fn params(
    ui: &mut egui::Ui,
    state: &mut OperatorState,
    columns: usize,
    out: &mut Vec<SessionCommand>,
) {
    let palette = palette_of(ui.ctx());
    let Some(s) = &state.snapshot else { return };
    let mut names: Vec<(String, String)> = s
        .params
        .iter()
        .map(|(k, v)| (k.clone(), number_format::amount(*v)))
        .collect();
    if names.is_empty() && state.pending_params.is_empty() {
        return;
    }
    names.sort();
    crate::widgets::section_title(ui, "Strategy parameters");
    ui.label(crate::widgets::caption(
        &palette,
        "Type a new value and press Set: it applies from the next market event, without a restart.",
    ));
    let mut reviewed = None;
    let now = std::time::Instant::now();
    for (name, requested) in &state.pending_params {
        ui.horizontal_wrapped(|ui| {
            let message = if requested.awaiting(now) {
                format!("{name}: waiting to observe {}; a queued command is not proof of application", requested.value)
            } else {
                let observed = state.snapshot.as_ref().and_then(|snapshot| snapshot.params.get(name)).map_or_else(|| "not reported".to_owned(), |value| value.to_string());
                format!("{name}: outcome uncertain for {}; latest observed: {observed}; review before another request", requested.value)
            };
            ui.colored_label(palette.warn, message);
            if !requested.awaiting(now)
                && ui.add_enabled(state.can_review_parameter(name), egui::Button::new("Review current value")).clicked()
            {
                reviewed = Some(name.clone());
            }
        });
    }
    if let Some(name) = reviewed {
        state.review_parameter(&name);
    }
    if names.is_empty() {
        return;
    }
    ui.add_space(6.0);
    let can = state.parameters_fresh();
    if !can && state.can_command() {
        ui.colored_label(
            palette.warn,
            "Strategy tuning requires a fresh engine observation.",
        );
    }
    let mut to_set: Option<String> = None;
    let columns = columns.max(1);
    let per_column = names.len().div_ceil(columns);
    let column_width =
        ((ui.available_width() - 24.0 * (columns as f32 - 1.0)) / columns as f32).max(0.0);
    ui.horizontal_top(|ui| {
        ui.spacing_mut().item_spacing.x = 24.0;
        for (index, chunk) in names.chunks(per_column).enumerate() {
            ui.allocate_ui(egui::vec2(column_width, 0.0), |ui| {
                egui::Grid::new(("params", index))
                    .striped(true)
                    .spacing([12.0, 6.0])
                    .min_col_width(0.0)
                    .show(ui, |ui| {
                        for (name, current) in chunk {
                            ui.label(name);
                            ui.label(egui::RichText::new(current).strong().monospace());
                            // The box and its button are one control: a box
                            // with an outline, then Set touching it.
                            ui.horizontal(|ui| {
                                ui.spacing_mut().item_spacing.x = 4.0;
                                let editable = can && !state.pending_params.contains_key(name);
                                let edit = state.param_edits.entry(name.clone()).or_default();
                                ui.add_enabled(
                                    editable,
                                    egui::TextEdit::singleline(edit)
                                        .hint_text(egui::RichText::new("new value").weak())
                                        .desired_width(88.0)
                                        .background_color(ui.visuals().extreme_bg_color),
                                );
                                if ui
                                    .add_enabled(editable, egui::Button::new("Set"))
                                    .on_disabled_hover_text(
                                        "Requires a fresh operator observation and no unresolved request",
                                    )
                                    .clicked()
                                {
                                    to_set = Some(name.clone());
                                }
                            });
                            ui.end_row();
                        }
                    });
            });
        }
    });
    // Empty boxes are not edits.
    state.param_edits.retain(|_, v| !v.is_empty());
    if let Some(name) = to_set
        && let Requested::Send(command) = state.request_set_param(&name)
    {
        out.push(command);
    }
}

/// The `eframe` app: owns the state and the channels to the client task.
pub struct OperatorApp {
    state: OperatorState,
    events: Option<mpsc::Receiver<crate::operator_client::LinkEvent>>,
    status_rx: Option<watch::Receiver<ConnectionStatus>>,
    epoch_rx: Option<watch::Receiver<u64>>,
    rendered_epoch: u64,
    commands: Option<mpsc::Sender<crate::operator_client::LinkCommand>>,
    engine_url: String,
    preferences_path: Option<std::path::PathBuf>,
    shared_alerts: Option<crate::shared_alert_console::SharedAlertConsole>,
}

impl OperatorApp {
    pub fn new(
        engine_url: String,
        events: mpsc::Receiver<crate::operator_client::LinkEvent>,
        status_rx: watch::Receiver<ConnectionStatus>,
        commands: mpsc::Sender<crate::operator_client::LinkCommand>,
        epoch_rx: watch::Receiver<u64>,
    ) -> Self {
        let preferences_path = std::env::var_os("HOME")
            .map(std::path::PathBuf::from)
            .map(|home| crate::preferences::UiPreferences::default_path(&home));
        Self::with_preferences_path(
            engine_url,
            events,
            status_rx,
            commands,
            epoch_rx,
            preferences_path,
        )
    }

    fn with_preferences_path(
        engine_url: String,
        events: mpsc::Receiver<crate::operator_client::LinkEvent>,
        status_rx: watch::Receiver<ConnectionStatus>,
        commands: mpsc::Sender<crate::operator_client::LinkCommand>,
        epoch_rx: watch::Receiver<u64>,
        preferences_path: Option<std::path::PathBuf>,
    ) -> Self {
        let mut state = OperatorState::default();
        let preferences = preferences_path
            .as_deref()
            .map(crate::preferences::UiPreferences::load)
            .unwrap_or_default();
        state
            .monitoring
            .set_thresholds(preferences.monitoring_thresholds());
        state.acknowledged_alerts = preferences.acknowledged_alerts().clone();
        Self {
            state,
            events: Some(events),
            status_rx: Some(status_rx),
            epoch_rx: Some(epoch_rx),
            rendered_epoch: 0,
            commands: Some(commands),
            engine_url,
            preferences_path,
            shared_alerts: None,
        }
    }

    /// For headless render tests: fixed state, no channels.
    pub fn new_for_test(state: OperatorState) -> Self {
        Self {
            state,
            events: None,
            status_rx: None,
            epoch_rx: None,
            rendered_epoch: 0,
            commands: None,
            engine_url: "test".to_string(),
            preferences_path: None,
            shared_alerts: None,
        }
    }

    pub fn with_shared_alerts(
        mut self,
        runtime: &tokio::runtime::Handle,
        token: Option<String>,
    ) -> Self {
        if let Some(status) = self.status_rx.clone() {
            self.shared_alerts = Some(crate::shared_alert_console::SharedAlertConsole::spawn(
                runtime,
                &self.engine_url,
                token,
                status,
            ));
        }
        self
    }

    pub fn state(&self) -> &OperatorState {
        &self.state
    }

    /// Admit wall metrics only for the currently rendered socket generation.
    /// A transport transition between pump and rendering is unavailable.
    pub fn metrics_epoch(&self) -> u64 {
        match (&self.status_rx, &self.epoch_rx) {
            (Some(status), Some(epoch))
                if status.has_changed().is_ok()
                    && epoch.has_changed().is_ok()
                    && *status.borrow() == ConnectionStatus::Connected
                    && *epoch.borrow() == self.rendered_epoch =>
            {
                self.rendered_epoch
            }
            _ => 0,
        }
    }

    /// Takes in whatever the client task has delivered. Called every frame
    /// for every open console, shown or not, so a background tab is never
    /// behind and its health is current.
    pub fn pump(&mut self) {
        if let (Some(status), Some(epoch), Some(events)) =
            (&self.status_rx, &self.epoch_rx, &mut self.events)
        {
            crate::operator_client::pump_current(
                &mut self.state,
                events,
                status,
                epoch,
                &mut self.rendered_epoch,
            );
        }
    }
}

impl OperatorApp {
    /// Draws the console and forwards the operator's commands. Used by the
    /// standalone binary (via `eframe::App`) and by the launcher shell.
    fn persist_monitoring_preferences(&self) {
        let Some(path) = &self.preferences_path else {
            return;
        };
        let mut preferences = crate::preferences::UiPreferences::load(path);
        preferences.set_monitoring_thresholds(self.state.monitoring.thresholds());
        preferences.set_acknowledged_alerts(self.state.acknowledged_alerts.clone());
        if let Err(error) = preferences.save(path) {
            tracing::warn!(%error, path = %path.display(), "could not save monitoring preferences");
        }
    }

    pub fn render(&mut self, ui: &mut egui::Ui) {
        self.pump();
        ui.ctx().request_repaint_after(REPAINT_INTERVAL);
        if self.state.engine_url != self.engine_url {
            self.state.engine_url.clone_from(&self.engine_url);
        }
        let before_thresholds = self.state.monitoring.thresholds();
        let before_acknowledgements = self.state.acknowledged_alerts.clone();
        let commands = show_with_alerts(ui, &mut self.state, self.shared_alerts.as_mut());
        if before_thresholds != self.state.monitoring.thresholds()
            || before_acknowledgements != self.state.acknowledged_alerts
        {
            self.persist_monitoring_preferences();
        }
        if let Some(tx) = &self.commands {
            enqueue_commands(&mut self.state, tx, self.rendered_epoch, commands);
        }
    }
}

/// A full or closed queue refuses the remainder of this frame. Only
/// requests demonstrably not queued lose their pending observation fence.
pub(crate) fn enqueue_commands(
    state: &mut OperatorState,
    tx: &mpsc::Sender<crate::operator_client::LinkCommand>,
    epoch: u64,
    commands: Vec<SessionCommand>,
) {
    let mut refused = false;
    for command in commands {
        let parameter = match &command {
            SessionCommand::SetParam { name, value } => Some((name.clone(), *value)),
            _ => None,
        };
        if refused
            || tx
                .try_send(crate::operator_client::LinkCommand::new(epoch, command))
                .is_err()
        {
            refused = true;
            state.pending = None;
            if let Some((name, value)) = parameter {
                state.parameter_not_queued(&name, value);
            }
            state.notice =
                Some("command queue unavailable; action not queued, review engine state".into());
        }
    }
}

/// The standalone console (`--engine`): an [`OperatorApp`] in its own window,
/// with the theme chrome the launcher shell also has.
pub struct StandaloneConsole {
    app: OperatorApp,
    chrome: crate::chrome::Chrome,
}

impl StandaloneConsole {
    pub fn new(app: OperatorApp, chrome: crate::chrome::Chrome) -> Self {
        Self { app, chrome }
    }
}

impl eframe::App for StandaloneConsole {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        self.chrome.update(ui.ctx());
        crate::theme::page(ui, |ui| {
            ui.horizontal(|ui| {
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    self.chrome.selector(ui);
                });
            });
            self.app.render(ui);
        });
    }

    fn clear_color(&self, visuals: &egui::Visuals) -> [f32; 4] {
        crate::theme::clear_color(visuals)
    }
}

impl eframe::App for OperatorApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        self.render(ui);
    }
}

#[cfg(test)]
mod monitoring_preferences_tests {
    use super::*;

    #[test]
    fn operator_app_loads_and_persists_monitoring_preferences() {
        let path = std::env::temp_dir().join(format!(
            "apexes-operator-prefs-{}.json",
            uuid::Uuid::new_v4()
        ));
        let mut preferences = crate::preferences::UiPreferences::default();
        let initial = MonitoringThresholds::new(24, 17).unwrap();
        preferences.set_monitoring_thresholds(initial);
        let existing_ack = "session-a:heartbeat:stale".to_string();
        preferences
            .set_acknowledged_alerts(std::collections::BTreeSet::from([existing_ack.clone()]));
        preferences.save(&path).unwrap();

        let (_event_tx, event_rx) = mpsc::channel(crate::operator_client::EVENT_CAPACITY);
        let (_status_tx, status_rx) = watch::channel(ConnectionStatus::Disconnected);
        let (command_tx, _command_rx) = mpsc::channel(crate::operator_client::COMMAND_CAPACITY);
        let (_epoch_tx, epoch_rx) = watch::channel(0);
        let mut app = OperatorApp::with_preferences_path(
            "ws://test".into(),
            event_rx,
            status_rx,
            command_tx,
            epoch_rx,
            Some(path.clone()),
        );
        assert_eq!(app.state().monitoring.thresholds(), initial);
        assert!(app.state().acknowledged_alerts.contains(&existing_ack));

        let changed = MonitoringThresholds::new(41, 9).unwrap();
        app.state.monitoring.set_thresholds(changed);
        app.state
            .acknowledged_alerts
            .insert("session-a:heartbeat:stale".into());
        app.persist_monitoring_preferences();
        let saved = crate::preferences::UiPreferences::load(&path);
        assert_eq!(saved.monitoring_thresholds(), changed);
        assert!(
            saved
                .acknowledged_alerts()
                .contains("session-a:heartbeat:stale")
        );
        std::fs::remove_file(path).ok();
    }
}

#[cfg(test)]
mod metrics_epoch_tests {
    use super::*;

    #[test]
    fn wall_epoch_requires_current_rendered_connected_transport() {
        let (events_tx, events) = mpsc::channel(4);
        let (status, status_rx) = watch::channel(ConnectionStatus::Connected);
        let (commands, _commands_rx) = mpsc::channel(4);
        let (epoch, epoch_rx) = watch::channel(1);
        let mut app = OperatorApp::new(
            "ws://localhost:1234/session/ws".into(),
            events,
            status_rx,
            commands,
            epoch_rx,
        );
        assert_eq!(app.metrics_epoch(), 0);
        app.pump();
        assert_eq!(app.metrics_epoch(), 1);
        epoch.send_replace(2);
        assert_eq!(app.metrics_epoch(), 0);
        app.pump();
        assert_eq!(app.metrics_epoch(), 2);
        status.send_replace(ConnectionStatus::Reconnecting);
        assert_eq!(app.metrics_epoch(), 0);
        status.send_replace(ConnectionStatus::Connected);
        epoch.send_replace(0);
        assert_eq!(app.metrics_epoch(), 0);
        epoch.send_replace(3);
        app.pump();
        assert_eq!(app.metrics_epoch(), 3);
        drop(epoch);
        assert_eq!(app.metrics_epoch(), 0);
        drop(events_tx);
    }
}

#[cfg(test)]
mod risk_limit_editor_layout_tests {
    use super::*;

    #[test]
    fn pairs_per_row_scales_with_available_width() {
        assert_eq!(risk_limit_editor_pairs_per_row(480.0), 1);
        assert_eq!(risk_limit_editor_pairs_per_row(600.0), 2);
        assert_eq!(risk_limit_editor_pairs_per_row(760.0), 2);
        assert_eq!(risk_limit_editor_pairs_per_row(960.0), 3);
        assert_eq!(risk_limit_editor_pairs_per_row(1400.0), 3);
    }

    #[test]
    fn wide_layout_renders_fewer_rows_than_single_column() {
        let ctx = egui::Context::default();
        let mut state = OperatorState::default();
        state
            .risk_limit_edits
            .insert("max_order_quantity".into(), "1.0".into());
        state
            .risk_limit_edits
            .insert("max_order_notional".into(), "1000.0".into());
        state
            .risk_limit_edits
            .insert("max_position_per_symbol".into(), "2.0".into());
        state
            .risk_limit_edits
            .insert("max_daily_trade_count".into(), "50".into());
        state
            .risk_limit_edits
            .insert("min_account_equity".into(), "500.0".into());
        state
            .risk_limit_edits
            .insert("max_daily_volume".into(), "10000.0".into());

        let fields = [
            ("max_order_quantity", "Max order quantity"),
            ("max_order_notional", "Max order notional"),
            ("max_position_per_symbol", "Max position / symbol"),
            ("max_daily_trade_count", "Max accepted orders / UTC day"),
            ("min_account_equity", "Minimum balance floor (optional)"),
            ("max_daily_volume", "Max daily volume (optional)"),
        ];

        let mut measure = |width: f32| -> f32 {
            let mut measured = 0.0;
            let raw_input = egui::RawInput {
                screen_rect: Some(egui::Rect::from_min_size(
                    egui::pos2(0.0, 0.0),
                    egui::vec2(width, 1000.0),
                )),
                ..Default::default()
            };
            let _ = ctx.run_ui(raw_input, |ui| {
                ui.allocate_ui(egui::vec2(width, 1000.0), |ui| {
                    let pairs_per_row = risk_limit_editor_pairs_per_row(ui.available_width());
                    let input_width = if pairs_per_row > 1 { 110.0 } else { 160.0 };
                    let resp = ui.vertical(|ui| {
                        egui::Grid::new(("test_live_risk_limit_editor", pairs_per_row))
                            .num_columns(pairs_per_row * 2)
                            .spacing([12.0, 6.0])
                            .show(ui, |ui| {
                                for row in fields.chunks(pairs_per_row) {
                                    for (key, label) in row {
                                        ui.label(*label);
                                        ui.add(
                                            egui::TextEdit::singleline(
                                                state
                                                    .risk_limit_edits
                                                    .entry((*key).into())
                                                    .or_default(),
                                            )
                                            .desired_width(input_width),
                                        );
                                    }
                                    ui.end_row();
                                }
                            });
                    });
                    measured = resp.response.rect.height();
                });
            });
            measured
        };

        let narrow_height = measure(480.0);
        let medium_height = measure(760.0);
        let wide_height = measure(1200.0);
        assert!(
            wide_height < medium_height && medium_height < narrow_height,
            "expected wide ({wide_height}) < medium ({medium_height}) < narrow ({narrow_height})"
        );
    }
}
