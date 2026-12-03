//! Read-only local order evidence inspection. Never produces an order command.
use apexes_backtest::{OpenOrderView, SessionSnapshot};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderIssue {
    MissingIdentity,
    DuplicateIdentity,
    InvalidSide,
    InvalidQuantity,
    InconsistentStatus,
    InvalidPrice,
    FutureCreation,
}

#[derive(Debug, PartialEq)]
pub struct Inspection<'a> {
    pub order: &'a OpenOrderView,
    pub remaining: Option<Decimal>,
    pub issues: Vec<OrderIssue>,
}

pub fn inspect(orders: &[OpenOrderView], at: DateTime<Utc>) -> Vec<Inspection<'_>> {
    let mut counts = BTreeMap::new();
    for o in orders {
        *counts.entry(o.id.as_str()).or_insert(0usize) += 1;
    }
    let mut rows: Vec<_> = orders
        .iter()
        .map(|o| {
            let mut issues = Vec::new();
            if o.id.trim().is_empty() || o.symbol.trim().is_empty() {
                issues.push(OrderIssue::MissingIdentity);
            }
            if counts[o.id.as_str()] > 1 {
                issues.push(OrderIssue::DuplicateIdentity);
            }
            if !matches!(o.side.as_str(), "Buy" | "Sell") {
                issues.push(OrderIssue::InvalidSide);
            }
            if o.quantity <= Decimal::ZERO
                || o.filled_quantity < Decimal::ZERO
                || o.filled_quantity >= o.quantity
            {
                issues.push(OrderIssue::InvalidQuantity);
            }
            if !matches!(
                (o.status.as_str(), o.filled_quantity.is_zero()),
                ("New", true) | ("PartiallyFilled", false)
            ) {
                issues.push(OrderIssue::InconsistentStatus);
            }
            if o.price.is_some_and(|p| p <= Decimal::ZERO)
                || (o.order_type == "Limit" && o.price.is_none())
            {
                issues.push(OrderIssue::InvalidPrice);
            }
            if o.created_at > at {
                issues.push(OrderIssue::FutureCreation);
            }
            Inspection {
                order: o,
                remaining: if issues.is_empty() {
                    o.quantity.checked_sub(o.filled_quantity)
                } else {
                    None
                },
                issues,
            }
        })
        .collect();
    rows.sort_by(|a, b| {
        a.order
            .symbol
            .cmp(&b.order.symbol)
            .then(a.order.created_at.cmp(&b.order.created_at))
            .then(a.order.id.cmp(&b.order.id))
    });
    rows
}

/// No totals across instruments or currencies. No inferred available capital,
/// reservation, exchange status, or executable size.
pub fn show(ui: &mut egui::Ui, snapshot: &SessionSnapshot, current: bool) {
    ui.label("Local reported order evidence — not exchange reconciliation or trading authority");
    ui.label(format!("Snapshot: {}", snapshot.timestamp));
    if !current {
        ui.label("Last known / stale: remaining quantities suppressed");
    }
    if snapshot.identity.is_none() {
        ui.label("Engine identity unavailable");
    }
    let rows = inspect(&snapshot.open_orders, snapshot.timestamp);
    let invalid = rows.iter().filter(|r| !r.issues.is_empty()).count();
    ui.label(format!(
        "{} reported open rows; {} inconsistent",
        rows.len(),
        invalid
    ));
    if rows.is_empty() {
        ui.label("No open rows in this snapshot; not proof of no exchange orders");
        return;
    }
    egui::ScrollArea::both()
        .id_salt("order-inspection-scroll")
        .max_height(280.0)
        .show(ui, |ui| {
            egui::Grid::new("order-inspection-grid")
                .striped(true)
                .show(ui, |ui| {
                    for label in [
                        "Local order ID",
                        "Instrument",
                        "Side",
                        "Status",
                        "Quantity",
                        "Filled",
                        "Remaining",
                        "Price",
                        "Evidence issues",
                    ] {
                        ui.strong(label);
                    }
                    ui.end_row();
                    for r in rows {
                        let o = r.order;
                        ui.label(&o.id);
                        ui.label(&o.symbol);
                        ui.label(&o.side);
                        ui.label(&o.status);
                        ui.label(o.quantity.to_string());
                        ui.label(o.filled_quantity.to_string());
                        ui.label(
                            r.remaining
                                .filter(|_| current && snapshot.identity.is_some())
                                .map_or_else(|| "Unavailable".into(), |q| q.to_string()),
                        );
                        ui.label(
                            o.price
                                .map_or_else(|| "Unreported".into(), |p| p.to_string()),
                        );
                        ui.label(if r.issues.is_empty() {
                            "No local inconsistency detected".into()
                        } else {
                            format!("{:?}", r.issues)
                        });
                        ui.end_row();
                    }
                });
        });
}
