//! Bounded, descriptive display of observed Binance Spot trades. No book or
//! execution authority; receipt order is not exchange completeness evidence.
use crate::feed_health::{Freshness, StreamHealth};
use apexes_core::{Side, TradeEvent, Venue};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use std::collections::{BTreeMap, VecDeque};

pub const MAX_TRADES: usize = 256;
const PRICE_ROWS: usize = 16;

pub struct TradeHeatmap {
    trades: BTreeMap<String, VecDeque<ObservedTrade>>,
}

/// Fixed-size retained projection; arbitrary trade IDs are not retained.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ObservedTrade {
    pub price: Decimal,
    pub quantity: Decimal,
    pub side: Option<Side>,
    pub timestamp: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HeatCell {
    pub column: usize,
    pub row: usize,
    pub intensity: f32,
    pub side: Option<Side>,
}

impl TradeHeatmap {
    pub fn new(symbols: &[String]) -> Self {
        Self {
            trades: symbols
                .iter()
                .map(|s| (s.clone(), VecDeque::new()))
                .collect(),
        }
    }

    pub fn observe(&mut self, trade: &TradeEvent) {
        if trade.venue != Venue::Binance
            || trade.price <= Decimal::ZERO
            || trade.quantity <= Decimal::ZERO
        {
            return;
        }
        let Some(tape) = self.trades.get_mut(&trade.symbol) else {
            return;
        };
        if tape.len() == MAX_TRADES {
            tape.pop_front();
        }
        tape.push_back(ObservedTrade {
            price: trade.price,
            quantity: trade.quantity,
            side: trade.side,
            timestamp: trade.timestamp,
        });
    }

    pub fn trades(&self, symbol: &str) -> Option<&VecDeque<ObservedTrade>> {
        self.trades.get(symbol)
    }

    /// One column per observed trade, equal prices in the same row. Scale
    /// quantity relative to the largest observed native quantity, not quote value.
    pub fn cells(&self, symbol: &str) -> Vec<HeatCell> {
        let Some(tape) = self.trades(symbol) else {
            return Vec::new();
        };
        let Some(low) = tape.iter().map(|t| t.price).min() else {
            return Vec::new();
        };
        let high = tape.iter().map(|t| t.price).max().unwrap_or(low);
        let max_quantity = tape
            .iter()
            .map(|t| t.quantity)
            .max()
            .unwrap_or(Decimal::ONE);
        let span = high - low;
        tape.iter()
            .enumerate()
            .map(|(column, t)| {
                let row = if span.is_zero() {
                    PRICE_ROWS / 2
                } else {
                    (((t.price - low)
                        .checked_div(span)
                        .and_then(|v| v.to_f64())
                        .unwrap_or(0.0)
                        * (PRICE_ROWS - 1) as f64)
                        .floor() as usize)
                        .min(PRICE_ROWS - 1)
                };
                let intensity = t
                    .quantity
                    .checked_div(max_quantity)
                    .and_then(|v| v.to_f32())
                    .unwrap_or(0.0)
                    .clamp(0.0, 1.0);
                HeatCell {
                    column,
                    row,
                    intensity,
                    side: t.side,
                }
            })
            .collect()
    }

    pub fn show(&self, ui: &mut egui::Ui, symbol: &str, health: &StreamHealth) {
        ui.label(
            "Recent observed Binance Spot trades — receipt order, not a complete exchange tape",
        );
        if health.freshness != Freshness::Fresh {
            ui.label(format!(
                "Trade stream {} — retained observations only",
                health.label()
            ));
        }
        let Some(tape) = self.trades(symbol).filter(|t| !t.is_empty()) else {
            ui.label("No observed trades for this symbol");
            return;
        };
        let cells = self.cells(symbol);
        ui.label(format!(
            "{} trades • first/last received exchange timestamps: {} / {}",
            tape.len(),
            tape[0].timestamp,
            tape[tape.len() - 1].timestamp
        ));
        ui.label("Price ↑ • older receipts → newer • intensity: relative native quantity • B buy / S sell / ? unknown");
        let width = ui.available_width().max(1.0);
        let (rect, response) =
            ui.allocate_exact_size(egui::vec2(width, 160.0), egui::Sense::hover());
        let palette = crate::theme::palette_of(ui.ctx());
        let painter = ui.painter_at(rect);
        let cell_w = width / tape.len() as f32;
        let cell_h = rect.height() / PRICE_ROWS as f32;
        for cell in cells {
            let color = match cell.side {
                Some(Side::Buy) => palette.good,
                Some(Side::Sell) => palette.danger,
                None => ui.visuals().text_color(),
            };
            let x = rect.left() + cell.column as f32 * cell_w;
            let y = rect.bottom() - (cell.row + 1) as f32 * cell_h;
            let cell_rect =
                egui::Rect::from_min_size(egui::pos2(x, y), egui::vec2(cell_w.max(1.0), cell_h));
            painter.rect_filled(
                cell_rect,
                0.0,
                color.gamma_multiply(0.2 + 0.8 * cell.intensity),
            );
            if cell_w >= 12.0 {
                painter.text(
                    cell_rect.center(),
                    egui::Align2::CENTER_CENTER,
                    match cell.side {
                        Some(Side::Buy) => "B",
                        Some(Side::Sell) => "S",
                        None => "?",
                    },
                    egui::FontId::monospace(9.0),
                    ui.visuals().text_color(),
                );
            }
        }
        if let Some(pos) = response.hover_pos() {
            let index = (((pos.x - rect.left()) / cell_w).floor() as usize).min(tape.len() - 1);
            let t = &tape[index];
            response.on_hover_text(format!(
                "{} | price {} | quantity {} | side {:?}",
                t.timestamp, t.price, t.quantity, t.side
            ));
        }
        let low = tape.iter().map(|t| t.price).min().unwrap();
        let high = tape.iter().map(|t| t.price).max().unwrap();
        ui.label(format!("Observed price range: {low} – {high}"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::feed_health::{Freshness, StreamHealth};
    use chrono::{TimeZone, Utc};
    use rust_decimal_macros::dec;

    fn health(freshness: Freshness) -> StreamHealth {
        StreamHealth {
            freshness,
            age: None,
            exchange_timestamp: None,
        }
    }

    fn trade(
        symbol: &str,
        price: Decimal,
        quantity: Decimal,
        side: Option<Side>,
        second: i64,
    ) -> TradeEvent {
        TradeEvent {
            symbol: symbol.into(),
            venue: Venue::Binance,
            price,
            quantity,
            side,
            trade_id: None,
            timestamp: Utc.timestamp_opt(second, 0).unwrap(),
        }
    }

    #[test]
    fn bounded_per_symbol_tape_keeps_receipt_order_and_rejects_invalid_scope() {
        let mut map = TradeHeatmap::new(&["ETHUSDT".into(), "BTCUSDT".into()]);
        for i in 0..MAX_TRADES + 5 {
            map.observe(&trade("ETHUSDT", dec!(100), dec!(1), None, 1000 - i as i64));
        }
        map.observe(&trade("BTCUSDT", dec!(200), dec!(2), Some(Side::Sell), 2));
        map.observe(&trade("UNKNOWN", dec!(1), dec!(1), None, 1));
        map.observe(&trade("BTCUSDT", dec!(0), dec!(1), None, 1));
        map.observe(&trade("BTCUSDT", dec!(1), dec!(-1), None, 1));
        let tape = map.trades("ETHUSDT").unwrap();
        assert_eq!(tape.len(), MAX_TRADES);
        assert_eq!(tape[0].timestamp.timestamp(), 995);
        assert_eq!(tape[MAX_TRADES - 1].timestamp.timestamp(), 740);
        assert_eq!(map.trades("BTCUSDT").unwrap().len(), 1);
        assert!(map.trades("UNKNOWN").is_none());
        assert!(map.cells("UNKNOWN").is_empty());
        assert!(
            map.cells("ETHUSDT")
                .iter()
                .all(|c| c.row == PRICE_ROWS / 2 && c.intensity == 1.0 && c.side.is_none())
        );
    }

    #[test]
    fn receipt_order_is_not_rewritten_to_exchange_timestamp_order() {
        let mut map = TradeHeatmap::new(&["ETHUSDT".into()]);
        map.observe(&trade("ETHUSDT", dec!(100), dec!(1), Some(Side::Buy), 20));
        map.observe(&trade("ETHUSDT", dec!(101), dec!(2), Some(Side::Sell), 10));
        let tape = map.trades("ETHUSDT").unwrap();
        assert_eq!(tape[0].timestamp.timestamp(), 20);
        assert_eq!(tape[1].timestamp.timestamp(), 10);
        let cells = map.cells("ETHUSDT");
        assert_eq!(cells[0].column, 0);
        assert_eq!(cells[1].column, 1);
        assert_eq!(cells[0].row, 0);
        assert_eq!(cells[1].row, PRICE_ROWS - 1);
    }

    #[test]
    fn flat_price_and_extreme_quantity_ranges_remain_finite_and_bounded() {
        let mut map = TradeHeatmap::new(&["ETHUSDT".into()]);
        map.observe(&trade("ETHUSDT", Decimal::MAX, Decimal::MAX, None, 1));
        map.observe(&trade(
            "ETHUSDT",
            Decimal::MAX,
            Decimal::ONE,
            Some(Side::Buy),
            2,
        ));
        let cells = map.cells("ETHUSDT");
        assert_eq!(cells.len(), 2);
        assert!(cells.iter().all(|cell| cell.row == PRICE_ROWS / 2));
        assert!(cells.iter().all(|cell| cell.intensity.is_finite()));
        assert!(
            cells
                .iter()
                .all(|cell| (0.0..=1.0).contains(&cell.intensity))
        );
    }

    #[test]
    fn empty_heatmap_and_both_themes_render_without_data() {
        let map = TradeHeatmap::new(&["ETHUSDT".into()]);
        for theme in [egui::Theme::Dark, egui::Theme::Light] {
            let mut harness = egui_kittest::Harness::builder()
                .with_theme(theme)
                .build_ui(|ui| map.show(ui, "ETHUSDT", &health(Freshness::Disconnected)));
            harness.run();
        }
        assert!(map.cells("ETHUSDT").is_empty());
        assert!(map.cells("UNKNOWN").is_empty());
    }

    #[test]
    fn heat_cells_encode_price_native_quantity_and_unknown_side() {
        let mut map = TradeHeatmap::new(&["ETHUSDT".into()]);
        for (price, qty, side) in [
            (dec!(10), dec!(1), Some(Side::Buy)),
            (dec!(20), dec!(4), Some(Side::Sell)),
            (dec!(15), dec!(2), None),
        ] {
            map.observe(&trade("ETHUSDT", price, qty, side, 1));
        }
        assert_eq!(
            map.cells("ETHUSDT"),
            vec![
                HeatCell {
                    column: 0,
                    row: 0,
                    intensity: 0.25,
                    side: Some(Side::Buy)
                },
                HeatCell {
                    column: 1,
                    row: 15,
                    intensity: 1.0,
                    side: Some(Side::Sell)
                },
                HeatCell {
                    column: 2,
                    row: 7,
                    intensity: 0.5,
                    side: None
                }
            ]
        );
        let mut harness = egui_kittest::Harness::builder()
            .build_ui(|ui| map.show(ui, "ETHUSDT", &health(Freshness::Disconnected)));
        harness.run();
    }
}
