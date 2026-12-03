//! Read-only bounded depth observation display. Incremental observations
//! are never silently represented as a complete reconstructed book.
use apexes_core::{DepthUpdate, PriceLevel, Venue};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use std::collections::{BTreeMap, BTreeSet};
const MAX_INPUT_LEVELS: usize = 20_000;
const DISPLAY_LEVELS: usize = 20;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DepthStatus {
    Waiting,
    Invalidated,
    Invalid,
    Snapshot,
    Incremental,
}
#[derive(Debug, Clone)]
pub struct Observation {
    pub status: DepthStatus,
    pub sequence: Option<u64>,
    pub timestamp: Option<DateTime<Utc>>,
    pub bids: Vec<PriceLevel>,
    pub asks: Vec<PriceLevel>,
    pub observed_levels: usize,
}
impl Observation {
    fn empty(status: DepthStatus) -> Self {
        Self {
            status,
            sequence: None,
            timestamp: None,
            bids: Vec::new(),
            asks: Vec::new(),
            observed_levels: 0,
        }
    }
    pub fn current(&self, connected: bool, now: DateTime<Utc>) -> bool {
        connected
            && self
                .timestamp
                .is_some_and(|t| t <= now && now - t <= chrono::Duration::seconds(5))
    }
}

pub struct DepthView {
    observations: BTreeMap<String, Observation>,
}
impl DepthView {
    pub fn new(symbols: &[String]) -> Self {
        Self {
            observations: symbols
                .iter()
                .map(|s| (s.clone(), Observation::empty(DepthStatus::Waiting)))
                .collect(),
        }
    }
    pub fn observation(&self, symbol: &str) -> Option<&Observation> {
        self.observations.get(symbol)
    }
    pub fn observe(&mut self, update: &DepthUpdate) {
        if update.venue != Venue::Binance {
            return;
        }
        let Some(previous) = self.observations.get_mut(&update.symbol) else {
            return;
        };
        if update.is_invalidation() {
            *previous = Observation::empty(DepthStatus::Invalidated);
            return;
        }
        let count = update.bids.len().saturating_add(update.asks.len());
        let valid_side = |levels: &[PriceLevel]| {
            let mut prices = BTreeSet::new();
            levels.iter().all(|l| {
                l.price > Decimal::ZERO && l.quantity >= Decimal::ZERO && prices.insert(l.price)
            })
        };
        if count > MAX_INPUT_LEVELS
            || update.validate_source_range().is_err()
            || !valid_side(&update.bids)
            || !valid_side(&update.asks)
            || (!update.is_snapshot
                && previous
                    .sequence
                    .zip(update.sequence)
                    .is_some_and(|(a, b)| b <= a))
        {
            *previous = Observation::empty(DepthStatus::Invalid);
            return;
        }
        let selected = |levels: &[PriceLevel], bids: bool| {
            let mut levels: Vec<_> = levels
                .iter()
                .copied()
                .filter(|l| !update.is_snapshot || l.quantity > Decimal::ZERO)
                .collect();
            levels.sort_unstable_by(|a, b| {
                if bids {
                    b.price.cmp(&a.price)
                } else {
                    a.price.cmp(&b.price)
                }
            });
            levels.truncate(DISPLAY_LEVELS);
            levels
        };
        *previous = Observation {
            status: if update.is_snapshot {
                DepthStatus::Snapshot
            } else {
                DepthStatus::Incremental
            },
            sequence: update.sequence,
            timestamp: Some(update.timestamp),
            bids: selected(&update.bids, true),
            asks: selected(&update.asks, false),
            observed_levels: count,
        };
    }
    pub fn show(&self, ui: &mut egui::Ui, symbol: &str, connected: bool, now: DateTime<Utc>) {
        let Some(o) = self.observation(symbol) else {
            ui.label("No configured depth symbol");
            return;
        };
        match o.status {
            DepthStatus::Waiting => {
                ui.label("Waiting for depth observations");
            }
            DepthStatus::Invalidated => {
                ui.label("Depth invalidated — waiting for new observations");
            }
            DepthStatus::Invalid => {
                ui.label("Invalid depth observation refused");
            }
            DepthStatus::Snapshot | DepthStatus::Incremental => {
                ui.label(if o.status == DepthStatus::Snapshot {
                    "Observed snapshot (display subset)"
                } else {
                    "Incremental observation — not a complete order book"
                });
                if !o.current(connected, now) {
                    ui.label("Last known / stale or disconnected depth");
                }
                ui.label(format!(
                    "Sequence: {} • observed levels: {} • timestamp: {}",
                    o.sequence
                        .map_or_else(|| "unknown".into(), |s| s.to_string()),
                    o.observed_levels,
                    o.timestamp
                        .map_or_else(|| "unknown".into(), |t| t.to_string())
                ));
                egui::Grid::new("depth_observation_grid")
                    .striped(true)
                    .show(ui, |ui| {
                        ui.strong("Bid price");
                        ui.strong("Quantity");
                        ui.strong("Ask price");
                        ui.strong("Quantity");
                        ui.end_row();
                        for i in 0..o.bids.len().max(o.asks.len()) {
                            for side in [&o.bids, &o.asks] {
                                if let Some(l) = side.get(i) {
                                    ui.label(l.price.to_string());
                                    ui.label(l.quantity.to_string());
                                } else {
                                    ui.label("—");
                                    ui.label("—");
                                }
                            }
                            ui.end_row();
                        }
                    });
                ui.label("At most 20 price levels per side. Zero incremental quantity denotes removal, not available liquidity.");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    fn update(snapshot: bool, sequence: Option<u64>) -> DepthUpdate {
        DepthUpdate {
            symbol: "ETHUSDT".into(),
            venue: Venue::Binance,
            bids: vec![
                PriceLevel {
                    price: dec!(99),
                    quantity: dec!(2),
                },
                PriceLevel {
                    price: dec!(100),
                    quantity: dec!(1),
                },
            ],
            asks: vec![
                PriceLevel {
                    price: dec!(102),
                    quantity: dec!(3),
                },
                PriceLevel {
                    price: dec!(101),
                    quantity: dec!(4),
                },
            ],
            sequence,
            source_range: None,
            is_snapshot: snapshot,
            timestamp: Utc::now(),
        }
    }
    #[test]
    fn snapshot_and_incremental_observations_are_distinct_and_bounded() {
        let mut view = DepthView::new(&["ETHUSDT".into(), "BTCUSDT".into()]);
        let mut depth = update(true, Some(1));
        for price in 1..99 {
            depth.bids.push(PriceLevel {
                price: Decimal::from(price),
                quantity: dec!(1),
            });
        }
        view.observe(&depth);
        let o = view.observation("ETHUSDT").unwrap();
        assert_eq!(o.status, DepthStatus::Snapshot);
        assert_eq!(o.bids.len(), DISPLAY_LEVELS);
        assert_eq!(o.bids[0].price, dec!(100));
        assert_eq!(o.asks[0].price, dec!(101));
        assert_eq!(o.observed_levels, 102);
        assert!(o.current(true, depth.timestamp));
        assert!(!o.current(false, depth.timestamp));
        assert!(!o.current(true, depth.timestamp + chrono::Duration::seconds(6)));
        assert!(!o.current(true, depth.timestamp - chrono::Duration::nanoseconds(1)));
        assert_eq!(
            view.observation("BTCUSDT").unwrap().status,
            DepthStatus::Waiting
        );
        depth = update(false, Some(2));
        depth.bids[0].quantity = Decimal::ZERO;
        view.observe(&depth);
        let o = view.observation("ETHUSDT").unwrap();
        assert_eq!(o.status, DepthStatus::Incremental);
        assert_eq!(o.bids.len(), 2);
        assert_eq!(o.bids[1].quantity, Decimal::ZERO);
        let mut harness = egui_kittest::Harness::builder()
            .build_ui(|ui| view.show(ui, "ETHUSDT", false, depth.timestamp));
        harness.run();
    }
    #[test]
    fn invalidation_and_malformed_updates_clear_previous_depth() {
        let mut view = DepthView::new(&["ETHUSDT".into()]);
        view.observe(&update(true, Some(10)));
        view.observe(&update(false, Some(9)));
        assert_eq!(
            view.observation("ETHUSDT").unwrap().status,
            DepthStatus::Invalid
        );
        let mut depth = update(true, Some(11));
        view.observe(&depth);
        depth.bids.push(depth.bids[0]);
        view.observe(&depth);
        assert!(view.observation("ETHUSDT").unwrap().bids.is_empty());
        depth.bids.clear();
        depth.asks.clear();
        depth.sequence = None;
        view.observe(&depth);
        assert_eq!(
            view.observation("ETHUSDT").unwrap().status,
            DepthStatus::Invalidated
        );
        view.observe(&update(false, Some(12)));
        assert_eq!(
            view.observation("ETHUSDT").unwrap().status,
            DepthStatus::Incremental
        );
    }
}
