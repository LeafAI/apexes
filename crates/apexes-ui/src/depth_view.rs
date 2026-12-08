//! Read-only bounded depth observation display. Incremental observations
//! are never silently represented as a complete reconstructed book.
use crate::feed_health::StreamHealth;
use apexes_core::{DepthUpdate, PriceLevel, Venue};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use std::collections::{BTreeMap, BTreeSet};
const MAX_INPUT_LEVELS: usize = 20_000;
const DISPLAY_LEVELS: usize = 20;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DepthStatus {
    Waiting,
    Invalidated,
    Invalid,
    CrossedSnapshot,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DepthSide {
    Bid,
    Ask,
}

/// A bounded visual projection of one observed level. `relative_size` is
/// normalized against the largest positive quantity in the current
/// observation; it is not a quote-notional or cumulative-depth estimate.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DepthLevelBar {
    pub side: DepthSide,
    pub price: Decimal,
    pub quantity: Decimal,
    pub relative_size: f32,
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

    /// Return the displayed bid/ask levels with a shared, per-observation
    /// quantity scale. Incremental zero-quantity rows remain visible as
    /// removals, but never contribute to the scale.
    pub fn bars(&self, symbol: &str) -> Vec<DepthLevelBar> {
        let Some(observation) = self.observation(symbol) else {
            return Vec::new();
        };
        let largest = observation
            .bids
            .iter()
            .chain(&observation.asks)
            .map(|level| level.quantity)
            .filter(|quantity| *quantity > Decimal::ZERO)
            .max()
            .unwrap_or(Decimal::ONE);
        observation
            .bids
            .iter()
            .map(|level| (DepthSide::Bid, level))
            .chain(observation.asks.iter().map(|level| (DepthSide::Ask, level)))
            .map(|(side, level)| DepthLevelBar {
                side,
                price: level.price,
                quantity: level.quantity,
                relative_size: level
                    .quantity
                    .checked_div(largest)
                    .and_then(|value| value.to_f32())
                    .unwrap_or(0.0)
                    .clamp(0.0, 1.0),
            })
            .collect()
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
            || (!update.is_snapshot
                && update.source_range.is_some_and(|range| {
                    previous.sequence.is_some_and(|sequence| {
                        range
                            .previous_final
                            .is_some_and(|previous_final| previous_final != sequence)
                    })
                }))
        {
            *previous = Observation::empty(DepthStatus::Invalid);
            return;
        }
        // A crossed snapshot is not a coherent two-sided observation. Keep it
        // distinct from malformed individual levels so the operator can tell
        // why the display was withheld. Incremental updates are deliberately
        // exempt: they are partial observations and must not be mistaken for
        // a synchronized book.
        if update.is_snapshot
            && update
                .bids
                .iter()
                .any(|bid| update.asks.iter().any(|ask| bid.price >= ask.price))
        {
            *previous = Observation::empty(DepthStatus::CrossedSnapshot);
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
    pub fn show(
        &self,
        ui: &mut egui::Ui,
        symbol: &str,
        connected: bool,
        now: DateTime<Utc>,
        feed_health: &StreamHealth,
    ) {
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
            DepthStatus::CrossedSnapshot => {
                ui.label("Crossed snapshot refused — best bid must be below best ask");
            }
            DepthStatus::Snapshot | DepthStatus::Incremental => {
                ui.label(if o.status == DepthStatus::Snapshot {
                    "Observed snapshot (display subset)"
                } else {
                    "Incremental observation — not a complete order book"
                });
                if !o.current(connected, now) || !feed_health.is_fresh() {
                    ui.label(format!(
                        "Last known / stale or disconnected depth — {}",
                        feed_health.label()
                    ));
                }
                ui.label(format!(
                    "Sequence: {} • observed levels: {} • timestamp: {}",
                    o.sequence
                        .map_or_else(|| "unknown".into(), |s| s.to_string()),
                    o.observed_levels,
                    o.timestamp
                        .map_or_else(|| "unknown".into(), |t| t.to_string())
                ));
                let bars = self.bars(symbol);
                let bids: Vec<_> = bars
                    .iter()
                    .filter(|bar| bar.side == DepthSide::Bid)
                    .collect();
                let asks: Vec<_> = bars
                    .iter()
                    .filter(|bar| bar.side == DepthSide::Ask)
                    .collect();
                let palette = crate::theme::palette_of(ui.ctx());
                ui.columns(2, |columns| {
                    for (column, heading, levels, fill) in [
                        (0, "Bids", bids, palette.good),
                        (1, "Asks", asks, palette.danger),
                    ] {
                        columns[column].strong(heading);
                        for level in levels {
                            let quantity = if level.quantity.is_zero() {
                                "remove".to_owned()
                            } else {
                                level.quantity.to_string()
                            };
                            let label = format!("{}  {quantity}", level.price);
                            let width = columns[column].available_width().max(1.0);
                            columns[column].add_sized(
                                [width, 19.0],
                                egui::ProgressBar::new(level.relative_size)
                                    .fill(fill)
                                    .text(label),
                            );
                        }
                    }
                });
                ui.label("Bars compare observed native quantities within this update; they are not cumulative liquidity. At most 20 levels per side. Zero incremental quantity denotes removal, not available liquidity.");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::feed_health::{Freshness, StreamHealth};
    use rust_decimal_macros::dec;
    fn health(freshness: Freshness) -> StreamHealth {
        StreamHealth {
            freshness,
            age: None,
            exchange_timestamp: None,
        }
    }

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
        let mut harness = egui_kittest::Harness::builder().build_ui(|ui| {
            view.show(
                ui,
                "ETHUSDT",
                false,
                depth.timestamp,
                &health(Freshness::Disconnected),
            )
        });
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

    #[test]
    fn depth_bars_share_one_scale_and_keep_incremental_removals_visible() {
        let mut view = DepthView::new(&["ETHUSDT".into()]);
        let mut snapshot = update(true, Some(1));
        snapshot.bids[0].quantity = dec!(2);
        snapshot.bids[1].quantity = dec!(4);
        snapshot.asks[0].quantity = dec!(8);
        snapshot.asks[1].quantity = dec!(0);
        view.observe(&snapshot);

        let bars = view.bars("ETHUSDT");
        assert_eq!(bars.len(), 3, "zero snapshot quantities are not liquidity");
        let bid_99 = bars.iter().find(|bar| bar.price == dec!(99)).unwrap();
        let bid_100 = bars.iter().find(|bar| bar.price == dec!(100)).unwrap();
        let ask_102 = bars.iter().find(|bar| bar.price == dec!(102)).unwrap();
        assert_eq!(bid_99.side, DepthSide::Bid);
        assert_eq!(bid_99.relative_size, 0.25);
        assert_eq!(bid_100.relative_size, 0.5);
        assert_eq!(ask_102.side, DepthSide::Ask);
        assert_eq!(ask_102.relative_size, 1.0);

        let mut delta = update(false, Some(2));
        delta.bids[0].quantity = Decimal::ZERO;
        delta.bids[1].quantity = dec!(4);
        delta.asks[0].quantity = dec!(8);
        delta.asks[1].quantity = Decimal::ZERO;
        view.observe(&delta);
        let bars = view.bars("ETHUSDT");
        assert_eq!(bars.len(), 4);
        let removed_bid = bars.iter().find(|bar| bar.price == dec!(99)).unwrap();
        let removed_ask = bars.iter().find(|bar| bar.price == dec!(101)).unwrap();
        let active_ask = bars.iter().find(|bar| bar.price == dec!(102)).unwrap();
        assert_eq!(removed_bid.relative_size, 0.0);
        assert_eq!(removed_bid.quantity, Decimal::ZERO);
        assert_eq!(removed_ask.relative_size, 0.0);
        assert_eq!(active_ask.relative_size, 1.0);
    }

    #[test]
    fn depth_freshness_requires_connected_non_future_observations_within_five_seconds() {
        let now = Utc::now();
        let observation = Observation {
            status: DepthStatus::Snapshot,
            sequence: Some(1),
            timestamp: Some(now),
            bids: Vec::new(),
            asks: Vec::new(),
            observed_levels: 0,
        };
        assert!(observation.current(true, now));
        assert!(observation.current(true, now + chrono::Duration::seconds(5)));
        assert!(!observation.current(true, now + chrono::Duration::milliseconds(5_001)));
        assert!(!observation.current(false, now));
        assert!(!observation.current(true, now - chrono::Duration::milliseconds(1)));
        assert!(!Observation::empty(DepthStatus::Waiting).current(true, now));
    }

    #[test]
    fn depth_ladder_sorts_best_first_and_caps_each_side_independently() {
        let mut view = DepthView::new(&["ETHUSDT".into()]);
        let mut snapshot = update(true, Some(1));
        snapshot.bids = (1..=30)
            .rev()
            .map(|price| PriceLevel {
                price: Decimal::from(price),
                quantity: Decimal::from(price),
            })
            .collect();
        snapshot.asks = (31..=60)
            .rev()
            .map(|price| PriceLevel {
                price: Decimal::from(price),
                quantity: Decimal::from(price),
            })
            .collect();
        view.observe(&snapshot);
        let bars = view.bars("ETHUSDT");
        let bids: Vec<_> = bars
            .iter()
            .filter(|bar| bar.side == DepthSide::Bid)
            .collect();
        let asks: Vec<_> = bars
            .iter()
            .filter(|bar| bar.side == DepthSide::Ask)
            .collect();
        assert_eq!(bids.len(), DISPLAY_LEVELS);
        assert_eq!(asks.len(), DISPLAY_LEVELS);
        assert_eq!(bids.first().unwrap().price, dec!(30));
        assert_eq!(bids.last().unwrap().price, dec!(11));
        assert_eq!(asks.first().unwrap().price, dec!(31));
        assert_eq!(asks.last().unwrap().price, dec!(50));
        assert!(
            bars.iter()
                .all(|bar| (0.0..=1.0).contains(&bar.relative_size))
        );
    }

    #[test]
    fn crossed_snapshots_are_refused_without_rejecting_partial_incremental_observations() {
        let mut view = DepthView::new(&["ETHUSDT".into()]);
        let mut crossed = update(true, Some(1));
        crossed.bids[0].price = dec!(102);
        crossed.asks[0].price = dec!(101);
        crossed.asks[1].price = dec!(103);
        view.observe(&crossed);
        let observation = view.observation("ETHUSDT").unwrap();
        assert_eq!(observation.status, DepthStatus::CrossedSnapshot);
        assert!(observation.bids.is_empty());
        assert!(observation.asks.is_empty());
        assert!(view.bars("ETHUSDT").is_empty());

        // An incremental update is only a set of changed levels, not a complete
        // book. Even if its observed bid/ask prices overlap, do not infer that
        // the underlying book is crossed from this partial sample.
        let mut delta = update(false, Some(2));
        delta.bids[0].price = dec!(102);
        delta.asks[0].price = dec!(101);
        delta.asks[1].price = dec!(103);
        view.observe(&delta);
        assert_eq!(
            view.observation("ETHUSDT").unwrap().status,
            DepthStatus::Incremental
        );
        assert_eq!(view.bars("ETHUSDT").len(), 4);
    }

    #[test]
    fn source_range_must_continue_the_previous_observed_sequence() {
        let mut view = DepthView::new(&["ETHUSDT".into()]);
        view.observe(&update(true, Some(10)));
        let mut gap = update(false, Some(12));
        gap.source_range = Some(apexes_core::DepthSourceRange {
            first: 11,
            last: 12,
            previous_final: Some(9),
        });
        view.observe(&gap);
        let observation = view.observation("ETHUSDT").unwrap();
        assert_eq!(observation.status, DepthStatus::Invalid);
        assert!(observation.bids.is_empty());
        assert!(observation.asks.is_empty());
    }

    #[test]
    fn invalid_or_unconfigured_depth_has_no_visual_bars() {
        let mut view = DepthView::new(&["ETHUSDT".into()]);
        assert!(view.bars("UNKNOWN").is_empty());
        assert!(view.bars("ETHUSDT").is_empty());
        view.observe(&update(true, Some(1)));
        assert!(!view.bars("ETHUSDT").is_empty());
        view.observe(&update(false, Some(1)));
        assert!(view.bars("ETHUSDT").is_empty());
    }

    #[test]
    fn depth_ladder_renders_in_both_themes_and_after_invalidation() {
        let mut view = DepthView::new(&["ETHUSDT".into()]);
        view.observe(&update(true, Some(1)));
        for theme in [egui::Theme::Dark, egui::Theme::Light] {
            let mut harness = egui_kittest::Harness::builder()
                .with_theme(theme)
                .build_ui(|ui| {
                    view.show(ui, "ETHUSDT", true, Utc::now(), &health(Freshness::Fresh))
                });
            harness.run();
        }
        let invalidation = DepthUpdate {
            bids: Vec::new(),
            asks: Vec::new(),
            sequence: None,
            source_range: None,
            is_snapshot: true,
            timestamp: Utc::now(),
            ..update(true, Some(2))
        };
        view.observe(&invalidation);
        let mut harness = egui_kittest::Harness::builder().build_ui(|ui| {
            view.show(
                ui,
                "ETHUSDT",
                false,
                Utc::now(),
                &health(Freshness::Disconnected),
            )
        });
        harness.run();
    }
}
