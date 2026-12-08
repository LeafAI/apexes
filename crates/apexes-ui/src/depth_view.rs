//! Bounded synchronized depth projection. A provider snapshot anchors the
//! local book; only source-contiguous deltas may update it.
use crate::feed_health::StreamHealth;
use apexes_core::{DepthUpdate, PriceLevel, Venue};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use std::collections::{BTreeMap, BTreeSet};
const MAX_INPUT_LEVELS: usize = 20_000;
const MAX_BOOK_LEVELS_PER_SIDE: usize = 20_000;
const DISPLAY_LEVELS: usize = 20;
const REMOVAL_LEVELS: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DepthStatus {
    Waiting,
    Invalidated,
    Invalid,
    CrossedSnapshot,
    Snapshot,
    Synchronized,
}
#[derive(Debug, Clone)]
pub struct Observation {
    pub status: DepthStatus,
    pub sequence: Option<u64>,
    pub timestamp: Option<DateTime<Utc>>,
    pub bids: Vec<PriceLevel>,
    pub asks: Vec<PriceLevel>,
    pub observed_levels: usize,
    pub update_levels: usize,
    pub removed_bids: Vec<PriceLevel>,
    pub removed_asks: Vec<PriceLevel>,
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
            update_levels: 0,
            removed_bids: Vec::new(),
            removed_asks: Vec::new(),
        }
    }
    pub fn current(&self, connected: bool, now: DateTime<Utc>) -> bool {
        connected
            && self
                .timestamp
                .is_some_and(|t| t <= now && now - t <= chrono::Duration::seconds(5))
    }
}

#[derive(Debug, Clone, Default)]
struct DepthBook {
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
    sequence: Option<u64>,
    timestamp: Option<DateTime<Utc>>,
}

pub struct DepthView {
    observations: BTreeMap<String, Observation>,
    books: BTreeMap<String, DepthBook>,
}
impl DepthView {
    pub fn new(symbols: &[String]) -> Self {
        Self {
            observations: symbols
                .iter()
                .map(|s| (s.clone(), Observation::empty(DepthStatus::Waiting)))
                .collect(),
            books: symbols
                .iter()
                .cloned()
                .map(|s| (s, DepthBook::default()))
                .collect(),
        }
    }
    pub fn observation(&self, symbol: &str) -> Option<&Observation> {
        self.observations.get(symbol)
    }

    /// Return active displayed bid/ask levels with a shared, per-book
    /// quantity scale. Removed levels are retained separately on the
    /// observation and never contribute to available-liquidity bars.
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
    /// Apply one provider-qualified depth event to a bounded local projection.
    /// A snapshot is the only event that can establish a book. Subsequent
    /// deltas must advance the sequence and bridge the previous update ID; a
    /// gap, malformed event, or crossed result clears the projection.
    pub fn observe(&mut self, update: &DepthUpdate) -> bool {
        if update.venue != Venue::Binance {
            return false;
        }
        let Some(observation) = self.observations.get_mut(&update.symbol) else {
            return false;
        };
        let Some(book) = self.books.get_mut(&update.symbol) else {
            return false;
        };
        if update.is_invalidation() {
            *book = DepthBook::default();
            *observation = Observation::empty(DepthStatus::Invalidated);
            return false;
        }

        let count = update.bids.len().saturating_add(update.asks.len());
        let valid_side = |levels: &[PriceLevel], snapshot: bool| {
            let mut prices = BTreeSet::new();
            levels.iter().all(|level| {
                level.price > Decimal::ZERO
                    && level.quantity >= Decimal::ZERO
                    && (!snapshot || level.quantity > Decimal::ZERO)
                    && prices.insert(level.price)
            })
        };
        let source_link_valid = if update.is_snapshot {
            update.sequence.is_some() && update.source_range.is_none()
        } else {
            match (book.sequence, update.sequence, update.source_range) {
                (Some(previous), Some(next), Some(range))
                    if next > previous && update.validate_source_range().is_ok() =>
                {
                    if let Some(previous_final) = range.previous_final {
                        previous_final == previous
                    } else {
                        previous.checked_add(1).is_some_and(|required| {
                            range.first <= required && required <= range.last
                        })
                    }
                }
                _ => false,
            }
        };
        let malformed = count > MAX_INPUT_LEVELS
            || update.validate_source_range().is_err()
            || !valid_side(&update.bids, update.is_snapshot)
            || !valid_side(&update.asks, update.is_snapshot)
            || !source_link_valid
            || book
                .timestamp
                .is_some_and(|previous| update.timestamp < previous);
        if malformed {
            *book = DepthBook::default();
            *observation = Observation::empty(DepthStatus::Invalid);
            return false;
        }

        if update.is_snapshot {
            book.bids.clear();
            book.asks.clear();
        }
        let mut removed_bids = Vec::new();
        let mut removed_asks = Vec::new();
        for (side, levels, removals) in [
            (&mut book.bids, &update.bids, &mut removed_bids),
            (&mut book.asks, &update.asks, &mut removed_asks),
        ] {
            for level in levels {
                if level.quantity.is_zero() {
                    side.remove(&level.price);
                    removals.push(*level);
                } else {
                    side.insert(level.price, level.quantity);
                }
            }
        }
        let best_bid = book.bids.last_key_value().map(|(price, _)| *price);
        let best_ask = book.asks.first_key_value().map(|(price, _)| *price);
        if book.bids.len() > MAX_BOOK_LEVELS_PER_SIDE
            || book.asks.len() > MAX_BOOK_LEVELS_PER_SIDE
            || best_bid.zip(best_ask).is_none_or(|(bid, ask)| bid >= ask)
        {
            *book = DepthBook::default();
            *observation = Observation::empty(if update.is_snapshot {
                DepthStatus::CrossedSnapshot
            } else {
                DepthStatus::Invalid
            });
            return false;
        }

        book.sequence = update.sequence;
        book.timestamp = Some(update.timestamp);
        let select = |levels: &BTreeMap<Decimal, Decimal>, bids: bool| {
            let iter: Box<dyn Iterator<Item = (&Decimal, &Decimal)> + '_> = if bids {
                Box::new(levels.iter().rev())
            } else {
                Box::new(levels.iter())
            };
            iter.take(DISPLAY_LEVELS)
                .map(|(price, quantity)| PriceLevel {
                    price: *price,
                    quantity: *quantity,
                })
                .collect::<Vec<_>>()
        };
        let sort_removals = |levels: &mut Vec<PriceLevel>, bids: bool| {
            levels.sort_unstable_by(|a, b| {
                if bids {
                    b.price.cmp(&a.price)
                } else {
                    a.price.cmp(&b.price)
                }
            });
            levels.truncate(REMOVAL_LEVELS);
        };
        sort_removals(&mut removed_bids, true);
        sort_removals(&mut removed_asks, false);
        *observation = Observation {
            status: if update.is_snapshot {
                DepthStatus::Snapshot
            } else {
                DepthStatus::Synchronized
            },
            sequence: book.sequence,
            timestamp: book.timestamp,
            bids: select(&book.bids, true),
            asks: select(&book.asks, false),
            observed_levels: book.bids.len() + book.asks.len(),
            update_levels: count,
            removed_bids,
            removed_asks,
        };
        true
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
            DepthStatus::Snapshot | DepthStatus::Synchronized => {
                ui.label(if o.status == DepthStatus::Snapshot {
                    "Synchronized provider snapshot (bounded depth)"
                } else {
                    "Synchronized local book (snapshot + source-contiguous updates)"
                });
                if !o.current(connected, now) || !feed_health.is_fresh() {
                    ui.label(format!(
                        "Last known / stale or disconnected depth — {}",
                        feed_health.label()
                    ));
                }
                ui.label(format!(
                    "Sequence: {} • book levels: {} • update levels: {} • timestamp: {}",
                    o.sequence
                        .map_or_else(|| "unknown".into(), |s| s.to_string()),
                    o.observed_levels,
                    o.update_levels,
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
                if !o.removed_bids.is_empty() || !o.removed_asks.is_empty() {
                    let removals = o
                        .removed_bids
                        .iter()
                        .chain(&o.removed_asks)
                        .map(|level| level.price.to_string())
                        .collect::<Vec<_>>()
                        .join(", ");
                    ui.label(format!("Recent zero-quantity removals: {removals}"));
                }
                ui.label("Bounded local projection from a provider snapshot and source-contiguous updates; the exchange snapshot is depth-limited, not the complete exchange book. At most 20 levels per side are displayed. Bars compare native quantities, not cumulative liquidity.");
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
            source: None,
            asset_class: None,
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
            source_range: if snapshot {
                None
            } else {
                sequence.and_then(|last| last.checked_sub(1)).map(|first| {
                    apexes_core::DepthSourceRange {
                        first,
                        last: sequence.unwrap(),
                        previous_final: None,
                    }
                })
            },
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
        assert_eq!(o.status, DepthStatus::Synchronized);
        assert_eq!(o.bids.len(), DISPLAY_LEVELS);
        assert_eq!(o.bids[0].price, dec!(100));
        assert_eq!(o.bids[1].price, dec!(98));
        assert_eq!(o.observed_levels, 101);
        assert_eq!(o.update_levels, 4);
        assert_eq!(
            o.removed_bids,
            vec![PriceLevel {
                price: dec!(99),
                quantity: Decimal::ZERO
            }]
        );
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
            DepthStatus::Invalid
        );
    }

    #[test]
    fn depth_bars_share_one_scale_and_keep_incremental_removals_visible() {
        let mut view = DepthView::new(&["ETHUSDT".into()]);
        let mut snapshot = update(true, Some(1));
        snapshot.bids[0].quantity = dec!(2);
        snapshot.bids[1].quantity = dec!(4);
        snapshot.asks[0].quantity = dec!(8);
        snapshot.asks[1].quantity = dec!(2);
        view.observe(&snapshot);

        let bars = view.bars("ETHUSDT");
        assert_eq!(bars.len(), 4, "snapshot levels seed the synchronized book");
        let bid_99 = bars.iter().find(|bar| bar.price == dec!(99)).unwrap();
        let bid_100 = bars.iter().find(|bar| bar.price == dec!(100)).unwrap();
        let ask_102 = bars.iter().find(|bar| bar.price == dec!(102)).unwrap();
        let ask_101 = bars.iter().find(|bar| bar.price == dec!(101)).unwrap();
        assert_eq!(bid_99.side, DepthSide::Bid);
        assert_eq!(bid_99.relative_size, 0.25);
        assert_eq!(bid_100.relative_size, 0.5);
        assert_eq!(ask_102.side, DepthSide::Ask);
        assert_eq!(ask_102.relative_size, 1.0);
        assert_eq!(ask_101.relative_size, 0.25);

        let mut delta = update(false, Some(2));
        delta.bids[0].quantity = Decimal::ZERO;
        delta.bids[1].quantity = dec!(4);
        delta.asks[0].quantity = dec!(8);
        delta.asks[1].quantity = Decimal::ZERO;
        assert!(view.observe(&delta));
        let bars = view.bars("ETHUSDT");
        assert_eq!(bars.len(), 2);
        assert_eq!(bars[0].price, dec!(100));
        assert_eq!(bars[1].price, dec!(102));
        let observation = view.observation("ETHUSDT").unwrap();
        assert_eq!(
            observation.removed_bids,
            vec![PriceLevel {
                price: dec!(99),
                quantity: Decimal::ZERO
            }]
        );
        assert_eq!(
            observation.removed_asks,
            vec![PriceLevel {
                price: dec!(101),
                quantity: Decimal::ZERO
            }]
        );
        assert_eq!(bars[1].relative_size, 1.0);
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
            update_levels: 0,
            removed_bids: Vec::new(),
            removed_asks: Vec::new(),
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
        assert!(!view.observe(&delta));
        assert_eq!(
            view.observation("ETHUSDT").unwrap().status,
            DepthStatus::Invalid
        );
        assert!(view.bars("ETHUSDT").is_empty());
    }

    #[test]
    fn source_range_must_continue_the_previous_observed_sequence() {
        let mut view = DepthView::new(&["ETHUSDT".into()]);
        view.observe(&update(true, Some(10)));
        let mut gap = update(false, Some(12));
        gap.source_range = Some(apexes_core::DepthSourceRange {
            first: 12,
            last: 12,
            previous_final: None,
        });
        view.observe(&gap);
        let observation = view.observation("ETHUSDT").unwrap();
        assert_eq!(observation.status, DepthStatus::Invalid);
        assert!(observation.bids.is_empty());
        assert!(observation.asks.is_empty());
    }

    #[test]
    fn zero_quantity_snapshot_level_is_refused_and_requires_recovery_snapshot() {
        let mut view = DepthView::new(&["ETHUSDT".into()]);
        let mut malformed = update(true, Some(1));
        malformed.bids[0].quantity = Decimal::ZERO;
        assert!(!view.observe(&malformed));
        assert_eq!(
            view.observation("ETHUSDT").unwrap().status,
            DepthStatus::Invalid
        );
        assert!(view.bars("ETHUSDT").is_empty());

        assert!(view.observe(&update(true, Some(2))));
        assert_eq!(
            view.observation("ETHUSDT").unwrap().status,
            DepthStatus::Snapshot
        );
    }

    #[test]
    fn backwards_delta_timestamp_invalidates_the_book() {
        let mut view = DepthView::new(&["ETHUSDT".into()]);
        let snapshot = update(true, Some(10));
        assert!(view.observe(&snapshot));
        let mut older = update(false, Some(11));
        older.timestamp = snapshot.timestamp - chrono::Duration::milliseconds(1);
        assert!(!view.observe(&older));
        assert_eq!(
            view.observation("ETHUSDT").unwrap().status,
            DepthStatus::Invalid
        );
        assert!(view.bars("ETHUSDT").is_empty());
    }

    #[test]
    fn per_side_book_capacity_overflow_invalidates_without_truncating() {
        let mut view = DepthView::new(&["ETHUSDT".into()]);
        let mut snapshot = update(true, Some(1));
        snapshot.bids = vec![PriceLevel {
            price: dec!(0.5),
            quantity: dec!(1),
        }];
        snapshot.asks = vec![PriceLevel {
            price: dec!(20002),
            quantity: dec!(1),
        }];
        assert!(view.observe(&snapshot));

        let mut delta = update(false, Some(2));
        delta.bids = (1..=MAX_BOOK_LEVELS_PER_SIDE)
            .map(|price| PriceLevel {
                price: Decimal::from(price),
                quantity: Decimal::ONE,
            })
            .collect();
        delta.asks.clear();
        assert!(!view.observe(&delta));
        let observation = view.observation("ETHUSDT").unwrap();
        assert_eq!(observation.status, DepthStatus::Invalid);
        assert!(observation.bids.is_empty());
        assert!(observation.asks.is_empty());
        assert!(view.bars("ETHUSDT").is_empty());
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
