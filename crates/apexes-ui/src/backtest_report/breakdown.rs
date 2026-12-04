//! Bounded cached descriptive grouping of the selected retained fill rows.
//! No assumed instrument multiplier, asset class, position, or quote unit.
use super::TradeRow;
use apexes_core::{Side, Venue};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use std::collections::BTreeMap;

pub const BREAKDOWN_PAGE_SIZE: usize = 25;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupFee {
    /// Fee currency absent; do not sum even if recorded fees are zero.
    Unrecorded,
    /// Sum of signed fees in the exact recorded currency.
    Total(Decimal),
    /// Checked arithmetic failed for this group; other groups remain usable.
    Overflow,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FillGroup {
    pub venue: Venue,
    pub symbol: String,
    pub side: Side,
    pub fee_currency: Option<String>,
    pub fills: usize,
    pub first_utc: DateTime<Utc>,
    pub last_utc: DateTime<Utc>,
    pub fee: GroupFee,
}

// Stable explicit ordering; not a venue preference or economic ranking.
fn venue_rank(venue: Venue) -> u8 {
    match venue {
        Venue::Binance => 0,
        Venue::Coinbase => 1,
        Venue::EthereumMainnet => 2,
        Venue::Hkex => 3,
        Venue::Nasdaq => 4,
        Venue::Nyse => 5,
        Venue::Okx => 6,
        Venue::Sse => 7,
        Venue::Szse => 8,
    }
}

fn side_rank(side: Side) -> u8 {
    match side {
        Side::Buy => 0,
        Side::Sell => 1,
    }
}

impl FillGroup {
    fn new(row: &TradeRow) -> Self {
        Self {
            venue: row.venue,
            symbol: row.symbol.clone(),
            side: row.side,
            fee_currency: row.fee_currency.clone(),
            fills: 0,
            first_utc: row.filled_at,
            last_utc: row.filled_at,
            fee: if row.fee_currency.is_some() {
                GroupFee::Total(Decimal::ZERO)
            } else {
                GroupFee::Unrecorded
            },
        }
    }

    fn add(&mut self, row: &TradeRow) {
        self.fills += 1;
        self.first_utc = self.first_utc.min(row.filled_at);
        self.last_utc = self.last_utc.max(row.filled_at);
        if let GroupFee::Total(total) = self.fee {
            self.fee = total
                .checked_add(row.fee)
                .map_or(GroupFee::Overflow, GroupFee::Total);
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct FillBreakdown {
    groups: Vec<FillGroup>,
    fills: usize,
    unknown_fee_currency: usize,
    overflow_groups: usize,
}

impl FillBreakdown {
    /// The caller supplies the exact selected rows in retained order.
    /// Keys borrow their source strings until grouping finishes, so
    /// repeated keys do not allocate per fill. Each key is distinct by
    /// venue, symbol, side and optional recorded fee currency.
    pub(super) fn new<'a>(rows: impl Iterator<Item = &'a TradeRow>) -> Self {
        let mut groups = BTreeMap::new();
        let mut fills = 0;
        let mut unknown_fee_currency = 0;
        for row in rows {
            let key = (
                venue_rank(row.venue),
                row.symbol.as_str(),
                side_rank(row.side),
                row.fee_currency.as_deref(),
            );
            groups
                .entry(key)
                .or_insert_with(|| FillGroup::new(row))
                .add(row);
            fills += 1;
            unknown_fee_currency += usize::from(row.fee_currency.is_none());
        }
        let groups: Vec<_> = groups.into_values().collect();
        let overflow_groups = groups
            .iter()
            .filter(|g| g.fee == GroupFee::Overflow)
            .count();
        Self {
            groups,
            fills,
            unknown_fee_currency,
            overflow_groups,
        }
    }

    pub fn len(&self) -> usize {
        self.groups.len()
    }
    pub fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }
    pub fn fills(&self) -> usize {
        self.fills
    }
    pub fn unknown_fee_currency(&self) -> usize {
        self.unknown_fee_currency
    }
    pub fn overflow_groups(&self) -> usize {
        self.overflow_groups
    }
    pub fn last_page(&self) -> usize {
        last_page(self.len())
    }

    /// Direct bounded slice access, including empty and oversized pages.
    pub fn page(&self, page: usize) -> &[FillGroup] {
        page_slice(&self.groups, page)
    }
}

pub(super) fn last_page(len: usize) -> usize {
    len.saturating_sub(1) / BREAKDOWN_PAGE_SIZE
}

pub(super) fn page_slice<T>(rows: &[T], page: usize) -> &[T] {
    let offset = page.min(last_page(rows.len())) * BREAKDOWN_PAGE_SIZE;
    &rows[offset..(offset + BREAKDOWN_PAGE_SIZE).min(rows.len())]
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn row(
        venue: Venue,
        symbol: &str,
        side: Side,
        asset: Option<&str>,
        fee: Decimal,
        second: i64,
    ) -> TradeRow {
        TradeRow {
            filled_at: DateTime::from_timestamp(second, 0).unwrap(),
            symbol: symbol.into(),
            venue,
            side,
            price: dec!(100),
            quantity: dec!(1),
            fee,
            fee_currency: asset.map(str::to_owned),
        }
    }

    #[test]
    fn exact_keys_keep_venue_symbol_side_and_currency_separate() {
        let rows = [
            row(Venue::Binance, "BTC", Side::Buy, Some("USD"), dec!(3), 1),
            row(Venue::Binance, "BTC", Side::Buy, Some("USD"), dec!(-1), 2),
            row(Venue::Binance, "BTC", Side::Buy, Some("usd"), dec!(5), 2),
            row(Venue::Binance, "BTC", Side::Sell, Some("USD"), dec!(6), 3),
            row(Venue::Binance, "btc", Side::Buy, Some("USD"), dec!(7), 3),
            row(Venue::Okx, "BTC", Side::Buy, Some("USD"), dec!(8), 4),
            row(Venue::Binance, "BTC", Side::Buy, None, dec!(9), 4),
        ];
        let result = FillBreakdown::new(rows.iter());
        assert_eq!(result.len(), 6);
        assert_eq!(result.fills(), 7);
        assert_eq!(result.unknown_fee_currency(), 1);
        let groups = result.page(0);
        assert_eq!(groups[0].fee, GroupFee::Unrecorded);
        assert_eq!(groups[1].fee_currency.as_deref(), Some("USD"));
        assert_eq!(groups[1].fee, GroupFee::Total(dec!(2)));
        assert_eq!(groups[1].fills, 2);
        assert_eq!(groups[1].first_utc.timestamp(), 1);
        assert_eq!(groups[1].last_utc.timestamp(), 2);
        assert_eq!(groups[2].fee_currency.as_deref(), Some("usd"));
        assert_eq!(groups[3].side, Side::Sell);
        assert_eq!(groups[4].symbol, "btc");
        assert_eq!(groups[5].venue, Venue::Okx);
        assert_eq!(groups.iter().map(|g| g.fills).sum::<usize>(), rows.len());
    }

    #[test]
    fn overflow_is_sticky_and_never_spreads_to_other_groups() {
        let rows = [
            row(
                Venue::Binance,
                "BTC",
                Side::Buy,
                Some("USD"),
                Decimal::MAX,
                1,
            ),
            row(
                Venue::Binance,
                "BTC",
                Side::Buy,
                Some("USD"),
                Decimal::ONE,
                2,
            ),
            row(
                Venue::Binance,
                "BTC",
                Side::Buy,
                Some("USD"),
                -Decimal::ONE,
                3,
            ),
            row(Venue::Binance, "BTC", Side::Buy, Some("BNB"), dec!(-3), 3),
            row(Venue::Okx, "BTC", Side::Buy, Some("USD"), dec!(4), 4),
            row(Venue::Okx, "BTC", Side::Buy, None, Decimal::MAX, 4),
            row(Venue::Okx, "BTC", Side::Buy, None, Decimal::MAX, 5),
        ];
        let result = FillBreakdown::new(rows.iter());
        let groups = result.page(0);
        assert_eq!(result.overflow_groups(), 1);
        assert_eq!(result.fills(), 7);
        assert_eq!(result.unknown_fee_currency(), 2);
        assert_eq!(groups[0].fee, GroupFee::Total(dec!(-3)));
        assert_eq!(groups[1].fee, GroupFee::Overflow);
        assert_eq!(groups[1].fills, 3);
        assert_eq!(groups[2].fee, GroupFee::Unrecorded);
        assert_eq!(groups[3].fee, GroupFee::Total(dec!(4)));
    }

    #[test]
    fn duplicate_timestamps_and_out_of_order_inputs_preserve_exact_bounds() {
        let rows = [
            row(Venue::Sse, "600000", Side::Buy, Some("CNY"), dec!(1), 9),
            row(Venue::Sse, "600000", Side::Buy, Some("CNY"), dec!(1), 1),
            row(Venue::Sse, "600000", Side::Buy, Some("CNY"), dec!(1), 1),
        ];
        let grouped = FillBreakdown::new(rows.iter());
        let group = &grouped.page(0)[0];
        assert_eq!(group.fills, 3);
        assert_eq!(group.first_utc.timestamp(), 1);
        assert_eq!(group.last_utc.timestamp(), 9);
        assert_eq!(group.fee, GroupFee::Total(dec!(3)));
    }

    #[test]
    fn group_and_fee_page_boundaries_are_exact_and_clamped() {
        for count in [0, 1, 24, 25, 26, 50, 51, 100_000] {
            let rows: Vec<_> = (0..count)
                .map(|index| {
                    row(
                        Venue::Binance,
                        &format!("SYM{index:06}"),
                        Side::Buy,
                        Some("USD"),
                        dec!(1),
                        1,
                    )
                })
                .collect();
            let grouped = FillBreakdown::new(rows.iter());
            assert_eq!(grouped.len(), count);
            assert_eq!(grouped.is_empty(), count == 0);
            assert_eq!(grouped.page(usize::MAX), grouped.page(grouped.last_page()));
            let mut index = 0;
            for page in 0..=grouped.last_page() {
                let slice = grouped.page(page);
                assert!(slice.len() <= BREAKDOWN_PAGE_SIZE);
                for group in slice {
                    assert_eq!(group.symbol, format!("SYM{index:06}"));
                    index += 1;
                }
            }
            assert_eq!(index, count);
        }
    }

    #[test]
    fn empty_group_is_not_a_zero_fee_observation() {
        let result = FillBreakdown::new(std::iter::empty());
        assert!(result.page(0).is_empty());
        assert_eq!(result.last_page(), 0);
        assert_eq!(result.fills(), 0);
        assert_eq!(result.unknown_fee_currency(), 0);
        assert_eq!(result.overflow_groups(), 0);
    }
}
