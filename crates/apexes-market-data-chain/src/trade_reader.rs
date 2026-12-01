//! Explicit single-source historical trade projection of a verified DEX prefix.
use crate::{FinalizedV3EventBatch, read_finalized_dex_prefix};
use apexes_core::MarketEvent;
use apexes_storage::FinalizedDexStore;
use chrono::{DateTime, NaiveDate, Utc};
use std::ops::Range;

/// A bounded, read-only adapter for historical block-time trade consumers.
/// Never scans the legacy fixed-point trades table or merges pool identities.
pub struct FinalizedDexTradeReader {
    store: FinalizedDexStore,
    source_id: String,
    batch_count: u16,
}

impl FinalizedDexTradeReader {
    /// Caller supplies the exact archive source identity and known prefix size.
    pub fn new(store: FinalizedDexStore, source_id: String, batch_count: u16) -> Self {
        Self {
            store,
            source_id,
            batch_count,
        }
    }

    /// UTC days, inclusive start and exclusive end, matching StorageReader.
    pub async fn read_batch(&self, days: Range<NaiveDate>) -> Result<Vec<MarketEvent>, String> {
        let midnight = |day: NaiveDate| {
            day.and_hms_opt(0, 0, 0)
                .map(|time| time.and_utc())
                .ok_or("invalid DEX day boundary")
        };
        self.read_range(midnight(days.start)?..midnight(days.end)?)
            .await
    }

    /// Return all trades of this explicit verified prefix in a covered
    /// half-open block-timestamp interval. No partial answer or interpolation.
    pub async fn read_range(
        &self,
        range: Range<DateTime<Utc>>,
    ) -> Result<Vec<MarketEvent>, String> {
        if range.start >= range.end {
            return Err("invalid DEX trade range".into());
        }
        let batches =
            read_finalized_dex_prefix(&self.store, &self.source_id, self.batch_count).await?;
        project_trades(batches, range)
    }
}

// Only called on validated prefixes. The initial anchor's own logs are not
// present, so its time must precede the requested start strictly. Require a
// header at/after the exclusive end, even when all selected blocks are empty.
fn project_trades(
    batches: Vec<FinalizedV3EventBatch>,
    range: Range<DateTime<Utc>>,
) -> Result<Vec<MarketEvent>, String> {
    let first = batches.first().ok_or("empty DEX trade prefix")?;
    let mut previous = first.anchor.timestamp;
    if previous >= range.start || range.start >= range.end {
        return Err("DEX trade range lacks start coverage".into());
    }
    for header in batches.iter().flat_map(|batch| &batch.headers) {
        if header.timestamp <= previous {
            return Err("DEX block timestamps not strictly increasing".into());
        }
        previous = header.timestamp;
    }
    if previous < range.end {
        return Err("DEX trade range lacks end coverage".into());
    }
    let mut events = Vec::new();
    for event in batches.into_iter().flat_map(|batch| batch.events) {
        let MarketEvent::Trade(trade) = &event else {
            return Err("invalid DEX trade event".into());
        };
        if range.contains(&trade.timestamp) {
            events.push((trade.timestamp, event));
        }
    }
    // Stable ordering retains the archive's transaction/log tie order.
    events.sort_by_key(|(timestamp, _)| *timestamp);
    Ok(events.into_iter().map(|(_, event)| event).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{ChainBlockHeader, Side, TradeEvent, Venue};
    use chrono::Duration;
    use rust_decimal_macros::dec;

    fn timestamp(seconds: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(seconds, 0).unwrap()
    }
    fn header(number: u64, seconds: i64) -> ChainBlockHeader {
        ChainBlockHeader {
            block_number: number,
            block_hash: format!("0x{number:064x}"),
            parent_hash: format!("0x{:064x}", number - 1),
            timestamp: timestamp(seconds),
        }
    }
    fn trade(id: &str, time: i64) -> MarketEvent {
        MarketEvent::Trade(TradeEvent {
            symbol: "WETH-USDC".into(),
            venue: Venue::EthereumMainnet,
            price: dec!(1641.782773724086),
            quantity: dec!(0.002949523577358361),
            side: Some(Side::Buy),
            trade_id: Some(id.into()),
            timestamp: timestamp(time),
        })
    }
    fn batch() -> FinalizedV3EventBatch {
        let last = header(4, 1036);
        FinalizedV3EventBatch {
            anchor: header(1, 1000),
            finalized_tip: last.clone(),
            headers: vec![header(2, 1012), header(3, 1024), last],
            events: vec![trade("a", 1012), trade("b", 1012), trade("c", 1036)],
        }
    }
    #[test]
    fn exact_half_open_range_retains_precision_and_ties() {
        let expected = batch().events[..2].to_vec();
        assert_eq!(
            project_trades(vec![batch()], timestamp(1012)..timestamp(1036)).unwrap(),
            expected
        );
        assert!(
            project_trades(vec![batch()], timestamp(1024)..timestamp(1036))
                .unwrap()
                .is_empty()
        );
    }
    #[test]
    fn refuses_uncovered_or_invalid_ranges() {
        for range in [
            timestamp(1000)..timestamp(1036),
            timestamp(1012)..timestamp(1036) + Duration::seconds(1),
            timestamp(1036)..timestamp(1036),
        ] {
            assert!(project_trades(vec![batch()], range).is_err());
        }
        let mut b = batch();
        b.headers[1].timestamp = b.headers[0].timestamp;
        assert!(project_trades(vec![b], timestamp(1012)..timestamp(1036)).is_err());
    }
}
