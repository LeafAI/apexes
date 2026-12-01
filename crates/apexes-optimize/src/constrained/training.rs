use apexes_backtest::InMemoryMarketDataSource;
use apexes_core::MarketEvent;
use serde::{Deserialize, Serialize};

/// Exclusive cutoff at the earliest holdout observation. A bar crossing
/// either boundary is refused; it cannot be assigned by its open timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrainingWindow {
    pub start_ms: i64,
    pub end_ms: i64,
}

impl TrainingWindow {
    pub(super) fn contains(self, timestamp_ms: i64) -> bool {
        timestamp_ms >= self.start_ms && timestamp_ms < self.end_ms
    }

    /// Decode exact retained training bytes, never filter a mixed dataset
    /// silently. Equal-time observation order is kept as supplied.
    pub fn decode(self, bytes: &[u8]) -> Result<Vec<MarketEvent>, String> {
        if self.start_ms >= self.end_ms {
            return Err("invalid training window".into());
        }
        let events: Vec<MarketEvent> =
            serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
        if events.is_empty() {
            return Err("empty training dataset".into());
        }
        for event in &events {
            let at = match event {
                MarketEvent::Tick(t) => t.timestamp,
                MarketEvent::Depth(d) => d.timestamp,
                MarketEvent::Trade(t) => t.timestamp,
                MarketEvent::MarkPrice(m) => m.timestamp,
                MarketEvent::Bar(b) => {
                    if !self.contains(b.open_time.timestamp_millis()) {
                        return Err("bar crosses training start".into());
                    }
                    b.close_time
                }
            };
            if !self.contains(at.timestamp_millis()) {
                return Err("observation outside training window".into());
            }
        }
        InMemoryMarketDataSource::from_observation_ordered(events.clone())
            .map_err(|e| e.to_string())?;
        Ok(events)
    }
}
