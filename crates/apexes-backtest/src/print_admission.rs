//! Bounded local print admission for simulated matching. This is not
//! a venue-sequence verifier or a deduplication guarantee for strategy callbacks.
use apexes_core::{TradeEvent, Venue};
use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};

const RETENTION_SECONDS: i64 = 60;
const MAX_IDENTITIES: usize = 131_072;
const MAX_ID_BYTES: usize = 256;
const MAX_SYMBOL_BYTES: usize = 128;

/// Counts at the simulated matcher boundary, not at the source or ledger.
/// Older reports have no such evidence. Admitted prints can still produce
/// no fill because of depth, risk, price or queue constraints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TradePrintAdmissionReport {
    pub retention_seconds: i64,
    pub identity_capacity: usize,
    pub identified_admitted: u64,
    pub anonymous_admitted: u64,
    pub duplicate_refused: u64,
    pub outside_window_refused: u64,
    pub invalid_identity_refused: u64,
    pub capacity_refused: u64,
    pub invalid_observation_refused: u64,
}

impl Default for TradePrintAdmissionReport {
    fn default() -> Self {
        Self {
            retention_seconds: RETENTION_SECONDS,
            identity_capacity: MAX_IDENTITIES,
            identified_admitted: 0,
            anonymous_admitted: 0,
            duplicate_refused: 0,
            outside_window_refused: 0,
            invalid_identity_refused: 0,
            capacity_refused: 0,
            invalid_observation_refused: 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Identity {
    venue: Venue,
    symbol: String,
    id: String,
}

#[derive(Debug)]
pub(crate) struct PrintAdmission {
    identities: HashSet<Identity>,
    expires: BTreeMap<DateTime<Utc>, Vec<Identity>>,
    // A print refused at capacity must not become a fresh executable
    // observation when a slot opens. Fence its timestamp and all earlier
    // identified prints; this is deliberately conservative across scopes.
    refused_through: Option<DateTime<Utc>>,
    watermark: Option<DateTime<Utc>>,
    report: TradePrintAdmissionReport,
}

impl Default for PrintAdmission {
    fn default() -> Self {
        Self::new(MAX_IDENTITIES)
    }
}

impl PrintAdmission {
    fn new(capacity: usize) -> Self {
        Self {
            identities: HashSet::new(),
            expires: BTreeMap::new(),
            refused_through: None,
            watermark: None,
            report: TradePrintAdmissionReport {
                identity_capacity: capacity,
                ..Default::default()
            },
        }
    }

    pub(crate) fn report(&self) -> TradePrintAdmissionReport {
        self.report
    }

    fn valid_component(value: &str, max_bytes: usize) -> bool {
        !value.trim().is_empty() && value.len() <= max_bytes && !value.chars().any(char::is_control)
    }

    fn prune(&mut self, watermark: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let cutoff = watermark.checked_sub_signed(TimeDelta::seconds(RETENTION_SECONDS))?;
        while self
            .expires
            .first_key_value()
            .is_some_and(|(at, _)| *at < cutoff)
        {
            if let Some((_, bucket)) = self.expires.pop_first() {
                for identity in bucket {
                    self.identities.remove(&identity);
                }
            }
        }
        Some(cutoff)
    }

    /// Admit a print once before any price reference, trigger or resting
    /// budget is changed. An ID is scoped by its exact venue and symbol;
    /// changed payloads with an already retained ID are still duplicates.
    pub(crate) fn admit(
        &mut self,
        trade: &TradeEvent,
        now: DateTime<Utc>,
        event_time: DateTime<Utc>,
    ) -> bool {
        let watermark = self.watermark.map_or(event_time, |old| old.max(event_time));
        self.watermark = Some(watermark);
        if trade.timestamp > now
            || trade.price <= rust_decimal::Decimal::ZERO
            || trade.quantity <= rust_decimal::Decimal::ZERO
        {
            self.report.invalid_observation_refused =
                self.report.invalid_observation_refused.saturating_add(1);
            return false;
        }
        let cutoff = self.prune(watermark);
        let Some(id) = trade.trade_id.as_deref() else {
            // Anonymous observations retain legacy independent-print
            // semantics; equal fields do not establish equal identity.
            self.report.anonymous_admitted = self.report.anonymous_admitted.saturating_add(1);
            return true;
        };
        if !Self::valid_component(id, MAX_ID_BYTES)
            || !Self::valid_component(&trade.symbol, MAX_SYMBOL_BYTES)
        {
            self.report.invalid_identity_refused =
                self.report.invalid_identity_refused.saturating_add(1);
            return false;
        }
        if cutoff.is_some_and(|cutoff| trade.timestamp < cutoff)
            || self.refused_through.is_some_and(|at| trade.timestamp <= at)
        {
            self.report.outside_window_refused =
                self.report.outside_window_refused.saturating_add(1);
            return false;
        }
        let identity = Identity {
            venue: trade.venue,
            symbol: trade.symbol.clone(),
            id: id.to_owned(),
        };
        if self.identities.contains(&identity) {
            self.report.duplicate_refused = self.report.duplicate_refused.saturating_add(1);
            return false;
        }
        if self.identities.len() >= self.report.identity_capacity {
            self.refused_through = Some(
                self.refused_through
                    .map_or(trade.timestamp, |old| old.max(trade.timestamp)),
            );
            self.report.capacity_refused = self.report.capacity_refused.saturating_add(1);
            return false;
        }
        self.identities.insert(identity.clone());
        self.expires
            .entry(trade.timestamp)
            .or_default()
            .push(identity);
        self.report.identified_admitted = self.report.identified_admitted.saturating_add(1);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn at(seconds: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(seconds, 0).unwrap()
    }

    fn print(id: Option<&str>, time: i64) -> TradeEvent {
        TradeEvent {
            venue: Venue::Binance,
            symbol: "BTCUSDT".into(),
            price: dec!(100),
            quantity: dec!(1),
            side: None,
            trade_id: id.map(str::to_owned),
            timestamp: at(time),
        }
    }

    #[test]
    fn duplicate_id_is_independent_of_payload_but_scoped_to_venue_symbol() {
        let mut gate = PrintAdmission::default();
        let first = print(Some("same"), 100);
        assert!(gate.admit(&first, at(100), at(100)));
        let mut changed = first.clone();
        changed.quantity = dec!(10);
        changed.price = dec!(101);
        changed.timestamp = at(101);
        assert!(!gate.admit(&changed, at(101), at(101)));
        changed.venue = Venue::Okx;
        assert!(gate.admit(&changed, at(101), at(101)));
        changed.venue = Venue::Binance;
        changed.symbol = "ETHUSDT".into();
        assert!(gate.admit(&changed, at(101), at(101)));
        assert_eq!(gate.report().identified_admitted, 3);
        assert_eq!(gate.report().duplicate_refused, 1);
    }

    #[test]
    fn strict_expiry_boundary_never_replays_an_evicted_original_timestamp() {
        let mut gate = PrintAdmission::default();
        let first = print(Some("old"), 100);
        assert!(gate.admit(&first, at(100), at(100)));
        assert!(!gate.admit(&first, at(160), at(160)));
        assert_eq!(gate.identities.len(), 1);
        assert!(!gate.admit(&first, at(161), at(161)));
        assert_eq!(gate.identities.len(), 0);
        assert!(gate.expires.is_empty());
        // Regressing the caller clock does not regress the retained watermark.
        assert!(!gate.admit(&first, at(100), at(100)));
        assert_eq!(gate.report().outside_window_refused, 2);
    }

    #[test]
    fn saturation_does_not_evict_a_live_identity_or_replay_a_refused_print() {
        let mut gate = PrintAdmission::new(2);
        let a = print(Some("a"), 100);
        let b = print(Some("b"), 101);
        let c = print(Some("c"), 102);
        assert!(gate.admit(&a, at(100), at(100)));
        assert!(gate.admit(&b, at(101), at(101)));
        assert!(!gate.admit(&c, at(102), at(102)));
        assert_eq!(gate.identities.len(), 2);
        assert!(!gate.admit(&a, at(103), at(103)));
        // a expired, b remains at exact boundary, and c was refused.
        assert!(!gate.admit(&c, at(161), at(161)));
        assert!(gate.admit(&print(Some("d"), 161), at(161), at(161)));
        assert_eq!(gate.identities.len(), 2);
        assert_eq!(gate.report().capacity_refused, 1);
        assert_eq!(gate.report().outside_window_refused, 2);
    }

    #[test]
    fn distinct_same_timestamp_ids_are_admitted_and_anonymous_not_guessed() {
        let mut gate = PrintAdmission::default();
        assert!(gate.admit(&print(Some("1"), 100), at(100), at(100)));
        assert!(gate.admit(&print(Some("2"), 100), at(100), at(100)));
        for _ in 0..3 {
            assert!(gate.admit(&print(None, 100), at(100), at(100)));
        }
        assert_eq!(gate.identities.len(), 2);
        assert_eq!(gate.report().anonymous_admitted, 3);
    }

    #[test]
    fn invalid_identity_and_noncausal_or_nonpositive_observations_are_refused() {
        let mut gate = PrintAdmission::default();
        for id in ["", " ", "x\ny", &"a".repeat(MAX_ID_BYTES + 1)] {
            assert!(!gate.admit(&print(Some(id), 100), at(100), at(100)));
        }
        let mut bad = print(Some("valid"), 101);
        assert!(!gate.admit(&bad, at(100), at(100)));
        bad.timestamp = at(100);
        bad.price = dec!(0);
        assert!(!gate.admit(&bad, at(100), at(100)));
        bad.price = dec!(100);
        bad.quantity = dec!(-1);
        assert!(!gate.admit(&bad, at(100), at(100)));
        assert!(gate.identities.is_empty());
        assert_eq!(gate.report().invalid_identity_refused, 4);
        assert_eq!(gate.report().invalid_observation_refused, 3);
    }

    #[test]
    fn bounded_buckets_prune_by_event_time_not_arrival_order() {
        let mut gate = PrintAdmission::new(4);
        assert!(gate.admit(&print(Some("later"), 125), at(125), at(125)));
        assert!(gate.admit(&print(Some("earlier"), 100), at(125), at(125)));
        assert!(gate.admit(&print(Some("middle"), 115), at(125), at(125)));
        assert!(gate.admit(&print(Some("new"), 161), at(161), at(161)));
        assert_eq!(gate.identities.len(), 3);
        assert_eq!(
            gate.expires.keys().copied().collect::<Vec<_>>(),
            vec![at(115), at(125), at(161)]
        );
        assert!(!gate.admit(&print(Some("middle"), 115), at(161), at(161)));
    }
}
