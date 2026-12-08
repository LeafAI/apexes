//! Prospective funding from the current retained Binance USD-M mark event.
//! Bounded live continuity is separately admitted; never final settlement or authority.
use crate::StrategyContext;
use apexes_core::{FuturesFeeSchedule, Instrument, MarkPriceUpdate, MarketEvent, Venue};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;
use serde::Deserialize;
use sha2::{Digest, Sha256};

const SOURCE: &str = "binance-usdm-mark-price-1s";
const MAX_PAYLOAD: usize = 4096;
const MAX_AGE: TimeDelta = TimeDelta::seconds(5);

#[derive(Deserialize)]
struct Envelope {
    stream: String,
    data: WireMark,
}

#[derive(Deserialize)]
struct WireMark {
    #[serde(rename = "e")]
    event: String,
    #[serde(rename = "E")]
    event_ms: i64,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "p")]
    price: String,
    #[serde(rename = "r")]
    rate: String,
    #[serde(rename = "T")]
    boundary_ms: i64,
}

/// A detached estimate, only available for an admitted mark-price callback.
/// The raw digest binds locally retained bytes, not an exchange signature.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NextFundingContext {
    instrument: Instrument,
    event_at: DateTime<Utc>,
    received_at: DateTime<Utc>,
    decision_at: DateTime<Utc>,
    next_boundary: DateTime<Utc>,
    mark_price: Decimal,
    rate: Decimal,
    payload_sha256: String,
    retained_live: bool,
}

impl NextFundingContext {
    pub fn for_event(event: &MarketEvent, context: &StrategyContext<'_>) -> Option<Self> {
        let market = context.market.filter(|market| market.matches(event))?;
        let instrument = market.instrument();
        if !FuturesFeeSchedule::supports(instrument) {
            return None;
        }
        // The owned live executor may have admitted an observation for this
        // callback, or explicitly refused one. Never bypass that refusal by
        // independently decoding the same out-of-order mark event.
        if let Some(observation) = market.live_next_funding() {
            return observation
                .filter(|snapshot| snapshot.matches_at(instrument, context.now))
                .cloned();
        }
        let MarketEvent::MarkPrice(update) = event else {
            return None;
        };
        Self::from_mark(update, instrument, context.now)
    }

    pub fn matches_at(&self, instrument: &Instrument, now: DateTime<Utc>) -> bool {
        FuturesFeeSchedule::supports(instrument)
            && &self.instrument == instrument
            && self.decision_at == now
            && self.fresh_at(now)
    }

    /// Independent observation age and settlement fence. Does not alter
    /// the decision timestamp or claim a new observation.
    pub(crate) fn fresh_at(&self, now: DateTime<Utc>) -> bool {
        self.event_at <= self.received_at
            && self.received_at <= now
            && now - self.event_at <= MAX_AGE
            && now < self.next_boundary
    }

    pub(crate) fn at_decision(&self, instrument: &Instrument, now: DateTime<Utc>) -> Option<Self> {
        if now < self.decision_at {
            return None;
        }
        let mut snapshot = self.clone();
        snapshot.decision_at = now;
        snapshot.retained_live = true;
        snapshot.matches_at(instrument, now).then_some(snapshot)
    }

    pub(crate) fn from_live_mark(
        update: &MarkPriceUpdate,
        instrument: &Instrument,
        now: DateTime<Utc>,
    ) -> Option<Self> {
        if !FuturesFeeSchedule::supports(instrument) || update.symbol != instrument.symbol {
            return None;
        }
        Self::from_mark(update, instrument, now)
    }

    fn from_mark(
        update: &MarkPriceUpdate,
        instrument: &Instrument,
        now: DateTime<Utc>,
    ) -> Option<Self> {
        let funding = update.funding.as_ref()?;
        if !FuturesFeeSchedule::supports(instrument)
            || update.venue != Venue::Binance
            || update.symbol != instrument.symbol
            || update.symbol.is_empty()
            || update.symbol.len() > 128
            || !update
                .symbol
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            || funding.source_id != SOURCE
            || update.mark_price <= Decimal::ZERO
            || funding.rate.abs() > Decimal::ONE
            || update.timestamp > funding.received_at
            || funding.received_at > now
            || now - update.timestamp > MAX_AGE
            || now >= funding.next_funding_time
            || funding.next_funding_time.timestamp_subsec_nanos() != 0
            || funding.source_payload.len() > MAX_PAYLOAD
            || format!("{:x}", Sha256::digest(funding.source_payload.as_bytes()))
                != funding.source_payload_sha256
        {
            return None;
        }
        // Typed decoding rejects duplicate relevant fields, and requires the
        // retained decimal strings and timestamps to exactly match the event.
        let envelope: Envelope = serde_json::from_str(&funding.source_payload).ok()?;
        let raw = envelope.data;
        if envelope.stream != format!("{}@markPrice@1s", update.symbol.to_ascii_lowercase())
            || raw.event != "markPriceUpdate"
            || raw.symbol != update.symbol
            || DateTime::from_timestamp_millis(raw.event_ms) != Some(update.timestamp)
            || DateTime::from_timestamp_millis(raw.boundary_ms) != Some(funding.next_funding_time)
            || raw.price.parse::<Decimal>().ok()? != update.mark_price
            || raw.rate.parse::<Decimal>().ok()? != funding.rate
        {
            return None;
        }
        Some(Self {
            instrument: instrument.clone(),
            event_at: update.timestamp,
            received_at: funding.received_at,
            decision_at: now,
            next_boundary: funding.next_funding_time,
            mark_price: update.mark_price,
            rate: funding.rate,
            payload_sha256: funding.source_payload_sha256.clone(),
            retained_live: false,
        })
    }

    /// True when admitted by the owned live cache, not when directly
    /// decoded from a historical/synthetic mark-price callback.
    pub fn retained_live(&self) -> bool {
        self.retained_live
    }

    pub fn symbol(&self) -> &str {
        &self.instrument.symbol
    }
    pub fn quote_currency(&self) -> &str {
        self.instrument
            .quote_currency
            .as_deref()
            .unwrap_or_default()
    }
    pub fn source_id(&self) -> &'static str {
        SOURCE
    }
    pub fn payload_sha256(&self) -> &str {
        &self.payload_sha256
    }
    pub fn event_at(&self) -> DateTime<Utc> {
        self.event_at
    }
    pub fn received_at(&self) -> DateTime<Utc> {
        self.received_at
    }
    pub fn decision_at(&self) -> DateTime<Utc> {
        self.decision_at
    }
    pub fn next_boundary(&self) -> DateTime<Utc> {
        self.next_boundary
    }
    pub fn mark_price(&self) -> Decimal {
        self.mark_price
    }
    pub fn rate(&self) -> Decimal {
        self.rate
    }
    pub fn rate_bps(&self) -> Option<Decimal> {
        self.rate.checked_mul(Decimal::from(10_000))
    }

    /// Hypothetical payment if this mark and indicative rate were unchanged
    /// at the next boundary. Positive = paid, negative = received.
    /// Signed base quantity, not margin, leverage or realized settlement.
    pub fn estimate_payment(&self, signed_quantity: Decimal) -> Option<Decimal> {
        if signed_quantity.is_zero() {
            return None;
        }
        let notional = signed_quantity.checked_mul(self.mark_price)?;
        if notional.is_zero() {
            return None;
        }
        let payment = notional.checked_mul(self.rate)?;
        (!payment.is_zero() || self.rate.is_zero()).then_some(payment)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use apexes_core::{AssetClass, FundingRateObservation, Instrument, MarketType};
    use rust_decimal_macros::dec;
    use std::collections::HashMap;

    pub(crate) fn at() -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000, 0).unwrap()
    }
    pub(crate) fn instrument() -> Instrument {
        Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Perpetual,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap()
    }
    pub(crate) fn update(rate: Decimal) -> MarkPriceUpdate {
        let mut update = MarkPriceUpdate {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            mark_price: dec!(1000),
            timestamp: at() - TimeDelta::milliseconds(100),
            funding: Some(FundingRateObservation {
                rate,
                next_funding_time: at() + TimeDelta::hours(1),
                source_id: SOURCE.into(),
                source_payload_sha256: String::new(),
                source_payload: String::new(),
                received_at: at() - TimeDelta::milliseconds(50),
            }),
        };
        rebind(&mut update);
        update
    }
    pub(crate) fn rebind(update: &mut MarkPriceUpdate) {
        let funding = update.funding.as_mut().unwrap();
        funding.source_payload = serde_json::json!({
            "stream": format!("{}@markPrice@1s", update.symbol.to_ascii_lowercase()),
            "data": {"e":"markPriceUpdate", "E":update.timestamp.timestamp_millis(),
                "s":update.symbol, "p":update.mark_price.to_string(), "r":funding.rate.to_string(),
                "T":funding.next_funding_time.timestamp_millis()}
        })
        .to_string();
        funding.source_payload_sha256 =
            format!("{:x}", Sha256::digest(funding.source_payload.as_bytes()));
    }
    fn admit(
        update: MarkPriceUpdate,
        instruments: &[Instrument],
        now: DateTime<Utc>,
    ) -> Option<NextFundingContext> {
        let event = MarketEvent::MarkPrice(update);
        NextFundingContext::for_event(
            &event,
            &StrategyContext {
                positions: &HashMap::new(),
                balances: &HashMap::new(),
                open_orders: &HashMap::new(),
                open_parent_orders: &HashMap::new(),
                margin_status: &HashMap::new(),
                now,
                market: crate::InstrumentContext::for_event(&event, instruments, &HashMap::new()),
                book: None,
                depth_book: None,
                costs: None,
                capital: None,
                health: None,
            },
        )
    }
    fn context(rate: Decimal) -> NextFundingContext {
        admit(update(rate), &[instrument()], at()).unwrap()
    }

    #[test]
    fn positive_negative_and_known_zero_payments() {
        for (rate, long, short) in [
            (dec!(0.001), dec!(2), dec!(-2)),
            (dec!(-0.001), dec!(-2), dec!(2)),
            (Decimal::ZERO, Decimal::ZERO, Decimal::ZERO),
        ] {
            let ctx = context(rate);
            assert_eq!(ctx.estimate_payment(dec!(2)), Some(long));
            assert_eq!(ctx.estimate_payment(dec!(-2)), Some(short));
            assert_eq!(ctx.estimate_payment(Decimal::ZERO), None);
            assert_eq!(ctx.rate_bps(), Some(rate * dec!(10000)));
            assert_eq!(ctx.symbol(), "BTCUSDT");
            assert_eq!(ctx.quote_currency(), "USDT");
        }
    }
    #[test]
    fn exact_causal_freshness_and_boundary() {
        let mut mark = update(dec!(0.001));
        mark.timestamp = at() - MAX_AGE;
        rebind(&mut mark);
        assert!(admit(mark.clone(), &[instrument()], at()).is_some());
        assert!(admit(mark, &[instrument()], at() + TimeDelta::nanoseconds(1)).is_none());
        let mut mark = update(dec!(0.001));
        mark.funding.as_mut().unwrap().received_at = at() + TimeDelta::milliseconds(1);
        assert!(admit(mark.clone(), &[instrument()], at()).is_none());
        assert!(admit(mark, &[instrument()], at() + TimeDelta::milliseconds(1)).is_some());
        let mut mark = update(dec!(0.001));
        mark.funding.as_mut().unwrap().received_at = mark.timestamp - TimeDelta::milliseconds(1);
        assert!(admit(mark, &[instrument()], at()).is_none());
        let mut mark = update(dec!(0.001));
        mark.funding.as_mut().unwrap().next_funding_time = at();
        rebind(&mut mark);
        assert!(admit(mark.clone(), &[instrument()], at()).is_none());
        assert!(admit(mark, &[instrument()], at() - TimeDelta::milliseconds(1)).is_some());
    }
    #[test]
    fn exact_instrument_product_and_quote_required() {
        let mark = update(dec!(0.001));
        for invalid in [
            Instrument {
                asset_class: AssetClass::Spot,
                ..instrument()
            },
            Instrument {
                multiplier: dec!(10),
                ..instrument()
            },
            Instrument {
                quote_currency: None,
                ..instrument()
            },
            Instrument {
                quote_currency: Some("BTC".into()),
                ..instrument()
            },
            Instrument {
                symbol: "ETHUSDT".into(),
                ..instrument()
            },
        ] {
            assert!(admit(mark.clone(), &[invalid], at()).is_none());
        }
        assert!(admit(mark.clone(), &[instrument(), instrument()], at()).is_none());
        assert!(admit(mark, &[], at()).is_none());
    }
    #[test]
    fn missing_or_invalid_funding_is_never_zero() {
        let mut mark = update(Decimal::ZERO);
        mark.funding = None;
        assert!(admit(mark, &[instrument()], at()).is_none());
        assert!(admit(update(dec!(1.1)), &[instrument()], at()).is_none());
        let mut mark = update(dec!(0.001));
        mark.mark_price = Decimal::ZERO;
        rebind(&mut mark);
        assert!(admit(mark, &[instrument()], at()).is_none());
    }
    #[test]
    fn exact_wire_identity_and_payload_commitment() {
        for (field, value) in [
            ("e", serde_json::json!("other")),
            ("s", serde_json::json!("ETHUSDT")),
            ("p", serde_json::json!("1001")),
            ("r", serde_json::json!("0")),
            ("E", serde_json::json!(1)),
            ("T", serde_json::json!(1)),
        ] {
            let mut mark = update(dec!(0.001));
            let funding = mark.funding.as_mut().unwrap();
            let mut raw: serde_json::Value = serde_json::from_str(&funding.source_payload).unwrap();
            raw["data"][field] = value;
            funding.source_payload = raw.to_string();
            funding.source_payload_sha256 =
                format!("{:x}", Sha256::digest(funding.source_payload.as_bytes()));
            assert!(admit(mark, &[instrument()], at()).is_none(), "{field}");
        }
        let mut mark = update(dec!(0.001));
        mark.funding.as_mut().unwrap().source_payload_sha256 = "0".repeat(64);
        assert!(admit(mark, &[instrument()], at()).is_none());
        let mut mark = update(dec!(0.001));
        mark.funding.as_mut().unwrap().source_id = "unknown".into();
        assert!(admit(mark, &[instrument()], at()).is_none());
    }
    #[test]
    fn malformed_duplicate_and_oversized_payloads_refuse_even_with_matching_digest() {
        let mut mark = update(dec!(0.001));
        let funding = mark.funding.as_mut().unwrap();
        let original = funding.source_payload.clone();
        for raw in [
            "{}".into(),
            "x".repeat(MAX_PAYLOAD + 1),
            original.replace("\"r\":", "\"r\":\"0\",\"r\":"),
        ] {
            let funding = mark.funding.as_mut().unwrap();
            funding.source_payload = raw;
            funding.source_payload_sha256 =
                format!("{:x}", Sha256::digest(funding.source_payload.as_bytes()));
            assert!(admit(mark.clone(), &[instrument()], at()).is_none());
        }
    }
    #[test]
    fn arithmetic_refuses_overflow_or_erased_payment() {
        assert!(
            context(dec!(0.001))
                .estimate_payment(Decimal::MAX)
                .is_none()
        );
        let mut mark = update(dec!(0.0000000000000000000000000001));
        mark.mark_price = dec!(0.0000000000000000000000000001);
        rebind(&mut mark);
        let ctx = admit(mark, &[instrument()], at()).unwrap();
        assert!(ctx.estimate_payment(Decimal::ONE).is_none());
    }
}
