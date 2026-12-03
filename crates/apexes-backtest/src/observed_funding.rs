//! F03.05: caller-supplied, boundary-specific funding observations for verified replay.

use crate::funding_attribution::{FundingMovement, FundingPriceSource};
use apexes_core::{ApexesError, AssetClass, Instrument, MarketEvent, Venue};
use apexes_strategy::Position;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FundingObservation {
    pub symbol: String,
    pub venue: Venue,
    pub boundary: DateTime<Utc>,
    /// Publication time of the final settlement rate, not a predicted rate.
    pub published_at: DateTime<Utc>,
    pub rate_bps: Decimal,
    pub settlement_price: Decimal,
}

/// Retained input evidence, not proof of external source authenticity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservedFundingPolicy {
    pub source_id: String,
    pub observations: Vec<FundingObservation>,
}

pub(crate) fn invalid(reason: impl Into<String>) -> ApexesError {
    ApexesError::InvalidBacktestConfig {
        reason: format!("observed funding: {}", reason.into()),
    }
}

impl ObservedFundingPolicy {
    pub fn validate(&self, instruments: &[Instrument]) -> Result<(), ApexesError> {
        if !apexes_strategy::ObservedFundingContext::valid_source_id(&self.source_id)
            || self.observations.is_empty()
        {
            return Err(invalid(
                "nonempty bounded source ID and observations required",
            ));
        }
        let keys = self
            .observations
            .iter()
            .map(|o| (&o.symbol, o.boundary))
            .collect::<BTreeSet<_>>();
        if keys.len() != self.observations.len() {
            return Err(invalid("duplicate observation"));
        }
        for o in &self.observations {
            let scoped = instruments.iter().any(|i| {
                i.symbol == o.symbol
                    && i.venue == o.venue
                    && i.asset_class == AssetClass::Perpetual
                    && i.multiplier == Decimal::ONE
                    && i.quote_currency.as_ref().is_some_and(|q| !q.is_empty())
            });
            if !scoped
                || o.boundary.timestamp().rem_euclid(28800) != 0
                || o.boundary.timestamp_subsec_nanos() != 0
                || o.published_at > o.boundary
                || o.settlement_price <= Decimal::ZERO
                || o.rate_bps.abs() > Decimal::from(10000)
            {
                return Err(invalid(
                    "invalid scope, boundary, publication time, price, rate or duplicate observation",
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn prepare(
        &self,
        config: &crate::BacktestConfig,
        events: &[MarketEvent],
        verified: bool,
        event_time: bool,
    ) -> Result<(), ApexesError> {
        self.validate(&config.instruments)?;
        if !verified
            || !event_time
            || config.control.is_some()
            || config.cost_model.funding_rate_bps.is_some()
        {
            return Err(invalid(
                "requires verified event-time replay, no control and no fixed funding rate",
            ));
        }
        self.validate_timeline(events)
    }

    fn validate_timeline(&self, events: &[MarketEvent]) -> Result<(), ApexesError> {
        crate::replay_identity::validate_observation_order(events, true).map_err(invalid)?;
        let times = events
            .iter()
            .map(crate::market_data_source::observation_timestamp)
            .collect::<BTreeSet<_>>();
        if times.iter().zip(times.iter().skip(1)).any(|(prior, next)| {
            let crossed = next.timestamp().div_euclid(28800) - prior.timestamp().div_euclid(28800);
            crossed > 1
                || (crossed == 1
                    && (next.timestamp().rem_euclid(28800) != 0
                        || next.timestamp_subsec_nanos() != 0))
        }) {
            return Err(invalid(
                "replay must observe every crossed eight-hour boundary exactly",
            ));
        }
        if self
            .observations
            .iter()
            .any(|o| !times.contains(&o.boundary))
        {
            return Err(invalid(
                "every settlement needs an exact boundary event; gap interpolation is unsupported",
            ));
        }
        Ok(())
    }

    /// Called only after offline policy preflight. No future or prior
    /// boundary is exposed, including when the instrument has no position.
    pub(crate) fn callback_observation(
        &self,
        instrument: &Instrument,
        now: DateTime<Utc>,
    ) -> Option<apexes_strategy::ObservedFundingContext> {
        if now.timestamp().rem_euclid(28800) != 0 || now.timestamp_subsec_nanos() != 0 {
            return None;
        }
        let o = self.observation(&instrument.symbol, now).ok()?;
        let context = apexes_strategy::ObservedFundingContext {
            source_id: self.source_id.clone(),
            symbol: o.symbol.clone(),
            venue: o.venue,
            quote_currency: instrument.quote_currency.clone()?,
            boundary: o.boundary,
            published_at: o.published_at,
            rate_bps: o.rate_bps,
            settlement_price: o.settlement_price,
        };
        context.matches_at(instrument, now).then_some(context)
    }

    pub(crate) fn observation(
        &self,
        symbol: &str,
        boundary: DateTime<Utc>,
    ) -> Result<&FundingObservation, ApexesError> {
        self.observations
            .iter()
            .find(|o| o.symbol == symbol && o.boundary == boundary)
            .ok_or_else(|| {
                invalid(format!(
                    "missing boundary observation for {symbol} at {boundary}"
                ))
            })
    }
}

pub(crate) fn movement(
    o: &FundingObservation,
    instrument: &Instrument,
    position: &Position,
) -> Result<FundingMovement, ApexesError> {
    if instrument.symbol != o.symbol
        || instrument.venue != o.venue
        || instrument.multiplier != Decimal::ONE
        || instrument.asset_class != AssetClass::Perpetual
        || o.settlement_price <= Decimal::ZERO
    {
        return Err(invalid("incompatible settlement instrument or valuation"));
    }
    let notional = position
        .quantity
        .abs()
        .checked_mul(o.settlement_price)
        .filter(|notional| !notional.is_zero() || position.quantity.is_zero())
        .ok_or_else(|| invalid("notional overflow or precision loss"))?;
    let delta = position
        .quantity
        .checked_mul(o.settlement_price)
        .and_then(|n| n.checked_mul(o.rate_bps))
        .and_then(|n| n.checked_div(Decimal::from(10000)))
        .and_then(|n| Decimal::ZERO.checked_sub(n))
        .filter(|delta| !delta.is_zero() || o.rate_bps.is_zero() || position.quantity.is_zero())
        .ok_or_else(|| invalid("payment overflow or precision loss"))?;
    Ok(FundingMovement {
        symbol: o.symbol.clone(),
        venue: o.venue,
        quote_currency: instrument
            .quote_currency
            .clone()
            .ok_or_else(|| invalid("missing quote currency"))?,
        position_quantity: position.quantity,
        valuation_price: o.settlement_price,
        price_source: FundingPriceSource::ObservedSettlement,
        notional,
        rate_bps: o.rate_bps,
        balance_delta: delta,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{AssetClass, Instrument, MarketType};
    use apexes_strategy::Position;
    use chrono::{TimeDelta, TimeZone};
    use rust_decimal_macros::dec;
    use std::collections::HashMap;

    fn boundary() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 1, 1, 8, 0, 0).unwrap()
    }

    fn observation() -> FundingObservation {
        FundingObservation {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            boundary: boundary(),
            published_at: boundary(),
            rate_bps: dec!(10),
            settlement_price: dec!(120),
        }
    }

    fn instrument() -> Instrument {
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

    fn position(quantity: Decimal) -> Position {
        Position {
            symbol: "BTCUSDT".into(),
            quantity,
            average_entry_price: dec!(100),
            leverage: Some(dec!(2)),
            margin_mode: None,
            allocated_margin: dec!(100),
        }
    }

    #[test]
    fn observed_settlement_uses_boundary_price_and_signed_actual_rate() {
        let movement = movement(&observation(), &instrument(), &position(dec!(2))).unwrap();
        assert_eq!(movement.notional, dec!(240));
        assert_eq!(movement.balance_delta, dec!(-0.24));
        let negative = FundingObservation {
            rate_bps: dec!(-10),
            ..observation()
        };
        assert_eq!(movement_for(&negative, dec!(2)), dec!(0.24));
        assert_eq!(movement_for(&observation(), dec!(-2)), dec!(0.24));
        assert_eq!(movement_for(&negative, dec!(-2)), dec!(-0.24));
    }

    fn movement_for(observation: &FundingObservation, quantity: Decimal) -> Decimal {
        movement(observation, &instrument(), &position(quantity))
            .unwrap()
            .balance_delta
    }

    #[test]
    fn invalid_funding_source_labels_are_refused_at_policy_admission() {
        for source_id in [
            String::new(),
            " ".into(),
            " source".into(),
            "source ".into(),
            "bad\nsource".into(),
            "a".repeat(257),
        ] {
            let policy = ObservedFundingPolicy {
                source_id,
                observations: vec![observation()],
            };
            assert!(policy.validate(&[instrument()]).is_err());
        }
        let valid = ObservedFundingPolicy {
            source_id: "fixture final settlement rates v1".into(),
            observations: vec![observation()],
        };
        assert!(valid.validate(&[instrument()]).is_ok());
        assert!(
            valid
                .callback_observation(&instrument(), boundary())
                .is_some()
        );
    }

    #[test]
    fn invalid_future_duplicate_and_unaligned_observations_fail_closed() {
        let policy = |observations| ObservedFundingPolicy {
            source_id: "fixture-v1".into(),
            observations,
        };
        assert!(
            policy(vec![observation()])
                .validate(&[instrument()])
                .is_ok()
        );
        assert!(
            policy(vec![observation(), observation()])
                .validate(&[instrument()])
                .is_err()
        );
        assert!(
            policy(vec![FundingObservation {
                published_at: boundary() + TimeDelta::seconds(1),
                ..observation()
            }])
            .validate(&[instrument()])
            .is_err()
        );
        assert!(
            policy(vec![FundingObservation {
                boundary: boundary() + TimeDelta::seconds(1),
                ..observation()
            }])
            .validate(&[instrument()])
            .is_err()
        );
        assert!(
            policy(vec![FundingObservation {
                settlement_price: Decimal::ZERO,
                ..observation()
            }])
            .validate(&[instrument()])
            .is_err()
        );
    }

    #[test]
    fn nonzero_payment_underflow_is_not_reported_as_zero_funding() {
        let tiny = FundingObservation {
            rate_bps: dec!(0.0000000000000000000000000001),
            settlement_price: Decimal::ONE,
            ..observation()
        };
        assert!(movement(&tiny, &instrument(), &position(Decimal::ONE)).is_err());
        let zero = FundingObservation {
            rate_bps: Decimal::ZERO,
            ..tiny
        };
        assert_eq!(
            movement(&zero, &instrument(), &position(Decimal::ONE))
                .unwrap()
                .balance_delta,
            Decimal::ZERO
        );
    }

    #[test]
    fn settlement_overflow_leaves_all_balances_unchanged() {
        for quantity in [dec!(-1), dec!(-1000)] {
            let i = instrument();
            let mut ledger = crate::ledger::PortfolioLedger::new(
                HashMap::from([(i.symbol.clone(), i)]),
                HashMap::from([("USDT".into(), Decimal::MAX)]),
            )
            .with_positions(HashMap::from([("BTCUSDT".into(), position(quantity))]));
            let policy = ObservedFundingPolicy {
                source_id: "fixture-v1".into(),
                observations: vec![observation()],
            };
            assert!(ledger.settle_observed_funding(&policy, boundary()).is_err());
            assert_eq!(ledger.balances()["USDT"], Decimal::MAX);
        }
    }

    #[test]
    fn ledger_settlement_is_atomic_and_requires_each_open_symbols_observation() {
        let i = instrument();
        let ledger = || {
            crate::ledger::PortfolioLedger::new(
                HashMap::from([(i.symbol.clone(), i.clone())]),
                HashMap::from([("USDT".into(), dec!(1000))]),
            )
            .with_positions(HashMap::from([("BTCUSDT".into(), position(dec!(2)))]))
        };
        let mut missing = ledger();
        let p = ObservedFundingPolicy {
            source_id: "fixture-v1".into(),
            observations: vec![],
        };
        assert!(missing.settle_observed_funding(&p, boundary()).is_err());
        assert_eq!(missing.balances()["USDT"], dec!(1000));
        let mut valid = ledger();
        let p = ObservedFundingPolicy {
            observations: vec![observation()],
            ..p
        };
        let movements = valid.settle_observed_funding(&p, boundary()).unwrap();
        assert_eq!(valid.balances()["USDT"], dec!(999.76));
        assert_eq!(movements[0].balance_delta, dec!(-0.24));
    }
}
