//! F04.03 — Read-only simulated costs and authenticated live Spot fee evidence.
//! These are not total execution cost or market-impact estimates.
use crate::depth_arithmetic as exact;
use apexes_core::{AssetClass, Instrument, MarketEvent, Venue};
use apexes_core::{FuturesFeeSchedule, SpotFeeSchedule};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeeRole {
    Maker,
    Taker,
}

/// Explicit provenance of fee assumptions exposed to a strategy callback.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CostSource {
    FrozenSimulated,
    LiveBinanceAccountCommission,
    LiveBinanceUsdmCommission,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CostObservation {
    live_instrument: Option<Instrument>,
    symbol: String,
    venue: Venue,
    asset_class: AssetClass,
    base_currency: String,
    quote_currency: String,
    maker_fee_bps: Decimal,
    taker_fee_bps: Decimal,
    funding_rate_bps: Option<Decimal>,
    source: CostSource,
    observed_at: Option<DateTime<Utc>>,
    discounted_maker_fee_bps: Option<Decimal>,
    discounted_taker_fee_bps: Option<Decimal>,
    discount_asset: Option<String>,
}

impl CostObservation {
    /// Maximum age for an authenticated live commission observation exposed
    /// to a live strategy callback. A stale source becomes unavailable.
    pub const LIVE_FEE_MAX_AGE: TimeDelta = TimeDelta::minutes(5);

    /// Restrict to the known quote-notional convention of unit-multiplier
    /// Spot and perpetual instruments. Rates must be frozen session rates.
    pub fn from_frozen_rates(
        instrument: &Instrument,
        maker_fee_bps: Decimal,
        taker_fee_bps: Decimal,
    ) -> Option<Self> {
        let quote = instrument
            .quote_currency
            .as_ref()
            .filter(|q| !q.is_empty())?;
        let base = instrument
            .base_currency
            .as_ref()
            .filter(|b| !b.is_empty() && *b != quote)?;
        if !matches!(
            instrument.asset_class,
            AssetClass::Spot | AssetClass::Perpetual
        ) || instrument.multiplier != Decimal::ONE
            || [maker_fee_bps, taker_fee_bps]
                .iter()
                .any(|r| *r < Decimal::ZERO || *r >= Decimal::from(10000))
        {
            return None;
        }
        Some(Self {
            symbol: instrument.symbol.clone(),
            venue: instrument.venue,
            asset_class: instrument.asset_class,
            base_currency: base.clone(),
            quote_currency: quote.clone(),
            maker_fee_bps,
            taker_fee_bps,
            funding_rate_bps: None,
            live_instrument: None,
            source: CostSource::FrozenSimulated,
            observed_at: None,
            discounted_maker_fee_bps: None,
            discounted_taker_fee_bps: None,
            discount_asset: None,
        })
    }

    /// Construct a conservative live Spot schedule only from authenticated
    /// Binance account commission evidence. The undiscounted role rates are
    /// worst-case across buy/sell and are used for estimates; discount fields
    /// remain informational and never assume a spendable discount balance.
    pub fn from_live_spot_fee_schedule(
        instrument: &Instrument,
        schedule: &SpotFeeSchedule,
    ) -> Option<Self> {
        let quote = instrument
            .quote_currency
            .as_ref()
            .filter(|q| !q.is_empty())?;
        let base = instrument
            .base_currency
            .as_ref()
            .filter(|b| !b.is_empty() && *b != quote)?;
        if apexes_core::spot_wallet::wallet_pair(instrument).is_none()
            || instrument.tick_size <= Decimal::ZERO
            || instrument.lot_size <= Decimal::ZERO
            || schedule.symbol != instrument.symbol
            || !schedule.valid()
        {
            return None;
        }
        let to_bps = |rate: Decimal| exact::mul(rate, Decimal::from(10000));
        let maker_fee_bps = to_bps(schedule.maker_rate)?;
        let taker_fee_bps = to_bps(schedule.taker_rate)?;
        let (discounted_maker_fee_bps, discounted_taker_fee_bps) =
            if schedule.discount_asset.is_some() {
                (
                    Some(to_bps(schedule.discounted_maker_rate)?),
                    Some(to_bps(schedule.discounted_taker_rate)?),
                )
            } else {
                (None, None)
            };
        Some(Self {
            symbol: instrument.symbol.clone(),
            venue: instrument.venue,
            asset_class: instrument.asset_class,
            base_currency: base.clone(),
            quote_currency: quote.clone(),
            maker_fee_bps,
            taker_fee_bps,
            funding_rate_bps: None,
            live_instrument: Some(instrument.clone()),
            source: CostSource::LiveBinanceAccountCommission,
            observed_at: Some(schedule.observed_at),
            discounted_maker_fee_bps,
            discounted_taker_fee_bps,
            discount_asset: schedule.discount_asset.clone(),
        })
    }

    /// Exact authenticated USD-M quote-notional schedule. Unknown fee asset,
    /// rebates and unsupported contracts remain unavailable, not zero.
    pub fn from_live_futures_fee_schedule(
        instrument: &Instrument,
        schedule: &FuturesFeeSchedule,
    ) -> Option<Self> {
        if !FuturesFeeSchedule::supports(instrument)
            || instrument.tick_size <= Decimal::ZERO
            || instrument.lot_size <= Decimal::ZERO
            || schedule.symbol != instrument.symbol
            || !schedule.valid()
        {
            return None;
        }
        Some(Self {
            symbol: instrument.symbol.clone(),
            venue: instrument.venue,
            asset_class: instrument.asset_class,
            base_currency: instrument.base_currency.clone()?,
            quote_currency: instrument.quote_currency.clone()?,
            maker_fee_bps: exact::mul(schedule.maker_rate, Decimal::from(10_000))?,
            taker_fee_bps: exact::mul(schedule.taker_rate, Decimal::from(10_000))?,
            funding_rate_bps: None,
            live_instrument: Some(instrument.clone()),
            source: CostSource::LiveBinanceUsdmCommission,
            observed_at: Some(schedule.observed_at),
            discounted_maker_fee_bps: None,
            discounted_taker_fee_bps: None,
            discount_asset: None,
        })
    }

    pub fn matches(&self, event: &MarketEvent, instrument: &Instrument) -> bool {
        self.symbol == event.symbol()
            && self.venue == event.venue()
            && self.matches_instrument(instrument)
            && !matches!(event, MarketEvent::Depth(update) if update.asset_class.is_some_and(|class| class != instrument.asset_class))
    }

    pub fn matches_instrument(&self, instrument: &Instrument) -> bool {
        self.live_instrument
            .as_ref()
            .is_none_or(|selected| selected == instrument)
            && self.symbol == instrument.symbol
            && self.venue == instrument.venue
            && instrument.quote_currency.as_deref() == Some(self.quote_currency.as_str())
            && instrument.asset_class == self.asset_class
            && instrument.base_currency.as_deref() == Some(self.base_currency.as_str())
            && instrument.multiplier == Decimal::ONE
    }

    pub fn symbol(&self) -> &str {
        &self.symbol
    }
    pub fn venue(&self) -> Venue {
        self.venue
    }
    pub fn quote_currency(&self) -> &str {
        &self.quote_currency
    }
    pub fn maker_fee_bps(&self) -> Decimal {
        self.maker_fee_bps
    }
    pub fn taker_fee_bps(&self) -> Decimal {
        self.taker_fee_bps
    }
    pub fn source(&self) -> CostSource {
        self.source
    }
    pub fn observed_at(&self) -> Option<DateTime<Utc>> {
        self.observed_at
    }
    pub fn discounted_maker_fee_bps(&self) -> Option<Decimal> {
        self.discounted_maker_fee_bps
    }
    pub fn discounted_taker_fee_bps(&self) -> Option<Decimal> {
        self.discounted_taker_fee_bps
    }
    pub fn discount_asset(&self) -> Option<&str> {
        self.discount_asset.as_deref()
    }

    /// Require live fee evidence to precede the callback and remain within
    /// its fixed freshness budget. Frozen simulation assumptions are timeless.
    pub fn is_fresh_at(&self, now: DateTime<Utc>) -> bool {
        match self.source {
            CostSource::FrozenSimulated => true,
            CostSource::LiveBinanceAccountCommission | CostSource::LiveBinanceUsdmCommission => {
                self.observed_at.as_ref().is_some_and(|observed| {
                    observed <= &now
                        && now.signed_duration_since(*observed) <= Self::LIVE_FEE_MAX_AGE
                })
            }
        }
    }

    pub fn matches_at(
        &self,
        event: &MarketEvent,
        instrument: &Instrument,
        now: DateTime<Utc>,
    ) -> bool {
        self.matches(event, instrument) && self.is_fresh_at(now)
    }

    /// Attach the session's fixed funding assumption, not an exchange rate.
    /// Only unit-multiplier perpetual instruments supported by this cost
    /// observation qualify. Disabled funding remains unavailable, not zero.
    pub fn with_frozen_funding_rate(mut self, rate_bps: Option<Decimal>) -> Self {
        self.funding_rate_bps = if self.source == CostSource::FrozenSimulated
            && self.asset_class == AssetClass::Perpetual
        {
            rate_bps.filter(|rate| *rate > -Decimal::from(10000) && *rate < Decimal::from(10000))
        } else {
            None
        };
        self
    }

    pub fn funding_rate_bps(&self) -> Option<Decimal> {
        self.funding_rate_bps
    }

    /// Hypothetical payment for one settlement at the supplied signed quote
    /// notional: positive for long, negative for short. Positive result is
    /// paid, negative is received. No mark price or timing is inferred.
    pub fn estimate_funding_payment(&self, signed_quote_notional: Decimal) -> Option<Decimal> {
        if signed_quote_notional.is_zero() {
            return None;
        }
        let rate = self.funding_rate_bps?;
        crate::funding_arithmetic::signed_mul_scaled(signed_quote_notional, rate, 4)
    }

    /// One hypothetical fill's fee, in quote currency, at a supplied
    /// positive quote notional. Require an exact scaled quote amount,
    /// independent of an overflowing intermediate product. This is a
    /// hypothetical estimate, not the simulator's actual fee settlement.
    pub fn estimate_fee(&self, quote_notional: Decimal, role: FeeRole) -> Option<Decimal> {
        if quote_notional <= Decimal::ZERO {
            return None;
        }
        let rate = match role {
            FeeRole::Maker => self.maker_fee_bps,
            FeeRole::Taker => self.taker_fee_bps,
        };
        exact::mul_scaled(quote_notional, rate, 4)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::MarketType;
    use rust_decimal_macros::dec;

    fn instrument() -> Instrument {
        Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap()
    }

    #[test]
    fn frozen_funding_preserves_signed_payments_and_unavailable_rates() {
        let mut i = instrument();
        let spot = CostObservation::from_frozen_rates(&i, dec!(5), dec!(10)).unwrap();
        assert_eq!(
            spot.with_frozen_funding_rate(Some(dec!(10)))
                .funding_rate_bps(),
            None
        );
        i.asset_class = AssetClass::Perpetual;
        let perpetual = CostObservation::from_frozen_rates(&i, dec!(5), dec!(10)).unwrap();
        assert_eq!(perpetual.estimate_funding_payment(dec!(1000)), None);
        let positive = perpetual.clone().with_frozen_funding_rate(Some(dec!(10)));
        assert_eq!(positive.funding_rate_bps(), Some(dec!(10)));
        assert_eq!(
            positive.estimate_funding_payment(dec!(1000)),
            Some(Decimal::ONE)
        );
        assert_eq!(
            positive.estimate_funding_payment(dec!(-1000)),
            Some(dec!(-1))
        );
        // The scaled final amount is exact even though multiplying by
        // the bps before division would overflow.
        assert_eq!(
            positive.estimate_funding_payment(Decimal::MAX),
            Some(dec!(79228162514264337593543950.335))
        );
        assert_eq!(
            positive.estimate_funding_payment(Decimal::MIN),
            Some(dec!(-79228162514264337593543950.335))
        );
        assert_eq!(
            positive.estimate_funding_payment(dec!(0.0000000000000000000000000015)),
            None
        );
        assert_eq!(positive.estimate_funding_payment(Decimal::ZERO), None);
        let negative = perpetual.clone().with_frozen_funding_rate(Some(dec!(-10)));
        assert_eq!(
            negative.estimate_funding_payment(dec!(1000)),
            Some(dec!(-1))
        );
        assert_eq!(
            negative.estimate_funding_payment(dec!(-1000)),
            Some(Decimal::ONE)
        );
        // Nonzero inputs must not masquerade as known zero on underflow.
        let smallest = Decimal::new(1, 28);
        assert_eq!(positive.estimate_funding_payment(smallest), None);
        assert_eq!(negative.estimate_funding_payment(-smallest), None);
        let zero = perpetual
            .clone()
            .with_frozen_funding_rate(Some(Decimal::ZERO));
        assert_eq!(
            zero.estimate_funding_payment(dec!(1000)),
            Some(Decimal::ZERO)
        );
        for rate in [None, Some(dec!(10000)), Some(dec!(-10000))] {
            assert_eq!(
                perpetual
                    .clone()
                    .with_frozen_funding_rate(rate)
                    .estimate_funding_payment(dec!(1000)),
                None
            );
        }
    }

    #[test]
    fn fee_estimate_checks_notional_rates_scope_and_overflow() {
        let mut i = instrument();
        let c = CostObservation::from_frozen_rates(&i, dec!(5), dec!(10)).unwrap();
        assert_eq!(c.estimate_fee(dec!(99), FeeRole::Maker), Some(dec!(0.0495)));
        assert_eq!(c.estimate_fee(dec!(100), FeeRole::Taker), Some(dec!(0.1)));
        assert_eq!(c.estimate_fee(Decimal::ZERO, FeeRole::Maker), None);
        assert_eq!(c.estimate_fee(dec!(-1), FeeRole::Maker), None);
        assert_eq!(
            c.estimate_fee(Decimal::MAX, FeeRole::Taker),
            Some(dec!(79228162514264337593543950.335))
        );
        let zero = CostObservation::from_frozen_rates(&i, Decimal::ZERO, Decimal::ZERO).unwrap();
        assert_eq!(
            zero.estimate_fee(Decimal::MAX, FeeRole::Maker),
            Some(Decimal::ZERO)
        );
        assert!(CostObservation::from_frozen_rates(&i, dec!(-1), dec!(10)).is_none());
        assert!(CostObservation::from_frozen_rates(&i, dec!(5), dec!(10000)).is_none());
        i.multiplier = dec!(2);
        assert!(CostObservation::from_frozen_rates(&i, dec!(5), dec!(10)).is_none());
        i.multiplier = Decimal::ONE;
        i.quote_currency = None;
        assert!(CostObservation::from_frozen_rates(&i, dec!(5), dec!(10)).is_none());
    }
    fn live_schedule(observed_at: DateTime<Utc>) -> SpotFeeSchedule {
        SpotFeeSchedule {
            symbol: "BTCUSDT".into(),
            maker_rate: dec!(0.001),
            taker_rate: dec!(0.0012),
            discounted_maker_rate: dec!(0.00075),
            discounted_taker_rate: dec!(0.0009),
            observed_at,
            discount_asset: Some("BNB".into()),
        }
    }

    #[test]
    fn live_fee_context_is_authenticated_spot_scoped_and_freshness_bounded() {
        let instrument = instrument();
        let observed = Utc::now();
        let costs =
            CostObservation::from_live_spot_fee_schedule(&instrument, &live_schedule(observed))
                .unwrap();
        assert_eq!(costs.source(), CostSource::LiveBinanceAccountCommission);
        assert_eq!(costs.observed_at(), Some(observed));
        assert_eq!(costs.maker_fee_bps(), dec!(10));
        assert_eq!(costs.taker_fee_bps(), dec!(12));
        assert_eq!(costs.discounted_maker_fee_bps(), Some(dec!(7.5)));
        assert_eq!(costs.discounted_taker_fee_bps(), Some(dec!(9)));
        assert_eq!(costs.discount_asset(), Some("BNB"));
        assert!(costs.is_fresh_at(observed + TimeDelta::minutes(5)));
        assert!(!costs.is_fresh_at(observed + TimeDelta::minutes(5) + TimeDelta::nanoseconds(1)));
        assert!(!costs.is_fresh_at(observed - TimeDelta::nanoseconds(1)));
        assert_eq!(
            costs
                .clone()
                .with_frozen_funding_rate(Some(dec!(8)))
                .funding_rate_bps(),
            None
        );
    }

    #[test]
    fn live_fee_context_preserves_discount_unavailable_and_rejects_wrong_scope() {
        let instrument = instrument();
        let mut schedule = live_schedule(Utc::now());
        schedule.discount_asset = None;
        schedule.discounted_maker_rate = schedule.maker_rate;
        schedule.discounted_taker_rate = schedule.taker_rate;
        let costs = CostObservation::from_live_spot_fee_schedule(&instrument, &schedule).unwrap();
        assert_eq!(costs.discount_asset(), None);
        assert_eq!(costs.discounted_maker_fee_bps(), None);
        assert_eq!(costs.discounted_taker_fee_bps(), None);

        let mut perpetual = instrument.clone();
        perpetual.asset_class = AssetClass::Perpetual;
        assert!(CostObservation::from_live_spot_fee_schedule(&perpetual, &schedule).is_none());
        let mut other_venue = instrument.clone();
        other_venue.venue = Venue::Coinbase;
        assert!(CostObservation::from_live_spot_fee_schedule(&other_venue, &schedule).is_none());
        let mut bad_rate = schedule;
        bad_rate.maker_rate = Decimal::ONE;
        assert!(!bad_rate.valid());
        assert!(CostObservation::from_live_spot_fee_schedule(&instrument, &bad_rate).is_none());
    }

    #[test]
    fn fee_estimate_refuses_underflow_but_preserves_explicit_zero() {
        let instrument = instrument();
        let c = CostObservation::from_frozen_rates(&instrument, dec!(5), Decimal::ZERO).unwrap();
        let smallest = Decimal::new(1, 28);
        assert_eq!(c.estimate_fee(smallest, FeeRole::Maker), None);
        assert_eq!(
            c.estimate_fee(smallest, FeeRole::Taker),
            Some(Decimal::ZERO)
        );
    }
    fn usdm_fixture() -> (Instrument, FuturesFeeSchedule) {
        let instrument = Instrument::new(
            "BTCUSDT",
            apexes_core::MarketType::Crypto,
            Venue::Binance,
            AssetClass::Perpetual,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap();
        let schedule = FuturesFeeSchedule {
            symbol: instrument.symbol.clone(),
            maker_rate: dec!(0.0002),
            taker_rate: dec!(0.0004),
            observed_at: Utc::now(),
        };
        (instrument, schedule)
    }

    #[test]
    fn usdm_fee_context_preserves_native_rates_and_never_invents_funding_or_discount() {
        let (instrument, schedule) = usdm_fixture();
        let cost = CostObservation::from_live_futures_fee_schedule(&instrument, &schedule).unwrap();
        assert_eq!(cost.source(), CostSource::LiveBinanceUsdmCommission);
        assert_eq!(cost.quote_currency(), "USDT");
        assert_eq!(cost.observed_at(), Some(schedule.observed_at));
        assert_eq!(cost.maker_fee_bps(), dec!(2));
        assert_eq!(cost.taker_fee_bps(), dec!(4));
        assert_eq!(
            cost.estimate_fee(dec!(1000), FeeRole::Maker),
            Some(dec!(0.2))
        );
        assert_eq!(
            cost.estimate_fee(dec!(1000), FeeRole::Taker),
            Some(dec!(0.4))
        );
        assert_eq!(cost.discount_asset(), None);
        assert_eq!(cost.discounted_maker_fee_bps(), None);
        assert_eq!(cost.discounted_taker_fee_bps(), None);
        assert_eq!(cost.funding_rate_bps(), None);
        assert_eq!(
            cost.clone()
                .with_frozen_funding_rate(Some(dec!(1)))
                .funding_rate_bps(),
            None
        );
        assert_eq!(cost.estimate_funding_payment(dec!(1000)), None);
        assert_eq!(cost.estimate_fee(Decimal::ZERO, FeeRole::Maker), None);
        assert_eq!(
            cost.estimate_fee(Decimal::MAX, FeeRole::Taker),
            Some(dec!(31691265005705735037417580.134))
        );
    }

    #[test]
    fn usdm_fee_context_exact_time_and_instrument_binding() {
        let (instrument, schedule) = usdm_fixture();
        let costs =
            CostObservation::from_live_futures_fee_schedule(&instrument, &schedule).unwrap();
        assert!(!costs.is_fresh_at(schedule.observed_at - TimeDelta::nanoseconds(1)));
        assert!(costs.is_fresh_at(schedule.observed_at));
        assert!(costs.is_fresh_at(schedule.observed_at + CostObservation::LIVE_FEE_MAX_AGE));
        assert!(!costs.is_fresh_at(
            schedule.observed_at + CostObservation::LIVE_FEE_MAX_AGE + TimeDelta::nanoseconds(1)
        ));
        assert!(costs.matches_instrument(&instrument));
        for invalid in [
            Instrument {
                asset_class: AssetClass::Spot,
                ..instrument.clone()
            },
            Instrument {
                multiplier: dec!(2),
                ..instrument.clone()
            },
            Instrument {
                quote_currency: Some("USDC".into()),
                ..instrument.clone()
            },
            Instrument {
                base_currency: Some("ETH".into()),
                ..instrument.clone()
            },
            Instrument {
                symbol: "ETHUSDT".into(),
                ..instrument.clone()
            },
        ] {
            assert!(!costs.matches_instrument(&invalid));
            assert!(CostObservation::from_live_futures_fee_schedule(&invalid, &schedule).is_none());
        }
    }

    #[test]
    fn usdm_fee_context_distinguishes_zero_missing_and_bad_schedule() {
        let (instrument, schedule) = usdm_fixture();
        let zero = FuturesFeeSchedule {
            maker_rate: Decimal::ZERO,
            taker_rate: Decimal::ZERO,
            ..schedule.clone()
        };
        let cost = CostObservation::from_live_futures_fee_schedule(&instrument, &zero).unwrap();
        assert_eq!(
            cost.estimate_fee(dec!(100), FeeRole::Maker),
            Some(Decimal::ZERO)
        );
        for invalid in [
            FuturesFeeSchedule {
                symbol: "ETHUSDT".into(),
                ..schedule.clone()
            },
            FuturesFeeSchedule {
                maker_rate: dec!(-0.0002),
                ..schedule.clone()
            },
            FuturesFeeSchedule {
                taker_rate: Decimal::ONE,
                ..schedule.clone()
            },
        ] {
            assert!(
                CostObservation::from_live_futures_fee_schedule(&instrument, &invalid).is_none()
            );
        }
    }
    #[test]
    fn detached_live_cost_matches_exact_selected_instrument_in_both_products() {
        let (perp, futures) = usdm_fixture();
        let spot = instrument();
        let time = futures.observed_at;
        let spot_cost =
            CostObservation::from_live_spot_fee_schedule(&spot, &live_schedule(time)).unwrap();
        let perp_cost = CostObservation::from_live_futures_fee_schedule(&perp, &futures).unwrap();
        for (selected, cost) in [(&spot, spot_cost), (&perp, perp_cost)] {
            assert!(cost.matches_instrument(selected));
            for modified in [
                Instrument {
                    tick_size: dec!(0.02),
                    ..selected.clone()
                },
                Instrument {
                    lot_size: dec!(0.002),
                    ..selected.clone()
                },
                Instrument {
                    market_type: MarketType::UsEquity,
                    ..selected.clone()
                },
                Instrument {
                    base_currency: Some("ETH".into()),
                    ..selected.clone()
                },
                Instrument {
                    quote_currency: Some("USDC".into()),
                    ..selected.clone()
                },
            ] {
                assert!(!cost.matches_instrument(&modified));
            }
            let mut update = apexes_core::DepthUpdate {
                symbol: selected.symbol.clone(),
                venue: selected.venue,
                asset_class: Some(if selected.asset_class == AssetClass::Spot {
                    AssetClass::Perpetual
                } else {
                    AssetClass::Spot
                }),
                timestamp: time,
                source: None,
                source_range: None,
                sequence: Some(1),
                is_snapshot: true,
                bids: Vec::new(),
                asks: Vec::new(),
            };
            assert!(!cost.matches_at(&MarketEvent::Depth(update.clone()), selected, time));
            update.asset_class = Some(selected.asset_class);
            assert!(cost.matches_at(&MarketEvent::Depth(update), selected, time));
        }
    }

    #[test]
    fn live_constructor_refuses_invalid_contract_metadata_and_ambiguous_pair() {
        let i = instrument();
        let schedule = live_schedule(Utc::now());
        for modified in [
            Instrument {
                tick_size: Decimal::ZERO,
                ..i.clone()
            },
            Instrument {
                lot_size: dec!(-1),
                ..i.clone()
            },
            Instrument {
                market_type: MarketType::UsEquity,
                ..i.clone()
            },
            Instrument {
                base_currency: Some("ETH".into()),
                ..i.clone()
            },
        ] {
            assert!(CostObservation::from_live_spot_fee_schedule(&modified, &schedule).is_none());
        }
        let (i, schedule) = usdm_fixture();
        for modified in [
            Instrument {
                tick_size: Decimal::ZERO,
                ..i.clone()
            },
            Instrument {
                lot_size: dec!(-1),
                ..i.clone()
            },
        ] {
            assert!(
                CostObservation::from_live_futures_fee_schedule(&modified, &schedule).is_none()
            );
        }
    }

    #[test]
    fn frozen_session_cost_retains_existing_rule_update_semantics() {
        let i = instrument();
        let cost = CostObservation::from_frozen_rates(&i, dec!(1), dec!(2)).unwrap();
        let changed = Instrument {
            tick_size: dec!(0.02),
            lot_size: dec!(0.002),
            ..i.clone()
        };
        assert!(cost.matches_instrument(&changed));
        assert_eq!(cost.source(), CostSource::FrozenSimulated);
        assert!(cost.is_fresh_at(Utc::now()));
    }
    mod exact_estimate_tests;
}
