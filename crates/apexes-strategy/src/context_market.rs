//! F04.03 — Read-only per-event instrument metadata and session rule snapshot.
//! A symbol-keyed ledger cannot safely disambiguate duplicate symbols.
use apexes_core::{Instrument, MarketEvent, SymbolRules};
use chrono::{DateTime, Utc};
use std::collections::{BTreeMap, HashMap};

/// Origin of the rules exposed to a callback. Session configuration is
/// not evidence that the rules were effective at the event timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuleContextSource {
    SessionSupplied,
    SimulatedBoundedSpotIoc,
    SelectedHistoricalSimulatedIoc,
}

/// Independently selected local replay evidence, not exchange authentication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoricalRuleContext {
    /// None is legacy policy-only evidence, not an instrument commitment.
    pub instrument_scope: Option<Vec<Instrument>>,
    /// Exact modeled rules committed by the selected evidence, not a live
    /// exchange rule lookup. Retained once by the replay executor.
    pub selected_rules: BTreeMap<String, SymbolRules>,
    pub max_reference_age_ms: u32,
    pub source_id: String,
    pub expected_sha256: String,
    pub published_at: DateTime<Utc>,
    pub effective_from: DateTime<Utc>,
    pub effective_until_exclusive: DateTime<Utc>,
    /// Optional original archive comparison actually required by the replay.
    /// This is not an attestation of publication or venue authenticity.
    pub archive: Option<HistoricalRuleArchiveContext>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoricalRuleArchiveContext {
    pub historical_rule_sha256: String,
    pub declaration_sha256: String,
    pub response_sha256: String,
    pub declared_capture_at: DateTime<Utc>,
}

impl HistoricalRuleArchiveContext {
    fn matches(&self, evidence: &HistoricalRuleContext) -> bool {
        let valid_pin = |pin: &str| {
            pin.len() == 64
                && pin
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        };
        evidence.instrument_scope.is_some()
            && self.historical_rule_sha256 == evidence.expected_sha256
            && valid_pin(&self.declaration_sha256)
            && valid_pin(&self.response_sha256)
            && evidence.published_at <= self.declared_capture_at
            && self.declared_capture_at <= evidence.effective_from
    }
}

impl HistoricalRuleContext {
    /// Verify the independently selected exact inventory against the callback
    /// session, not merely a matching symbol. Legacy V1 remains policy-only.
    pub fn matches_scope(&self, instruments: &[Instrument]) -> bool {
        let Some(selected) = self.instrument_scope.as_ref() else {
            return true;
        };
        if selected.is_empty()
            || selected.len() > 128
            || selected.len() != instruments.len()
            || !selected
                .windows(2)
                .all(|pair| pair[0].symbol < pair[1].symbol)
        {
            return false;
        }
        // No allocation in the callback: a bounded bitset detects duplicate
        // configured entries as well as missing or altered identities.
        let mut seen = 0u128;
        for configured in instruments {
            let Ok(index) = selected.binary_search_by(|item| item.symbol.cmp(&configured.symbol))
            else {
                return false;
            };
            let bit = 1u128 << index;
            if seen & bit != 0 || &selected[index] != configured {
                return false;
            }
            seen |= bit;
        }
        true
    }

    /// Match the complete selected policy to the configured inventory and
    /// the exact rule values exposed to this callback. V1 remains policy-only;
    /// it cannot be promoted to V2 instrument identity by this comparison.
    pub fn matches_rules(
        &self,
        instruments: &[Instrument],
        instrument: &Instrument,
        rules: &SymbolRules,
    ) -> bool {
        use apexes_core::{AssetClass, Venue};
        use rust_decimal::Decimal;
        if self.max_reference_age_ms == 0
            || instruments.is_empty()
            || instruments.len() > 128
            || self.selected_rules.len() != instruments.len()
            || !self.matches_scope(instruments)
            || self.selected_rules.get(&instrument.symbol) != Some(rules)
        {
            return false;
        }
        // Sort bounded borrowed keys without allocating. Equality with the
        // map's canonical keys rejects both duplicate and missing symbols.
        let mut keys = [""; 128];
        let mut matched_event = false;
        for (index, configured) in instruments.iter().enumerate() {
            if configured.venue != Venue::Binance || configured.asset_class != AssetClass::Spot {
                return false;
            }
            let Some(selected) = self.selected_rules.get(&configured.symbol) else {
                return false;
            };
            if selected.price_tick <= Decimal::ZERO
                || selected.quantity_step <= Decimal::ZERO
                || selected.min_quantity <= Decimal::ZERO
                || selected.max_quantity < selected.min_quantity
                || selected.min_notional < Decimal::ZERO
                || (self.instrument_scope.is_some()
                    && (selected.price_tick != configured.tick_size
                        || selected.quantity_step != configured.lot_size))
            {
                return false;
            }
            keys[index] = &configured.symbol;
            matched_event |= configured == instrument;
        }
        let keys = &mut keys[..instruments.len()];
        keys.sort_unstable();
        matched_event
            && keys
                .iter()
                .copied()
                .eq(self.selected_rules.keys().map(String::as_str))
    }

    pub fn covers(&self, now: DateTime<Utc>) -> bool {
        !self.source_id.is_empty()
            && self.source_id.len() <= 256
            && self.source_id.trim() == self.source_id
            && !self.source_id.chars().any(char::is_control)
            && self.expected_sha256.len() == 64
            && self
                .expected_sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            && self
                .archive
                .as_ref()
                .is_none_or(|archive| archive.matches(self))
            && self.published_at <= self.effective_from
            && self.effective_from <= now
            && now < self.effective_until_exclusive
    }
}

/// Historical Spot provenance cannot be attached to a Futures mark or
/// an explicit non-Spot depth event. Unscoped observations still rely on
/// the independently selected local dataset, not authenticated product data.
fn historical_spot_event_at(event: &MarketEvent) -> Option<DateTime<Utc>> {
    use apexes_core::AssetClass;
    match event {
        MarketEvent::Tick(tick) => Some(tick.timestamp),
        MarketEvent::Trade(trade) => Some(trade.timestamp),
        MarketEvent::Depth(depth)
            if depth
                .asset_class
                .is_none_or(|asset| asset == AssetClass::Spot) =>
        {
            Some(depth.timestamp)
        }
        MarketEvent::Bar(bar) if bar.open_time <= bar.close_time => Some(bar.close_time),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy)]
pub struct InstrumentContext<'a> {
    instrument: &'a Instrument,
    historical_event_at: Option<DateTime<Utc>>,
    instruments: &'a [Instrument],
    rules: Option<&'a SymbolRules>,
    rules_source: Option<RuleContextSource>,
    historical_rules: Option<&'a HistoricalRuleContext>,
    margin_input_coverage: Option<crate::MarginInputCoverage>,
    margin_ledger_source: Option<crate::MarginLedgerSource>,
    modeled_depth_cost: Option<&'a crate::ModeledDepthCostContext>,
    observed_funding: Option<&'a crate::ObservedFundingContext>,
    live_next_funding: Option<Option<&'a crate::NextFundingContext>>,
    spot_wallet: Option<apexes_core::SpotWalletObservation>,
    usdm_wallet: Option<&'a apexes_core::UsdmWalletObservation>,
    usdm_position_risk: Option<&'a apexes_core::UsdmPositionRiskObservation>,
    demo_account: Option<&'a crate::DemoAccountObservation>,
}

impl<'a> InstrumentContext<'a> {
    /// Resolve only a unique configured symbol with the event's venue.
    /// Some market events carry product evidence, but the symbol-keyed
    /// ledger still cannot disambiguate duplicate configured symbols.
    pub fn for_event(
        event: &MarketEvent,
        instruments: &'a [Instrument],
        rules: &'a HashMap<String, SymbolRules>,
    ) -> Option<Self> {
        let mut candidates = instruments.iter().filter(|i| i.symbol == event.symbol());
        let instrument = candidates.next()?;
        if candidates.next().is_some() || !event.matches_instrument(instrument) {
            return None;
        }
        Some(Self {
            instrument,
            historical_event_at: historical_spot_event_at(event),
            instruments,
            historical_rules: None,
            margin_input_coverage: None,
            margin_ledger_source: None,
            modeled_depth_cost: None,
            observed_funding: None,
            live_next_funding: None,
            spot_wallet: None,
            usdm_wallet: None,
            usdm_position_risk: None,
            demo_account: None,
            rules: rules.get(&instrument.symbol),
            rules_source: rules
                .get(&instrument.symbol)
                .map(|_| RuleContextSource::SessionSupplied),
        })
    }

    pub fn instrument(self) -> &'a Instrument {
        self.instrument
    }

    /// Resolve the symbol-keyed ledger against the same configured universe
    /// as the event. An ambiguous symbol is never an allocation identity.
    pub(crate) fn ledger_instrument(self, symbol: &str) -> Option<&'a Instrument> {
        let mut candidates = self.instruments.iter().filter(|i| i.symbol == symbol);
        let instrument = candidates.next()?;
        candidates.next().is_none().then_some(instrument)
    }

    /// Session-supplied rules, not a claim of current exchange validity.
    pub fn rules(self) -> Option<&'a SymbolRules> {
        self.rules
    }

    /// No source is returned when the rule snapshot itself is absent.
    pub fn rules_source(self) -> Option<RuleContextSource> {
        self.rules_source
    }

    /// Supply the simulator's configured IOC constraints only when no
    /// session rule snapshot is available. These are modeled constraints,
    /// not verified effective exchange rules or an admission decision.
    pub fn with_simulated_ioc_rules(mut self, rules: &'a SymbolRules) -> Self {
        if self.rules.is_none()
            && self.instrument.venue == apexes_core::Venue::Binance
            && self.instrument.asset_class == apexes_core::AssetClass::Spot
        {
            self.rules = Some(rules);
            self.rules_source = Some(RuleContextSource::SimulatedBoundedSpotIoc);
        }
        self
    }

    /// Upgrade only modeled IOC rules, never session-supplied rules. The
    /// executor must have verified the independent selection before exposing it.
    pub fn with_historical_ioc_evidence(
        mut self,
        evidence: &'a HistoricalRuleContext,
        now: DateTime<Utc>,
    ) -> Self {
        if matches!(
            self.rules_source,
            Some(
                RuleContextSource::SimulatedBoundedSpotIoc
                    | RuleContextSource::SelectedHistoricalSimulatedIoc
            )
        ) {
            self.historical_rules = (evidence.covers(now)
                && self
                    .historical_event_at
                    .is_some_and(|observed| observed <= now && evidence.covers(observed))
                && self.rules.is_some_and(|rules| {
                    evidence.matches_rules(self.instruments, self.instrument, rules)
                }))
            .then_some(evidence);
            self.rules_source = Some(if self.historical_rules.is_some() {
                RuleContextSource::SelectedHistoricalSimulatedIoc
            } else {
                RuleContextSource::SimulatedBoundedSpotIoc
            });
        }
        self
    }

    pub fn historical_rules(self) -> Option<&'a HistoricalRuleContext> {
        self.historical_rules
    }

    /// The producer explicitly identifies a local margin ledger, including
    /// a genuinely empty ledger. Merely attaching a venue wallet or risk
    /// response must not mark the ledger as available.
    pub fn with_margin_ledger_source(mut self, source: crate::MarginLedgerSource) -> Self {
        self.margin_ledger_source = Some(source);
        self
    }

    pub fn margin_ledger_source(self) -> Option<crate::MarginLedgerSource> {
        self.margin_ledger_source
    }

    /// Attach coverage computed by the local ledger for this event instrument.
    pub fn with_margin_input_coverage(
        mut self,
        coverage: Option<crate::MarginInputCoverage>,
    ) -> Self {
        self.margin_input_coverage = coverage;
        self
    }

    pub fn margin_input_coverage(self) -> Option<crate::MarginInputCoverage> {
        self.margin_input_coverage
    }

    /// Attach a bounded strict-simulator estimate. Native consumers also
    /// check the callback's top-of-book and frozen fee observations.
    pub fn with_modeled_depth_cost(
        mut self,
        observation: Option<&'a crate::ModeledDepthCostContext>,
        event: &MarketEvent,
        now: DateTime<Utc>,
    ) -> Self {
        self.modeled_depth_cost = observation.filter(|o| o.matches_at(self.instrument, event, now));
        self
    }

    pub fn modeled_depth_cost(self) -> Option<&'a crate::ModeledDepthCostContext> {
        self.modeled_depth_cost
    }

    /// Attach only a final historical rate for this exact callback boundary.
    pub fn with_observed_funding(
        mut self,
        observation: Option<&'a crate::ObservedFundingContext>,
        now: DateTime<Utc>,
    ) -> Self {
        self.observed_funding = observation.filter(|o| o.matches_at(self.instrument, now));
        self
    }

    pub fn observed_funding(self) -> Option<&'a crate::ObservedFundingContext> {
        self.observed_funding
    }

    /// None = executor does not participate; Some(None) = live source
    /// unavailable/refused. Explicit refusal must never fall back to raw data.
    pub fn with_live_next_funding(
        mut self,
        observation: Option<&'a crate::NextFundingContext>,
        now: DateTime<Utc>,
    ) -> Self {
        self.live_next_funding = Some(observation.filter(|o| o.matches_at(self.instrument, now)));
        self
    }

    pub fn live_next_funding(self) -> Option<Option<&'a crate::NextFundingContext>> {
        self.live_next_funding
    }

    /// Attach an observation selected by the live executor for this exact
    /// configured instrument. The snapshot itself must be causal and fresh.
    pub fn with_spot_wallet(
        mut self,
        wallet: Option<apexes_core::SpotWalletObservation>,
        now: DateTime<Utc>,
    ) -> Self {
        self.spot_wallet = wallet.filter(|w| w.matches_at(self.instrument, now));
        self
    }

    /// Revalidate against the actual callback time, not only the time
    /// supplied at attachment. A copied context must not extend freshness.
    pub fn spot_wallet(self, now: DateTime<Utc>) -> Option<apexes_core::SpotWalletObservation> {
        self.spot_wallet
            .filter(|w| w.matches_at(self.instrument, now))
    }

    pub fn with_usdm_wallet(
        mut self,
        wallet: Option<&'a apexes_core::UsdmWalletObservation>,
        now: DateTime<Utc>,
    ) -> Self {
        self.usdm_wallet = wallet.filter(|w| w.matches_at(self.instrument, now));
        self
    }

    pub fn usdm_wallet(self, now: DateTime<Utc>) -> Option<&'a apexes_core::UsdmWalletObservation> {
        self.usdm_wallet
            .filter(|w| w.matches_at(self.instrument, now))
    }

    /// Attach independently acquired scoped read-only position-risk evidence.
    /// Never modify the local ledger or infer a flat position on absence.
    pub fn with_usdm_position_risk(
        mut self,
        observation: Option<&'a apexes_core::UsdmPositionRiskObservation>,
        now: DateTime<Utc>,
    ) -> Self {
        self.usdm_position_risk = observation.filter(|o| o.matches_at(self.instrument, now));
        self
    }

    pub fn usdm_position_risk(
        self,
        now: DateTime<Utc>,
    ) -> Option<&'a apexes_core::UsdmPositionRiskObservation> {
        self.usdm_position_risk
            .filter(|o| o.matches_at(self.instrument, now))
    }

    /// Only the owned demo executor attaches this reconciled snapshot.
    pub fn with_demo_account(
        mut self,
        account: Option<&'a crate::DemoAccountObservation>,
        now: DateTime<Utc>,
    ) -> Self {
        self.demo_account = account.filter(|a| a.matches_at(self.instrument, now));
        self
    }

    pub fn demo_account(self, now: DateTime<Utc>) -> Option<&'a crate::DemoAccountObservation> {
        self.demo_account
            .filter(|a| a.matches_at(self.instrument, now))
    }

    /// Requalify a retained context at the actual callback, rather than
    /// trusting attachment-time historical provenance or final funding.
    /// Ordinary modeled/session rules survive a provenance downgrade.
    /// A caller-supplied different observation must not inherit the
    /// original event's historical selection, even inside its interval.
    pub fn for_callback(mut self, event: &MarketEvent, now: DateTime<Utc>) -> Option<Self> {
        if !self.matches(event) {
            return None;
        }
        let observed = historical_spot_event_at(event);
        if self.historical_rules.is_some_and(|evidence| {
            observed != self.historical_event_at
                || !observed.is_some_and(|at| at <= now && evidence.covers(at))
                || !evidence.covers(now)
                || !self.rules.is_some_and(|rules| {
                    evidence.matches_rules(self.instruments, self.instrument, rules)
                })
        }) {
            self.historical_rules = None;
            self.rules_source = Some(RuleContextSource::SimulatedBoundedSpotIoc);
        }
        self.historical_event_at = observed;
        self.observed_funding = self
            .observed_funding
            .filter(|funding| funding.matches_at(self.instrument, now));
        // Other detached observations have independent freshness and
        // identity checks at readback; do not infer data for a new event.
        self.modeled_depth_cost = self
            .modeled_depth_cost
            .filter(|observation| observation.matches_at(self.instrument, event, now));
        self.live_next_funding = self.live_next_funding.map(|observation| {
            observation.filter(|funding| funding.matches_at(self.instrument, now))
        });
        self.spot_wallet = self.spot_wallet(now);
        self.usdm_wallet = self.usdm_wallet(now);
        self.usdm_position_risk = self.usdm_position_risk(now);
        self.demo_account = self.demo_account(now);
        Some(self)
    }

    pub fn matches(self, event: &MarketEvent) -> bool {
        event.matches_instrument(self.instrument)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeDelta;

    #[test]
    fn historical_provenance_requires_bounded_source_and_canonical_digest() {
        let start = DateTime::from_timestamp(100, 0).unwrap();
        let valid = HistoricalRuleContext {
            archive: None,
            instrument_scope: None,
            selected_rules: BTreeMap::new(),
            max_reference_age_ms: 1000,
            source_id: "fixture".into(),
            expected_sha256: "a".repeat(64),
            published_at: start,
            effective_from: start,
            effective_until_exclusive: start + TimeDelta::seconds(1),
        };
        for source_id in [
            String::new(),
            " fixture".into(),
            "bad\nsource".into(),
            "a".repeat(257),
        ] {
            assert!(
                !HistoricalRuleContext {
                    source_id,
                    ..valid.clone()
                }
                .covers(start)
            );
        }
        for expected_sha256 in ["a".repeat(63), "A".repeat(64), "g".repeat(64)] {
            assert!(
                !HistoricalRuleContext {
                    expected_sha256,
                    ..valid.clone()
                }
                .covers(start)
            );
        }
        assert!(
            HistoricalRuleContext {
                source_id: "a".repeat(256),
                ..valid
            }
            .covers(start)
        );
    }

    #[test]
    fn archive_binding_refuses_legacy_mismatched_and_out_of_interval_evidence() {
        use apexes_core::{AssetClass, MarketType, Venue};
        use rust_decimal::Decimal;
        let start = DateTime::from_timestamp(100, 0).unwrap();
        let i = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            Decimal::ONE,
            Decimal::ONE,
            Decimal::ONE,
        )
        .unwrap();
        let valid = HistoricalRuleContext {
            archive: Some(HistoricalRuleArchiveContext {
                historical_rule_sha256: "a".repeat(64),
                declaration_sha256: "b".repeat(64),
                response_sha256: "c".repeat(64),
                declared_capture_at: start,
            }),
            instrument_scope: Some(vec![i]),
            selected_rules: BTreeMap::new(),
            max_reference_age_ms: 1000,
            source_id: "fixture".into(),
            expected_sha256: "a".repeat(64),
            published_at: start - TimeDelta::seconds(1),
            effective_from: start,
            effective_until_exclusive: start + TimeDelta::seconds(1),
        };
        assert!(valid.covers(start));
        assert!(!valid.covers(valid.effective_until_exclusive));
        let mut legacy = valid.clone();
        legacy.instrument_scope = None;
        assert!(!legacy.covers(start));
        legacy.archive = None;
        assert!(legacy.covers(start));
        for mutation in 0..5 {
            let mut invalid = valid.clone();
            let archive = invalid.archive.as_mut().unwrap();
            match mutation {
                0 => archive.historical_rule_sha256 = "d".repeat(64),
                1 => archive.declaration_sha256 = "B".repeat(64),
                2 => archive.response_sha256 = "c".repeat(63),
                3 => archive.declared_capture_at = start + TimeDelta::nanoseconds(1),
                _ => archive.declared_capture_at = start - TimeDelta::seconds(2),
            }
            assert!(!invalid.covers(start));
        }
    }

    #[test]
    fn reselection_refuses_expired_provenance_without_overwriting_session_rules() {
        use apexes_core::{AssetClass, MarketType, Venue};
        use rust_decimal::Decimal;
        let start = DateTime::from_timestamp(100, 0).unwrap();
        let end = start + TimeDelta::seconds(1);
        let mut evidence = HistoricalRuleContext {
            archive: None,
            instrument_scope: None,
            selected_rules: BTreeMap::new(),
            max_reference_age_ms: 1000,
            source_id: "fixture".into(),
            expected_sha256: "a".repeat(64),
            published_at: start,
            effective_from: start,
            effective_until_exclusive: end,
        };
        let instrument = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            Decimal::ONE,
            Decimal::ONE,
            Decimal::ONE,
        )
        .unwrap();
        let rules = SymbolRules {
            quantity_step: Decimal::ONE,
            min_quantity: Decimal::ONE,
            max_quantity: Decimal::ONE,
            price_tick: Decimal::ONE,
            min_notional: Decimal::ONE,
        };
        evidence
            .selected_rules
            .insert(instrument.symbol.clone(), rules.clone());
        let base = InstrumentContext {
            instrument: &instrument,
            historical_event_at: Some(start),
            instruments: std::slice::from_ref(&instrument),
            rules: Some(&rules),
            rules_source: Some(RuleContextSource::SimulatedBoundedSpotIoc),
            historical_rules: None,
            margin_input_coverage: None,
            margin_ledger_source: None,
            modeled_depth_cost: None,
            observed_funding: None,
            live_next_funding: None,
            spot_wallet: None,
            usdm_wallet: None,
            usdm_position_risk: None,
            demo_account: None,
        };
        let selected = base.with_historical_ioc_evidence(&evidence, start);
        assert_eq!(selected.historical_rules(), Some(&evidence));
        let expired = selected.with_historical_ioc_evidence(&evidence, end);
        assert_eq!(expired.historical_rules(), None);
        assert_eq!(
            expired.rules_source(),
            Some(RuleContextSource::SimulatedBoundedSpotIoc)
        );
        assert_eq!(expired.rules(), Some(&rules));
        let session = InstrumentContext {
            rules_source: Some(RuleContextSource::SessionSupplied),
            ..base
        }
        .with_historical_ioc_evidence(&evidence, start);
        assert_eq!(
            session.rules_source(),
            Some(RuleContextSource::SessionSupplied)
        );
        assert_eq!(session.historical_rules(), None);
    }

    #[test]
    fn bound_provenance_checks_full_configured_inventory_without_order_dependence() {
        use apexes_core::{AssetClass, MarketType, Venue};
        use rust_decimal_macros::dec;
        let start = DateTime::from_timestamp(100, 0).unwrap();
        let instrument = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            dec!(1),
        )
        .unwrap();
        let mut eth = instrument.clone();
        eth.symbol = "ETHUSDT".into();
        eth.base_currency = Some("ETH".into());
        let evidence = HistoricalRuleContext {
            archive: None,
            instrument_scope: Some(vec![instrument.clone(), eth.clone()]),
            selected_rules: BTreeMap::new(),
            max_reference_age_ms: 1000,
            source_id: "fixture".into(),
            expected_sha256: "a".repeat(64),
            published_at: start,
            effective_from: start,
            effective_until_exclusive: start + TimeDelta::seconds(1),
        };
        assert!(evidence.matches_scope(&[eth.clone(), instrument.clone()]));
        assert!(!evidence.matches_scope(std::slice::from_ref(&instrument)));
        assert!(!evidence.matches_scope(&[instrument.clone(), instrument.clone()]));
        let mut changed = eth.clone();
        changed.lot_size = dec!(0.002);
        assert!(!evidence.matches_scope(&[instrument.clone(), changed]));
        let mut reordered = evidence.clone();
        reordered.instrument_scope.as_mut().unwrap().reverse();
        assert!(!reordered.matches_scope(&[instrument.clone(), eth.clone()]));
        let mut legacy = evidence;
        legacy.instrument_scope = None;
        assert!(legacy.matches_scope(&[instrument, eth]));
    }

    #[test]
    fn bound_scope_capacity_handles_last_bit_and_rejects_extra_or_duplicate() {
        use apexes_core::{AssetClass, MarketType, Venue};
        use rust_decimal::Decimal;
        let start = DateTime::from_timestamp(100, 0).unwrap();
        let scope: Vec<_> = (0..128)
            .map(|index| {
                let base = format!("COIN{index:03}");
                Instrument::new(
                    format!("{base}USDT"),
                    MarketType::Crypto,
                    Venue::Binance,
                    AssetClass::Spot,
                    Some(base),
                    Some("USDT".into()),
                    Decimal::ONE,
                    Decimal::ONE,
                    Decimal::ONE,
                )
                .unwrap()
            })
            .collect();
        let evidence = HistoricalRuleContext {
            archive: None,
            instrument_scope: Some(scope.clone()),
            selected_rules: BTreeMap::new(),
            max_reference_age_ms: 1000,
            source_id: "fixture".into(),
            expected_sha256: "a".repeat(64),
            published_at: start,
            effective_from: start,
            effective_until_exclusive: start + TimeDelta::seconds(1),
        };
        let mut reversed = scope.clone();
        reversed.reverse();
        assert!(evidence.matches_scope(&reversed));
        reversed[0] = reversed[1].clone();
        assert!(!evidence.matches_scope(&reversed));
        let mut oversized = evidence;
        oversized
            .instrument_scope
            .as_mut()
            .unwrap()
            .push(scope[0].clone());
        assert!(!oversized.matches_scope(&scope));
    }

    #[test]
    fn historical_provenance_interval_is_half_open_and_causal() {
        let start = DateTime::from_timestamp(100, 0).unwrap();
        let end = start + TimeDelta::seconds(1);
        let mut evidence = HistoricalRuleContext {
            archive: None,
            instrument_scope: None,
            selected_rules: BTreeMap::new(),
            max_reference_age_ms: 1000,
            source_id: "fixture".into(),
            expected_sha256: "a".repeat(64),
            published_at: start,
            effective_from: start,
            effective_until_exclusive: end,
        };
        assert!(!evidence.covers(start - TimeDelta::nanoseconds(1)));
        assert!(evidence.covers(start));
        assert!(evidence.covers(end - TimeDelta::nanoseconds(1)));
        assert!(!evidence.covers(end));
        evidence.published_at = end;
        assert!(!evidence.covers(start));
    }
}

#[cfg(test)]
mod historical_policy_tests;

#[cfg(test)]
mod event_identity_tests;
