//! Caller-supplied rule evidence for a fixed simulated IOC policy.
//! No assertion of exchange authenticity or upstream completeness.
use crate::SimulatedExecution;
use apexes_core::{Instrument, MarketEvent};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalRuleEvidence {
    pub source_id: String,
    /// Caller-declared publication time; not independently attested.
    pub published_at: DateTime<Utc>,
    pub effective_from: DateTime<Utc>,
    pub effective_until_exclusive: DateTime<Utc>,
    pub execution: SimulatedExecution,
    /// V2 binds the full selected instrument inventory in canonical symbol order.
    /// Absence is legacy V1: the digest commits only to the rule policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument_scope: Option<Vec<Instrument>>,
}

/// Independently selected evidence and its expected domain-separated digest.
/// A match proves consistency with supplied inputs, not external provenance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalRuleSelection {
    pub evidence: HistoricalRuleEvidence,
    pub expected_sha256: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RuleEvidenceEnvelope<T> {
    version: u32,
    evidence: T,
}

impl HistoricalRuleSelection {
    pub fn verify(
        &self,
        instruments: &[Instrument],
        execution: &SimulatedExecution,
        events: &[MarketEvent],
    ) -> Result<(), String> {
        self.evidence
            .verify_selected(&self.expected_sha256, instruments, execution, events)
    }
    /// Verify the independently selected digest and configured scope without
    /// claiming that any observations have been covered yet.
    pub fn verify_selection_scope(
        &self,
        instruments: &[Instrument],
        execution: &SimulatedExecution,
    ) -> Result<(), String> {
        if !valid_sha256(&self.expected_sha256) {
            return Err("invalid selected historical rule digest".into());
        }
        if self.evidence.selected_sha256(instruments, execution)? != self.expected_sha256 {
            return Err("selected historical rule digest mismatch".into());
        }
        Ok(())
    }

    /// Import canonical evidence against a separately selected commitment.
    /// The replay runner must still qualify the original sealed observations.
    pub fn decode_selected(
        bytes: &[u8],
        expected_sha256: &str,
        instruments: &[Instrument],
        execution: &SimulatedExecution,
    ) -> Result<Self, String> {
        if !valid_sha256(expected_sha256) {
            return Err("invalid selected historical rule digest".into());
        }
        if bytes.is_empty() || bytes.len() > HistoricalRuleEvidence::MAX_DURABLE_BYTES {
            return Err("historical rule evidence exceeds capacity or is empty".into());
        }
        let envelope: RuleEvidenceEnvelope<HistoricalRuleEvidence> = serde_json::from_slice(bytes)
            .map_err(|_| "invalid historical rule evidence envelope")?;
        if envelope.version != envelope.evidence.version() {
            return Err("unsupported or mismatched historical rule evidence version".into());
        }
        let selection = Self {
            evidence: envelope.evidence,
            expected_sha256: expected_sha256.to_owned(),
        };
        selection.verify_selection_scope(instruments, execution)?;
        if selection.evidence.encode_durable(instruments, execution)? != bytes {
            return Err("noncanonical historical rule evidence envelope".into());
        }
        Ok(selection)
    }

    /// Requalify the rule and dataset portions of a retained report against
    /// independently selected evidence and the original observations. This
    /// does not verify fills, performance or external source authenticity.
    pub fn verify_report_selection(
        &self,
        report: &crate::BacktestReport,
        manifest: &crate::historical_dataset::DatasetManifest,
        instruments: &[Instrument],
        range: &std::ops::Range<chrono::NaiveDate>,
        events: &[MarketEvent],
    ) -> Result<(), String> {
        if report.historical_rule_selection.as_ref() != Some(self) {
            return Err("report historical rule selection mismatch".into());
        }
        let execution = report
            .simulated_execution
            .as_ref()
            .ok_or("missing report execution policy")?;
        self.verify(instruments, execution, events)?;
        let retained = report
            .historical_dataset
            .as_ref()
            .ok_or("missing report historical dataset")?;
        if &retained.manifest != manifest {
            return Err("report historical dataset selection mismatch".into());
        }
        manifest.verify_scope(instruments, range)?;
        let actual = manifest.verify(events)?;
        if retained.event_count != actual.event_count
            || retained.empty_partitions != actual.empty_partitions
            || retained.upstream_completeness_verified
        {
            return Err("report historical dataset count or completeness mismatch".into());
        }
        Ok(())
    }
    /// Verify the independently selected canonical report commitment in
    /// addition to requalifying its historical rule and dataset inputs.
    /// Digest equality is not a recomputation of execution or performance.
    pub fn verify_selected_report(
        &self,
        report: &crate::BacktestReport,
        expected_report_sha256: &str,
        manifest: &crate::historical_dataset::DatasetManifest,
        instruments: &[Instrument],
        range: &std::ops::Range<chrono::NaiveDate>,
        events: &[MarketEvent],
    ) -> Result<(), String> {
        if !valid_sha256(expected_report_sha256) {
            return Err("invalid selected report digest".into());
        }
        let actual = crate::replay_identity::canonical_report_sha256(report)
            .map_err(|error| error.to_string())?;
        if actual != expected_report_sha256 {
            return Err("selected report digest mismatch".into());
        }
        self.verify_report_selection(report, manifest, instruments, range, events)
    }
}

impl HistoricalRuleEvidence {
    /// Canonical evidence-only bytes; selection digest travels separately.
    pub const MAX_DURABLE_BYTES: usize = 256 * 1024;

    /// Legacy evidence is still readable under its original commitment.
    pub fn version(&self) -> u32 {
        if self.instrument_scope.is_some() {
            2
        } else {
            1
        }
    }

    /// Construct a V2 selection from explicit configured instruments.
    /// Does not read current exchange metadata or infer historical rules.
    pub fn bind_instrument_scope(mut self, instruments: &[Instrument]) -> Result<Self, String> {
        if self.instrument_scope.is_some() {
            return Err("historical rule evidence already has a selected scope".into());
        }
        if instruments.is_empty() || instruments.len() > 128 {
            return Err("invalid historical rule instrument scope size".into());
        }
        let mut scope = instruments.to_vec();
        scope.sort_by(|a, b| a.symbol.cmp(&b.symbol));
        self.instrument_scope = Some(scope);
        self.verify_scope(instruments, &self.execution)?;
        Ok(self)
    }

    pub fn encode_durable(
        &self,
        instruments: &[Instrument],
        execution: &SimulatedExecution,
    ) -> Result<Vec<u8>, String> {
        self.verify_scope(instruments, execution)?;
        crate::bounded_evidence_json::encode(
            &RuleEvidenceEnvelope {
                version: self.version(),
                evidence: self,
            },
            Self::MAX_DURABLE_BYTES,
        )
        .map_err(|error| match error {
            crate::bounded_evidence_json::EncodeError::Capacity => {
                "historical rule evidence exceeds capacity".into()
            }
            crate::bounded_evidence_json::EncodeError::Encoding => {
                "historical rule evidence encoding failed".into()
            }
        })
    }

    /// The selected policy must match exactly, not just the rule keys.
    pub fn verify_scope(
        &self,
        instruments: &[Instrument],
        execution: &SimulatedExecution,
    ) -> Result<(), String> {
        if self.source_id.is_empty()
            || self.source_id.len() > 256
            || self.source_id.trim() != self.source_id
            || self.source_id.chars().any(char::is_control)
        {
            return Err("invalid historical rule source identifier".into());
        }
        if self.published_at > self.effective_from
            || self.effective_from >= self.effective_until_exclusive
        {
            return Err("invalid historical rule publication or effective interval".into());
        }
        if instruments.is_empty()
            || instruments.len() > 128
            || !self.execution.bounded()
            || &self.execution != execution
        {
            return Err("invalid or mismatched historical rule policy".into());
        }
        let mut symbols = std::collections::BTreeSet::new();
        if instruments.iter().any(|i| {
            i.symbol.is_empty()
                || i.symbol.len() > 128
                || i.symbol.chars().any(char::is_control)
                || !symbols.insert(&i.symbol)
        }) {
            return Err("invalid or ambiguous historical rule instrument scope".into());
        }
        self.execution.validate(instruments)?;
        if let Some(scope) = &self.instrument_scope {
            verify_bound_scope(scope, instruments, execution)?;
        }
        Ok(())
    }

    /// Checks the supplied observation timeline, not the absence of upstream gaps.
    pub fn verify_events(
        &self,
        instruments: &[Instrument],
        execution: &SimulatedExecution,
        events: &[MarketEvent],
    ) -> Result<(), String> {
        self.verify_scope(instruments, execution)?;
        if events.is_empty() {
            return Err("historical rule evidence requires nonempty event history".into());
        }
        for event in events {
            let observed = crate::market_data_source::observation_timestamp(event);
            if observed < self.effective_from
                || observed >= self.effective_until_exclusive
                || !instruments.iter().any(|i| {
                    i.symbol == event.symbol()
                        && i.venue == event.venue()
                        && (self.instrument_scope.is_none()
                            || match event {
                                MarketEvent::Depth(depth) => depth
                                    .asset_class
                                    .is_none_or(|product| product == i.asset_class),
                                MarketEvent::MarkPrice(_) => false,
                                _ => true,
                            })
                })
            {
                return Err("event outside historical rule scope or effective interval".into());
            }
        }
        Ok(())
    }

    /// Stable commitment to this supplied evidence, not source authentication.
    pub fn selected_sha256(
        &self,
        instruments: &[Instrument],
        execution: &SimulatedExecution,
    ) -> Result<String, String> {
        self.verify_scope(instruments, execution)?;
        let mut digest = Sha256::new();
        digest.update(if self.instrument_scope.is_some() {
            b"apexes-historical-rule-evidence-v2\0"
        } else {
            b"apexes-historical-rule-evidence-v1\0"
        });
        digest.update(serde_json::to_vec(self).map_err(|e| e.to_string())?);
        Ok(format!("{:x}", digest.finalize()))
    }
    /// Verify an independently selected commitment before qualifying event coverage.
    pub fn verify_selected(
        &self,
        expected_sha256: &str,
        instruments: &[Instrument],
        execution: &SimulatedExecution,
        events: &[MarketEvent],
    ) -> Result<(), String> {
        if !valid_sha256(expected_sha256) {
            return Err("invalid selected historical rule digest".into());
        }
        if self.selected_sha256(instruments, execution)? != expected_sha256 {
            return Err("selected historical rule digest mismatch".into());
        }
        self.verify_events(instruments, execution, events)
    }
}

fn verify_bound_scope(
    selected: &[Instrument],
    instruments: &[Instrument],
    execution: &SimulatedExecution,
) -> Result<(), String> {
    use apexes_core::{AssetClass, MarketType, Venue};
    use rust_decimal::Decimal;

    if selected.len() != instruments.len()
        || selected.is_empty()
        || selected.len() > 128
        || !selected
            .windows(2)
            .all(|pair| pair[0].symbol < pair[1].symbol)
    {
        return Err("invalid canonical historical instrument inventory".into());
    }
    let SimulatedExecution::BoundedSpotIoc { rules, .. } = execution else {
        return Err("historical instrument inventory requires bounded Spot IOC".into());
    };
    let valid_asset = |asset: &str| {
        !asset.is_empty()
            && asset.len() <= 128
            && !asset.chars().any(|c| c.is_control() || c.is_whitespace())
    };
    for item in selected {
        let (Some(base), Some(quote)) = (&item.base_currency, &item.quote_currency) else {
            return Err("missing selected historical base or quote asset".into());
        };
        let rule = rules
            .get(&item.symbol)
            .ok_or("missing selected historical symbol rule")?;
        if item.market_type != MarketType::Crypto
            || item.venue != Venue::Binance
            || item.asset_class != AssetClass::Spot
            || item.multiplier != Decimal::ONE
            || !valid_asset(base)
            || !valid_asset(quote)
            || base == quote
            || item.symbol != format!("{base}{quote}")
            || item.tick_size != rule.price_tick
            || item.lot_size != rule.quantity_step
            || !instruments.iter().any(|configured| configured == item)
        {
            return Err("historical instrument identity or increments mismatch".into());
        }
    }
    Ok(())
}

fn valid_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[cfg(test)]
mod scope_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{AssetClass, MarketType, SymbolRules, TradeEvent, Venue};
    use chrono::{TimeDelta, TimeZone};
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;
    use std::collections::BTreeMap;

    pub(super) fn fixture() -> (Instrument, HistoricalRuleEvidence) {
        let start = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        let instrument = Instrument::new(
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
        .unwrap();
        let evidence = HistoricalRuleEvidence {
            source_id: "caller-supplied-fixture".into(),
            instrument_scope: None,
            published_at: start - TimeDelta::seconds(1),
            effective_from: start,
            effective_until_exclusive: start + TimeDelta::seconds(10),
            execution: SimulatedExecution::BoundedSpotIoc {
                rules: BTreeMap::from([(
                    instrument.symbol.clone(),
                    SymbolRules {
                        quantity_step: dec!(0.001),
                        min_quantity: dec!(0.001),
                        max_quantity: dec!(100),
                        price_tick: dec!(0.01),
                        min_notional: dec!(5),
                    },
                )]),
                max_reference_age_ms: 1000,
            },
        };
        (instrument, evidence)
    }

    pub(super) fn event(timestamp: DateTime<Utc>) -> MarketEvent {
        MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            price: dec!(100),
            quantity: Decimal::ONE,
            side: None,
            trade_id: None,
            timestamp,
        })
    }

    #[test]
    fn exact_effective_interval_and_policy_selection() {
        let (instrument, evidence) = fixture();
        let scope = [instrument.clone()];
        let start = evidence.effective_from;
        let end = evidence.effective_until_exclusive;
        assert!(
            evidence
                .verify_events(
                    &scope,
                    &evidence.execution,
                    &[event(start), event(end - TimeDelta::nanoseconds(1))]
                )
                .is_ok()
        );
        for invalid in [start - TimeDelta::nanoseconds(1), end] {
            assert!(
                evidence
                    .verify_events(&scope, &evidence.execution, &[event(invalid)])
                    .is_err()
            );
        }
        assert!(
            evidence
                .verify_events(&scope, &evidence.execution, &[])
                .is_err()
        );
        assert!(
            evidence
                .verify_scope(&scope, &SimulatedExecution::UnrestrictedMarket)
                .is_err()
        );
        assert!(
            evidence
                .verify_scope(&[instrument.clone(), instrument], &evidence.execution)
                .is_err()
        );
        let mut different = evidence.execution.clone();
        let SimulatedExecution::BoundedSpotIoc { rules, .. } = &mut different else {
            unreachable!()
        };
        rules.get_mut("BTCUSDT").unwrap().min_notional = dec!(6);
        assert!(evidence.verify_scope(&scope, &different).is_err());
        let mut changed = evidence.clone();
        changed.published_at = start + TimeDelta::nanoseconds(1);
        assert!(changed.verify_scope(&scope, &evidence.execution).is_err());
        let mut wrong = event(start);
        if let MarketEvent::Trade(t) = &mut wrong {
            t.venue = Venue::Okx;
        }
        assert!(
            evidence
                .verify_events(&scope, &evidence.execution, &[wrong])
                .is_err()
        );
    }
    #[test]
    fn independently_selected_digest_refuses_changed_evidence() {
        let (instrument, evidence) = fixture();
        let scope = [instrument];
        let events = [event(evidence.effective_from)];
        let selected = evidence
            .selected_sha256(&scope, &evidence.execution)
            .unwrap();
        assert_eq!(selected.len(), 64);
        assert!(
            evidence
                .verify_selected(&selected, &scope, &evidence.execution, &events)
                .is_ok()
        );
        let mut changed = evidence.clone();
        changed.source_id = "another-source".into();
        let alternate = changed
            .selected_sha256(&scope, &evidence.execution)
            .unwrap();
        assert_ne!(selected, alternate);
        assert!(
            changed
                .verify_selected(&alternate, &scope, &evidence.execution, &events)
                .is_ok()
        );
        assert!(
            changed
                .verify_selected(&selected, &scope, &evidence.execution, &events)
                .is_err()
        );
        for invalid in [
            String::new(),
            selected.to_uppercase(),
            "g".repeat(64),
            "a".repeat(63),
        ] {
            assert!(
                evidence
                    .verify_selected(&invalid, &scope, &evidence.execution, &events)
                    .is_err()
            );
        }
    }
    #[test]
    fn rule_interval_uses_bar_close_and_roundtrip_preserves_commitment() {
        use apexes_core::{Bar, BarInterval};
        let (instrument, evidence) = fixture();
        let scope = [instrument];
        let start = evidence.effective_from;
        let end = evidence.effective_until_exclusive;
        let bar = |close_time| {
            MarketEvent::Bar(Bar {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                open: dec!(100),
                high: dec!(100),
                low: dec!(100),
                close: dec!(100),
                volume: Decimal::ONE,
                interval: BarInterval::OneSecond,
                open_time: close_time - TimeDelta::seconds(1),
                close_time,
            })
        };
        let digest = evidence
            .selected_sha256(&scope, &evidence.execution)
            .unwrap();
        let decoded: HistoricalRuleEvidence =
            serde_json::from_slice(&serde_json::to_vec(&evidence).unwrap()).unwrap();
        assert_eq!(decoded, evidence);
        assert_eq!(
            decoded
                .selected_sha256(&scope, &evidence.execution)
                .unwrap(),
            digest
        );
        assert!(
            decoded
                .verify_selected(&digest, &scope, &evidence.execution, &[bar(start)])
                .is_ok()
        );
        assert!(
            decoded
                .verify_selected(&digest, &scope, &evidence.execution, &[bar(end)])
                .is_err()
        );
    }
    #[test]
    fn durable_rule_evidence_requires_canonical_bytes_and_independent_selection() {
        let (instrument, evidence) = fixture();
        let scope = [instrument];
        let execution = &evidence.execution;
        let expected = evidence.selected_sha256(&scope, execution).unwrap();
        let bytes = evidence.encode_durable(&scope, execution).unwrap();
        let decoded =
            HistoricalRuleSelection::decode_selected(&bytes, &expected, &scope, execution).unwrap();
        assert_eq!(decoded.evidence, evidence);
        assert_eq!(decoded.expected_sha256, expected);
        assert!(
            decoded
                .verify(&scope, execution, &[event(evidence.effective_from)])
                .is_ok()
        );
        let mut alternate = evidence.clone();
        alternate.source_id = "alternate-source".into();
        let alternate_bytes = alternate.encode_durable(&scope, execution).unwrap();
        assert!(
            HistoricalRuleSelection::decode_selected(
                &alternate_bytes,
                &expected,
                &scope,
                execution
            )
            .is_err()
        );
        let mut noncanonical = bytes.clone();
        noncanonical.push(b' ');
        assert!(
            HistoricalRuleSelection::decode_selected(&noncanonical, &expected, &scope, execution)
                .is_err()
        );
        let mut value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        value["version"] = serde_json::json!(2);
        assert!(
            HistoricalRuleSelection::decode_selected(
                &serde_json::to_vec(&value).unwrap(),
                &expected,
                &scope,
                execution
            )
            .is_err()
        );
        for invalid in [
            Vec::new(),
            vec![b' '; HistoricalRuleEvidence::MAX_DURABLE_BYTES + 1],
        ] {
            assert!(
                HistoricalRuleSelection::decode_selected(&invalid, &expected, &scope, execution)
                    .is_err()
            );
        }
        assert!(
            HistoricalRuleSelection::decode_selected(&bytes, "invalid", &scope, execution).is_err()
        );
        assert!(
            HistoricalRuleSelection::decode_selected(&bytes, &expected, &[], execution).is_err()
        );
    }
}
