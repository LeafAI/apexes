//! F04.05: bounded funding settlement facts retained with observation captures.
//! This records what the simulated ledger applied; it does not authenticate the source.
use crate::funding_attribution::{
    FundingPriceSource, FundingRateObservationEvidence, FundingSettlement,
    MAX_FUNDING_RATE_OBSERVATIONS, MAX_FUNDING_RATE_TOTAL_BYTES,
};
use crate::observation_receipt::ObservationError;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::Digest;

pub const MAX_FUNDING_SETTLEMENTS: usize = 65_536;

/// Reconstruct the exact cash flow from the retained position, price and
/// rate. This applies to fixed-rate simulation as well as observed funding;
/// source qualification is a separate concern. Checked arithmetic makes a
/// malformed or precision-losing receipt fail closed.
fn validate_movement_arithmetic(movement: &FundingSettlement) -> Result<(), ObservationError> {
    let facts = &movement.movement;
    let notional = facts
        .position_quantity
        .abs()
        .checked_mul(facts.valuation_price);
    let balance_delta = facts
        .position_quantity
        .checked_mul(facts.valuation_price)
        .and_then(|value| value.checked_mul(facts.rate_bps))
        .and_then(|value| value.checked_div(rust_decimal::Decimal::from(10_000)))
        .and_then(|value| rust_decimal::Decimal::ZERO.checked_sub(value));
    if notional != Some(facts.notional) || balance_delta != Some(facts.balance_delta) {
        return Err(ObservationError::Mismatch);
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FundingSettlementEvidence {
    /// Present for caller-supplied observed funding; absent for fixed-rate simulation.
    pub source_id: Option<String>,
    /// SHA-256 commitment to the exact serialized observed-policy bytes.
    /// This is a local byte commitment, not source authentication.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_sha256: Option<String>,
    /// Exact raw response bytes and retrieval window, when independently retained.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_receipt: Option<crate::observed_funding::ObservedFundingSourceReceipt>,
    /// Live exchange event-time observations, deduplicated by rate change.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rate_observations: Vec<FundingRateObservationEvidence>,
    /// Settlements actually applied by the loop, in application order.
    pub settlements: Vec<FundingSettlement>,
}

impl FundingSettlementEvidence {
    pub(crate) fn from_report(
        report: &crate::funding_attribution::FundingReport,
        through: DateTime<Utc>,
    ) -> Result<Self, ObservationError> {
        if report.settlements.len() > MAX_FUNDING_SETTLEMENTS {
            return Err(ObservationError::Capacity);
        }
        let settlements = report
            .settlements
            .iter()
            .filter(|s| s.observed_at <= through)
            .cloned()
            .collect();
        let source_sha256 = report
            .observed_policy
            .as_ref()
            .map(|policy| {
                serde_json::to_vec(policy)
                    .map(|bytes| format!("{:x}", sha2::Sha256::digest(bytes)))
                    .map_err(|_| ObservationError::Encoding)
            })
            .transpose()?;
        let mut rate_observations = report
            .rate_observations
            .iter()
            .filter(|observation| observation.event_time <= through)
            .cloned()
            .collect::<Vec<_>>();
        rate_observations.sort_by(|a, b| (a.event_time, &a.symbol).cmp(&(b.event_time, &b.symbol)));
        let evidence = Self {
            source_id: report.observed_policy.as_ref().map(|p| p.source_id.clone()),
            source_sha256,
            source_receipt: report.observed_source_receipt.clone(),
            rate_observations,
            settlements,
        };
        evidence.validate(through)?;
        Ok(evidence)
    }

    pub fn validate(&self, through: DateTime<Utc>) -> Result<(), ObservationError> {
        self.validate_for_scope(through, None)
    }

    /// Requalify the exact retained policy bytes and every applied movement
    /// against a separately selected observed policy. The digest proves only
    /// byte equality with the supplied policy, not the policy's authorship.
    /// Unused policy rows are allowed because a scoped instrument can have no
    /// open position at a boundary; this does not prove response completeness.
    pub fn qualify_observed_policy(
        &self,
        policy: &crate::observed_funding::ObservedFundingPolicy,
        through: DateTime<Utc>,
        scope: &[(apexes_core::Venue, String)],
    ) -> Result<(), ObservationError> {
        self.validate_for_scope(through, Some(scope))?;
        let policy_digest = serde_json::to_vec(policy)
            .map(|bytes| format!("{:x}", sha2::Sha256::digest(bytes)))
            .map_err(|_| ObservationError::Encoding)?;
        if self.source_id.as_deref() != Some(policy.source_id.as_str())
            || self.source_sha256.as_deref() != Some(policy_digest.as_str())
        {
            return Err(ObservationError::Mismatch);
        }
        if let Some(receipt) = &self.source_receipt {
            receipt
                .validate_for_policy(policy)
                .map_err(|_| ObservationError::Mismatch)?;
        }
        if !apexes_strategy::ObservedFundingContext::valid_source_id(&policy.source_id)
            || policy.observations.is_empty()
            || policy.observations.len() > MAX_FUNDING_SETTLEMENTS
        {
            return Err(ObservationError::Encoding);
        }
        let mut observations = std::collections::BTreeMap::new();
        for observation in &policy.observations {
            let key = (observation.boundary, observation.symbol.as_str());
            if observation.symbol.is_empty()
                || observation.symbol.len() > 128
                || observation.symbol.chars().any(char::is_control)
                || !scope.iter().any(|(venue, symbol)| {
                    *venue == observation.venue && symbol == &observation.symbol
                })
                || observation.boundary.timestamp().rem_euclid(28_800) != 0
                || observation.boundary.timestamp_subsec_nanos() != 0
                || observation.published_at != observation.boundary
                || observation.settlement_price <= rust_decimal::Decimal::ZERO
                || observation.rate_bps.abs() > rust_decimal::Decimal::from(10_000)
                || observations.insert(key, observation).is_some()
            {
                return Err(ObservationError::Encoding);
            }
        }
        for settlement in &self.settlements {
            let movement = &settlement.movement;
            let observation = observations
                .get(&(settlement.boundary, movement.symbol.as_str()))
                .ok_or(ObservationError::Mismatch)?;
            let notional = movement
                .position_quantity
                .abs()
                .checked_mul(observation.settlement_price);
            let delta = movement
                .position_quantity
                .checked_mul(observation.settlement_price)
                .and_then(|value| value.checked_mul(observation.rate_bps))
                .and_then(|value| value.checked_div(rust_decimal::Decimal::from(10_000)))
                .and_then(|value| rust_decimal::Decimal::ZERO.checked_sub(value));
            if settlement.observed_at < observation.published_at
                || movement.price_source != FundingPriceSource::ObservedSettlement
                || movement.rate_bps != observation.rate_bps
                || movement.valuation_price != observation.settlement_price
                || notional != Some(movement.notional)
                || delta != Some(movement.balance_delta)
            {
                return Err(ObservationError::Mismatch);
            }
        }
        Ok(())
    }

    /// Require an independent mark-price candle receipt for every policy row.
    pub fn qualify_observed_policy_with_references(
        &self,
        policy: &crate::observed_funding::ObservedFundingPolicy,
        through: DateTime<Utc>,
        scope: &[(apexes_core::Venue, String)],
    ) -> Result<(), ObservationError> {
        self.qualify_observed_policy(policy, through, scope)?;
        self.source_receipt
            .as_ref()
            .ok_or(ObservationError::Mismatch)?
            .validate_complete_references(policy)
            .map_err(|_| ObservationError::Mismatch)
    }

    pub fn validate_for_scope(
        &self,
        through: DateTime<Utc>,
        scope: Option<&[(apexes_core::Venue, String)]>,
    ) -> Result<(), ObservationError> {
        let source_pair_valid = match (&self.source_id, &self.source_sha256) {
            (None, None) => true,
            (Some(id), Some(digest)) => {
                apexes_strategy::ObservedFundingContext::valid_source_id(id)
                    && digest.len() == 64
                    && digest
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            }
            _ => false,
        };
        let rate_payload_bytes = self.rate_observations.iter().try_fold(0usize, |sum, item| {
            sum.checked_add(item.source_payload.len())
        });
        if self.settlements.len() > MAX_FUNDING_SETTLEMENTS
            || self.rate_observations.len() > MAX_FUNDING_RATE_OBSERVATIONS
            || rate_payload_bytes.is_none_or(|bytes| bytes > MAX_FUNDING_RATE_TOTAL_BYTES)
            || !source_pair_valid
        {
            return Err(ObservationError::Capacity);
        }
        if let Some(receipt) = &self.source_receipt {
            let policy = receipt
                .reconstruct_policy()
                .map_err(|_| ObservationError::Mismatch)?;
            if self.source_id.as_deref() != Some(policy.source_id.as_str())
                || self.source_sha256.as_deref() != Some(receipt.policy_sha256.as_str())
            {
                return Err(ObservationError::Mismatch);
            }
        }
        let mut previous_rate: Option<(DateTime<Utc>, String)> = None;
        let mut rate_keys = std::collections::HashSet::new();
        for observation in &self.rate_observations {
            let key = (observation.event_time, observation.symbol.clone());
            observation
                .validate(scope)
                .map_err(|_| ObservationError::Time)?;
            if observation.event_time > through
                || !rate_keys.insert(key.clone())
                || previous_rate
                    .as_ref()
                    .is_some_and(|previous| previous > &key)
            {
                return Err(ObservationError::Time);
            }
            previous_rate = Some(key);
        }
        let mut previous: Option<(DateTime<Utc>, DateTime<Utc>, String)> = None;
        let mut settlement_keys = std::collections::HashSet::new();
        for settlement in &self.settlements {
            let m = &settlement.movement;
            let key = (
                settlement.boundary,
                settlement.observed_at,
                m.symbol.clone(),
            );
            let in_scope = scope.is_none_or(|scope| {
                scope
                    .iter()
                    .any(|(venue, symbol)| *venue == m.venue && symbol == &m.symbol)
            });
            if settlement.boundary.timestamp().rem_euclid(28_800) != 0
                || settlement.boundary.timestamp_subsec_nanos() != 0
                || settlement.observed_at < settlement.boundary
                || settlement.observed_at > through
                || settlement.applied_fills.is_some() != settlement.observation_index.is_some()
                || settlement
                    .applied_fills
                    .is_some_and(|count| count > MAX_FUNDING_SETTLEMENTS)
                || m.symbol.is_empty()
                || m.symbol.len() > 128
                || m.symbol.chars().any(char::is_control)
                || !in_scope
                || m.quote_currency.is_empty()
                || m.quote_currency.len() > 128
                || m.quote_currency.chars().any(char::is_control)
                || m.position_quantity.is_zero()
                || m.valuation_price <= rust_decimal::Decimal::ZERO
                || m.notional < rust_decimal::Decimal::ZERO
                || m.rate_bps.abs() > rust_decimal::Decimal::from(10_000)
                || (self.source_id.is_some()
                    != (m.price_source == FundingPriceSource::ObservedSettlement))
                || !settlement_keys.insert((settlement.boundary, m.symbol.as_str()))
                || previous.as_ref().is_some_and(|p| p >= &key)
            {
                return Err(ObservationError::Time);
            }
            validate_movement_arithmetic(settlement)?;
            previous = Some(key);
        }
        Ok(())
    }

    /// Bind each retained settlement to the exact pre-event observation and
    /// number of fills already applied before that event. A fill generated by
    /// the settlement event itself is intentionally excluded from this count.
    pub(crate) fn validate_application_prefixes(
        &self,
        records: &[crate::observation_receipt::CompletedObservation],
        fill_prefixes: Option<&[crate::observation_receipt::FillObservationPrefix]>,
    ) -> Result<(), ObservationError> {
        let fill_prefixes = fill_prefixes.unwrap_or_default();
        for settlement in &self.settlements {
            match (settlement.applied_fills, settlement.observation_index) {
                (None, None) => continue,
                (Some(applied_fills), Some(observation_index)) => {
                    let record = records
                        .get(observation_index)
                        .ok_or(ObservationError::Mismatch)?;
                    let fills_before_event = fill_prefixes
                        .iter()
                        .filter(|prefix| prefix.observations <= observation_index)
                        .count();
                    if record.cursor.observed_at != settlement.observed_at
                        || fills_before_event != applied_fills
                    {
                        return Err(ObservationError::Mismatch);
                    }
                }
                _ => return Err(ObservationError::Mismatch),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::funding_attribution::{FundingMovement, FundingSettlement};
    use apexes_core::Venue;
    use chrono::TimeZone;
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;

    fn sample() -> FundingSettlement {
        FundingSettlement {
            boundary: Utc.timestamp_opt(1_798_761_600, 0).unwrap(),
            observed_at: Utc.timestamp_opt(1_798_761_600, 0).unwrap(),
            applied_fills: None,
            observation_index: None,
            movement: FundingMovement {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                quote_currency: "USDT".into(),
                position_quantity: dec!(2),
                valuation_price: dec!(50000),
                price_source: FundingPriceSource::ObservedSettlement,
                notional: dec!(100000),
                rate_bps: dec!(1),
                balance_delta: dec!(-10),
            },
        }
    }

    #[test]
    fn funding_settlements_bind_pre_event_fill_and_observation_prefixes() {
        use crate::observation_receipt::{CompletedObservation, FillObservationPrefix};
        use apexes_core::{MarkPriceUpdate, MarketEvent};
        use apexes_strategy::checkpoint::StateCursor;
        use uuid::Uuid;

        let first_at = Utc.timestamp_opt(1_798_761_599, 0).unwrap();
        let settlement_at = Utc.timestamp_opt(1_798_761_600, 0).unwrap();
        let record = |ordinal, observed_at| CompletedObservation {
            cursor: StateCursor {
                ordinal,
                observed_at,
            },
            event: MarketEvent::MarkPrice(MarkPriceUpdate {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                mark_price: dec!(50000),
                timestamp: observed_at,
                funding: None,
            }),
        };
        let records = vec![record(1, first_at), record(2, settlement_at)];
        let prefix = FillObservationPrefix {
            fill_id: apexes_core::FillId(Uuid::new_v4()),
            observations: 1,
        };
        let mut settlement = sample();
        settlement.observed_at = settlement_at;
        settlement.applied_fills = Some(1);
        settlement.observation_index = Some(1);
        let evidence = FundingSettlementEvidence {
            source_id: None,
            source_sha256: None,
            source_receipt: None,
            rate_observations: vec![],
            settlements: vec![settlement.clone()],
        };
        evidence
            .validate_application_prefixes(&records, Some(std::slice::from_ref(&prefix)))
            .unwrap();

        let mut wrong_fill_count = evidence.clone();
        wrong_fill_count.settlements[0].applied_fills = Some(0);
        assert!(
            wrong_fill_count
                .validate_application_prefixes(&records, Some(std::slice::from_ref(&prefix)))
                .is_err()
        );
        let mut wrong_record = evidence.clone();
        wrong_record.settlements[0].observation_index = Some(0);
        assert!(
            wrong_record
                .validate_application_prefixes(&records, Some(std::slice::from_ref(&prefix)))
                .is_err()
        );
        let mut missing_prefix = evidence.clone();
        missing_prefix.settlements[0].applied_fills = Some(1);
        assert!(
            missing_prefix
                .validate_application_prefixes(&records, None)
                .is_err()
        );
        let mut partial = evidence.clone();
        partial.settlements[0].observation_index = None;
        assert!(
            partial
                .validate_application_prefixes(&records, Some(std::slice::from_ref(&prefix)))
                .is_err()
        );
        let mut out_of_range = evidence;
        out_of_range.settlements[0].observation_index = Some(2);
        assert!(
            out_of_range
                .validate_application_prefixes(&records, Some(std::slice::from_ref(&prefix)))
                .is_err()
        );

        // Legacy reports have no prefix metadata and remain readable.
        let legacy = FundingSettlementEvidence {
            source_id: None,
            source_sha256: None,
            source_receipt: None,
            rate_observations: vec![],
            settlements: vec![sample()],
        };
        legacy
            .validate_application_prefixes(&records, None)
            .unwrap();
    }

    #[test]
    fn retained_funding_evidence_validates_and_round_trips() {
        let settlement = sample();
        let evidence = FundingSettlementEvidence {
            source_id: Some("venue-export-2026-12-06".into()),
            source_sha256: Some("a".repeat(64)),
            source_receipt: None,
            rate_observations: vec![],
            settlements: vec![settlement.clone()],
        };
        evidence.validate(settlement.observed_at).unwrap();
        let bytes = serde_json::to_vec(&evidence).unwrap();
        assert_eq!(
            serde_json::from_slice::<FundingSettlementEvidence>(&bytes).unwrap(),
            evidence
        );
    }

    #[test]
    fn retained_funding_evidence_rejects_future_and_invalid_movements() {
        let settlement = sample();
        let through = settlement.observed_at;
        let evidence = |settlement| FundingSettlementEvidence {
            source_id: Some("venue-export".into()),
            source_sha256: Some("b".repeat(64)),
            source_receipt: None,
            rate_observations: vec![],
            settlements: vec![settlement],
        };
        let mut future = sample();
        future.observed_at += chrono::TimeDelta::seconds(1);
        assert!(evidence(future).validate(through).is_err());
        let mut bad_boundary = sample();
        bad_boundary.boundary += chrono::TimeDelta::seconds(1);
        assert!(evidence(bad_boundary).validate(through).is_err());
        let mut bad_price = sample();
        bad_price.movement.valuation_price = Decimal::ZERO;
        assert!(evidence(bad_price).validate(through).is_err());
        let mut bad_quantity = sample();
        bad_quantity.movement.position_quantity = Decimal::ZERO;
        assert!(evidence(bad_quantity).validate(through).is_err());
        let mut wrong_source = sample();
        wrong_source.movement.price_source = FundingPriceSource::Mark;
        assert!(evidence(wrong_source).validate(through).is_err());
        let mut bad_id = evidence(sample());
        bad_id.source_id = Some("\n".into());
        assert!(bad_id.validate(through).is_err());
        let mut bad_digest = evidence(sample());
        bad_digest.source_sha256 = Some("ABCDEF".into());
        assert!(bad_digest.validate(through).is_err());
        let mut incomplete_source = evidence(sample());
        incomplete_source.source_sha256 = None;
        assert!(incomplete_source.validate(through).is_err());
    }

    #[test]
    fn retained_fixed_rate_evidence_reconstructs_exact_notional_and_cash_flow() {
        let mut settlement = sample();
        settlement.movement.price_source = FundingPriceSource::Mark;
        let evidence = |settlement| FundingSettlementEvidence {
            source_id: None,
            source_sha256: None,
            source_receipt: None,
            rate_observations: vec![],
            settlements: vec![settlement],
        };
        evidence(settlement.clone())
            .validate(settlement.observed_at)
            .unwrap();

        let mut wrong_notional = settlement.clone();
        wrong_notional.movement.notional += Decimal::ONE;
        assert!(
            evidence(wrong_notional)
                .validate(settlement.observed_at)
                .is_err()
        );

        let mut wrong_delta = settlement.clone();
        wrong_delta.movement.balance_delta += Decimal::ONE;
        assert!(
            evidence(wrong_delta)
                .validate(settlement.observed_at)
                .is_err()
        );

        let mut wrong_quantity = settlement.clone();
        wrong_quantity.movement.position_quantity = -wrong_quantity.movement.position_quantity;
        assert!(
            evidence(wrong_quantity)
                .validate(settlement.observed_at)
                .is_err()
        );

        let mut wrong_rate = settlement.clone();
        wrong_rate.movement.rate_bps = Decimal::ZERO;
        assert!(
            evidence(wrong_rate)
                .validate(settlement.observed_at)
                .is_err()
        );
    }

    #[test]
    fn retained_fixed_rate_evidence_rejects_checked_arithmetic_overflow() {
        let mut settlement = sample();
        settlement.movement.position_quantity = Decimal::MAX;
        settlement.movement.valuation_price = Decimal::MAX;
        settlement.movement.notional = Decimal::MAX;
        settlement.movement.balance_delta = Decimal::ZERO;
        let evidence = FundingSettlementEvidence {
            source_id: None,
            source_sha256: None,
            source_receipt: None,
            rate_observations: vec![],
            settlements: vec![settlement.clone()],
        };
        assert!(evidence.validate(settlement.observed_at).is_err());
    }

    #[test]
    fn retained_evidence_rejects_duplicate_settlement_and_rate_identities() {
        let mut first = sample();
        first.movement.price_source = FundingPriceSource::Mark;
        let mut duplicate = first.clone();
        duplicate.observed_at += chrono::TimeDelta::seconds(1);
        let settlements = FundingSettlementEvidence {
            source_id: None,
            source_sha256: None,
            source_receipt: None,
            rate_observations: vec![],
            settlements: vec![first.clone(), duplicate],
        };
        assert!(
            settlements
                .validate(first.observed_at + chrono::TimeDelta::seconds(1))
                .is_err()
        );

        let mut observation = crate::funding_attribution::FundingRateObservationEvidence {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            event_time: first.boundary - chrono::TimeDelta::seconds(1),
            received_at: first.boundary,
            next_funding_time: first.boundary,
            mark_price: dec!(50000),
            rate: dec!(0.0001),
            source_id: "binance-usdm-mark-price-1s".into(),
            source_payload_sha256: String::new(),
            source_payload: String::new(),
        };
        let payload = format!(
            r#"{{"stream":"btcusdt@markPrice@1s","data":{{"e":"markPriceUpdate","s":"BTCUSDT","E":{},"p":"50000","r":"0.0001","T":{}}}}}"#,
            observation.event_time.timestamp_millis(),
            observation.next_funding_time.timestamp_millis()
        );
        observation.source_payload_sha256 =
            format!("{:x}", sha2::Sha256::digest(payload.as_bytes()));
        observation.source_payload = payload;
        let evidence = FundingSettlementEvidence {
            source_id: None,
            source_sha256: None,
            source_receipt: None,
            rate_observations: vec![observation.clone(), observation],
            settlements: vec![],
        };
        assert!(evidence.validate(first.observed_at).is_err());
    }

    #[test]
    fn fixed_rate_evidence_allows_mark_and_entry_fallback_sources() {
        let mut mark = sample();
        mark.movement.price_source = FundingPriceSource::Mark;
        let mut fallback = sample();
        fallback.boundary += chrono::TimeDelta::hours(8);
        fallback.observed_at += chrono::TimeDelta::hours(8);
        fallback.movement.price_source = FundingPriceSource::EntryFallback;
        let evidence = FundingSettlementEvidence {
            source_id: None,
            source_sha256: None,
            source_receipt: None,
            rate_observations: vec![],
            settlements: vec![mark.clone(), fallback.clone()],
        };
        // Both facts are retained without asserting external source provenance.
        let ordered = evidence;
        ordered
            .validate(ordered.settlements[1].observed_at)
            .unwrap();
    }

    fn observed_policy(
        settlement: &FundingSettlement,
    ) -> crate::observed_funding::ObservedFundingPolicy {
        crate::observed_funding::ObservedFundingPolicy {
            source_id: "observed-rates-fixture".into(),
            observations: vec![crate::observed_funding::FundingObservation {
                symbol: settlement.movement.symbol.clone(),
                venue: settlement.movement.venue,
                boundary: settlement.boundary,
                published_at: settlement.boundary,
                rate_bps: settlement.movement.rate_bps,
                settlement_price: settlement.movement.valuation_price,
            }],
        }
    }

    fn policy_evidence(
        policy: &crate::observed_funding::ObservedFundingPolicy,
        settlement: FundingSettlement,
    ) -> FundingSettlementEvidence {
        let bytes = serde_json::to_vec(policy).unwrap();
        FundingSettlementEvidence {
            source_id: Some(policy.source_id.clone()),
            source_sha256: Some(format!("{:x}", sha2::Sha256::digest(bytes))),
            source_receipt: None,
            rate_observations: vec![],
            settlements: vec![settlement],
        }
    }

    #[test]
    fn raw_source_receipt_survives_report_capture_and_durable_validation() {
        let mut settlement = sample();
        settlement.applied_fills = Some(2);
        settlement.observation_index = Some(3);
        let boundary_ms = settlement.boundary.timestamp_millis();
        let raw = format!(
            "[{{\"symbol\":\"BTCUSDT\",\"fundingTime\":{boundary_ms},\"fundingRate\":\"0.0001\",\"markPrice\":\"50000\",\"rateType\":\"Regular\"}}]"
        );
        let endpoint = format!(
            "https://fapi.binance.com/fapi/v1/fundingRate?symbol=BTCUSDT&startTime={boundary_ms}&endTime={}&limit=10",
            boundary_ms + 1_000
        );
        let started = settlement.boundary - chrono::TimeDelta::seconds(1);
        let completed = settlement.boundary;
        let (policy, receipt) =
            crate::observed_funding::ObservedFundingPolicy::from_binance_funding_rate_response(
                "observed-source",
                endpoint,
                200,
                raw.as_bytes(),
                started,
                completed,
            )
            .unwrap();
        let reference_endpoint = format!(
            "https://fapi.binance.com/fapi/v1/markPriceKlines?symbol=BTCUSDT&interval=1m&startTime={boundary_ms}&endTime={}&limit=2",
            boundary_ms + 60_000
        );
        let reference_raw = format!(
            "[[{boundary_ms},\"50000\",\"50100\",\"49900\",\"50000\",\"0\",{},\"0\",60,\"0\",\"0\",\"0\"],[{},\"50000\",\"50100\",\"49900\",\"50000\",\"0\",{},\"0\",60,\"0\",\"0\",\"0\"]]",
            boundary_ms + 59_999,
            boundary_ms + 60_000,
            boundary_ms + 119_999
        );
        let reference = crate::observed_funding::ObservedFundingReferenceReceipt::from_binance_mark_price_klines_response(
            "BTCUSDT", settlement.boundary, reference_endpoint, 200,
            reference_raw.as_bytes(), started, completed,
        ).unwrap();
        let receipt = receipt
            .with_reference_responses(&policy, vec![reference])
            .unwrap();
        receipt.validate_complete_references(&policy).unwrap();
        let mut report = crate::funding_attribution::FundingReport::new(None);
        report.observed_policy = Some(policy.clone());
        report.observed_source_receipt = Some(receipt.clone());
        report.settlements.push(settlement.clone());
        let evidence =
            FundingSettlementEvidence::from_report(&report, settlement.observed_at).unwrap();
        assert_eq!(evidence.settlements[0].applied_fills, Some(2));
        assert_eq!(evidence.settlements[0].observation_index, Some(3));
        let scope = vec![(Venue::Binance, "BTCUSDT".into())];
        evidence
            .validate_for_scope(settlement.observed_at, Some(&scope))
            .unwrap();
        evidence
            .qualify_observed_policy(&policy, settlement.observed_at, &scope)
            .unwrap();
        evidence
            .qualify_observed_policy_with_references(&policy, settlement.observed_at, &scope)
            .unwrap();
        let encoded = serde_json::to_vec(&evidence).unwrap();
        let decoded: FundingSettlementEvidence = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(decoded, evidence);
        decoded
            .validate_for_scope(settlement.observed_at, Some(&scope))
            .unwrap();

        let mut tampered = evidence;
        tampered
            .source_receipt
            .as_mut()
            .unwrap()
            .raw_response
            .push(' ');
        assert!(
            tampered
                .validate_for_scope(settlement.observed_at, Some(&scope))
                .is_err()
        );
        let mut tampered_reference = decoded;
        tampered_reference
            .source_receipt
            .as_mut()
            .unwrap()
            .reference_responses[0]
            .raw_response
            .push(' ');
        assert!(
            tampered_reference
                .validate_for_scope(settlement.observed_at, Some(&scope))
                .is_err()
        );
    }

    #[test]
    fn observed_policy_qualification_reconstructs_each_retained_movement() {
        let settlement = sample();
        let policy = observed_policy(&settlement);
        let evidence = policy_evidence(&policy, settlement.clone());
        let scope = vec![(Venue::Binance, "BTCUSDT".into())];
        evidence
            .qualify_observed_policy(&policy, settlement.observed_at, &scope)
            .unwrap();

        let mut short = settlement.clone();
        short.movement.position_quantity = dec!(-2);
        short.movement.balance_delta = dec!(10);
        let short_evidence = policy_evidence(&policy, short.clone());
        short_evidence
            .qualify_observed_policy(&policy, short.observed_at, &scope)
            .unwrap();
    }

    #[test]
    fn observed_policy_qualification_rejects_source_and_movement_mutations() {
        let settlement = sample();
        let policy = observed_policy(&settlement);
        let scope = vec![(Venue::Binance, "BTCUSDT".into())];
        let through = settlement.observed_at;

        let mut wrong_source = policy_evidence(&policy, settlement.clone());
        wrong_source.source_id = Some("other-source".into());
        assert!(
            wrong_source
                .qualify_observed_policy(&policy, through, &scope)
                .is_err()
        );
        let mut wrong_digest = policy_evidence(&policy, settlement.clone());
        wrong_digest.source_sha256 = Some("a".repeat(64));
        assert!(
            wrong_digest
                .qualify_observed_policy(&policy, through, &scope)
                .is_err()
        );

        for mutate in 0..5 {
            let mut changed = settlement.clone();
            match mutate {
                0 => changed.movement.rate_bps = dec!(2),
                1 => changed.movement.valuation_price = dec!(101),
                2 => changed.movement.notional = dec!(201),
                3 => changed.movement.balance_delta = dec!(-0.03),
                _ => changed.observed_at = changed.boundary - chrono::TimeDelta::seconds(1),
            }
            let evidence = policy_evidence(&policy, changed);
            assert!(
                evidence
                    .qualify_observed_policy(&policy, through, &scope)
                    .is_err()
            );
        }
    }

    #[test]
    fn observed_policy_qualification_rejects_bad_scope_and_policy_timeline() {
        let settlement = sample();
        let policy = observed_policy(&settlement);
        let evidence = policy_evidence(&policy, settlement.clone());
        let wrong_scope = vec![(Venue::Okx, "BTCUSDT".into())];
        assert!(
            evidence
                .qualify_observed_policy(&policy, settlement.observed_at, &wrong_scope)
                .is_err()
        );

        let mut wrong_venue = policy.clone();
        wrong_venue.observations[0].venue = Venue::Okx;
        let wrong_venue_evidence = policy_evidence(&wrong_venue, settlement.clone());
        assert!(
            wrong_venue_evidence
                .qualify_observed_policy(&wrong_venue, settlement.observed_at, &wrong_scope)
                .is_err()
        );

        let mut late_publication = policy.clone();
        late_publication.observations[0].published_at += chrono::TimeDelta::seconds(1);
        let late_evidence = policy_evidence(&late_publication, settlement.clone());
        assert!(
            late_evidence
                .qualify_observed_policy(
                    &late_publication,
                    settlement.observed_at,
                    &[(Venue::Binance, "BTCUSDT".into())]
                )
                .is_err()
        );

        let mut unproven_early_publication = policy.clone();
        unproven_early_publication.observations[0].published_at -=
            chrono::TimeDelta::nanoseconds(1);
        let early_evidence = policy_evidence(&unproven_early_publication, settlement.clone());
        assert!(
            early_evidence
                .qualify_observed_policy(
                    &unproven_early_publication,
                    settlement.observed_at,
                    &[(Venue::Binance, "BTCUSDT".into())]
                )
                .is_err()
        );

        let mut duplicate = policy.clone();
        duplicate
            .observations
            .push(duplicate.observations[0].clone());
        let duplicate_evidence = policy_evidence(&duplicate, settlement.clone());
        assert!(
            duplicate_evidence
                .qualify_observed_policy(
                    &duplicate,
                    settlement.observed_at,
                    &[(Venue::Binance, "BTCUSDT".into())]
                )
                .is_err()
        );

        let mut wrong_boundary = policy.clone();
        wrong_boundary.observations[0].boundary += chrono::TimeDelta::seconds(1);
        let wrong_boundary_evidence = policy_evidence(&wrong_boundary, settlement.clone());
        assert!(
            wrong_boundary_evidence
                .qualify_observed_policy(
                    &wrong_boundary,
                    settlement.observed_at,
                    &[(Venue::Binance, "BTCUSDT".into())]
                )
                .is_err()
        );
    }

    #[test]
    fn observed_policy_qualification_supports_multiple_boundaries_and_symbols() {
        let first = sample();
        let mut second = first.clone();
        second.movement.symbol = "ETHUSDT".into();
        second.boundary += chrono::TimeDelta::hours(8);
        second.observed_at += chrono::TimeDelta::hours(8);
        second.movement.position_quantity = dec!(-3);
        second.movement.valuation_price = dec!(2000);
        second.movement.notional = dec!(6000);
        second.movement.balance_delta = dec!(0.6);
        let policy = crate::observed_funding::ObservedFundingPolicy {
            source_id: "multi-symbol-rates".into(),
            observations: vec![
                crate::observed_funding::FundingObservation {
                    symbol: first.movement.symbol.clone(),
                    venue: first.movement.venue,
                    boundary: first.boundary,
                    published_at: first.boundary,
                    rate_bps: first.movement.rate_bps,
                    settlement_price: first.movement.valuation_price,
                },
                crate::observed_funding::FundingObservation {
                    symbol: second.movement.symbol.clone(),
                    venue: second.movement.venue,
                    boundary: second.boundary,
                    published_at: second.boundary,
                    rate_bps: second.movement.rate_bps,
                    settlement_price: second.movement.valuation_price,
                },
            ],
        };
        let mut evidence = policy_evidence(&policy, first.clone());
        evidence.settlements.push(second.clone());
        let scope = vec![
            (Venue::Binance, "BTCUSDT".into()),
            (Venue::Binance, "ETHUSDT".into()),
        ];
        evidence
            .qualify_observed_policy(&policy, second.observed_at, &scope)
            .unwrap();

        let mut omitted_policy_row = policy.clone();
        omitted_policy_row.observations.pop();
        let omitted_evidence = policy_evidence(&omitted_policy_row, first);
        assert!(
            omitted_evidence
                .qualify_observed_policy(&omitted_policy_row, second.observed_at, &scope)
                .is_ok()
        );
        assert!(
            evidence
                .qualify_observed_policy(&omitted_policy_row, second.observed_at, &scope)
                .is_err()
        );
    }

    #[test]
    fn observed_policy_qualification_refuses_overflow_and_malformed_policy_rows() {
        let settlement = sample();
        let scope = vec![(Venue::Binance, "BTCUSDT".into())];
        let through = settlement.observed_at;
        let policy = observed_policy(&settlement);

        let mut overflow = settlement.clone();
        overflow.movement.position_quantity = Decimal::MAX;
        let overflow_evidence = policy_evidence(&policy, overflow);
        assert!(
            overflow_evidence
                .qualify_observed_policy(&policy, through, &scope)
                .is_err()
        );

        let mut invalid_rate = policy.clone();
        invalid_rate.observations[0].rate_bps = dec!(10001);
        let invalid_rate_evidence = policy_evidence(&invalid_rate, settlement.clone());
        assert!(
            invalid_rate_evidence
                .qualify_observed_policy(&invalid_rate, through, &scope)
                .is_err()
        );

        let mut invalid_price = policy.clone();
        invalid_price.observations[0].settlement_price = Decimal::ZERO;
        let invalid_price_evidence = policy_evidence(&invalid_price, settlement.clone());
        assert!(
            invalid_price_evidence
                .qualify_observed_policy(&invalid_price, through, &scope)
                .is_err()
        );

        let mut invalid_symbol = policy.clone();
        invalid_symbol.observations[0].symbol = "BTC\nUSDT".into();
        let invalid_symbol_evidence = policy_evidence(&invalid_symbol, settlement.clone());
        assert!(
            invalid_symbol_evidence
                .qualify_observed_policy(&invalid_symbol, through, &scope)
                .is_err()
        );

        let mut invalid_source = policy.clone();
        invalid_source.source_id = "\n".into();
        let invalid_source_evidence = policy_evidence(&invalid_source, settlement);
        assert!(
            invalid_source_evidence
                .qualify_observed_policy(&invalid_source, through, &scope)
                .is_err()
        );
    }

    #[test]
    fn observed_policy_qualification_rejects_malformed_policy_identity_and_coverage() {
        let settlement = sample();
        let scope = vec![(Venue::Binance, "BTCUSDT".into())];
        let through = settlement.observed_at;
        let base = observed_policy(&settlement);

        let mut empty = base.clone();
        empty.observations.clear();
        let empty_evidence = policy_evidence(&empty, settlement.clone());
        assert!(
            empty_evidence
                .qualify_observed_policy(&empty, through, &scope)
                .is_err()
        );

        let mut invalid_source = base.clone();
        invalid_source.source_id = "bad\nsource".into();
        let invalid_source_evidence = policy_evidence(&invalid_source, settlement.clone());
        assert!(
            invalid_source_evidence
                .qualify_observed_policy(&invalid_source, through, &scope)
                .is_err()
        );

        let mut out_of_scope = base.clone();
        out_of_scope.observations[0].symbol = "ETHUSDT".into();
        let out_of_scope_evidence = policy_evidence(&out_of_scope, settlement.clone());
        assert!(
            out_of_scope_evidence
                .qualify_observed_policy(&out_of_scope, through, &scope)
                .is_err()
        );

        let mut unaligned = base.clone();
        unaligned.observations[0].boundary += chrono::TimeDelta::seconds(1);
        let unaligned_evidence = policy_evidence(&unaligned, settlement.clone());
        assert!(
            unaligned_evidence
                .qualify_observed_policy(&unaligned, through, &scope)
                .is_err()
        );

        let mut duplicate = base.clone();
        duplicate
            .observations
            .push(duplicate.observations[0].clone());
        let duplicate_evidence = policy_evidence(&duplicate, settlement.clone());
        assert!(
            duplicate_evidence
                .qualify_observed_policy(&duplicate, through, &scope)
                .is_err()
        );
    }

    #[test]
    fn observed_policy_accepts_an_empty_applied_settlement_list() {
        let settlement = sample();
        let policy = observed_policy(&settlement);
        let evidence = policy_evidence(&policy, settlement.clone());
        let empty = FundingSettlementEvidence {
            settlements: Vec::new(),
            ..evidence
        };
        let scope = vec![(Venue::Binance, "BTCUSDT".into())];
        empty
            .qualify_observed_policy(&policy, settlement.observed_at, &scope)
            .unwrap();
    }

    #[test]
    fn observed_policy_may_retain_unapplied_rows_without_claiming_completeness() {
        let settlement = sample();
        let mut policy = observed_policy(&settlement);
        let mut unused = policy.observations[0].clone();
        unused.symbol = "ETHUSDT".into();
        policy.observations.push(unused);
        let evidence = policy_evidence(&policy, settlement.clone());
        let scope = vec![
            (Venue::Binance, "BTCUSDT".into()),
            (Venue::Binance, "ETHUSDT".into()),
        ];
        evidence
            .qualify_observed_policy(&policy, settlement.observed_at, &scope)
            .unwrap();
    }

    #[test]
    fn fixed_rate_evidence_cannot_be_qualified_as_observed_policy() {
        let settlement = sample();
        let mut fixed = settlement.clone();
        fixed.movement.price_source = FundingPriceSource::Mark;
        let evidence = FundingSettlementEvidence {
            source_id: None,
            source_sha256: None,
            source_receipt: None,
            rate_observations: vec![],
            settlements: vec![fixed],
        };
        let policy = observed_policy(&settlement);
        let scope = vec![(Venue::Binance, "BTCUSDT".into())];
        assert!(
            evidence
                .qualify_observed_policy(&policy, settlement.observed_at, &scope)
                .is_err()
        );
    }

    #[test]
    fn observed_policy_capture_commits_to_exact_serialized_policy_bytes() {
        let mut report = crate::funding_attribution::FundingReport::new(None);
        report.observed_policy = Some(crate::observed_funding::ObservedFundingPolicy {
            source_id: "fixture-rates-v1".into(),
            observations: vec![crate::observed_funding::FundingObservation {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                boundary: sample().boundary,
                published_at: sample().boundary,
                rate_bps: dec!(1),
                settlement_price: dec!(50000),
            }],
        });
        let first = FundingSettlementEvidence::from_report(&report, sample().observed_at).unwrap();
        let second = FundingSettlementEvidence::from_report(&report, sample().observed_at).unwrap();
        assert_eq!(first.source_sha256, second.source_sha256);
        let digest = first.source_sha256.clone().unwrap();
        assert_eq!(digest.len(), 64);
        report.observed_policy.as_mut().unwrap().observations[0].rate_bps = dec!(2);
        let changed =
            FundingSettlementEvidence::from_report(&report, sample().observed_at).unwrap();
        assert_ne!(changed.source_sha256.as_deref(), Some(digest.as_str()));
    }

    #[test]
    fn malformed_movement_currency_symbol_rate_and_notional_are_refused() {
        let through = sample().observed_at;
        let mut bad_symbol = sample();
        bad_symbol.movement.symbol = "BTC\nUSDT".into();
        let mut bad_quote = sample();
        bad_quote.movement.quote_currency.clear();
        let mut bad_rate = sample();
        bad_rate.movement.rate_bps = dec!(10001);
        let mut bad_notional = sample();
        bad_notional.movement.notional = dec!(-1);
        for settlement in [bad_symbol, bad_quote, bad_rate, bad_notional] {
            let evidence = FundingSettlementEvidence {
                source_id: Some("malformed-fixture".into()),
                source_sha256: Some("9".repeat(64)),
                source_receipt: None,
                rate_observations: vec![],
                settlements: vec![settlement],
            };
            assert!(evidence.validate(through).is_err());
        }
    }

    #[test]
    fn observed_evidence_requires_source_identity_and_digest_as_a_pair() {
        let settlement = sample();
        let mut evidence = FundingSettlementEvidence {
            source_id: Some("observed-source".into()),
            source_sha256: Some("d".repeat(64)),
            source_receipt: None,
            rate_observations: vec![],
            settlements: vec![settlement.clone()],
        };
        evidence.validate(settlement.observed_at).unwrap();
        evidence.source_id = None;
        assert!(evidence.validate(settlement.observed_at).is_err());
        evidence.source_id = Some("observed-source".into());
        evidence.source_sha256 = None;
        assert!(evidence.validate(settlement.observed_at).is_err());
    }

    #[test]
    fn settlement_order_is_boundary_then_observation_then_symbol() {
        let first = sample();
        let mut second = first.clone();
        second.boundary += chrono::TimeDelta::hours(8);
        second.observed_at += chrono::TimeDelta::hours(8);
        let evidence = FundingSettlementEvidence {
            source_id: Some("ordered-source".into()),
            source_sha256: Some("e".repeat(64)),
            source_receipt: None,
            rate_observations: vec![],
            settlements: vec![first.clone(), second.clone()],
        };
        evidence.validate(second.observed_at).unwrap();
        let reversed = FundingSettlementEvidence {
            settlements: vec![second.clone(), first.clone()],
            ..evidence.clone()
        };
        assert!(reversed.validate(second.observed_at).is_err());
        let duplicate = FundingSettlementEvidence {
            settlements: vec![first.clone(), first.clone()],
            ..evidence
        };
        assert!(duplicate.validate(first.observed_at).is_err());
    }

    #[test]
    fn scope_validation_binds_each_movement_to_venue_and_symbol() {
        let settlement = sample();
        let evidence = FundingSettlementEvidence {
            source_id: Some("scope-source".into()),
            source_sha256: Some("f".repeat(64)),
            source_receipt: None,
            rate_observations: vec![],
            settlements: vec![settlement.clone()],
        };
        let scope = vec![(Venue::Binance, "BTCUSDT".into())];
        evidence
            .validate_for_scope(settlement.observed_at, Some(&scope))
            .unwrap();
        let wrong_symbol = vec![(Venue::Binance, "ETHUSDT".into())];
        assert!(
            evidence
                .validate_for_scope(settlement.observed_at, Some(&wrong_symbol))
                .is_err()
        );
        let wrong_venue = vec![(Venue::Okx, "BTCUSDT".into())];
        assert!(
            evidence
                .validate_for_scope(settlement.observed_at, Some(&wrong_venue))
                .is_err()
        );
        let stream = sample_rate_observation(1_234_567_890_000);
        let mut stream_evidence = FundingSettlementEvidence {
            source_id: None,
            source_sha256: None,
            source_receipt: None,
            rate_observations: vec![stream.clone()],
            settlements: vec![],
        };
        stream_evidence
            .validate_for_scope(stream.event_time, Some(&scope))
            .unwrap();
        stream_evidence.rate_observations[0].symbol = "ETHUSDT".into();
        assert!(
            stream_evidence
                .validate_for_scope(stream.event_time, Some(&scope))
                .is_err()
        );
    }

    fn sample_rate_observation(event_ms: i64) -> FundingRateObservationEvidence {
        let payload = format!(
            r#"{{"stream":"btcusdt@markPrice@1s","data":{{"e":"markPriceUpdate","E":{event_ms},"s":"BTCUSDT","p":"65012.34","r":"0.00010000","T":1234598400000}}}}"#
        );
        FundingRateObservationEvidence {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            event_time: Utc.timestamp_millis_opt(event_ms).unwrap(),
            received_at: Utc.timestamp_millis_opt(event_ms + 50).unwrap(),
            next_funding_time: Utc.timestamp_millis_opt(1_234_598_400_000).unwrap(),
            mark_price: dec!(65012.34),
            rate: dec!(0.0001),
            source_id: "binance-usdm-mark-price-1s".into(),
            source_payload_sha256: format!("{:x}", sha2::Sha256::digest(payload.as_bytes())),
            source_payload: payload,
        }
    }

    #[test]
    fn mark_price_update_converts_to_verifiable_stream_evidence_and_report_round_trips() {
        let evidence = sample_rate_observation(1_234_567_890_000);
        let update = apexes_core::MarkPriceUpdate {
            symbol: evidence.symbol.clone(),
            venue: evidence.venue,
            mark_price: evidence.mark_price,
            timestamp: evidence.event_time,
            funding: Some(apexes_core::FundingRateObservation {
                rate: evidence.rate,
                next_funding_time: evidence.next_funding_time,
                source_id: evidence.source_id.clone(),
                source_payload_sha256: evidence.source_payload_sha256.clone(),
                source_payload: evidence.source_payload.clone(),
                received_at: evidence.received_at,
            }),
        };
        assert_eq!(
            FundingRateObservationEvidence::from_mark_price(&update).unwrap(),
            Some(evidence.clone())
        );
        let mut report = crate::funding_attribution::FundingReport::new(None);
        report.record_rate_observation(evidence.clone()).unwrap();
        let bytes = serde_json::to_vec(&report).unwrap();
        let restored: crate::funding_attribution::FundingReport =
            serde_json::from_slice(&bytes).unwrap();
        assert_eq!(restored.rate_observations, vec![evidence]);
    }

    #[test]
    fn live_rate_observations_validate_exact_payload_digest_and_causal_boundary() {
        let observation = sample_rate_observation(1_234_567_890_000);
        observation.validate(None).unwrap();
        let mut bad_digest = observation.clone();
        bad_digest.source_payload_sha256 = "0".repeat(64);
        assert!(bad_digest.validate(None).is_err());
        let mut changed_rate = observation.clone();
        changed_rate.rate = dec!(0.0002);
        assert!(changed_rate.validate(None).is_err());
        let mut late_boundary = observation.clone();
        late_boundary.next_funding_time = late_boundary.event_time;
        assert!(late_boundary.validate(None).is_err());
        let mut variable_interval = observation.clone();
        let old_boundary = variable_interval
            .next_funding_time
            .timestamp_millis()
            .to_string();
        variable_interval.next_funding_time =
            variable_interval.event_time + chrono::TimeDelta::hours(4);
        variable_interval.source_payload = variable_interval.source_payload.replace(
            &old_boundary,
            &variable_interval
                .next_funding_time
                .timestamp_millis()
                .to_string(),
        );
        variable_interval.source_payload_sha256 = format!(
            "{:x}",
            sha2::Sha256::digest(variable_interval.source_payload.as_bytes())
        );
        variable_interval.validate(None).unwrap();
        let mut wrong_mark = observation;
        wrong_mark.mark_price = dec!(65013);
        assert!(wrong_mark.validate(None).is_err());
    }

    #[test]
    fn report_capture_retains_only_rate_observations_through_its_cursor() {
        let first = sample_rate_observation(1_234_567_890_000);
        let mut later = sample_rate_observation(1_234_567_891_000);
        later.rate = dec!(0.0002);
        later.source_payload = later.source_payload.replace("0.00010000", "0.00020000");
        later.source_payload_sha256 = format!(
            "{:x}",
            sha2::Sha256::digest(later.source_payload.as_bytes())
        );
        let mut report = crate::funding_attribution::FundingReport::new(None);
        report.record_rate_observation(first.clone()).unwrap();
        report.record_rate_observation(later).unwrap();
        let captured = FundingSettlementEvidence::from_report(&report, first.event_time).unwrap();
        assert_eq!(captured.rate_observations, vec![first]);
        assert!(captured.settlements.is_empty());
        assert!(captured.source_id.is_none());
    }

    #[test]
    fn live_rate_observations_are_deduplicated_by_boundary_and_rate_change() {
        let first = sample_rate_observation(1_234_567_890_000);
        let mut repeated = first.clone();
        repeated.event_time += chrono::TimeDelta::seconds(1);
        repeated.received_at += chrono::TimeDelta::seconds(1);
        repeated.source_payload = repeated
            .source_payload
            .replace("1234567890000", "1234567891000");
        repeated.source_payload_sha256 = format!(
            "{:x}",
            sha2::Sha256::digest(repeated.source_payload.as_bytes())
        );
        let mut changed = repeated.clone();
        changed.event_time += chrono::TimeDelta::seconds(1);
        changed.received_at += chrono::TimeDelta::seconds(1);
        changed.rate = dec!(0.0002);
        changed.source_payload = changed
            .source_payload
            .replace("0.00010000", "0.00020000")
            .replace("1234567891000", "1234567892000");
        changed.source_payload_sha256 = format!(
            "{:x}",
            sha2::Sha256::digest(changed.source_payload.as_bytes())
        );
        let mut report = crate::funding_attribution::FundingReport::new(None);
        report.record_rate_observation(first.clone()).unwrap();
        report.record_rate_observation(repeated).unwrap();
        report.record_rate_observation(changed.clone()).unwrap();
        assert_eq!(report.rate_observations.len(), 2);
        assert_eq!(report.rate_observations[0], first);
        assert_eq!(report.rate_observations[1], changed);
    }

    #[test]
    fn report_capture_excludes_settlements_after_the_checkpoint_cursor() {
        let mut report = crate::funding_attribution::FundingReport::new(Some(dec!(1)));
        let mut first = sample();
        first.movement.price_source = FundingPriceSource::Mark;
        let mut later = first.clone();
        later.observed_at += chrono::TimeDelta::hours(1);
        report.settlements = vec![first.clone(), later];
        let captured = FundingSettlementEvidence::from_report(&report, first.observed_at).unwrap();
        assert_eq!(captured.settlements, vec![first]);
        assert!(captured.source_id.is_none());
        assert!(captured.source_sha256.is_none());
    }
}
