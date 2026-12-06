//! F04.05: bounded funding settlement facts retained with observation captures.
//! This records what the simulated ledger applied; it does not authenticate the source.
use crate::funding_attribution::{FundingPriceSource, FundingSettlement};
use crate::observation_receipt::ObservationError;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::Digest;

pub const MAX_FUNDING_SETTLEMENTS: usize = 65_536;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FundingSettlementEvidence {
    /// Present for caller-supplied observed funding; absent for fixed-rate simulation.
    pub source_id: Option<String>,
    /// SHA-256 commitment to the exact serialized observed-policy bytes.
    /// This is a local byte commitment, not source authentication.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_sha256: Option<String>,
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
        let evidence = Self {
            source_id: report.observed_policy.as_ref().map(|p| p.source_id.clone()),
            source_sha256,
            settlements,
        };
        evidence.validate(through)?;
        Ok(evidence)
    }

    pub fn validate(&self, through: DateTime<Utc>) -> Result<(), ObservationError> {
        self.validate_for_scope(through, None)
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
        if self.settlements.len() > MAX_FUNDING_SETTLEMENTS || !source_pair_valid {
            return Err(ObservationError::Capacity);
        }
        let mut previous: Option<(DateTime<Utc>, DateTime<Utc>, String)> = None;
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
                || previous.as_ref().is_some_and(|p| p >= &key)
            {
                return Err(ObservationError::Time);
            }
            previous = Some(key);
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
    fn retained_funding_evidence_validates_and_round_trips() {
        let settlement = sample();
        let evidence = FundingSettlementEvidence {
            source_id: Some("venue-export-2026-12-06".into()),
            source_sha256: Some("a".repeat(64)),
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
    fn fixed_rate_evidence_allows_mark_and_entry_fallback_sources() {
        let mut mark = sample();
        mark.movement.price_source = FundingPriceSource::Mark;
        let mut fallback = sample();
        fallback.movement.price_source = FundingPriceSource::EntryFallback;
        let evidence = FundingSettlementEvidence {
            source_id: None,
            source_sha256: None,
            settlements: vec![mark.clone(), fallback.clone()],
        };
        // Both facts are retained without asserting external source provenance.
        let mut ordered = evidence;
        ordered.settlements[1].observed_at += chrono::TimeDelta::seconds(1);
        ordered
            .validate(ordered.settlements[1].observed_at)
            .unwrap();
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
