//! F03.05: exact simulated funding movements and quote-denominated attribution.
use crate::{
    cost_model::CostModel,
    execution_performance::{ExecutionPerformance, SymbolExecutionPerformance},
    ledger::PortfolioLedger,
};
use apexes_core::{ApexesError, MarkPriceUpdate, Venue};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::Digest;
use std::collections::{BTreeMap, HashMap};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FundingPriceSource {
    Mark,
    EntryFallback,
    ObservedSettlement,
}

/// The actual simulated ledger credit (negative for a debit).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FundingMovement {
    pub symbol: String,
    pub venue: Venue,
    pub quote_currency: String,
    pub position_quantity: Decimal,
    pub valuation_price: Decimal,
    pub price_source: FundingPriceSource,
    pub notional: Decimal,
    pub rate_bps: Decimal,
    pub balance_delta: Decimal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FundingApplicationPrefix {
    pub applied_fills: usize,
    pub observation_index: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FundingSettlement {
    pub boundary: DateTime<Utc>,
    pub observed_at: DateTime<Utc>,
    /// Exact number of fills already applied when this settlement was recorded.
    /// Absent on legacy reports that did not retain an observation capture.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied_fills: Option<usize>,
    /// Zero-based completed-observation record index for the settlement event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observation_index: Option<usize>,
    #[serde(flatten)]
    pub movement: FundingMovement,
}

pub const MAX_FUNDING_RATE_OBSERVATIONS: usize = 4096;
pub const MAX_FUNDING_RATE_PAYLOAD_BYTES: usize = 4096;
pub const MAX_FUNDING_RATE_TOTAL_BYTES: usize = 16 * 1024 * 1024;

/// A funding-rate observation received from Binance's public USDⓈ-M
/// `markPrice@1s` stream. The raw event and both exchange/local times are
/// retained so downstream evidence can distinguish event time from receipt
/// time. SHA-256 is a local byte commitment, not a venue signature.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FundingRateObservationEvidence {
    pub symbol: String,
    pub venue: Venue,
    pub event_time: DateTime<Utc>,
    pub received_at: DateTime<Utc>,
    pub next_funding_time: DateTime<Utc>,
    pub mark_price: Decimal,
    pub rate: Decimal,
    pub source_id: String,
    pub source_payload_sha256: String,
    pub source_payload: String,
}

impl FundingRateObservationEvidence {
    pub(crate) fn from_mark_price(update: &MarkPriceUpdate) -> Result<Option<Self>, ApexesError> {
        let Some(funding) = &update.funding else {
            return Ok(None);
        };
        let evidence = Self {
            symbol: update.symbol.clone(),
            venue: update.venue,
            event_time: update.timestamp,
            received_at: funding.received_at,
            next_funding_time: funding.next_funding_time,
            mark_price: update.mark_price,
            rate: funding.rate,
            source_id: funding.source_id.clone(),
            source_payload_sha256: funding.source_payload_sha256.clone(),
            source_payload: funding.source_payload.clone(),
        };
        evidence
            .validate(None)
            .map_err(|reason| ApexesError::InvalidBacktestConfig { reason })?;
        Ok(Some(evidence))
    }

    pub fn validate(&self, scope: Option<&[(Venue, String)]>) -> Result<(), String> {
        if self.symbol.is_empty()
            || self.symbol.len() > 128
            || self.symbol.chars().any(char::is_control)
            || self.venue != Venue::Binance
            || self.source_id != "binance-usdm-mark-price-1s"
            || self.event_time >= self.next_funding_time
            || self.mark_price <= Decimal::ZERO
            || self.source_payload.len() > MAX_FUNDING_RATE_PAYLOAD_BYTES
            || self.source_payload_sha256.len() != 64
            || !self
                .source_payload_sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || format!("{:x}", sha2::Sha256::digest(self.source_payload.as_bytes()))
                != self.source_payload_sha256
            || scope.is_some_and(|items| {
                !items
                    .iter()
                    .any(|(venue, symbol)| *venue == self.venue && symbol == &self.symbol)
            })
        {
            return Err("invalid funding-rate observation identity, digest, or scope".into());
        }
        let outer: serde_json::Value = serde_json::from_str(&self.source_payload)
            .map_err(|_| "funding-rate source payload is not valid JSON".to_string())?;
        let expected_stream = format!("{}@markPrice@1s", self.symbol.to_lowercase());
        if outer.get("stream").and_then(serde_json::Value::as_str) != Some(expected_stream.as_str())
        {
            return Err("funding-rate source stream does not match retained symbol".into());
        }
        let data = outer
            .get("data")
            .ok_or_else(|| "funding-rate source payload has no data object".to_string())?;
        let raw_mark = data
            .get("p")
            .and_then(serde_json::Value::as_str)
            .and_then(|s| s.parse::<Decimal>().ok());
        let raw_symbol = data.get("s").and_then(serde_json::Value::as_str);
        let raw_event = data.get("E").and_then(serde_json::Value::as_i64);
        let raw_rate = data
            .get("r")
            .and_then(serde_json::Value::as_str)
            .and_then(|s| s.parse::<Decimal>().ok());
        let raw_next = data.get("T").and_then(serde_json::Value::as_i64);
        if data.get("e").and_then(serde_json::Value::as_str) != Some("markPriceUpdate")
            || raw_symbol != Some(self.symbol.as_str())
            || raw_event.and_then(DateTime::<Utc>::from_timestamp_millis) != Some(self.event_time)
            || raw_rate != Some(self.rate)
            || raw_mark != Some(self.mark_price)
            || raw_next.and_then(DateTime::<Utc>::from_timestamp_millis)
                != Some(self.next_funding_time)
        {
            return Err("funding-rate payload fields do not match retained observation".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FundingTotals {
    pub quote_currency: String,
    pub income: Decimal,
    pub expenses: Decimal,
    pub net_funding: Decimal,
    pub settlement_count: u64,
    /// Component sum, excluding unrealized value and unallocated entry fees.
    pub net_realized_plus_funding: Option<Decimal>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum SymbolFunding {
    Available(Box<FundingTotals>),
    Unavailable { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FundingReport {
    /// Simulated fixed rate; disabled when both this and `observed_policy` are absent.
    pub rate_bps: Option<Decimal>,
    /// Exact supplied historical rates and prices; absent on legacy fixed-rate reports.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_policy: Option<crate::observed_funding::ObservedFundingPolicy>,
    /// Optional exact raw-response receipt for observed funding.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_source_receipt: Option<crate::observed_funding::ObservedFundingSourceReceipt>,
    pub observed_settlement_passes: u64,
    pub settlements: Vec<FundingSettlement>,
    /// Deduplicated exchange-published rates observed before their funding boundary.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rate_observations: Vec<FundingRateObservationEvidence>,
    pub per_symbol: BTreeMap<String, SymbolFunding>,
}

impl FundingReport {
    pub(crate) fn new(rate_bps: Option<Decimal>) -> Self {
        Self {
            rate_bps,
            observed_policy: None,
            observed_source_receipt: None,
            observed_settlement_passes: 0,
            settlements: Vec::new(),
            rate_observations: Vec::new(),
            per_symbol: BTreeMap::new(),
        }
    }

    pub(crate) fn record_rate_observation(
        &mut self,
        observation: FundingRateObservationEvidence,
    ) -> Result<(), ApexesError> {
        observation
            .validate(None)
            .map_err(|reason| ApexesError::InvalidBacktestConfig { reason })?;
        if self
            .rate_observations
            .iter()
            .rev()
            .find(|previous| {
                previous.symbol == observation.symbol
                    && previous.next_funding_time == observation.next_funding_time
            })
            .is_some_and(|previous| previous.rate == observation.rate)
        {
            return Ok(());
        }
        let bytes = self
            .rate_observations
            .iter()
            .try_fold(observation.source_payload.len(), |sum, item| {
                sum.checked_add(item.source_payload.len())
            })
            .filter(|sum| *sum <= MAX_FUNDING_RATE_TOTAL_BYTES);
        if self.rate_observations.len() >= MAX_FUNDING_RATE_OBSERVATIONS || bytes.is_none() {
            return Err(ApexesError::InvalidBacktestConfig {
                reason: "funding-rate source observation retention capacity exceeded".into(),
            });
        }
        self.rate_observations.push(observation);
        Ok(())
    }

    pub(crate) fn reconcile(&mut self, execution: &ExecutionPerformance) {
        let mut grouped: BTreeMap<String, Vec<&FundingMovement>> = BTreeMap::new();
        for settlement in &self.settlements {
            grouped
                .entry(settlement.movement.symbol.clone())
                .or_default()
                .push(&settlement.movement);
        }
        self.per_symbol = grouped
            .into_iter()
            .map(|(symbol, movements)| {
                let result = summarize(&movements, execution.per_symbol.get(&symbol));
                let summary = match result {
                    Some(totals) => SymbolFunding::Available(Box::new(totals)),
                    None => SymbolFunding::Unavailable {
                        reason: "funding totals overflow or inconsistent currency".into(),
                    },
                };
                (symbol, summary)
            })
            .collect();
    }
}

fn summarize(
    movements: &[&FundingMovement],
    execution: Option<&SymbolExecutionPerformance>,
) -> Option<FundingTotals> {
    let quote = &movements.first()?.quote_currency;
    let mut income = Decimal::ZERO;
    let mut expenses = Decimal::ZERO;
    let mut net_funding = Decimal::ZERO;
    for m in movements {
        if &m.quote_currency != quote {
            return None;
        }
        net_funding = net_funding.checked_add(m.balance_delta)?;
        if m.balance_delta >= Decimal::ZERO {
            income = income.checked_add(m.balance_delta)?;
        } else {
            expenses = expenses.checked_add(m.balance_delta.abs())?;
        }
    }
    let net_realized_plus_funding = match execution {
        Some(SymbolExecutionPerformance::Available(s)) if &s.quote_currency == quote => {
            s.net_realized.checked_add(net_funding)
        }
        _ => None,
    };
    Some(FundingTotals {
        quote_currency: quote.clone(),
        income,
        expenses,
        net_funding,
        settlement_count: movements.len() as u64,
        net_realized_plus_funding,
    })
}

/// Both causal and legacy paths call this once at their existing settlement point.
pub(crate) fn settle(
    ledger: &mut PortfolioLedger,
    mark_prices: &HashMap<String, Decimal>,
    cost_model: &CostModel,
    boundary: DateTime<Utc>,
    observed_at: DateTime<Utc>,
    application: Option<FundingApplicationPrefix>,
    report: Option<&mut FundingReport>,
) -> Result<(), ApexesError> {
    let movements = match report.as_ref().and_then(|r| r.observed_policy.as_ref()) {
        Some(policy) => {
            if boundary != observed_at {
                if ledger
                    .positions()
                    .values()
                    .any(|p| p.leverage.is_some() && !p.quantity.is_zero())
                {
                    return Err(crate::observed_funding::invalid(
                        "open position crossed a boundary without an exact event",
                    ));
                }
                return Ok(());
            } else {
                ledger.settle_observed_funding(policy, boundary)?
            }
        }
        None => ledger.settle_funding(mark_prices, cost_model)?,
    };
    if let Some(report) = report
        && (report.rate_bps.is_some() || report.observed_policy.is_some())
    {
        report.observed_settlement_passes += 1;
        report
            .settlements
            .extend(movements.into_iter().map(|movement| FundingSettlement {
                boundary,
                observed_at,
                applied_fills: application.map(|prefix| prefix.applied_fills),
                observation_index: application.map(|prefix| prefix.observation_index),
                movement,
            }));
    }
    Ok(())
}
