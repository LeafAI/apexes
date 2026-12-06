//! Offline ordered observation receipt. A digest proves equality with
//! independently retained records, not source completeness or capture.
use apexes_core::{Fill, FillId, MarketEvent, Venue};
use apexes_strategy::checkpoint::StateCursor;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;

const MAX_RECORDS: usize = 8192;
const MAX_RECORD_BYTES: usize = 1024 * 1024;
const MAX_TOTAL_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ObservationClock {
    SourceAvailability,
    ConsumerUtc,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompletedObservation {
    pub cursor: StateCursor,
    pub event: MarketEvent,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservationReceipt {
    pub version: u32,
    pub predecessor: StateCursor,
    pub through: StateCursor,
    pub clock: ObservationClock,
    pub count: usize,
    pub sha256: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObservationError {
    Capacity,
    Scope,
    Cursor,
    Time,
    Encoding,
    Mismatch,
}

impl std::fmt::Display for ObservationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Capacity => "observation history exceeds inspection limits",
            Self::Scope => "observation history has invalid scope or event shape",
            Self::Cursor => "observation cursor is missing, duplicated, or nonmonotonic",
            Self::Time => "observation timestamp violates availability or clock policy",
            Self::Encoding => "observation encoding failed",
            Self::Mismatch => "observation history differs from independently retained receipt",
        })
    }
}
impl std::error::Error for ObservationError {}

impl ObservationReceipt {
    pub fn validate(&self) -> Result<(), ObservationError> {
        if self.version != 1
            || self.count == 0
            || self.count > MAX_RECORDS
            || self.predecessor.ordinal == 0
            || self.through.ordinal.checked_sub(self.predecessor.ordinal) != Some(self.count as u64)
            || self.through.observed_at < self.predecessor.observed_at
            || self.sha256.len() != 64
            || !self
                .sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(ObservationError::Cursor);
        }
        Ok(())
    }

    /// Validate the bounded scope shape before loading observation records.
    /// This does not verify that the scope matches an existing receipt.
    pub fn validate_scope(scope: &[(Venue, String)]) -> Result<(), ObservationError> {
        if scope.is_empty()
            || scope.len() > 128
            || scope
                .iter()
                .any(|(_, s)| s.is_empty() || s.len() > 128 || s.chars().any(char::is_control))
            || scope.iter().collect::<HashSet<_>>().len() != scope.len()
        {
            return Err(ObservationError::Scope);
        }
        Ok(())
    }

    /// Capture a receipt over caller-supplied completed iterations.
    /// The scope and observation clock must be independently selected.
    /// This does not capture a live loop or prove gap-free exchange data.
    pub fn build(
        predecessor: StateCursor,
        through: StateCursor,
        clock: ObservationClock,
        scope: &[(Venue, String)],
        records: &[CompletedObservation],
    ) -> Result<Self, ObservationError> {
        use ObservationError as E;
        if records.is_empty() || records.len() > MAX_RECORDS {
            return Err(E::Capacity);
        }
        if predecessor.ordinal == 0
            || through.ordinal.checked_sub(predecessor.ordinal) != Some(records.len() as u64)
        {
            return Err(E::Cursor);
        }
        Self::validate_scope(scope)?;
        let allowed: HashSet<_> = scope.iter().map(|(v, s)| (*v, s.as_str())).collect();
        let mut sorted_scope = scope.to_vec();
        sorted_scope.sort_by(|a, b| {
            format!("{:?}", a.0)
                .cmp(&format!("{:?}", b.0))
                .then_with(|| a.1.cmp(&b.1))
        });
        let mut hash = Sha256::new();
        hash.update(b"apexes-completed-observations-v1\0");
        let header = serde_json::to_vec(&(predecessor, through, clock, sorted_scope))
            .map_err(|_| E::Encoding)?;
        hash.update((header.len() as u64).to_be_bytes());
        hash.update(header);
        let mut total = 0usize;
        let mut prior = predecessor;
        for r in records {
            if prior.ordinal.checked_add(1) != Some(r.cursor.ordinal)
                || r.cursor.observed_at < prior.observed_at
            {
                return Err(E::Cursor);
            }
            let e = &r.event;
            if !allowed.contains(&(e.venue(), e.symbol())) {
                return Err(E::Scope);
            }
            if matches!(e,MarketEvent::Bar(b) if b.close_time <= b.open_time)
                || matches!(e,MarketEvent::Depth(d) if d.bids.len()>4096 || d.asks.len()>4096 || d.validate_source_range().is_err())
                || matches!(e,MarketEvent::Trade(t) if t.trade_id.as_ref().is_some_and(|id|id.len()>256))
            {
                return Err(E::Scope);
            }
            let available = crate::market_data_source::observation_timestamp(e);
            if available <= predecessor.observed_at
                || r.cursor.observed_at < available
                || (clock == ObservationClock::SourceAvailability
                    && r.cursor.observed_at != available)
            {
                return Err(E::Time);
            }
            let bytes = serde_json::to_vec(r).map_err(|_| E::Encoding)?;
            total = total.checked_add(bytes.len()).ok_or(E::Capacity)?;
            if bytes.len() > MAX_RECORD_BYTES || total > MAX_TOTAL_BYTES {
                return Err(E::Capacity);
            }
            hash.update((bytes.len() as u64).to_be_bytes());
            hash.update(bytes);
            prior = r.cursor;
        }
        if prior != through {
            return Err(E::Cursor);
        }
        let receipt = Self {
            version: 1,
            predecessor,
            through,
            clock,
            count: records.len(),
            sha256: format!("{:x}", hash.finalize()),
        };
        receipt.validate()?;
        Ok(receipt)
    }

    pub fn verify(
        &self,
        scope: &[(Venue, String)],
        records: &[CompletedObservation],
    ) -> Result<(), ObservationError> {
        self.validate()?;
        if &Self::build(self.predecessor, self.through, self.clock, scope, records)? != self {
            return Err(ObservationError::Mismatch);
        }
        Ok(())
    }
}

/// A bounded timing-only export of completed observations. No account,
/// risk, execution or startup authority is included. The caller must retain
/// the expected receipt independently; a self-consistent file is not proof
/// of upstream completeness or authenticated exchange arrival times.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservationTimingExport {
    version: u32,
    pub receipt: ObservationReceipt,
    pub records: Vec<CompletedObservation>,
}

impl ObservationTimingExport {
    /// Maximum encoded timing-only export size.
    pub const MAX_BYTES: usize = MAX_TOTAL_BYTES + 4096;

    pub fn from_capture(capture: &CapturedObservations) -> Result<Self, ObservationError> {
        capture.validate()?;
        Ok(Self {
            version: 1,
            receipt: capture.receipt.clone(),
            records: capture.records.clone(),
        })
    }

    /// Construct an export only from records matching a caller-selected receipt.
    /// No full account/risk capture or upstream completeness is implied.
    pub fn from_selected_records(
        expected: &ObservationReceipt,
        scope: &[(Venue, String)],
        records: &[CompletedObservation],
    ) -> Result<Self, ObservationError> {
        expected.verify(scope, records)?;
        Ok(Self {
            version: 1,
            receipt: expected.clone(),
            records: records.to_vec(),
        })
    }

    pub fn encode(&self, scope: &[(Venue, String)]) -> Result<Vec<u8>, ObservationError> {
        if self.version != 1 {
            return Err(ObservationError::Encoding);
        }
        self.receipt.verify(scope, &self.records)?;
        let bytes = serde_json::to_vec(self).map_err(|_| ObservationError::Encoding)?;
        if bytes.len() > Self::MAX_BYTES {
            return Err(ObservationError::Capacity);
        }
        Ok(bytes)
    }

    /// Verify before creating a new file, then sync both file and directory.
    /// A write/sync failure is not an acknowledgement; a partial file may remain.
    pub fn retain_verified_new(
        &self,
        path: &std::path::Path,
        expected: &ObservationReceipt,
        scope: &[(Venue, String)],
    ) -> std::io::Result<()> {
        use std::io::{self, Write};
        let bytes = self.encode(scope).map_err(io::Error::other)?;
        Self::decode_verified(&bytes, expected, scope).map_err(io::Error::other)?;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| std::path::Path::new("."));
        let directory = std::fs::File::open(parent)?;
        let mut output = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)?;
        output.write_all(&bytes)?;
        output.sync_all()?;
        directory.sync_all()
    }

    /// Verify against independently selected original receipt and scope,
    /// retaining the exact observed timestamps and order without sorting.
    pub fn decode_verified(
        bytes: &[u8],
        expected: &ObservationReceipt,
        scope: &[(Venue, String)],
    ) -> Result<Self, ObservationError> {
        if bytes.is_empty() || bytes.len() > Self::MAX_BYTES {
            return Err(ObservationError::Capacity);
        }
        let export: Self = serde_json::from_slice(bytes).map_err(|_| ObservationError::Encoding)?;
        if &export.receipt != expected {
            return Err(ObservationError::Mismatch);
        }
        if export.encode(scope)? != bytes {
            return Err(ObservationError::Encoding);
        }
        Ok(export)
    }
}

/// Loop-local observation availability at successful ledger fill application.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FillObservationPrefix {
    pub fill_id: FillId,
    /// Number of observations processed through price maintenance.
    pub observations: usize,
}

/// Exact local valuation inputs used by the existing ledger equity
/// calculation. A missing mark means the ledger used its unit-price
/// fallback, not an independently sourced asset valuation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EquityBalanceInput {
    pub asset: String,
    pub balance: rust_decimal::Decimal,
    pub mark: Option<rust_decimal::Decimal>,
}

/// Actual immediate-mode equity sample after funding and before de-risking.
/// Fill count is the successful application prefix at this exact point,
/// including earlier supplemental fills. No exchange provenance is implied.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EquityObservation {
    pub observation: usize,
    pub applied_fills: usize,
    pub funding_boundary: chrono::DateTime<chrono::Utc>,
    pub inputs: Vec<EquityBalanceInput>,
    /// None distinguishes an unavailable valuation from valid zero.
    pub valuation: Option<rust_decimal::Decimal>,
    pub dispatched: rust_decimal::Decimal,
}

impl EquityObservation {
    fn validate(&self) -> Result<(), ObservationError> {
        use rust_decimal::Decimal;
        if self.inputs.len() > 128
            || !self.inputs.windows(2).all(|w| w[0].asset < w[1].asset)
            || self.inputs.iter().any(|i| {
                i.asset.is_empty()
                    || i.asset.len() > 128
                    || i.asset.chars().any(char::is_control)
                    || i.balance.is_zero()
            })
            || self.dispatched != self.valuation.unwrap_or(Decimal::ZERO)
        {
            return Err(ObservationError::Mismatch);
        }
        let computed = self.inputs.iter().try_fold(Decimal::ZERO, |sum, row| {
            sum.checked_add(row.balance.checked_mul(row.mark.unwrap_or(Decimal::ONE))?)
        });
        // Unavailable results remain explicitly unqualified; a present
        // result must match the exact local arithmetic.
        if self.valuation.is_some() && computed != self.valuation {
            return Err(ObservationError::Mismatch);
        }
        Ok(())
    }
}

/// The returned identity at the actual registered acceptance callback.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AcceptedRiskOrder {
    Direct(apexes_core::OrderId),
    Parent(uuid::Uuid),
}

/// The exact projection consumed by the built-in daily limit counters,
/// plus local correlation and the successful fill prefix at dispatch.
/// Not an inference from terminal order status or an execution permit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrderAcceptanceObservation {
    pub observation: usize,
    pub applied_fills: usize,
    pub intent_ordinal: u64,
    pub returned: AcceptedRiskOrder,
    pub at: chrono::DateTime<chrono::Utc>,
    pub venue: Venue,
    pub symbol: String,
    pub asset_class: apexes_core::AssetClass,
    pub side: apexes_core::Side,
    pub quantity: rust_decimal::Decimal,
}

/// Actual circuit-breaker input projection at a registered fill callback.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RiskFillObservation {
    pub fill_id: apexes_core::FillId,
    pub observations: usize,
    pub applied_fills: usize,
    pub positions: Vec<(String, rust_decimal::Decimal)>,
    pub balances: Vec<(String, rust_decimal::Decimal)>,
}

/// Actual position-monitor input, before liquidation or de-risking.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarginTickObservation {
    pub observation: usize,
    pub applied_fills: usize,
    pub funding_boundary: chrono::DateTime<chrono::Utc>,
    pub statuses: Vec<(String, apexes_strategy::PositionMarginStatus)>,
}

/// Actual pre-event risk state, including explicit absence of configured
/// checkers. Timestamp is consumer UTC, not the market source clock.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpeningRiskSnapshot {
    pub captured_at: chrono::DateTime<chrono::Utc>,
    pub registered_risk: Option<apexes_risk::RegisteredRiskSnapshot>,
    pub market_monitor: Option<apexes_risk::MarketConditionSnapshot>,
}

impl OpeningRiskSnapshot {
    fn validate(&self) -> Result<(), ObservationError> {
        if let Some(risk) = &self.registered_risk {
            risk.validate().map_err(|_| ObservationError::Encoding)?;
        }
        if let Some(market) = &self.market_monitor {
            market.validate().map_err(|_| ObservationError::Encoding)?;
        }
        Ok(())
    }
}

/// Actual opening ledger snapshot taken before the first market or
/// supplemental event is consumed. This is a read-only continuity witness,
/// not a restore format or proof of external account state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpeningLedgerSnapshot {
    pub captured_at: chrono::DateTime<chrono::Utc>,
    pub ledger: crate::ledger_evidence::LedgerEvidence,
}

impl OpeningLedgerSnapshot {
    fn validate(&self, scope: &[(Venue, String)]) -> Result<(), ObservationError> {
        self.ledger.validate(scope)
    }
}

/// Actual loop-local observations returned only after the existing
/// checkpoint publication has acknowledged success. Coverage remains
/// partial; this cannot prove upstream completeness or risk restoration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapturedObservations {
    pub receipt: ObservationReceipt,
    pub scope: Vec<(Venue, String)>,
    pub records: Vec<CompletedObservation>,
    /// Actual registered risk slots captured by the loop, if present.
    pub registered_risk: Option<apexes_risk::RegisteredRiskSnapshot>,
    /// Legacy or otherwise unqualified separate market monitor coverage.
    pub market_monitor_unqualified: bool,
    /// Legacy or otherwise unqualified margin-tier coverage.
    pub margin_monitor_unqualified: bool,
    /// Absent in legacy captures or when no separate monitor is configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub market_monitor: Option<apexes_risk::MarketConditionSnapshot>,
    /// Ordered actual configured tables, not exchange provenance.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub margin_tiers: Option<Vec<(String, apexes_strategy::MarginTierTable)>>,
    /// Funding movements actually applied through this captured observation boundary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub funding_settlements: Option<crate::funding_evidence::FundingSettlementEvidence>,
    /// Actual basic loop-local ledger maps; absent on legacy receipts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ledger: Option<crate::ledger_evidence::LedgerEvidence>,
    /// Actual ledger state before the first event; absent on legacy captures.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub opening_ledger: Option<OpeningLedgerSnapshot>,
    /// Actual applied-fill order and observation prefix, absent on legacy captures.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fill_observation_prefixes: Option<Vec<FillObservationPrefix>>,
    /// None on legacy captures; Some records actual pre-event inspection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub opening_risk: Option<OpeningRiskSnapshot>,
    /// Consumer UTC at the actual closing risk inspection; absent on legacy captures.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closing_risk_captured_at: Option<chrono::DateTime<chrono::Utc>>,
    /// None on legacy captures; empty when no risk dispatch was configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub equity_observations: Option<Vec<EquityObservation>>,
    /// Absent on legacy captures; empty means no registered callbacks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_acceptances: Option<Vec<OrderAcceptanceObservation>>,
    /// Legacy absence is distinct from an actual empty callback sequence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub risk_fill_observations: Option<Vec<RiskFillObservation>>,
    /// Absent on legacy captures; empty only when no registered checker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub margin_ticks: Option<Vec<MarginTickObservation>>,
}

const MAX_CAPTURE_BYTES: usize = 68 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CaptureEnvelope {
    version: u32,
    capture: CapturedObservations,
}

impl CapturedObservations {
    /// Compare retained settlement facts with an independently selected source
    /// before using them as recovery evidence. The comparison does not prove
    /// that the selected source is authentic or complete.
    pub fn qualify_funding_settlements(
        &self,
        independently_selected: &crate::funding_evidence::FundingSettlementEvidence,
    ) -> Result<(), ObservationError> {
        independently_selected
            .validate_for_scope(self.receipt.through.observed_at, Some(&self.scope))?;
        let retained = self
            .funding_settlements
            .as_ref()
            .ok_or(ObservationError::Mismatch)?;
        if retained != independently_selected {
            return Err(ObservationError::Mismatch);
        }
        Ok(())
    }

    /// Bind retained movements to an independently selected observed policy
    /// and independently selected settlement facts. Both byte provenance and
    /// movement arithmetic are checked; source authenticity remains external.
    pub fn qualify_funding_policy(
        &self,
        policy: &crate::observed_funding::ObservedFundingPolicy,
        independently_selected: &crate::funding_evidence::FundingSettlementEvidence,
    ) -> Result<(), ObservationError> {
        self.validate()?;
        let through = self.receipt.through.observed_at;
        let retained = self
            .funding_settlements
            .as_ref()
            .ok_or(ObservationError::Mismatch)?;
        retained.qualify_observed_policy(policy, through, &self.scope)?;
        independently_selected.qualify_observed_policy(policy, through, &self.scope)?;
        if retained != independently_selected {
            return Err(ObservationError::Mismatch);
        }
        Ok(())
    }

    /// Require complete independent mark-price candle references in addition
    /// to exact raw funding-response and settlement evidence.
    pub fn qualify_funding_policy_with_references(
        &self,
        policy: &crate::observed_funding::ObservedFundingPolicy,
        independently_selected: &crate::funding_evidence::FundingSettlementEvidence,
    ) -> Result<(), ObservationError> {
        self.qualify_funding_policy(policy, independently_selected)?;
        let through = self.receipt.through.observed_at;
        let retained = self
            .funding_settlements
            .as_ref()
            .ok_or(ObservationError::Mismatch)?;
        retained.qualify_observed_policy_with_references(policy, through, &self.scope)?;
        independently_selected.qualify_observed_policy_with_references(
            policy,
            through,
            &self.scope,
        )?;
        Ok(())
    }

    /// Require exact closing-to-opening ledger continuity between adjacent
    /// captures. This compares independently retained snapshots; it does not
    /// prove that either snapshot reflects an exchange account or authorize restore.
    pub fn qualify_ledger_handoff(
        &self,
        successor: &CapturedObservations,
    ) -> Result<(), ObservationError> {
        self.validate()?;
        successor.validate()?;
        let closing = self.ledger.as_ref().ok_or(ObservationError::Mismatch)?;
        let closed_at = self
            .closing_risk_captured_at
            .ok_or(ObservationError::Mismatch)?;
        let opening = successor
            .opening_ledger
            .as_ref()
            .ok_or(ObservationError::Mismatch)?;
        if self.scope != successor.scope
            || self.receipt.clock != successor.receipt.clock
            || self.receipt.through != successor.receipt.predecessor
            || closing != &opening.ledger
            || opening.captured_at < closed_at
        {
            return Err(ObservationError::Mismatch);
        }
        Ok(())
    }

    /// Public fail-closed validation for consumers preparing an isolated
    /// runtime recovery candidate from a retained capture.
    pub fn validate_for_recovery(&self) -> Result<(), ObservationError> {
        self.validate()
    }

    fn validate(&self) -> Result<(), ObservationError> {
        self.receipt.verify(&self.scope, &self.records)?;
        if let Some(opening) = &self.opening_risk {
            opening.validate()?;
        }
        if let (Some(opening), Some(closing)) = (&self.opening_risk, self.closing_risk_captured_at)
            && closing < opening.captured_at
        {
            return Err(ObservationError::Time);
        }
        if let Some(opening) = &self.opening_ledger {
            opening.validate(&self.scope)?;
            let closing = self
                .closing_risk_captured_at
                .ok_or(ObservationError::Mismatch)?;
            if self.ledger.is_none()
                || opening.captured_at > closing
                || self
                    .opening_risk
                    .as_ref()
                    .is_some_and(|risk| opening.captured_at < risk.captured_at)
            {
                return Err(ObservationError::Time);
            }
        }
        if let Some(funding) = &self.funding_settlements {
            funding.validate_for_scope(self.receipt.through.observed_at, Some(&self.scope))?;
            funding.validate_application_prefixes(
                &self.records,
                self.fill_observation_prefixes.as_deref(),
            )?;
        }
        if let Some(ledger) = &self.ledger {
            ledger.validate(&self.scope)?;
            if let Some(fees) = &ledger.fee_valuation {
                fees.validate_through(self.receipt.through.observed_at)?;
            }
        }

        if let Some(prefixes) = &self.fill_observation_prefixes {
            let decisions = self
                .ledger
                .as_ref()
                .and_then(|l| l.fee_valuation.as_ref())
                .and_then(|f| f.decisions.as_deref())
                .ok_or(ObservationError::Mismatch)?;
            // Opening-ledger decisions are a pre-existing baseline. Prefixes
            // describe only fills applied during this capture, so compare them
            // with the closing journal suffix rather than its full lifetime.
            let baseline = if let Some(opening) = &self.opening_ledger {
                opening
                    .ledger
                    .fee_valuation
                    .as_ref()
                    .and_then(|fees| fees.decisions.as_ref())
                    .map(Vec::len)
                    .ok_or(ObservationError::Mismatch)?
            } else {
                0
            };
            let appended = decisions
                .get(baseline..)
                .ok_or(ObservationError::Mismatch)?;
            if prefixes.len() > crate::fee_evidence::MAX_DECISIONS
                || prefixes.len() != appended.len()
                || prefixes
                    .windows(2)
                    .any(|w| w[0].observations > w[1].observations)
                || prefixes
                    .iter()
                    .zip(appended)
                    .any(|(p, d)| p.fill_id != d.fill_id || p.observations > self.records.len())
            {
                return Err(ObservationError::Mismatch);
            }
        }

        if let Some(samples) = &self.equity_observations {
            self.validate_equity_observations(samples)?;
        }

        if let Some(accepted) = &self.order_acceptances {
            self.validate_order_acceptances(accepted)?;
        }

        if let Some(callbacks) = &self.risk_fill_observations {
            self.validate_risk_fills(callbacks)?;
        }

        if let Some(ticks) = &self.margin_ticks {
            self.validate_margin_ticks(ticks)?;
        }

        if let Some(market) = &self.market_monitor {
            if self.market_monitor_unqualified {
                return Err(ObservationError::Encoding);
            }
            market.validate().map_err(|_| ObservationError::Encoding)?;
        }
        if let Some(tiers) = &self.margin_tiers
            && (self.margin_monitor_unqualified
                || tiers.is_empty()
                || tiers.len() > 128
                || !tiers.windows(2).all(|w| w[0].0 < w[1].0)
                || tiers.iter().any(|(symbol, table)| {
                    symbol.is_empty()
                        || symbol.len() > 128
                        || symbol.chars().any(char::is_control)
                        || table.tiers.is_empty()
                        || table.tiers.len() > 128
                        || !table
                            .tiers
                            .windows(2)
                            .all(|w| w[0].notional_floor < w[1].notional_floor)
                        || table.tiers.iter().any(|t| {
                            t.notional_floor < rust_decimal::Decimal::ZERO
                                || t.max_leverage < rust_decimal::Decimal::ONE
                                || t.maintenance_margin_rate < rust_decimal::Decimal::ZERO
                                || t.maintenance_margin_rate > rust_decimal::Decimal::ONE
                                || t.maintenance_amount < rust_decimal::Decimal::ZERO
                        })
                }))
        {
            return Err(ObservationError::Encoding);
        }

        if let Some(risk) = &self.registered_risk {
            risk.validate().map_err(|_| ObservationError::Encoding)?;
            if risk.pre_trade.iter().any(|s| matches!(s,apexes_risk::RegisteredRiskState::Limits(l) if l.day.is_some_and(|d|d>self.receipt.through.observed_at.date_naive()))) {
                return Err(ObservationError::Time);
            }
        }
        Ok(())
    }

    fn validate_margin_ticks(
        &self,
        ticks: &[MarginTickObservation],
    ) -> Result<(), ObservationError> {
        if ticks.len()
            != if self.registered_risk.is_some() {
                self.records.len()
            } else {
                0
            }
        {
            return Err(ObservationError::Mismatch);
        }
        let prefixes = self
            .fill_observation_prefixes
            .as_deref()
            .unwrap_or_default();
        let mut prior = 0;
        for (i, tick) in ticks.iter().enumerate() {
            let ordinal = i + 1;
            let lower = prefixes.partition_point(|p| p.observations < ordinal);
            let upper = prefixes.partition_point(|p| p.observations <= ordinal);
            if tick.observation != ordinal
                || tick.applied_fills < prior.max(lower)
                || tick.applied_fills > upper
                || tick.funding_boundary
                    != crate::unified_loop::last_funding_boundary(
                        self.records[i].cursor.observed_at,
                    )
                || tick.statuses.len() > 128
                || !tick.statuses.windows(2).all(|w| w[0].0 < w[1].0)
                || tick
                    .statuses
                    .iter()
                    .any(|(s, _)| !self.scope.iter().any(|(_, symbol)| symbol == s))
                || self
                    .equity_observations
                    .as_ref()
                    .and_then(|samples| samples.get(i))
                    .is_some_and(|sample| tick.applied_fills > sample.applied_fills)
            {
                return Err(ObservationError::Mismatch);
            }
            prior = tick.applied_fills;
        }
        Ok(())
    }

    /// Exact selected tick inputs; legacy absence cannot qualify.
    pub fn qualify_margin_ticks(
        &self,
        independent: &[MarginTickObservation],
    ) -> Result<(), ObservationError> {
        self.validate()?;
        if self.margin_ticks.as_deref() != Some(independent) {
            return Err(ObservationError::Mismatch);
        }
        Ok(())
    }

    fn validate_risk_fills(
        &self,
        callbacks: &[RiskFillObservation],
    ) -> Result<(), ObservationError> {
        let prefixes = self
            .fill_observation_prefixes
            .as_deref()
            .unwrap_or_default();
        if callbacks.len() > MAX_RECORDS
            || (!callbacks.is_empty() && self.registered_risk.is_none())
        {
            return Err(ObservationError::Mismatch);
        }
        let mut seen = HashSet::new();
        let mut previous = (0, 0);
        let indices: std::collections::HashMap<_, _> = prefixes
            .iter()
            .enumerate()
            .map(|(i, p)| (p.fill_id, i))
            .collect();
        for c in callbacks {
            let index = *indices.get(&c.fill_id).ok_or(ObservationError::Mismatch)?;
            let lower = prefixes.partition_point(|p| p.observations < c.observations);
            let upper = prefixes.partition_point(|p| p.observations <= c.observations);
            if c.observations > self.records.len()
                || c.observations < previous.0
                || c.applied_fills < previous.1
                || c.applied_fills <= index
                || c.applied_fills < lower
                || c.applied_fills > upper
                || prefixes[index].observations != c.observations
                || !seen.insert(c.fill_id)
                || [&c.positions, &c.balances].iter().any(|rows| {
                    rows.len() > 128
                        || !rows.windows(2).all(|w| w[0].0 < w[1].0)
                        || rows.iter().any(|(s, _)| {
                            s.is_empty() || s.len() > 128 || s.chars().any(char::is_control)
                        })
                })
            {
                return Err(ObservationError::Mismatch);
            }
            previous = (c.observations, c.applied_fills);
        }
        Ok(())
    }

    pub fn qualify_risk_fills(
        &self,
        independent: &[RiskFillObservation],
    ) -> Result<(), ObservationError> {
        self.validate()?;
        if self.risk_fill_observations.as_deref() != Some(independent) {
            return Err(ObservationError::Mismatch);
        }
        Ok(())
    }

    fn validate_order_acceptances(
        &self,
        accepted: &[OrderAcceptanceObservation],
    ) -> Result<(), ObservationError> {
        if accepted.len() > MAX_RECORDS || (!accepted.is_empty() && self.registered_risk.is_none())
        {
            return Err(ObservationError::Mismatch);
        }
        let prefixes = self
            .fill_observation_prefixes
            .as_deref()
            .unwrap_or_default();
        let mut seen = HashSet::new();
        let mut last = (0, 0, 0);
        for a in accepted {
            let index = a
                .observation
                .checked_sub(1)
                .ok_or(ObservationError::Mismatch)?;
            let record = self.records.get(index).ok_or(ObservationError::Mismatch)?;
            let lower = prefixes.partition_point(|p| p.observations < a.observation);
            let upper = prefixes.partition_point(|p| p.observations <= a.observation);
            if a.observation < last.0
                || a.applied_fills < last.1
                || a.intent_ordinal <= last.2
                || a.applied_fills < lower
                || a.applied_fills > upper
                || a.at != record.cursor.observed_at
                || a.quantity <= rust_decimal::Decimal::ZERO
                || !self.scope.contains(&(a.venue, a.symbol.clone()))
                || !seen.insert(a.returned)
                || match a.returned {
                    AcceptedRiskOrder::Direct(id) => id.0.is_nil(),
                    AcceptedRiskOrder::Parent(id) => id.is_nil(),
                }
            {
                return Err(ObservationError::Mismatch);
            }
            last = (a.observation, a.applied_fills, a.intent_ordinal);
        }
        Ok(())
    }

    /// Independently selected exact callback projection; legacy absence refuses.
    pub fn qualify_order_acceptances(
        &self,
        independent: &[OrderAcceptanceObservation],
    ) -> Result<(), ObservationError> {
        self.validate()?;
        if self.order_acceptances.as_deref() != Some(independent) {
            return Err(ObservationError::Mismatch);
        }
        Ok(())
    }

    fn validate_equity_observations(
        &self,
        samples: &[EquityObservation],
    ) -> Result<(), ObservationError> {
        let configured = self.registered_risk.is_some() || self.market_monitor.is_some();
        if samples.len() != if configured { self.records.len() } else { 0 } {
            return Err(ObservationError::Mismatch);
        }
        let prefixes = self
            .fill_observation_prefixes
            .as_deref()
            .unwrap_or_default();
        let mut previous_fills = 0;
        for (i, sample) in samples.iter().enumerate() {
            sample.validate()?;
            let ordinal = i + 1;
            let earliest = prefixes.partition_point(|p| p.observations < ordinal);
            let latest = prefixes.partition_point(|p| p.observations <= ordinal);
            if sample.observation != ordinal
                || sample.applied_fills < earliest.max(previous_fills)
                || sample.applied_fills > latest
                || sample.funding_boundary
                    != crate::unified_loop::last_funding_boundary(
                        self.records[i].cursor.observed_at,
                    )
            {
                return Err(ObservationError::Mismatch);
            }
            previous_fills = sample.applied_fills;
        }
        Ok(())
    }

    /// Compare independently retained samples to the exact durable inputs.
    /// This is local evidence equality, not independently replayed ledger
    /// state or proof of complete external valuation.
    pub fn qualify_equity_observations(
        &self,
        independent: &[EquityObservation],
    ) -> Result<(), ObservationError> {
        self.validate()?;
        if self.equity_observations.as_deref() != Some(independent)
            || independent.iter().any(|s| s.valuation.is_none())
        {
            return Err(ObservationError::Mismatch);
        }
        Ok(())
    }

    /// Compare an independently configured pristine offline candidate
    /// to the captured risk configuration and instrument scope. This is
    /// an evidence-only compatibility check, not a restore operation.
    pub fn qualify_offline_risk_candidate(
        &self,
        scope: &[(Venue, String)],
        registered: Option<&apexes_risk::RegisteredRiskSnapshot>,
        market: Option<&apexes_risk::MarketConditionSnapshot>,
        margin_tiers: Option<&[(String, apexes_strategy::MarginTierTable)]>,
    ) -> Result<(), ObservationError> {
        self.validate()?;
        self.receipt.verify(scope, &self.records)?;
        if self.market_monitor_unqualified || self.margin_monitor_unqualified {
            return Err(ObservationError::Mismatch);
        }
        match (&self.registered_risk, registered) {
            (Some(a), Some(b)) => a
                .qualify_offline_candidate(b)
                .map_err(|_| ObservationError::Mismatch)?,
            (None, None) => {}
            _ => return Err(ObservationError::Mismatch),
        }
        match (&self.market_monitor, market) {
            (Some(a), Some(b)) => a
                .qualify_offline_candidate(b)
                .map_err(|_| ObservationError::Mismatch)?,
            (None, None) => {}
            _ => return Err(ObservationError::Mismatch),
        }
        if self.margin_tiers.as_deref() != margin_tiers {
            return Err(ObservationError::Mismatch);
        }
        Ok(())
    }

    /// Reconstruct isolated built-in risk state after exact candidate
    /// qualification; all reconstructed instances are discarded.
    /// Margin tiers are configuration evidence, not applied ledger state.
    pub fn qualify_isolated_risk_restoration(
        &self,
        scope: &[(Venue, String)],
        registered: Option<&apexes_risk::RegisteredRiskSnapshot>,
        market: Option<&apexes_risk::MarketConditionSnapshot>,
        margin_tiers: Option<&[(String, apexes_strategy::MarginTierTable)]>,
    ) -> Result<(), ObservationError> {
        self.qualify_offline_risk_candidate(scope, registered, market, margin_tiers)?;
        if let (Some(a), Some(b)) = (&self.registered_risk, registered) {
            a.qualify_isolated_restoration(b)
                .map_err(|_| ObservationError::Mismatch)?;
        }
        if let (Some(a), Some(b)) = (&self.market_monitor, market) {
            a.qualify_isolated_restoration(b)
                .map_err(|_| ObservationError::Mismatch)?;
        }
        Ok(())
    }

    /// Canonical bounded inspection bytes, including unsupported coverage.
    pub fn encode_durable(&self) -> Result<Vec<u8>, ObservationError> {
        self.validate()?;
        #[derive(Serialize)]
        struct BorrowedEnvelope<'a> {
            version: u32,
            capture: &'a CapturedObservations,
        }
        crate::bounded_evidence_json::encode(
            &BorrowedEnvelope {
                version: 1,
                capture: self,
            },
            MAX_CAPTURE_BYTES,
        )
        .map_err(|error| match error {
            crate::bounded_evidence_json::EncodeError::Capacity => ObservationError::Capacity,
            crate::bounded_evidence_json::EncodeError::Encoding => ObservationError::Encoding,
        })
    }

    pub fn decode_durable(
        bytes: &[u8],
        predecessor: StateCursor,
        through: StateCursor,
    ) -> Result<Self, ObservationError> {
        if bytes.is_empty() || bytes.len() > MAX_CAPTURE_BYTES {
            return Err(ObservationError::Capacity);
        }
        let envelope: CaptureEnvelope =
            serde_json::from_slice(bytes).map_err(|_| ObservationError::Encoding)?;
        let capture = envelope.capture;
        if envelope.version != 1
            || capture.receipt.predecessor != predecessor
            || capture.receipt.through != through
        {
            return Err(ObservationError::Cursor);
        }
        if capture.encode_durable()? != bytes {
            return Err(ObservationError::Encoding);
        }
        Ok(capture)
    }
}

#[derive(Clone)]
pub(crate) struct ObservationCapture {
    predecessor: StateCursor,
    clock: ObservationClock,
    scope: Vec<(Venue, String)>,
    records: Vec<CompletedObservation>,
    bytes: usize,
    fill_observation_prefixes: Option<Vec<FillObservationPrefix>>,
    equity_observations: Vec<EquityObservation>,
    order_acceptances: Vec<OrderAcceptanceObservation>,
    risk_fill_observations: Vec<RiskFillObservation>,
    margin_ticks: Vec<MarginTickObservation>,
}

impl ObservationCapture {
    /// Number of completed market observations before the event currently being processed.
    pub(crate) fn record_count(&self) -> usize {
        self.records.len()
    }

    pub(crate) fn new(
        predecessor: StateCursor,
        clock: ObservationClock,
        scope: Vec<(Venue, String)>,
    ) -> Self {
        Self {
            predecessor,
            clock,
            scope,
            records: Vec::new(),
            bytes: 0,
            fill_observation_prefixes: None,
            equity_observations: Vec::new(),
            order_acceptances: Vec::new(),
            risk_fill_observations: Vec::new(),
            margin_ticks: Vec::new(),
        }
    }

    pub(crate) fn record(
        &mut self,
        cursor: StateCursor,
        event: &MarketEvent,
    ) -> Result<(), ObservationError> {
        use ObservationError as E;
        if self.records.len() >= MAX_RECORDS {
            return Err(E::Capacity);
        }
        // Bound variable-size payloads before cloning or serializing.
        if event.symbol().len() > 128
            || matches!(event,MarketEvent::Depth(d) if d.bids.len()>4096 || d.asks.len()>4096)
            || matches!(event,MarketEvent::Trade(t) if t.trade_id.as_ref().is_some_and(|id|id.len()>256))
        {
            return Err(E::Scope);
        }
        let record = CompletedObservation {
            cursor,
            event: event.clone(),
        };
        let size = serde_json::to_vec(&record).map_err(|_| E::Encoding)?.len();
        let total = self.bytes.checked_add(size).ok_or(E::Capacity)?;
        if size > MAX_RECORD_BYTES || total > MAX_TOTAL_BYTES {
            return Err(E::Capacity);
        }
        self.bytes = total;
        self.records.push(record);
        Ok(())
    }

    /// Called after every market or supplemental application path, before
    /// another market event can update the ledger's conversion prices.
    pub(crate) fn record_applied_fills(&mut self, fills: &[Fill]) -> Result<(), ObservationError> {
        let prefixes = self.fill_observation_prefixes.get_or_insert_with(Vec::new);
        if fills.len() > crate::fee_evidence::MAX_DECISIONS.saturating_sub(prefixes.len()) {
            return Err(ObservationError::Capacity);
        }
        prefixes.extend(fills.iter().map(|fill| FillObservationPrefix {
            fill_id: fill.id,
            observations: self.records.len(),
        }));
        Ok(())
    }

    pub(crate) fn record_equity(
        &mut self,
        applied_fills: usize,
        funding_boundary: chrono::DateTime<chrono::Utc>,
        balances: &std::collections::HashMap<String, rust_decimal::Decimal>,
        marks: &std::collections::HashMap<String, rust_decimal::Decimal>,
        valuation: Option<rust_decimal::Decimal>,
    ) -> Result<(), ObservationError> {
        if self.equity_observations.len() >= MAX_RECORDS || balances.len() > 128 {
            return Err(ObservationError::Capacity);
        }
        let inputs = crate::stable_order::entries(balances)
            .into_iter()
            .filter(|(_, balance)| !balance.is_zero())
            .map(|(asset, balance)| EquityBalanceInput {
                asset: asset.clone(),
                balance: *balance,
                mark: marks.get(asset).copied(),
            })
            .collect();
        let sample = EquityObservation {
            observation: self.records.len() + 1,
            applied_fills,
            funding_boundary,
            inputs,
            valuation,
            dispatched: valuation.unwrap_or(rust_decimal::Decimal::ZERO),
        };
        sample.validate()?;
        let size = serde_json::to_vec(&sample)
            .map_err(|_| ObservationError::Encoding)?
            .len();
        self.bytes = self
            .bytes
            .checked_add(size)
            .filter(|n| *n <= MAX_TOTAL_BYTES)
            .ok_or(ObservationError::Capacity)?;
        self.equity_observations.push(sample);
        Ok(())
    }

    pub(crate) fn record_order_acceptance(
        &mut self,
        intent: &apexes_strategy::OrderIntent,
        intent_id: Option<apexes_strategy::IntentId>,
        returned: AcceptedRiskOrder,
        at: chrono::DateTime<chrono::Utc>,
        applied_fills: usize,
    ) -> Result<(), ObservationError> {
        if self.order_acceptances.len() >= MAX_RECORDS || intent.symbol.len() > 128 {
            return Err(ObservationError::Capacity);
        }
        let sample = OrderAcceptanceObservation {
            observation: self.records.len() + 1,
            applied_fills,
            intent_ordinal: intent_id.ok_or(ObservationError::Mismatch)?.0,
            returned,
            at,
            venue: intent.venue,
            symbol: intent.symbol.clone(),
            asset_class: intent.asset_class,
            side: intent.side,
            quantity: intent.quantity,
        };
        let size = serde_json::to_vec(&sample)
            .map_err(|_| ObservationError::Encoding)?
            .len();
        self.bytes = self
            .bytes
            .checked_add(size)
            .filter(|n| *n <= MAX_TOTAL_BYTES)
            .ok_or(ObservationError::Capacity)?;
        self.order_acceptances.push(sample);
        Ok(())
    }

    pub(crate) fn record_risk_fill(
        &mut self,
        fill_id: apexes_core::FillId,
        market_event: bool,
        applied_fills: usize,
        positions: &std::collections::HashMap<String, apexes_strategy::Position>,
        balances: &std::collections::HashMap<String, rust_decimal::Decimal>,
    ) -> Result<(), ObservationError> {
        if self.risk_fill_observations.len() >= MAX_RECORDS
            || positions.len() > 128
            || balances.len() > 128
        {
            return Err(ObservationError::Capacity);
        }
        let mut positions = positions
            .iter()
            .map(|(s, p)| (s.clone(), p.quantity))
            .collect::<Vec<_>>();
        let mut balances = balances
            .iter()
            .map(|(s, b)| (s.clone(), *b))
            .collect::<Vec<_>>();
        positions.sort_by(|a, b| a.0.cmp(&b.0));
        balances.sort_by(|a, b| a.0.cmp(&b.0));
        let sample = RiskFillObservation {
            fill_id,
            observations: self.records.len() + usize::from(market_event),
            applied_fills,
            positions,
            balances,
        };
        let size = serde_json::to_vec(&sample)
            .map_err(|_| ObservationError::Encoding)?
            .len();
        self.bytes = self
            .bytes
            .checked_add(size)
            .filter(|n| *n <= MAX_TOTAL_BYTES)
            .ok_or(ObservationError::Capacity)?;
        self.risk_fill_observations.push(sample);
        Ok(())
    }

    pub(crate) fn record_margin_tick(
        &mut self,
        applied_fills: usize,
        funding_boundary: chrono::DateTime<chrono::Utc>,
        statuses: &std::collections::HashMap<String, apexes_strategy::PositionMarginStatus>,
    ) -> Result<(), ObservationError> {
        if self.margin_ticks.len() >= MAX_RECORDS || statuses.len() > 128 {
            return Err(ObservationError::Capacity);
        }
        let mut statuses = statuses
            .iter()
            .map(|(s, v)| (s.clone(), *v))
            .collect::<Vec<_>>();
        statuses.sort_by(|a, b| a.0.cmp(&b.0));
        let sample = MarginTickObservation {
            observation: self.records.len() + 1,
            applied_fills,
            funding_boundary,
            statuses,
        };
        let size = serde_json::to_vec(&sample)
            .map_err(|_| ObservationError::Encoding)?
            .len();
        self.bytes = self
            .bytes
            .checked_add(size)
            .filter(|n| *n <= MAX_TOTAL_BYTES)
            .ok_or(ObservationError::Capacity)?;
        self.margin_ticks.push(sample);
        Ok(())
    }

    pub(crate) fn finish(
        self,
        through: StateCursor,
    ) -> Result<CapturedObservations, ObservationError> {
        let receipt = ObservationReceipt::build(
            self.predecessor,
            through,
            self.clock,
            &self.scope,
            &self.records,
        )?;
        Ok(CapturedObservations {
            receipt,
            scope: self.scope,
            records: self.records,
            registered_risk: None,
            market_monitor_unqualified: false,
            margin_monitor_unqualified: false,
            market_monitor: None,
            margin_tiers: None,
            funding_settlements: None,
            ledger: None,
            opening_ledger: None,
            fill_observation_prefixes: self.fill_observation_prefixes,
            opening_risk: None,
            closing_risk_captured_at: None,
            equity_observations: Some(self.equity_observations),
            order_acceptances: Some(self.order_acceptances),
            risk_fill_observations: Some(self.risk_fill_observations),
            margin_ticks: Some(self.margin_ticks),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{Bar, BarInterval, TradeEvent};
    use chrono::{DateTime, Utc};
    use rust_decimal_macros::dec;
    use sha2::Digest;

    fn at(s: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000 + s, 0).unwrap()
    }
    fn cursor(ordinal: u64, s: i64) -> StateCursor {
        StateCursor {
            ordinal,
            observed_at: at(s),
        }
    }
    fn trade(ordinal: u64, s: i64, observed: i64) -> CompletedObservation {
        CompletedObservation {
            cursor: cursor(ordinal, observed),
            event: MarketEvent::Trade(TradeEvent {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                price: dec!(100),
                quantity: dec!(1),
                side: None,
                trade_id: Some(ordinal.to_string()),
                timestamp: at(s),
            }),
        }
    }
    fn scope() -> Vec<(Venue, String)> {
        vec![(Venue::Binance, "BTCUSDT".into())]
    }

    fn sample_ledger(balance: rust_decimal::Decimal) -> crate::ledger_evidence::LedgerEvidence {
        crate::ledger_evidence::LedgerEvidence {
            version: 1,
            scope: scope(),
            balances: vec![("USDT".into(), balance)],
            positions: vec![],
            realized_pnl: vec![],
            fee_valuation: None,
        }
    }

    fn captured_range(
        from: u64,
        from_time: i64,
        through: u64,
        through_time: i64,
    ) -> CapturedObservations {
        let mut capture = ObservationCapture::new(
            cursor(from, from_time),
            ObservationClock::ConsumerUtc,
            scope(),
        );
        let item = trade(through, through_time, through_time);
        capture.record(item.cursor, &item.event).unwrap();
        capture.finish(item.cursor).unwrap()
    }

    #[test]
    fn adjacent_captures_require_exact_closing_to_opening_ledger_handoff() {
        let ledger = sample_ledger(dec!(100));
        let mut predecessor = captured_range(10, 0, 11, 1);
        predecessor.ledger = Some(ledger.clone());
        predecessor.opening_ledger = Some(OpeningLedgerSnapshot {
            captured_at: at(0),
            ledger: sample_ledger(dec!(125)),
        });
        predecessor.closing_risk_captured_at = Some(at(2));

        let mut successor = captured_range(11, 1, 12, 2);
        successor.opening_ledger = Some(OpeningLedgerSnapshot {
            captured_at: at(3),
            ledger: ledger.clone(),
        });
        successor.ledger = Some(sample_ledger(dec!(110)));
        successor.closing_risk_captured_at = Some(at(4));
        predecessor.qualify_ledger_handoff(&successor).unwrap();

        let bytes = successor.encode_durable().unwrap();
        assert_eq!(
            CapturedObservations::decode_durable(&bytes, cursor(11, 1), cursor(12, 2)).unwrap(),
            successor
        );

        let mut changed_balance = successor.clone();
        changed_balance
            .opening_ledger
            .as_mut()
            .unwrap()
            .ledger
            .balances[0]
            .1 = dec!(99);
        assert!(
            predecessor
                .qualify_ledger_handoff(&changed_balance)
                .is_err()
        );

        let mut changed_position = successor.clone();
        changed_position
            .opening_ledger
            .as_mut()
            .unwrap()
            .ledger
            .positions
            .push(apexes_strategy::Position {
                symbol: "BTCUSDT".into(),
                quantity: rust_decimal::Decimal::ZERO,
                average_entry_price: rust_decimal::Decimal::ZERO,
                leverage: None,
                margin_mode: None,
                allocated_margin: rust_decimal::Decimal::ZERO,
            });
        assert!(
            predecessor
                .qualify_ledger_handoff(&changed_position)
                .is_err()
        );

        let mut changed_realized = successor.clone();
        changed_realized
            .opening_ledger
            .as_mut()
            .unwrap()
            .ledger
            .realized_pnl = vec![("BTCUSDT".into(), dec!(1))];
        assert!(
            predecessor
                .qualify_ledger_handoff(&changed_realized)
                .is_err()
        );

        let mut early_open = successor.clone();
        early_open.opening_ledger.as_mut().unwrap().captured_at = at(1);
        assert!(predecessor.qualify_ledger_handoff(&early_open).is_err());

        let mut missing_open = successor.clone();
        missing_open.opening_ledger = None;
        assert!(predecessor.qualify_ledger_handoff(&missing_open).is_err());

        let mut missing_close = predecessor.clone();
        missing_close.ledger = None;
        assert!(missing_close.qualify_ledger_handoff(&successor).is_err());

        let mut missing_close_time = predecessor.clone();
        missing_close_time.closing_risk_captured_at = None;
        assert!(
            missing_close_time
                .qualify_ledger_handoff(&successor)
                .is_err()
        );

        let mut wrong_cursor = captured_range(12, 1, 13, 3);
        wrong_cursor.opening_ledger = successor.opening_ledger.clone();
        assert!(predecessor.qualify_ledger_handoff(&wrong_cursor).is_err());
    }

    #[test]
    fn opening_ledger_snapshot_rejects_wrong_scope_and_invalid_capture_time() {
        let mut captured = captured_range(10, 0, 11, 1);
        captured.ledger = Some(sample_ledger(dec!(100)));
        captured.opening_ledger = Some(OpeningLedgerSnapshot {
            captured_at: at(2),
            ledger: sample_ledger(dec!(100)),
        });
        captured.closing_risk_captured_at = Some(at(3));
        assert!(captured.encode_durable().is_ok());

        let mut wrong_scope = captured.clone();
        wrong_scope.opening_ledger.as_mut().unwrap().ledger.scope[0].1 = "ETHUSDT".into();
        assert!(wrong_scope.encode_durable().is_err());

        let mut after_close = captured.clone();
        after_close.opening_ledger.as_mut().unwrap().captured_at = at(4);
        assert!(after_close.encode_durable().is_err());

        let mut missing_close = captured.clone();
        missing_close.ledger = None;
        assert!(missing_close.encode_durable().is_err());

        let mut missing_close_time = captured.clone();
        missing_close_time.closing_risk_captured_at = None;
        assert!(missing_close_time.encode_durable().is_err());

        let mut opening_after_risk = captured;
        opening_after_risk.opening_risk = Some(OpeningRiskSnapshot {
            captured_at: at(3),
            registered_risk: None,
            market_monitor: None,
        });
        assert!(opening_after_risk.encode_durable().is_err());
    }

    #[test]
    fn equity_samples_preserve_inputs_and_refuse_invalid_valuation_or_order() {
        let mut capture =
            ObservationCapture::new(cursor(10, 0), ObservationClock::SourceAvailability, scope());
        let item = trade(11, 1, 1);
        let boundary = crate::unified_loop::last_funding_boundary(item.cursor.observed_at);
        let balances = [("BTC".into(), dec!(2)), ("USDT".into(), dec!(3))]
            .into_iter()
            .collect();
        let marks = [("BTC".into(), dec!(5))].into_iter().collect();
        capture
            .record_equity(0, boundary, &balances, &marks, Some(dec!(13)))
            .unwrap();
        capture.record(item.cursor, &item.event).unwrap();
        let mut captured = capture.finish(item.cursor).unwrap();
        captured.margin_ticks = None;
        captured.registered_risk = Some(
            apexes_risk::CompositeRiskChecker::new()
                .inspect_registered_state()
                .unwrap(),
        );
        let expected = captured.equity_observations.clone().unwrap();
        captured.qualify_equity_observations(&expected).unwrap();
        assert_eq!(expected[0].inputs[0].mark, Some(dec!(5)));
        assert_eq!(expected[0].inputs[1].mark, None);
        let bytes = captured.encode_durable().unwrap();
        assert_eq!(
            CapturedObservations::decode_durable(&bytes, cursor(10, 0), item.cursor).unwrap(),
            captured
        );
        for mutate in [
            |s: &mut EquityObservation| s.applied_fills = 1,
            |s: &mut EquityObservation| s.observation = 2,
            |s: &mut EquityObservation| s.funding_boundary += chrono::TimeDelta::seconds(1),
            |s: &mut EquityObservation| s.inputs[0].mark = Some(dec!(6)),
            |s: &mut EquityObservation| s.dispatched = dec!(0),
        ] {
            let mut changed = captured.clone();
            mutate(&mut changed.equity_observations.as_mut().unwrap()[0]);
            assert!(changed.encode_durable().is_err());
        }
        let mut legacy = captured.clone();
        legacy.equity_observations = None;
        assert!(legacy.encode_durable().is_ok());
        assert!(legacy.qualify_equity_observations(&expected).is_err());
        let mut unavailable = captured;
        let samples = unavailable.equity_observations.as_mut().unwrap();
        samples[0].valuation = None;
        samples[0].dispatched = dec!(0);
        let samples = samples.clone();
        assert!(unavailable.encode_durable().is_ok());
        assert!(unavailable.qualify_equity_observations(&samples).is_err());
    }

    #[test]
    fn durable_capture_preserves_margin_tables_and_rejects_invalid_order() {
        use apexes_strategy::{MarginTier, MarginTierTable};
        let mut capture =
            ObservationCapture::new(cursor(10, 0), ObservationClock::SourceAvailability, scope());
        let item = trade(11, 1, 1);
        capture.record(item.cursor, &item.event).unwrap();
        let mut captured = capture.finish(item.cursor).unwrap();
        let tier = MarginTier {
            notional_floor: dec!(0),
            max_leverage: dec!(10),
            maintenance_margin_rate: dec!(0.01),
            maintenance_amount: dec!(0),
        };
        captured.margin_tiers = Some(vec![(
            "BTCUSDT".into(),
            MarginTierTable { tiers: vec![tier] },
        )]);
        let bytes = captured.encode_durable().unwrap();
        assert_eq!(
            CapturedObservations::decode_durable(&bytes, cursor(10, 0), item.cursor).unwrap(),
            captured
        );
        captured.margin_tiers.as_mut().unwrap()[0]
            .1
            .tiers
            .push(tier);
        assert!(captured.encode_durable().is_err());
    }

    #[test]
    fn durable_capture_retains_funding_settlements_through_its_cursor() {
        use crate::funding_attribution::{FundingMovement, FundingPriceSource, FundingSettlement};
        let mut capture =
            ObservationCapture::new(cursor(10, 0), ObservationClock::SourceAvailability, scope());
        let item = trade(11, 1, 1);
        capture.record(item.cursor, &item.event).unwrap();
        let mut captured = capture.finish(item.cursor).unwrap();
        captured.funding_settlements = Some(crate::funding_evidence::FundingSettlementEvidence {
            source_id: None,
            source_sha256: None,
            source_receipt: None,
            rate_observations: vec![],
            settlements: vec![FundingSettlement {
                boundary: at(0),
                observed_at: at(1),
                applied_fills: Some(0),
                observation_index: Some(0),
                movement: FundingMovement {
                    symbol: "BTCUSDT".into(),
                    venue: Venue::Binance,
                    quote_currency: "USDT".into(),
                    position_quantity: dec!(2),
                    valuation_price: dec!(100),
                    price_source: FundingPriceSource::ObservedSettlement,
                    notional: dec!(200),
                    rate_bps: dec!(1),
                    balance_delta: dec!(-0.02),
                },
            }],
        });
        let policy = crate::observed_funding::ObservedFundingPolicy {
            source_id: "observed-rates-fixture".into(),
            observations: vec![crate::observed_funding::FundingObservation {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                boundary: at(0),
                published_at: at(0),
                rate_bps: dec!(1),
                settlement_price: dec!(100),
            }],
        };
        let boundary_ms = at(0).timestamp_millis();
        let funding_raw = format!(
            "[{{\"symbol\":\"BTCUSDT\",\"fundingTime\":{boundary_ms},\"fundingRate\":\"0.0001\",\"markPrice\":\"100\",\"rateType\":\"Regular\"}}]"
        );
        let funding_endpoint = format!(
            "https://fapi.binance.com/fapi/v1/fundingRate?symbol=BTCUSDT&startTime={boundary_ms}&endTime={}&limit=10",
            boundary_ms + 1_000
        );
        let (parsed_policy, mut source_receipt) =
            crate::observed_funding::ObservedFundingPolicy::from_binance_funding_rate_response(
                policy.source_id.clone(),
                funding_endpoint,
                200,
                funding_raw.as_bytes(),
                at(0) - chrono::TimeDelta::seconds(1),
                at(1),
            )
            .unwrap();
        assert_eq!(parsed_policy, policy);
        let policy = parsed_policy;
        let reference_endpoint = format!(
            "https://fapi.binance.com/fapi/v1/markPriceKlines?symbol=BTCUSDT&interval=1m&startTime={boundary_ms}&endTime={}&limit=2",
            boundary_ms + 60_000
        );
        let reference_raw = format!(
            "[[{boundary_ms},\"100\",\"101\",\"99\",\"100\",\"0\",{},\"0\",60,\"0\",\"0\",\"0\"],[{},\"100\",\"101\",\"99\",\"100\",\"0\",{},\"0\",60,\"0\",\"0\",\"0\"]]",
            boundary_ms + 59_999,
            boundary_ms + 60_000,
            boundary_ms + 119_999
        );
        let reference = crate::observed_funding::ObservedFundingReferenceReceipt::from_binance_mark_price_klines_response(
            "BTCUSDT", at(0), reference_endpoint, 200, reference_raw.as_bytes(), at(0), at(1),
        ).unwrap();
        source_receipt = source_receipt
            .with_reference_responses(&policy, vec![reference])
            .unwrap();
        let policy_bytes = serde_json::to_vec(&policy).unwrap();
        let mut selected = captured.funding_settlements.clone().unwrap();
        selected.source_id = Some(policy.source_id.clone());
        selected.source_sha256 = Some(format!("{:x}", sha2::Sha256::digest(policy_bytes)));
        selected.source_receipt = Some(source_receipt);
        captured.funding_settlements = Some(selected.clone());
        let reconstructed = selected
            .source_receipt
            .as_ref()
            .unwrap()
            .reconstruct_policy();
        assert_eq!(reconstructed.unwrap(), policy);
        assert_eq!(
            selected.source_id.as_deref(),
            Some(policy.source_id.as_str())
        );
        assert_eq!(
            selected.source_sha256.as_deref(),
            Some(
                selected
                    .source_receipt
                    .as_ref()
                    .unwrap()
                    .policy_sha256
                    .as_str()
            )
        );
        let unscoped = selected.validate_for_scope(item.cursor.observed_at, None);
        assert!(
            unscoped.is_ok(),
            "unscoped funding validation: {unscoped:?}"
        );
        let validation = selected.validate_for_scope(item.cursor.observed_at, Some(&scope()));
        assert!(
            validation.is_ok(),
            "selected funding validation: {validation:?}"
        );
        captured.qualify_funding_settlements(&selected).unwrap();
        captured.qualify_funding_policy(&policy, &selected).unwrap();
        captured
            .qualify_funding_policy_with_references(&policy, &selected)
            .unwrap();
        let mut changed_selection = selected.clone();
        changed_selection.settlements[0].movement.balance_delta = dec!(-0.03);
        assert!(
            captured
                .qualify_funding_settlements(&changed_selection)
                .is_err()
        );
        let mut wrong_scope = selected.clone();
        wrong_scope.settlements[0].movement.symbol = "ETHUSDT".into();
        assert!(captured.qualify_funding_settlements(&wrong_scope).is_err());
        let bytes = captured.encode_durable().unwrap();
        assert_eq!(
            CapturedObservations::decode_durable(&bytes, cursor(10, 0), item.cursor).unwrap(),
            captured
        );
        let mut future = captured.clone();
        future.funding_settlements.as_mut().unwrap().settlements[0].observed_at = at(2);
        assert!(future.encode_durable().is_err());
        let mut unaligned = captured;
        unaligned.funding_settlements.as_mut().unwrap().settlements[0].boundary = at(1);
        assert!(unaligned.encode_durable().is_err());
    }

    #[test]
    fn durable_capture_round_trip_refuses_noncanonical_and_wrong_cursor() {
        let mut capture =
            ObservationCapture::new(cursor(10, 0), ObservationClock::SourceAvailability, scope());
        let item = trade(11, 1, 1);
        capture.record(item.cursor, &item.event).unwrap();
        let mut captured = capture.finish(item.cursor).unwrap();
        captured.market_monitor_unqualified = true;
        let bytes = captured.encode_durable().unwrap();
        assert_eq!(
            CapturedObservations::decode_durable(&bytes, cursor(10, 0), item.cursor).unwrap(),
            captured
        );
        assert!(CapturedObservations::decode_durable(&bytes, cursor(9, 0), item.cursor).is_err());
        let mut noncanonical = bytes;
        noncanonical.push(b' ');
        assert!(
            CapturedObservations::decode_durable(&noncanonical, cursor(10, 0), item.cursor)
                .is_err()
        );
        captured.margin_ticks = None;
        captured.registered_risk = Some(apexes_risk::RegisteredRiskSnapshot {
            version: 2,
            pre_trade: vec![],
            in_trade: vec![],
            position_monitor_count: 0,
            position: None,
            market_condition_monitor_count: 0,
            market_condition: None,
            aliases: None,
        });
        assert!(captured.encode_durable().is_err());
    }

    #[test]
    fn timing_export_preserves_consumer_clock_and_requires_independent_receipt() {
        let scope = scope();
        let records = vec![trade(11, 1, 3), trade(12, 2, 3)];
        let receipt = ObservationReceipt::build(
            cursor(10, 0),
            records[1].cursor,
            ObservationClock::ConsumerUtc,
            &scope,
            &records,
        )
        .unwrap();
        let export =
            ObservationTimingExport::from_selected_records(&receipt, &scope, &records).unwrap();
        assert_eq!(export.records, records);
        assert!(
            ObservationTimingExport::from_selected_records(&receipt, &scope, &records[..1])
                .is_err()
        );
        assert!(
            ObservationTimingExport::from_selected_records(
                &receipt,
                &[(Venue::Binance, "ETHUSDT".into())],
                &records
            )
            .is_err()
        );
        let mut reversed = records.clone();
        reversed.reverse();
        assert!(
            ObservationTimingExport::from_selected_records(&receipt, &scope, &reversed).is_err()
        );
        let bytes = export.encode(&scope).unwrap();
        assert_eq!(
            ObservationTimingExport::decode_verified(&bytes, &receipt, &scope).unwrap(),
            export
        );
        let mut changed = export.clone();
        changed.records[0].cursor.observed_at = at(2);
        assert!(changed.encode(&scope).is_err());
        changed.receipt = ObservationReceipt::build(
            cursor(10, 0),
            records[1].cursor,
            ObservationClock::ConsumerUtc,
            &scope,
            &changed.records,
        )
        .unwrap();
        assert!(matches!(
            ObservationTimingExport::decode_verified(
                &changed.encode(&scope).unwrap(),
                &receipt,
                &scope
            ),
            Err(ObservationError::Mismatch)
        ));
        let mut noncanonical = bytes.clone();
        noncanonical.push(b' ');
        assert!(ObservationTimingExport::decode_verified(&noncanonical, &receipt, &scope).is_err());
        assert!(
            ObservationTimingExport::decode_verified(
                &bytes,
                &receipt,
                &[(Venue::Binance, "ETHUSDT".into())]
            )
            .is_err()
        );
    }

    #[test]
    fn capture_uses_actual_records_and_exact_completed_cursor() {
        let mut capture =
            ObservationCapture::new(cursor(10, 0), ObservationClock::ConsumerUtc, scope());
        let first = trade(11, 1, 2);
        let second = trade(12, 2, 3);
        capture.record(first.cursor, &first.event).unwrap();
        capture.record(second.cursor, &second.event).unwrap();
        let captured = capture.finish(second.cursor).unwrap();
        assert_eq!(captured.records, vec![first, second]);
        captured
            .receipt
            .verify(&captured.scope, &captured.records)
            .unwrap();
        assert_eq!(captured.receipt.clock, ObservationClock::ConsumerUtc);
    }

    #[test]
    fn applied_fill_prefixes_track_completed_price_maintenance_not_fill_time() {
        let mut capture =
            ObservationCapture::new(cursor(10, 0), ObservationClock::SourceAvailability, scope());
        let fill = |at_seconds| Fill {
            id: FillId(uuid::Uuid::new_v4()),
            order_id: apexes_core::OrderId(uuid::Uuid::new_v4()),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            side: apexes_core::Side::Buy,
            price: dec!(100),
            quantity: dec!(1),
            fee: dec!(0),
            fee_currency: None,
            filled_at: at(at_seconds),
            leverage: None,
            margin_mode: None,
        };
        let before = fill(3);
        capture
            .record_applied_fills(std::slice::from_ref(&before))
            .unwrap();
        let first = trade(11, 1, 1);
        capture.record(first.cursor, &first.event).unwrap();
        let during = fill(1);
        let supplemental = fill(0);
        capture
            .record_applied_fills(std::slice::from_ref(&during))
            .unwrap();
        capture
            .record_applied_fills(std::slice::from_ref(&supplemental))
            .unwrap();
        let second = trade(12, 2, 2);
        capture.record(second.cursor, &second.event).unwrap();
        let later = fill(1);
        capture
            .record_applied_fills(std::slice::from_ref(&later))
            .unwrap();
        let captured = capture.finish(second.cursor).unwrap();
        assert_eq!(
            captured.fill_observation_prefixes.unwrap(),
            vec![
                FillObservationPrefix {
                    fill_id: before.id,
                    observations: 0
                },
                FillObservationPrefix {
                    fill_id: during.id,
                    observations: 1
                },
                FillObservationPrefix {
                    fill_id: supplemental.id,
                    observations: 1
                },
                FillObservationPrefix {
                    fill_id: later.id,
                    observations: 2
                },
            ]
        );
    }

    #[test]
    fn capture_refuses_capacity_and_invalid_completion() {
        let mut capture =
            ObservationCapture::new(cursor(10, 0), ObservationClock::SourceAvailability, scope());
        let item = trade(11, 1, 1);
        capture.bytes = MAX_TOTAL_BYTES;
        assert_eq!(
            capture.record(item.cursor, &item.event),
            Err(ObservationError::Capacity)
        );
        assert!(capture.records.is_empty());
        capture.bytes = 0;
        capture.record(item.cursor, &item.event).unwrap();
        assert_eq!(
            capture.finish(cursor(12, 2)).unwrap_err(),
            ObservationError::Cursor
        );
    }

    #[test]
    fn exact_history_detects_payload_scope_and_clock_changes() {
        let records = vec![trade(11, 1, 1), trade(12, 1, 1)];
        let scope = scope();
        let receipt = ObservationReceipt::build(
            cursor(10, 0),
            cursor(12, 1),
            ObservationClock::SourceAvailability,
            &scope,
            &records,
        )
        .unwrap();
        receipt.verify(&scope, &records).unwrap();
        let mut changed = records.clone();
        if let MarketEvent::Trade(t) = &mut changed[0].event {
            t.price = dec!(101);
        }
        assert_eq!(
            receipt.verify(&scope, &changed),
            Err(ObservationError::Mismatch)
        );
        let mut expanded = scope.clone();
        expanded.push((Venue::Binance, "ETHUSDT".into()));
        assert_eq!(
            receipt.verify(&expanded, &records),
            Err(ObservationError::Mismatch)
        );
        let mut wrong = receipt.clone();
        wrong.clock = ObservationClock::ConsumerUtc;
        assert_eq!(
            wrong.verify(&scope, &records),
            Err(ObservationError::Mismatch)
        );
    }

    #[test]
    fn cursor_gaps_reordering_and_wrong_endpoint_refused() {
        let scope = scope();
        for records in [
            vec![trade(11, 1, 1)],
            vec![trade(12, 1, 1), trade(11, 2, 2)],
            vec![trade(11, 1, 1), trade(11, 2, 2)],
            vec![trade(11, 2, 2), trade(12, 1, 1)],
        ] {
            assert_eq!(
                ObservationReceipt::build(
                    cursor(10, 0),
                    cursor(12, 2),
                    ObservationClock::SourceAvailability,
                    &scope,
                    &records
                ),
                Err(ObservationError::Cursor)
            );
        }
    }

    #[test]
    fn consumer_clock_accepts_delayed_arrival_but_not_preavailability_or_old_source() {
        let scope = scope();
        let records = vec![trade(11, 2, 4), trade(12, 1, 5)];
        ObservationReceipt::build(
            cursor(10, 0),
            cursor(12, 5),
            ObservationClock::ConsumerUtc,
            &scope,
            &records,
        )
        .unwrap();
        assert_eq!(
            ObservationReceipt::build(
                cursor(10, 0),
                cursor(12, 5),
                ObservationClock::SourceAvailability,
                &scope,
                &records
            ),
            Err(ObservationError::Time)
        );
        for record in [trade(11, 2, 1), trade(11, 0, 1)] {
            assert_eq!(
                ObservationReceipt::build(
                    cursor(10, 0),
                    record.cursor,
                    ObservationClock::ConsumerUtc,
                    &scope,
                    &[record]
                ),
                Err(ObservationError::Time)
            );
        }
    }

    #[test]
    fn bars_use_close_not_open_and_require_valid_interval() {
        let scope = scope();
        let mut record = CompletedObservation {
            cursor: cursor(11, 60),
            event: MarketEvent::Bar(Bar {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                open: dec!(100),
                high: dec!(102),
                low: dec!(99),
                close: dec!(101),
                volume: dec!(10),
                interval: BarInterval::OneMinute,
                open_time: at(0),
                close_time: at(60),
            }),
        };
        ObservationReceipt::build(
            cursor(10, 0),
            record.cursor,
            ObservationClock::SourceAvailability,
            &scope,
            std::slice::from_ref(&record),
        )
        .unwrap();
        record.cursor.observed_at = at(1);
        assert_eq!(
            ObservationReceipt::build(
                cursor(10, 0),
                record.cursor,
                ObservationClock::ConsumerUtc,
                &scope,
                std::slice::from_ref(&record)
            ),
            Err(ObservationError::Time)
        );
        if let MarketEvent::Bar(b) = &mut record.event {
            b.close_time = b.open_time;
        }
        assert_eq!(
            ObservationReceipt::build(
                cursor(10, 0),
                record.cursor,
                ObservationClock::ConsumerUtc,
                &scope,
                &[record]
            ),
            Err(ObservationError::Scope)
        );
    }

    #[test]
    fn scope_preflight_preserves_existing_shape_limits() {
        let valid = vec![(Venue::Binance, "BTCUSDT".into())];
        assert_eq!(ObservationReceipt::validate_scope(&valid), Ok(()));
        for invalid in [
            vec![],
            vec![valid[0].clone(), valid[0].clone()],
            vec![(Venue::Binance, String::new())],
            vec![(Venue::Binance, "bad\nsymbol".into())],
            vec![(Venue::Binance, "a".repeat(129))],
            (0..129)
                .map(|i| (Venue::Binance, format!("S{i}")))
                .collect(),
        ] {
            assert_eq!(
                ObservationReceipt::validate_scope(&invalid),
                Err(ObservationError::Scope)
            );
        }
        let max = (0..128)
            .map(|i| (Venue::Binance, format!("S{i}")))
            .collect::<Vec<_>>();
        assert_eq!(ObservationReceipt::validate_scope(&max), Ok(()));
    }

    #[test]
    fn bounded_history_and_independently_selected_scope() {
        let scope = scope();
        let records = vec![trade(11, 1, 1); MAX_RECORDS + 1];
        assert_eq!(
            ObservationReceipt::build(
                cursor(10, 0),
                cursor(11, 1),
                ObservationClock::SourceAvailability,
                &scope,
                &records
            ),
            Err(ObservationError::Capacity)
        );
        let record = trade(11, 1, 1);
        let wrong = vec![(Venue::Binance, "ETHUSDT".into())];
        assert_eq!(
            ObservationReceipt::build(
                cursor(10, 0),
                record.cursor,
                ObservationClock::SourceAvailability,
                &wrong,
                std::slice::from_ref(&record)
            ),
            Err(ObservationError::Scope)
        );
        let duplicate = vec![scope[0].clone(), scope[0].clone()];
        assert_eq!(
            ObservationReceipt::build(
                cursor(10, 0),
                record.cursor,
                ObservationClock::SourceAvailability,
                &duplicate,
                &[record]
            ),
            Err(ObservationError::Scope)
        );
    }
}
