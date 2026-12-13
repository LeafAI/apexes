//! Durable, non-executing V7 decision checkpoints. The checkpoint is a
//! locally selected diagnostic, NOT a lease, an OMS journal, or permission
//! to resume an armed session. No OrderIntent is produced by this module.
use crate::{
    futures_demo_equity::V7EquityDiagnostic,
    futures_demo_momentum::{DecisionReport, DecisionStatus, OpeningDiagnostic},
};
use apexes_market_data::futures_demo_history::BAR_MS;
use rust_decimal::{
    Decimal,
    prelude::{FromPrimitive, ToPrimitive},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
};
use uuid::Uuid;

const DAY_MS: i64 = 86_400_000;
const MAX_BYTES: usize = 64 * 1024;
const MAX_SEQUENCE: u64 = 100_000;
const SCHEMA: u32 = 1;

#[derive(Debug, thiserror::Error)]
pub enum CheckpointError {
    #[error("V7 checkpoint scope or selected digest differs")]
    Identity,
    #[error("V7 checkpoint boundary, evidence or state is inconsistent")]
    State,
    #[error("V7 checkpoint continuity or capacity exceeded")]
    Continuity,
    #[error("V7 checkpoint storage unavailable: {0}")]
    Io(#[from] std::io::Error),
    #[error("V7 checkpoint format refused: {0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckpointIdentity {
    owner_sha256: String,
    epoch: i64,
    session_id: Uuid,
    policy_sha256: String,
}

fn digest_ok(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl CheckpointIdentity {
    pub fn new(
        owner_sha256: String,
        epoch: i64,
        session_id: Uuid,
        policy_sha256: String,
    ) -> Result<Self, CheckpointError> {
        if !digest_ok(&owner_sha256)
            || !digest_ok(&policy_sha256)
            || epoch <= 0
            || session_id.is_nil()
        {
            return Err(CheckpointError::Identity);
        }
        Ok(Self {
            owner_sha256,
            epoch,
            session_id,
            policy_sha256,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Advice {
    Hold,
    Skip,
    EntryCandidate,
    ReduceRiskLock,
    ReduceStaleHistory,
    ReduceTrailing,
    ReduceMomentumReversal,
    ReconciliationRequired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EntryReference {
    direction: i8,
    quantity: Decimal,
    close: Decimal,
    atr: Decimal,
    trail: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Checkpoint {
    schema: u32,
    identity: CheckpointIdentity,
    sequence: u64,
    previous_sha256: Option<String>,
    boundary_ms: i64,
    evaluated_at_ms: i64,
    settled_wallet: Decimal,
    signed_position: Decimal,
    committed_fill_count: u64,
    peak_equity: Decimal,
    drawdown: Decimal,
    locked_at: Option<i64>,
    cooldown_until: Option<i64>,
    last_entry_boundary: Option<i64>,
    reference: Option<EntryReference>,
    advice: Advice,
    proposed_direction: Option<i8>,
    proposed_quantity: Option<Decimal>,
    funding_reconciliation_supported: bool,
    #[serde(default)]
    funding_net_usdt: Option<Decimal>,
    #[serde(default)]
    committed_funding_count: i64,
    #[serde(default)]
    oms_prefix: Option<OmsPrefix>,
    live_execution_authorized: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OmsPrefix {
    sha256: String,
    order_count: usize,
    armed: bool,
}

fn prefix_digest(
    e: &apexes_oms::futures_demo_ownership::recovery::RecoveryEvidence,
) -> Result<String, CheckpointError> {
    let orders: Vec<_> = e.orders.iter().map(|o| {
        let fills: Vec<_> = o.fills.iter().map(|f| serde_json::json!({
            "trade_id": f.exchange_trade_id, "fill": f.fill, "realized": f.realized_pnl_usdt
        })).collect();
        serde_json::json!({"order":o.order,"submission":format!("{:?}",o.submission),"fills":fills})
    }).collect();
    let baseline = e.startup_baseline.as_ref().map(|b| {
        serde_json::json!({
            "owner":b.owner_sha256,"epoch":b.epoch,"session":b.session_id,"wallet":b.wallet_usdt,
            "available":b.available_usdt,"observed":b.observed_at_ms
        })
    });
    Ok(hash(&serde_json::to_vec(&serde_json::json!({
        "domain":"apexes-v7-oms-prefix-v1","epoch":e.epoch,"session":e.session_id,
        "baseline":baseline,"orders":orders,"funding":e.v7_funding
    }))?))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RuntimeRecovery {
    pub checkpoint_prefix_verified: bool,
    pub durable_suffix_orders: usize,
    pub durable_suffix_funding: usize,
    pub current_wallet_usdt: Decimal,
    pub current_position: Decimal,
    pub pending_order: bool,
    pub resume_authorized: bool,
}

impl Checkpoint {
    pub fn advice(&self) -> Advice {
        self.advice
    }
    pub fn sequence(&self) -> u64 {
        self.sequence
    }
    pub fn boundary_ms(&self) -> i64 {
        self.boundary_ms
    }
    pub fn locked_at(&self) -> Option<i64> {
        self.locked_at
    }

    /// Exact, no-suffix restart selection. The original armed
    /// epoch and risk state stay intact. A newer boundary or any unknown
    /// evidence must be investigated, not skipped or replayed.
    pub fn verify_reconciled_resume(
        &self,
        evidence: &apexes_oms::futures_demo_ownership::recovery::RecoveryEvidence,
        now: i64,
    ) -> Result<RuntimeRecovery, CheckpointError> {
        let result = self.verify_oms_recovery(evidence)?;
        let boundary = now / BAR_MS * BAR_MS;
        if self.oms_prefix.as_ref().is_none_or(|p| !p.armed)
            || self.signed_position != result.current_position
            || (!self.signed_position.is_zero()
                && (self.advice != Advice::Hold
                    || self.locked_at.is_some()
                    || self.reference.is_none_or(|r| {
                        r.direction != sign(self.signed_position)
                            || self.signed_position.abs() > r.quantity
                    })))
            || evidence
                .orders
                .iter()
                .flat_map(|o| &o.fills)
                .any(|f| f.fill.filled_at.timestamp_millis() >= self.boundary_ms)
            || evidence
                .v7_funding
                .iter()
                .any(|f| f.observed_at_ms >= self.boundary_ms)
            || result.pending_order
            || result.durable_suffix_orders != 0
            || result.durable_suffix_funding != 0
            || result.current_wallet_usdt != self.settled_wallet
            || self.advice == Advice::ReconciliationRequired
            || now < self.evaluated_at_ms
            || !(boundary == self.boundary_ms
                || (self.boundary_ms.checked_add(BAR_MS) == Some(boundary)
                    && now.saturating_sub(boundary) <= 30_000))
        {
            return Err(CheckpointError::Continuity);
        }
        Ok(result)
    }

    pub(crate) fn restored_account(&self) -> (Decimal, Decimal) {
        (self.settled_wallet, self.signed_position)
    }

    pub(crate) fn restored_risk(&self) -> (i64, Decimal, Option<i64>, Option<i64>) {
        (
            self.boundary_ms,
            self.peak_equity,
            self.locked_at,
            self.cooldown_until,
        )
    }

    pub(crate) fn bind_oms(
        &mut self,
        evidence: &apexes_oms::futures_demo_ownership::recovery::RecoveryEvidence,
    ) -> Result<(), CheckpointError> {
        use apexes_oms::futures_demo_ownership::{
            recovery::RecoveryPhase, v7_funding::project_funding,
        };
        if evidence.epoch != self.identity.epoch
            || evidence.session_id != Some(self.identity.session_id)
            || evidence.pending_order.is_some()
            || evidence.signed_quantity != self.signed_position
            || evidence
                .orders
                .iter()
                .map(|o| o.fills.len() as u64)
                .sum::<u64>()
                != self.committed_fill_count
            || evidence.v7_funding.len() as i64 != self.committed_funding_count
            || !self.funding_reconciliation_supported
        {
            return Err(CheckpointError::State);
        }
        let armed = evidence.phase == RecoveryPhase::ExecutionUnresolved;
        if armed {
            let baseline = evidence
                .startup_baseline
                .as_ref()
                .ok_or(CheckpointError::State)?;
            let p = project_funding(evidence).map_err(|_| CheckpointError::State)?;
            if baseline.owner_sha256 != self.identity.owner_sha256
                || p.wallet_usdt != self.settled_wallet
                || Some(p.funding_net_usdt) != self.funding_net_usdt
            {
                return Err(CheckpointError::State);
            }
        } else if evidence.phase != RecoveryPhase::Observing
            || evidence.startup_baseline.is_some()
            || !evidence.orders.is_empty()
            || !evidence.v7_funding.is_empty()
            || !self.signed_position.is_zero()
        {
            return Err(CheckpointError::State);
        }
        self.oms_prefix = Some(OmsPrefix {
            sha256: prefix_digest(evidence)?,
            order_count: evidence.orders.len(),
            armed,
        });
        Ok(())
    }

    /// Only the runtime can turn a freshly persisted, bound decision into
    /// an intent. The ordinary dispatcher still owns all admission.
    pub(crate) fn runtime_intent(
        &self,
        position: Decimal,
    ) -> Result<Option<apexes_strategy::OrderIntent>, CheckpointError> {
        use apexes_core::{AssetClass, MarginMode, OrderType, Side, Venue};
        use apexes_strategy::{OrderIntent, OrderRouting};
        if self.oms_prefix.is_none()
            || !self.funding_reconciliation_supported
            || position != self.signed_position
        {
            return Err(CheckpointError::State);
        }
        let (side, quantity, reduce_only) = match self.advice {
            Advice::Hold | Advice::Skip => return Ok(None),
            Advice::ReconciliationRequired => return Err(CheckpointError::State),
            Advice::EntryCandidate if position.is_zero() => (
                if self.proposed_direction == Some(1) {
                    Side::Buy
                } else {
                    Side::Sell
                },
                self.proposed_quantity.ok_or(CheckpointError::State)?,
                false,
            ),
            Advice::ReduceRiskLock
            | Advice::ReduceStaleHistory
            | Advice::ReduceTrailing
            | Advice::ReduceMomentumReversal
                if !position.is_zero() =>
            {
                (
                    if position > Decimal::ZERO {
                        Side::Sell
                    } else {
                        Side::Buy
                    },
                    position.abs(),
                    true,
                )
            }
            _ => return Err(CheckpointError::State),
        };
        Ok(Some(OrderIntent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Perpetual,
            side,
            order_type: OrderType::Market,
            quantity,
            price: None,
            stop_price: None,
            leverage: Some(Decimal::from(2)),
            margin_mode: Some(MarginMode::Isolated),
            reduce_only,
            routing: OrderRouting::Fixed,
            execution_algo: None,
        }))
    }

    /// Reconcile a selected checkpoint against the exact original OMS
    /// prefix. A suffix remains evidence, never implied permission to
    /// recreate market callbacks, resubmit, or resume an armed lease.
    pub fn verify_oms_recovery(
        &self,
        evidence: &apexes_oms::futures_demo_ownership::recovery::RecoveryEvidence,
    ) -> Result<RuntimeRecovery, CheckpointError> {
        use apexes_oms::futures_demo_ownership::{
            recovery::RecoveryPhase, v7_funding::project_funding,
        };
        let selected = self.oms_prefix.as_ref().ok_or(CheckpointError::State)?;
        if evidence.phase != RecoveryPhase::ExecutionUnresolved
            || evidence.epoch != self.identity.epoch
            || evidence.session_id != Some(self.identity.session_id)
            || evidence.orders.len() < selected.order_count
            || evidence.v7_funding.len() < self.committed_funding_count as usize
        {
            return Err(CheckpointError::Identity);
        }
        let baseline = evidence
            .startup_baseline
            .as_ref()
            .ok_or(CheckpointError::State)?;
        if baseline.owner_sha256 != self.identity.owner_sha256 {
            return Err(CheckpointError::Identity);
        }
        let mut prefix = evidence.clone();
        prefix.orders.truncate(selected.order_count);
        prefix
            .v7_funding
            .truncate(self.committed_funding_count as usize);
        prefix.pending_order = None;
        prefix.signed_quantity = self.signed_position;
        if !selected.armed {
            if baseline.wallet_usdt != self.settled_wallet
                || !prefix.orders.is_empty()
                || !prefix.v7_funding.is_empty()
            {
                return Err(CheckpointError::State);
            }
            prefix.startup_baseline = None;
            prefix.phase = RecoveryPhase::Observing;
        } else {
            let p = project_funding(&prefix).map_err(|_| CheckpointError::State)?;
            if p.wallet_usdt != self.settled_wallet
                || Some(p.funding_net_usdt) != self.funding_net_usdt
            {
                return Err(CheckpointError::State);
            }
        }
        if prefix_digest(&prefix)? != selected.sha256 {
            return Err(CheckpointError::Identity);
        }
        let p = project_funding(evidence).map_err(|_| CheckpointError::State)?;
        Ok(RuntimeRecovery {
            checkpoint_prefix_verified: true,
            durable_suffix_orders: evidence.orders.len() - selected.order_count,
            durable_suffix_funding: evidence.v7_funding.len()
                - self.committed_funding_count as usize,
            current_wallet_usdt: p.wallet_usdt,
            current_position: p.signed_position,
            pending_order: evidence.pending_order.is_some(),
            resume_authorized: false,
        })
    }

    fn validate(&self) -> Result<(), CheckpointError> {
        let id = &self.identity;
        if !digest_ok(&id.owner_sha256)
            || !digest_ok(&id.policy_sha256)
            || id.epoch <= 0
            || id.session_id.is_nil()
            || self.schema != SCHEMA
            || self.sequence == 0
            || self.sequence > MAX_SEQUENCE
            || (self.sequence == 1) != self.previous_sha256.is_none()
            || self
                .previous_sha256
                .as_deref()
                .is_some_and(|d| !digest_ok(d))
            || self.boundary_ms <= 0
            || self.boundary_ms % BAR_MS != 0
            || self.evaluated_at_ms < self.boundary_ms
            || self.evaluated_at_ms.saturating_sub(self.boundary_ms) > 30_000
            || self.settled_wallet < Decimal::ZERO
            || self.drawdown < Decimal::ZERO
            || self
                .locked_at
                .is_some_and(|t| t <= 0 || t > self.boundary_ms || t % BAR_MS != 0)
            || self
                .last_entry_boundary
                .is_some_and(|t| t <= 0 || t > self.boundary_ms || t % DAY_MS != 0)
            || (self.advice == Advice::EntryCandidate) != self.proposed_direction.is_some()
            || self.proposed_direction.is_some() != self.proposed_quantity.is_some()
            || self
                .proposed_direction
                .is_some_and(|v| !matches!(v, -1 | 1))
            || self.proposed_quantity.is_some_and(|q| q <= Decimal::ZERO)
            || self.reference.is_some_and(|r| {
                !matches!(r.direction, -1 | 1)
                    || r.quantity <= Decimal::ZERO
                    || r.close <= Decimal::ZERO
                    || r.atr < Decimal::ZERO
                    || r.trail <= Decimal::ZERO
            })
            || self.live_execution_authorized
            || self.oms_prefix.as_ref().is_some_and(|p| {
                !digest_ok(&p.sha256)
                    || !self.funding_reconciliation_supported
                    || p.order_count > 1000
                    || (!p.armed && p.order_count != 0)
            })
            || self.funding_reconciliation_supported != self.funding_net_usdt.is_some()
            || self.committed_funding_count < 0
            || (!self.funding_reconciliation_supported && self.committed_funding_count != 0)
            || (self.committed_funding_count == 0
                && self.funding_net_usdt.is_some_and(|v| !v.is_zero()))
        {
            return Err(CheckpointError::State);
        }
        if self.advice == Advice::EntryCandidate
            && (!self.signed_position.is_zero()
                || self.locked_at.is_some()
                || self
                    .cooldown_until
                    .is_some_and(|t| self.evaluated_at_ms < t)
                || self.last_entry_boundary != Some(self.boundary_ms)
                || self.reference.is_none_or(|r| {
                    Some(r.direction) != self.proposed_direction
                        || Some(r.quantity) != self.proposed_quantity
                }))
        {
            return Err(CheckpointError::State);
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct SelectedCheckpoint {
    record: Checkpoint,
    sha256: String,
}

impl SelectedCheckpoint {
    pub fn record(&self) -> &Checkpoint {
        &self.record
    }
    pub fn sha256(&self) -> &str {
        &self.sha256
    }
}

fn reference_from_candidate(
    d: &DecisionReport,
    quantity: Decimal,
    close: Decimal,
) -> Option<EntryReference> {
    let m = d.momentum?;
    let atr = Decimal::from_f64(m.atr14).filter(|v| *v >= Decimal::ZERO)?;
    Some(EntryReference {
        direction: d.candidate_direction?,
        quantity,
        close,
        atr,
        trail: close,
    })
}

fn sign(q: Decimal) -> i8 {
    if q > Decimal::ZERO {
        1
    } else if q < Decimal::ZERO {
        -1
    } else {
        0
    }
}

fn nonflat_advice(
    reference: &mut EntryReference,
    d: &DecisionReport,
    e: &V7EquityDiagnostic,
) -> Result<Advice, CheckpointError> {
    if e.risk_locked_at_boundary_ms.is_some() {
        return Ok(Advice::ReduceRiskLock);
    }
    let Some(m) = d.momentum.filter(|m| m.contiguous_bars > 192) else {
        return Ok(Advice::ReduceStaleHistory);
    };
    let close = e.completed_mark_close;
    let direction = reference.direction;
    reference.trail = if direction > 0 {
        reference.trail.max(close)
    } else {
        reference.trail.min(close)
    };
    let threshold = reference
        .close
        .checked_mul(Decimal::new(25, 3))
        .zip(reference.atr.checked_mul(Decimal::from(12)))
        .map(|(a, b)| a.max(b))
        .ok_or(CheckpointError::State)?;
    let adverse = if direction > 0 {
        reference.trail.checked_sub(close)
    } else {
        close.checked_sub(reference.trail)
    }
    .ok_or(CheckpointError::State)?;
    if adverse >= threshold {
        return Ok(Advice::ReduceTrailing);
    }
    if e.boundary_ms % DAY_MS == 0 && m.return_3d.is_some_and(|r| f64::from(direction) * r <= 0.0) {
        return Ok(Advice::ReduceMomentumReversal);
    }
    Ok(Advice::Hold)
}

/// Combine the completed-close account diagnostic and causal public
/// decision, retaining immutable peak/lock/cooldown and a single daily
/// proposal. A proposal does not mean a fill happened. Actual position
/// changes must be reconciled against the committed-fill count and the
/// previously selected proposal; ambiguous inventory yields no advice
/// beyond reconciliation. This API has no execution caller.
pub fn next_checkpoint(
    identity: &CheckpointIdentity,
    previous: Option<&SelectedCheckpoint>,
    opening: &OpeningDiagnostic,
    equity: &V7EquityDiagnostic,
) -> Result<Checkpoint, CheckpointError> {
    use CheckpointError::*;
    let d = &opening.decision;
    let e = equity;
    if d.product != "binance-usdm-demo"
        || e.product != d.product
        || d.symbol.trim().is_empty()
        || e.symbol != d.symbol
        || d.boundary_ms != e.boundary_ms
        || d.history_observed_ms != e.history_observed_ms
        || d.decision_ms > e.evaluated_at_ms
        || e.evaluated_at_ms.saturating_sub(d.decision_ms) > 2_000
        || e.completed_mark_close <= Decimal::ZERO
        || d.live_execution_authorized
        || opening.live_execution_authorized
        || e.live_execution_authorized
        || e.exchange_equity_verified
        || e.funding_reconciliation_supported != e.authenticated_funding_usdt.is_some()
        || e.committed_funding_count < 0
        || e.modeled_peak_equity_usdt
            .checked_sub(e.modeled_close_equity_usdt)
            != Some(e.modeled_drawdown_usdt)
        || e.risk_locked_at_boundary_ms.is_none() && e.modeled_drawdown_usdt >= Decimal::from(10)
        || e.loss_cooldown_active
            != e.loss_cooldown_until_ms
                .is_some_and(|t| e.evaluated_at_ms < t)
    {
        return Err(State);
    }
    if d.momentum.is_some_and(|m| {
        m.boundary_ms != e.boundary_ms || e.completed_mark_close.to_f64() != Some(m.reference_close)
    }) {
        return Err(State);
    }
    let (sequence, parent, mut last_entry_boundary, mut reference) = if let Some(p) = previous {
        let old = &p.record;
        old.validate()?;
        if &old.identity != identity {
            return Err(Identity);
        }
        if old.boundary_ms.checked_add(BAR_MS) != Some(e.boundary_ms)
            || old.evaluated_at_ms >= e.evaluated_at_ms
            || e.committed_fill_count < old.committed_fill_count
            || e.funding_reconciliation_supported != old.funding_reconciliation_supported
            || e.committed_funding_count < old.committed_funding_count
            || (e.committed_funding_count == old.committed_funding_count
                && e.authenticated_funding_usdt != old.funding_net_usdt)
            || e.modeled_peak_equity_usdt < old.peak_equity
            || old.locked_at.is_some() && old.locked_at != e.risk_locked_at_boundary_ms
            || old
                .cooldown_until
                .is_some_and(|t| e.loss_cooldown_until_ms.is_none_or(|n| n < t))
        {
            return Err(Continuity);
        }
        (
            old.sequence.checked_add(1).ok_or(Continuity)?,
            Some(p.sha256.clone()),
            old.last_entry_boundary,
            old.reference,
        )
    } else {
        if !e.signed_position.is_zero() || e.committed_fill_count != 0 {
            return Err(State);
        }
        (1, None, None, None)
    };

    let mut proposed_direction = None;
    let mut proposed_quantity = None;
    let advice = if !e.signed_position.is_zero() {
        let old = previous.ok_or(State)?.record();
        let previous_pos = old.signed_position;
        let quantity_changed = previous_pos != e.signed_position;
        let count_changed = old.committed_fill_count != e.committed_fill_count;
        let consistent = old.advice != Advice::ReconciliationRequired
            && reference.is_some_and(|r| {
                let new_sign = sign(e.signed_position);
                r.direction == new_sign
                    && if previous_pos.is_zero() {
                        old.advice == Advice::EntryCandidate
                            && count_changed
                            && e.signed_position.abs() <= r.quantity
                    } else {
                        sign(previous_pos) == new_sign
                            && e.signed_position.abs() <= previous_pos.abs()
                            && quantity_changed == count_changed
                    }
            });
        let reducing = matches!(
            old.advice,
            Advice::ReduceRiskLock
                | Advice::ReduceStaleHistory
                | Advice::ReduceTrailing
                | Advice::ReduceMomentumReversal
        );
        if !consistent || (reducing && !quantity_changed) {
            Advice::ReconciliationRequired
        } else if reducing {
            old.advice
        } else {
            nonflat_advice(reference.as_mut().ok_or(State)?, d, e)?
        }
    } else {
        reference = None;
        if let Some(old) = previous.map(SelectedCheckpoint::record)
            && old.signed_position.is_zero()
            && old.committed_fill_count != e.committed_fill_count
        {
            // A complete unseen round trip is not representable by this
            // diagnostic boundary. No implicit reopening.
            return Err(State);
        }
        if e.risk_locked_at_boundary_ms.is_some()
            || e.loss_cooldown_active
            || d.status != DecisionStatus::DirectionalCandidate
            || last_entry_boundary == Some(e.boundary_ms)
        {
            Advice::Skip
        } else if let Some(sizing) = &opening.sizing {
            if sizing.live_execution_authorized
                || opening.refusal.is_some()
                || sizing.evaluated_at_ms > e.evaluated_at_ms
                || e.evaluated_at_ms.saturating_sub(sizing.evaluated_at_ms) > 2_000
                || e.boundary_ms % DAY_MS != 0
                || sizing.sizing.quantity <= Decimal::ZERO
            {
                return Err(State);
            }
            let r = reference_from_candidate(d, sizing.sizing.quantity, e.completed_mark_close)
                .ok_or(State)?;
            proposed_direction = Some(r.direction);
            proposed_quantity = Some(r.quantity);
            last_entry_boundary = Some(e.boundary_ms);
            reference = Some(r);
            Advice::EntryCandidate
        } else {
            Advice::Skip
        }
    };
    let record = Checkpoint {
        schema: SCHEMA,
        identity: identity.clone(),
        sequence,
        previous_sha256: parent,
        boundary_ms: e.boundary_ms,
        evaluated_at_ms: e.evaluated_at_ms,
        settled_wallet: e.settled_wallet_usdt,
        signed_position: e.signed_position,
        committed_fill_count: e.committed_fill_count,
        peak_equity: e.modeled_peak_equity_usdt,
        drawdown: e.modeled_drawdown_usdt,
        locked_at: e.risk_locked_at_boundary_ms,
        cooldown_until: e.loss_cooldown_until_ms,
        last_entry_boundary,
        reference,
        advice,
        proposed_direction,
        proposed_quantity,
        funding_reconciliation_supported: e.funding_reconciliation_supported,
        funding_net_usdt: e.authenticated_funding_usdt,
        committed_funding_count: e.committed_funding_count,
        oms_prefix: None,
        live_execution_authorized: false,
    };
    record.validate()?;
    Ok(record)
}

fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn private_directory(dir: &Path) -> Result<(), CheckpointError> {
    let m = fs::symlink_metadata(dir)?;
    if !m.is_dir() {
        return Err(CheckpointError::Identity);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if m.permissions().mode() & 0o077 != 0 {
            return Err(CheckpointError::Identity);
        }
    }
    #[cfg(not(unix))]
    return Err(CheckpointError::Identity);
    #[cfg(unix)]
    Ok(())
}

fn record_path(dir: &Path, sequence: u64) -> PathBuf {
    dir.join(format!("v7-{sequence:06}.json"))
}

/// Append exactly one fsynced record to a private, explicitly selected
/// directory. No overwrites; interrupted publication is a refusal, not a
/// request to truncate or repair a journal. A caller must retain the
/// returned digest independently before selecting this checkpoint again.
pub fn persist(dir: &Path, record: Checkpoint) -> Result<SelectedCheckpoint, CheckpointError> {
    private_directory(dir)?;
    record.validate()?;
    if record_path(dir, record.sequence).try_exists()? {
        return Err(CheckpointError::Continuity);
    }
    if record.sequence > 1 {
        let previous = load(
            dir,
            record.sequence - 1,
            record
                .previous_sha256
                .as_deref()
                .ok_or(CheckpointError::Identity)?,
            &record.identity,
        )?;
        if previous.record.boundary_ms.checked_add(BAR_MS) != Some(record.boundary_ms) {
            return Err(CheckpointError::Continuity);
        }
    }
    let bytes = serde_json::to_vec(&record)?;
    if bytes.len() > MAX_BYTES {
        return Err(CheckpointError::State);
    }
    let temp = dir.join(format!(".v7-{}.tmp", Uuid::new_v4()));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&temp)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    // Hard-link publication is atomic and never replaces the target.
    // If sync fails, leave the artifact for inspection and do not retry.
    fs::hard_link(&temp, record_path(dir, record.sequence))?;
    fs::remove_file(temp)?;
    File::open(dir)?.sync_all()?;
    Ok(SelectedCheckpoint {
        record,
        sha256: hash(&bytes),
    })
}

/// Read-only recovery selection: verify exact bytes and identity. This
/// never changes the OMS owner, restores callbacks, or authorizes a restart.
pub fn load(
    dir: &Path,
    sequence: u64,
    expected_sha256: &str,
    identity: &CheckpointIdentity,
) -> Result<SelectedCheckpoint, CheckpointError> {
    private_directory(dir)?;
    if sequence == 0 || sequence > MAX_SEQUENCE || !digest_ok(expected_sha256) {
        return Err(CheckpointError::Identity);
    }
    let path = record_path(dir, sequence);
    let meta = fs::symlink_metadata(&path)?;
    if !meta.is_file() || meta.len() == 0 || meta.len() > MAX_BYTES as u64 {
        return Err(CheckpointError::Identity);
    }
    let mut bytes = Vec::new();
    File::open(path)?
        .take((MAX_BYTES + 1) as u64)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 != meta.len() || hash(&bytes) != expected_sha256 {
        return Err(CheckpointError::Identity);
    }
    let record: Checkpoint = serde_json::from_slice(&bytes)?;
    record.validate()?;
    if record.sequence != sequence || &record.identity != identity {
        return Err(CheckpointError::Identity);
    }
    Ok(SelectedCheckpoint {
        record,
        sha256: expected_sha256.into(),
    })
}

/// Restart may not select a stale prefix or ignore an interrupted
/// publication. The supplied digest remains an independent pin.
pub fn load_latest(
    dir: &Path,
    sequence: u64,
    expected_sha256: &str,
    identity: &CheckpointIdentity,
) -> Result<SelectedCheckpoint, CheckpointError> {
    let head = load(dir, sequence, expected_sha256, identity)?;
    verify_chain(dir, load(dir, sequence, expected_sha256, identity)?)?;
    let mut count = 0u64;
    for item in fs::read_dir(dir)? {
        let item = item?;
        let name = item.file_name();
        let name = name.to_str().ok_or(CheckpointError::Identity)?;
        let n = name
            .strip_prefix("v7-")
            .and_then(|v| v.strip_suffix(".json"))
            .and_then(|v| v.parse::<u64>().ok())
            .ok_or(CheckpointError::Continuity)?;
        if n == 0
            || n > sequence
            || item.path() != record_path(dir, n)
            || !item.file_type()?.is_file()
        {
            return Err(CheckpointError::Continuity);
        }
        count += 1;
    }
    if count != sequence {
        return Err(CheckpointError::Continuity);
    }
    Ok(head)
}

/// Verify the full selected chain, not just a mutable head pointer. This
/// is local tamper evidence subject to the independently retained digest.
pub fn verify_chain(dir: &Path, mut head: SelectedCheckpoint) -> Result<(), CheckpointError> {
    while head.record.sequence > 1 {
        let previous = load(
            dir,
            head.record.sequence - 1,
            head.record
                .previous_sha256
                .as_deref()
                .ok_or(CheckpointError::Identity)?,
            &head.record.identity,
        )?;
        if previous.record.boundary_ms.checked_add(BAR_MS) != Some(head.record.boundary_ms)
            || previous.record.evaluated_at_ms >= head.record.evaluated_at_ms
            || previous.record.committed_fill_count > head.record.committed_fill_count
            || previous.record.funding_reconciliation_supported
                != head.record.funding_reconciliation_supported
            || previous.record.committed_funding_count > head.record.committed_funding_count
            || (previous.record.committed_funding_count == head.record.committed_funding_count
                && previous.record.funding_net_usdt != head.record.funding_net_usdt)
            || previous.record.oms_prefix.is_some() != head.record.oms_prefix.is_some()
            || previous
                .record
                .oms_prefix
                .as_ref()
                .zip(head.record.oms_prefix.as_ref())
                .is_some_and(|(a, b)| a.order_count > b.order_count || (a.armed && !b.armed))
            || previous.record.peak_equity > head.record.peak_equity
            || previous.record.locked_at.is_some()
                && previous.record.locked_at != head.record.locked_at
            || previous
                .record
                .cooldown_until
                .is_some_and(|t| head.record.cooldown_until.is_none_or(|n| n < t))
        {
            return Err(CheckpointError::Continuity);
        }
        head = previous;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::futures_demo_momentum::{PricePoint, PublicPriceFrame};
    use apexes_gateway_binance::{
        futures_demo_account::dispatch::DemoV7OpeningPreview, futures_demo_rules::DemoMarketSizing,
    };
    use apexes_strategy::demo_momentum::MarkMomentum;
    use rust_decimal_macros::dec;

    const B: i64 = 1_800_000_000_000 / DAY_MS * DAY_MS;

    fn identity() -> CheckpointIdentity {
        CheckpointIdentity::new("a".repeat(64), 1, Uuid::new_v4(), "b".repeat(64)).unwrap()
    }
    fn opening(boundary: i64, candidate: bool) -> OpeningDiagnostic {
        let point = |price| PricePoint {
            price,
            event_ms: boundary + 4000,
            observed_ms: boundary + 4500,
        };
        let d = DecisionReport {
            product: "binance-usdm-demo",
            symbol: "BTCUSDT".to_string(),
            boundary_ms: boundary,
            history_observed_ms: boundary + 3000,
            decision_ms: boundary + 5000,
            missing_bars: 0,
            momentum: Some(MarkMomentum {
                boundary_ms: boundary,
                contiguous_bars: 2784,
                reference_close: 50000.0,
                atr14: 100.0,
                ema192: 49000.0,
                return_3d: Some(0.01),
                return_7d: Some(0.02),
                return_28d: Some(0.03),
            }),
            funding: None,
            prices: PublicPriceFrame {
                trade: point(dec!(50000)),
                mark: point(dec!(50000)),
                bid: point(dec!(49999)),
                ask: point(dec!(50001)),
                decision_ms: boundary + 5000,
            },
            status: if candidate {
                DecisionStatus::DirectionalCandidate
            } else {
                DecisionStatus::OutsideDailyWindow
            },
            candidate_direction: candidate.then_some(1),
            live_execution_authorized: false,
        };
        OpeningDiagnostic {
            decision: d,
            sizing: candidate.then_some(DemoV7OpeningPreview {
                sizing: DemoMarketSizing {
                    quantity: dec!(0.0013),
                    reference_notional: dec!(65),
                    mark_notional: dec!(65),
                    minimum_observed_notional: dec!(64.99),
                    conservative_notional: dec!(84.51),
                },
                effective_cap_usdt: dec!(120),
                margin_estimate_usdt: dec!(42.255),
                fee_reserve_usdt: dec!(0.8451),
                required_usdt: dec!(43.1001),
                minimum_remaining_usdt: dec!(100),
                available_after_estimate_usdt: dec!(156.8999),
                account_requested_at_ms: boundary + 2000,
                account_received_at_ms: boundary + 5000,
                evaluated_at_ms: boundary + 5100,
                live_execution_authorized: false,
            }),
            refusal: None,
            live_execution_authorized: false,
        }
    }
    fn equity(boundary: i64, pos: Decimal, fills: u64) -> V7EquityDiagnostic {
        V7EquityDiagnostic {
            product: "binance-usdm-demo",
            symbol: "BTCUSDT".to_string(),
            boundary_ms: boundary,
            evaluated_at_ms: boundary + 5200,
            history_observed_ms: boundary + 3000,
            account_received_ms: boundary + 5000,
            startup_wallet_usdt: dec!(200),
            settled_wallet_usdt: dec!(200),
            cumulative_realized_pnl_usdt: Decimal::ZERO,
            cumulative_fees_usdt: Decimal::ZERO,
            cumulative_fill_net_usdt: Decimal::ZERO,
            signed_position: pos,
            local_average_entry: (!pos.is_zero()).then_some(dec!(50000)),
            completed_mark_close: dec!(50000),
            modeled_unrealized_pnl_usdt: Decimal::ZERO,
            modeled_close_equity_usdt: dec!(200),
            modeled_peak_equity_usdt: dec!(200),
            modeled_drawdown_usdt: Decimal::ZERO,
            risk_locked_at_boundary_ms: None,
            last_closed_episode_net_usdt: None,
            loss_cooldown_until_ms: None,
            loss_cooldown_active: false,
            committed_fill_count: fills,
            committed_funding_count: 0,
            authenticated_funding_usdt: None,
            funding_reconciliation_supported: false,
            exchange_equity_verified: false,
            live_execution_authorized: false,
        }
    }

    fn selected(record: Checkpoint) -> SelectedCheckpoint {
        let bytes = serde_json::to_vec(&record).unwrap();
        SelectedCheckpoint {
            record,
            sha256: hash(&bytes),
        }
    }

    #[test]
    fn runtime_intent_requires_owned_oms_prefix_and_recovery_rejects_wrong_owner() {
        use apexes_oms::futures_demo_ownership::{
            baseline::StartupBaseline,
            recovery::{RecoveryEvidence, RecoveryPhase},
        };
        let id = identity();
        let mut e = equity(B, Decimal::ZERO, 0);
        e.funding_reconciliation_supported = true;
        e.authenticated_funding_usdt = Some(Decimal::ZERO);
        let mut record = next_checkpoint(&id, None, &opening(B, true), &e).unwrap();
        assert!(record.runtime_intent(Decimal::ZERO).is_err());
        let mut evidence = RecoveryEvidence {
            phase: RecoveryPhase::Observing,
            startup_baseline: None,
            epoch: id.epoch,
            session_id: Some(id.session_id),
            orders: vec![],
            signed_quantity: Decimal::ZERO,
            realized_pnl_usdt: Decimal::ZERO,
            fees_usdt: Decimal::ZERO,
            v7_funding: vec![],
            pending_order: None,
        };
        record.bind_oms(&evidence).unwrap();
        let intent = record.runtime_intent(Decimal::ZERO).unwrap().unwrap();
        assert_eq!(intent.quantity, dec!(0.0013));
        assert!(!intent.reduce_only);
        assert!(record.runtime_intent(dec!(0.001)).is_err());
        evidence.phase = RecoveryPhase::ExecutionUnresolved;
        evidence.startup_baseline = Some(StartupBaseline {
            owner_sha256: id.owner_sha256.clone(),
            epoch: id.epoch,
            session_id: id.session_id,
            wallet_usdt: dec!(200),
            available_usdt: dec!(200),
            observed_at_ms: B - 10000,
        });
        let recovered = record.verify_oms_recovery(&evidence).unwrap();
        assert!(recovered.checkpoint_prefix_verified);
        assert!(!recovered.resume_authorized);
        evidence.startup_baseline.as_mut().unwrap().wallet_usdt = dec!(201);
        assert!(record.verify_oms_recovery(&evidence).is_err());
    }

    #[test]
    fn nonflat_resume_requires_exact_hold_prefix_and_retains_entry_reference() {
        use apexes_core::{
            AssetClass, Fill, FillId, MarginMode, Order, OrderId, OrderStatus, OrderType, Side,
            Venue,
        };
        use apexes_oms::{
            SubmissionState,
            futures_demo_ownership::{
                baseline::StartupBaseline,
                recovery::{RecoveryEvidence, RecoveryPhase},
            },
            store::futures_demo_order_evidence::{
                FuturesDemoDurableFill, FuturesDemoOrderEvidence,
            },
        };
        let id = identity();
        for side in [Side::Buy, Side::Sell] {
            let direction = if side == Side::Buy { 1 } else { -1 };
            let pos = dec!(0.0013) * Decimal::from(direction);
            let mut entry = opening(B, true);
            entry.decision.candidate_direction = Some(direction);
            let mut e = equity(B, Decimal::ZERO, 0);
            e.funding_reconciliation_supported = true;
            e.authenticated_funding_usdt = Some(Decimal::ZERO);
            let mut first = next_checkpoint(&id, None, &entry, &e).unwrap();
            let mut durable = RecoveryEvidence {
                phase: RecoveryPhase::Observing,
                startup_baseline: None,
                epoch: id.epoch,
                session_id: Some(id.session_id),
                orders: vec![],
                signed_quantity: Decimal::ZERO,
                realized_pnl_usdt: Decimal::ZERO,
                fees_usdt: Decimal::ZERO,
                v7_funding: vec![],
                pending_order: None,
            };
            first.bind_oms(&durable).unwrap();
            let first = selected(first);
            let when = chrono::DateTime::from_timestamp_millis(B + 10_000).unwrap();
            let order = Order {
                id: OrderId(Uuid::new_v4()),
                exchange_order_id: Some("41".into()),
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                asset_class: AssetClass::Perpetual,
                side,
                order_type: OrderType::Market,
                quantity: pos.abs(),
                price: None,
                stop_price: None,
                leverage: Some(dec!(2)),
                margin_mode: Some(MarginMode::Isolated),
                filled_quantity: pos.abs(),
                status: OrderStatus::Filled,
                created_at: when,
                updated_at: when,
                reduce_only: false,
            };
            let fill = Fill {
                id: FillId(Uuid::new_v4()),
                order_id: order.id,
                symbol: order.symbol.clone(),
                venue: order.venue,
                side,
                price: dec!(50000),
                quantity: pos.abs(),
                fee: dec!(0.1),
                fee_currency: Some("USDT".into()),
                filled_at: when,
                leverage: order.leverage,
                margin_mode: order.margin_mode,
            };
            durable.phase = RecoveryPhase::ExecutionUnresolved;
            durable.startup_baseline = Some(StartupBaseline {
                owner_sha256: id.owner_sha256.clone(),
                epoch: id.epoch,
                session_id: id.session_id,
                wallet_usdt: dec!(200),
                available_usdt: dec!(200),
                observed_at_ms: B + 6000,
            });
            durable.orders.push(FuturesDemoOrderEvidence {
                order,
                submission: SubmissionState::Accepted,
                fills: vec![FuturesDemoDurableFill {
                    exchange_trade_id: 1,
                    fill,
                    realized_pnl_usdt: Some(Decimal::ZERO),
                }],
            });
            durable.signed_quantity = pos;
            durable.fees_usdt = dec!(0.1);
            let b = B + BAR_MS;
            let mut e = equity(b, pos, 1);
            e.funding_reconciliation_supported = true;
            e.authenticated_funding_usdt = Some(Decimal::ZERO);
            e.settled_wallet_usdt = dec!(199.9);
            e.modeled_close_equity_usdt = dec!(199.9);
            e.modeled_drawdown_usdt = dec!(0.1);
            let mut hold = next_checkpoint(&id, Some(&first), &opening(b, false), &e).unwrap();
            assert_eq!(hold.advice(), Advice::Hold);
            hold.bind_oms(&durable).unwrap();
            let checked = hold.verify_reconciled_resume(&durable, b + 6000).unwrap();
            assert_eq!(checked.current_position, pos);
            assert!(hold.runtime_intent(pos).unwrap().is_none());
            assert!(
                hold.verify_reconciled_resume(&durable, b + BAR_MS + 30_001)
                    .is_err()
            );
            for bad in [Advice::ReduceTrailing, Advice::ReconciliationRequired] {
                let mut trial = hold.clone();
                trial.advice = bad;
                assert!(trial.verify_reconciled_resume(&durable, b + 6000).is_err());
            }
            let mut wrong = hold.clone();
            wrong.reference.as_mut().unwrap().direction = -direction;
            assert!(wrong.verify_reconciled_resume(&durable, b + 6000).is_err());
            let mut ledger = crate::futures_demo_equity::SettledLedger::new(dec!(200));
            ledger.enable_funding().unwrap();
            ledger
                .apply_fill(crate::futures_demo_equity::SettledFillDelta {
                    previous_quantity: Decimal::ZERO,
                    next_quantity: pos,
                    previous_wallet: dec!(200),
                    next_wallet: dec!(199.9),
                    realized: Decimal::ZERO,
                    fee: dec!(0.1),
                    time_ms: B + 10_000,
                })
                .unwrap();
            assert!(crate::futures_demo_equity::V7EquityTracker::restore(&hold, ledger).is_ok());
            let mut wrong = durable.clone();
            wrong.pending_order = Some(wrong.orders[0].order.id);
            assert!(hold.verify_reconciled_resume(&wrong, b + 6000).is_err());
        }
    }

    #[cfg(unix)]
    #[test]
    fn restart_requires_latest_armed_flat_prefix_and_no_missed_boundary() {
        use apexes_oms::futures_demo_ownership::{
            baseline::StartupBaseline,
            recovery::{RecoveryEvidence, RecoveryPhase},
        };
        use std::os::unix::fs::PermissionsExt;
        let id = identity();
        let mut e = equity(B, Decimal::ZERO, 0);
        e.funding_reconciliation_supported = true;
        e.authenticated_funding_usdt = Some(Decimal::ZERO);
        e.modeled_peak_equity_usdt = dec!(210);
        e.modeled_drawdown_usdt = dec!(10);
        e.risk_locked_at_boundary_ms = Some(B);
        let mut evidence = RecoveryEvidence {
            phase: RecoveryPhase::ExecutionUnresolved,
            startup_baseline: Some(StartupBaseline {
                owner_sha256: id.owner_sha256.clone(),
                epoch: id.epoch,
                session_id: id.session_id,
                wallet_usdt: dec!(200),
                available_usdt: dec!(200),
                observed_at_ms: B - 20_000,
            }),
            epoch: id.epoch,
            session_id: Some(id.session_id),
            orders: vec![],
            signed_quantity: Decimal::ZERO,
            realized_pnl_usdt: Decimal::ZERO,
            fees_usdt: Decimal::ZERO,
            v7_funding: vec![],
            pending_order: None,
        };
        let mut first = next_checkpoint(&id, None, &opening(B, true), &e).unwrap();
        first.bind_oms(&evidence).unwrap();
        assert_eq!(first.advice(), Advice::Skip);
        assert!(first.verify_reconciled_resume(&evidence, B + 6000).is_ok());
        assert!(
            first
                .verify_reconciled_resume(&evidence, B + BAR_MS + 20_000)
                .is_ok()
        );
        assert!(
            first
                .verify_reconciled_resume(&evidence, B + BAR_MS + 30_001)
                .is_err()
        );
        assert!(
            first
                .verify_reconciled_resume(&evidence, B + 2 * BAR_MS)
                .is_err()
        );
        evidence.pending_order = Some(apexes_core::OrderId(Uuid::new_v4()));
        assert!(first.verify_reconciled_resume(&evidence, B + 6000).is_err());
        evidence.pending_order = None;
        evidence.startup_baseline.as_mut().unwrap().wallet_usdt = dec!(201);
        assert!(first.verify_reconciled_resume(&evidence, B + 6000).is_err());
        evidence.startup_baseline.as_mut().unwrap().wallet_usdt = dec!(200);
        let dir = tempfile::tempdir().unwrap();
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let first = persist(dir.path(), first).unwrap();
        assert!(load_latest(dir.path(), 1, first.sha256(), &id).is_ok());
        let b = B + BAR_MS;
        e.boundary_ms = b;
        e.evaluated_at_ms = b + 5200;
        e.history_observed_ms = b + 3000;
        e.account_received_ms = b + 5000;
        let mut second = next_checkpoint(&id, Some(&first), &opening(b, false), &e).unwrap();
        second.bind_oms(&evidence).unwrap();
        let second = persist(dir.path(), second).unwrap();
        assert!(load_latest(dir.path(), 1, first.sha256(), &id).is_err());
        let latest = load_latest(dir.path(), 2, second.sha256(), &id).unwrap();
        assert_eq!(
            latest.record().restored_risk(),
            (b, dec!(210), Some(B), None)
        );
        let mut ledger = crate::futures_demo_equity::SettledLedger::new(dec!(200));
        ledger.enable_funding().unwrap();
        assert!(
            crate::futures_demo_equity::V7EquityTracker::restore(latest.record(), ledger).is_ok()
        );
        fs::write(dir.path().join(".interrupted.tmp"), b"partial").unwrap();
        assert!(load_latest(dir.path(), 2, second.sha256(), &id).is_err());
    }

    #[test]
    fn candidate_never_creates_position_and_next_boundary_requires_confirmed_fills() {
        let id = identity();
        let first = selected(
            next_checkpoint(&id, None, &opening(B, true), &equity(B, Decimal::ZERO, 0)).unwrap(),
        );
        assert_eq!(first.record.advice, Advice::EntryCandidate);
        assert_eq!(first.record.signed_position, Decimal::ZERO);
        let b = B + BAR_MS;
        let next = next_checkpoint(
            &id,
            Some(&first),
            &opening(b, false),
            &equity(b, dec!(0.001), 1),
        )
        .unwrap();
        assert_eq!(next.advice, Advice::Hold);
        let bad = next_checkpoint(
            &id,
            Some(&first),
            &opening(b, false),
            &equity(b, dec!(0.002), 1),
        )
        .unwrap();
        assert_eq!(bad.advice, Advice::ReconciliationRequired);
        let bad = selected(bad);
        let c = b + BAR_MS;
        assert_eq!(
            next_checkpoint(
                &id,
                Some(&bad),
                &opening(c, false),
                &equity(c, dec!(0.001), 2)
            )
            .unwrap()
            .advice,
            Advice::ReconciliationRequired
        );
        assert!(
            next_checkpoint(
                &id,
                Some(&first),
                &opening(B, true),
                &equity(B, Decimal::ZERO, 0)
            )
            .is_err()
        );
    }

    #[test]
    fn all_reduction_reasons_and_sticky_lock_survive_next_checkpoint() {
        let id = identity();
        let first = selected(
            next_checkpoint(&id, None, &opening(B, true), &equity(B, Decimal::ZERO, 0)).unwrap(),
        );
        let b = B + BAR_MS;
        let mut e = equity(b, dec!(0.001), 1);
        let mut d = opening(b, false);
        e.modeled_close_equity_usdt = dec!(190);
        e.modeled_drawdown_usdt = dec!(10);
        e.risk_locked_at_boundary_ms = Some(b);
        let locked = selected(next_checkpoint(&id, Some(&first), &d, &e).unwrap());
        assert_eq!(locked.record.advice, Advice::ReduceRiskLock);
        let c = b + BAR_MS;
        assert!(
            next_checkpoint(
                &id,
                Some(&locked),
                &opening(c, false),
                &equity(c, dec!(0.001), 1)
            )
            .is_err()
        );
        e = equity(b, dec!(0.001), 1);
        d.decision.momentum = None;
        assert_eq!(
            next_checkpoint(&id, Some(&first), &d, &e).unwrap().advice,
            Advice::ReduceStaleHistory
        );
        d = opening(b, false);
        e.completed_mark_close = dec!(48750);
        d.decision.momentum.as_mut().unwrap().reference_close = 48750.0;
        assert_eq!(
            next_checkpoint(&id, Some(&first), &d, &e).unwrap().advice,
            Advice::ReduceTrailing
        );
        let mut r = first.record.reference.unwrap();
        d = opening(B + DAY_MS, false);
        d.decision.momentum.as_mut().unwrap().return_3d = Some(-0.01);
        assert_eq!(
            nonflat_advice(&mut r, &d.decision, &equity(B + DAY_MS, dec!(0.001), 1)).unwrap(),
            Advice::ReduceMomentumReversal
        );
    }

    #[test]
    fn flat_cooldown_and_unseen_round_trip_refuse_entry() {
        let id = identity();
        let mut e = equity(B, Decimal::ZERO, 0);
        e.loss_cooldown_until_ms = Some(B + 6000);
        e.loss_cooldown_active = true;
        let first = selected(next_checkpoint(&id, None, &opening(B, true), &e).unwrap());
        assert_eq!(first.record.advice, Advice::Skip);
        let b = B + BAR_MS;
        assert!(
            next_checkpoint(
                &id,
                Some(&first),
                &opening(b, false),
                &equity(b, Decimal::ZERO, 2)
            )
            .is_err()
        );
        let other = identity();
        assert!(
            next_checkpoint(
                &other,
                Some(&first),
                &opening(b, false),
                &equity(b, Decimal::ZERO, 0)
            )
            .is_err()
        );
    }

    #[cfg(unix)]
    #[test]
    fn append_only_checkpoint_reopen_and_tamper_detection() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let id = identity();
        let record =
            next_checkpoint(&id, None, &opening(B, true), &equity(B, Decimal::ZERO, 0)).unwrap();
        let first = persist(dir.path(), record.clone()).unwrap();
        assert!(persist(dir.path(), record).is_err());
        let reopened = load(dir.path(), 1, first.sha256(), &id).unwrap();
        let b = B + BAR_MS;
        let next = next_checkpoint(
            &id,
            Some(&reopened),
            &opening(b, false),
            &equity(b, dec!(0.001), 1),
        )
        .unwrap();
        let second = persist(dir.path(), next).unwrap();
        verify_chain(
            dir.path(),
            load(dir.path(), 2, second.sha256(), &id).unwrap(),
        )
        .unwrap();
        assert!(load(dir.path(), 2, &"0".repeat(64), &id).is_err());
        assert!(load(dir.path(), 2, second.sha256(), &identity()).is_err());
        fs::write(record_path(dir.path(), 1), b"tampered").unwrap();
        assert!(
            verify_chain(
                dir.path(),
                load(dir.path(), 2, second.sha256(), &id).unwrap()
            )
            .is_err()
        );
    }
}
