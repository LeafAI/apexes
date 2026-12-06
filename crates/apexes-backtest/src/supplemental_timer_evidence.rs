//! Bounded supplemental callback ordering relative to completed timer/market
//! turns. This is isolated notification replay, not settlement evidence,
//! exchange acknowledgement, or managed checkpoint authority.
use crate::timer_observations::{CapturedPendingTimers, TimerReplayError};
use apexes_core::{ApexesError, Fill, MarketEvent, Order, OrderStatus, Venue};
use apexes_strategy::{
    FillOutcome, FillSource, IntentId, LiveTerminalStatus, ParentOrderId, Strategy, TerminalKind,
    TerminalOutcome,
};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use uuid::Uuid;

const MAX_CALLBACKS: usize = 8192;
const MAX_CALLBACK_BYTES: usize = 64 * 1024;
const MAX_BYTES: usize = 16 * 1024 * 1024;

/// Actual payload supplied to a supplemental strategy callback. Live
/// terminal status is derived from the positively reconciled order status,
/// not from disappearance or absence of fills.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SupplementalCallback {
    Fill {
        fill: Fill,
        intent_id: Option<u64>,
        parent_id: Option<Uuid>,
        parent_executed_quantity: Option<Decimal>,
    },
    Terminal {
        order: Order,
        intent_id: Option<u64>,
        parent_id: Option<Uuid>,
        dispatch_id: Option<Uuid>,
    },
}

/// A returned callback between completed observation turns. Zero anchors
/// before the first turn; N anchors after the Nth complete turn. The
/// callback's actual delivery time does not advance the timer watermark.
/// Equal timestamps retain this explicit order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SupplementalCallbackRow {
    pub ordinal: u64,
    pub after_turn: usize,
    pub at: DateTime<Utc>,
    pub callback: SupplementalCallback,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SupplementalTimerReceipt {
    pub version: u32,
    pub pending_sha256: String,
    pub callbacks: usize,
    pub sha256: String,
}

fn terminal_status(order: &Order) -> Option<LiveTerminalStatus> {
    match order.status {
        OrderStatus::Filled => Some(LiveTerminalStatus::Filled),
        OrderStatus::Cancelled => Some(LiveTerminalStatus::Cancelled),
        OrderStatus::Rejected => Some(LiveTerminalStatus::Rejected),
        _ => None,
    }
}

impl SupplementalTimerReceipt {
    /// Check the independently selected receipt's shape without opening or
    /// replaying its payload. This does not establish receipt authenticity.
    pub fn validate_metadata(&self) -> Result<(), TimerReplayError> {
        let digest_valid = |digest: &str| {
            digest.len() == 64
                && digest
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        };
        if self.callbacks > MAX_CALLBACKS {
            return Err(TimerReplayError::Capacity);
        }
        if self.version != if self.callbacks == 0 { 2 } else { 1 }
            || !digest_valid(&self.pending_sha256)
            || !digest_valid(&self.sha256)
        {
            return Err(TimerReplayError::Receipt);
        }
        Ok(())
    }

    /// Commit exact notification payloads and placement relative to the
    /// independently selected pending/timing evidence. No raw execution
    /// source completeness or batch acknowledgement is asserted.
    pub fn build(
        evidence: &CapturedPendingTimers,
        scope: &[(Venue, String)],
        rows: &[SupplementalCallbackRow],
    ) -> Result<Self, TimerReplayError> {
        use TimerReplayError as E;
        evidence.verify(&evidence.receipt, scope)?;
        if rows.len() > MAX_CALLBACKS {
            return Err(E::Capacity);
        }
        let mut hash = Sha256::new();
        let version = if rows.is_empty() {
            hash.update(b"apexes-empty-supplemental-timer-prefix-v2\0");
            2
        } else {
            hash.update(b"apexes-supplemental-timer-callbacks-v1\0");
            1
        };
        let header = serde_json::to_vec(&evidence.receipt).map_err(|_| E::Encoding)?;
        hash.update((header.len() as u64).to_be_bytes());
        hash.update(header);
        let turns = &evidence.capture.turns;
        let allowed: HashSet<_> = scope.iter().map(|(v, s)| (*v, s.as_str())).collect();
        let mut fills = HashSet::new();
        let mut terminals = HashSet::new();
        let mut previous_anchor = 0;
        let mut previous_time = evidence.capture.receipt.started_at;
        let mut total = 0usize;
        for (index, row) in rows.iter().enumerate() {
            if row.ordinal != index as u64 + 1
                || row.after_turn < previous_anchor
                || row.after_turn > turns.len()
                || row.at < previous_time
            {
                return Err(E::Order);
            }
            let lower = if row.after_turn == 0 {
                evidence.capture.receipt.started_at
            } else {
                turns[row.after_turn - 1].observed_at
            };
            if row.at < lower
                || turns
                    .get(row.after_turn)
                    .is_some_and(|next| row.at > next.observed_at)
            {
                return Err(E::Order);
            }
            match &row.callback {
                SupplementalCallback::Fill {
                    fill,
                    intent_id,
                    parent_id,
                    parent_executed_quantity,
                } => {
                    if !allowed.contains(&(fill.venue, fill.symbol.as_str())) {
                        return Err(E::Scope);
                    }
                    if fill.id.0.is_nil()
                        || fill.order_id.0.is_nil()
                        || !fills.insert(fill.id)
                        || terminals.contains(&fill.order_id)
                        || fill.filled_at > row.at
                        || fill.quantity <= Decimal::ZERO
                        || fill.price <= Decimal::ZERO
                        || fill.fee_currency.as_ref().is_some_and(|s| s.len() > 128)
                        || intent_id.is_some_and(|id| id == 0)
                        || parent_id.is_some_and(|id| id.is_nil())
                        || parent_executed_quantity
                            .is_some_and(|q| parent_id.is_none() || q < fill.quantity)
                    {
                        return Err(E::Order);
                    }
                }
                SupplementalCallback::Terminal {
                    order,
                    intent_id,
                    parent_id,
                    dispatch_id,
                } => {
                    if !allowed.contains(&(order.venue, order.symbol.as_str())) {
                        return Err(E::Scope);
                    }
                    if order.id.0.is_nil()
                        || !terminals.insert(order.id)
                        || terminal_status(order).is_none()
                        || order
                            .exchange_order_id
                            .as_ref()
                            .is_none_or(|id| id.trim().is_empty() || id.len() > 256)
                        || order.created_at > order.updated_at
                        || order.updated_at > row.at
                        || order.quantity <= Decimal::ZERO
                        || order.filled_quantity < Decimal::ZERO
                        || intent_id.is_some_and(|id| id == 0)
                        || parent_id.is_some_and(|id| id.is_nil())
                        || dispatch_id.is_some_and(|id| id.is_nil())
                        || parent_id.is_some() != dispatch_id.is_some()
                    {
                        return Err(E::Order);
                    }
                }
            }
            let bytes = serde_json::to_vec(row).map_err(|_| E::Encoding)?;
            total = total.checked_add(bytes.len()).ok_or(E::Capacity)?;
            if bytes.len() > MAX_CALLBACK_BYTES || total > MAX_BYTES {
                return Err(E::Capacity);
            }
            hash.update((bytes.len() as u64).to_be_bytes());
            hash.update(bytes);
            previous_anchor = row.after_turn;
            previous_time = row.at;
        }
        Ok(Self {
            version,
            pending_sha256: evidence.receipt.sha256.clone(),
            callbacks: rows.len(),
            sha256: format!("{:x}", hash.finalize()),
        })
    }

    pub fn verify(
        &self,
        evidence: &CapturedPendingTimers,
        scope: &[(Venue, String)],
        rows: &[SupplementalCallbackRow],
    ) -> Result<(), TimerReplayError> {
        self.validate_metadata()?;
        if &Self::build(evidence, scope, rows)? != self {
            return Err(TimerReplayError::Receipt);
        }
        Ok(())
    }
}

/// Completed explicit-stop evidence for inter-turn supplemental notifications.
/// It does not prove raw batch completeness, settlement or durable acknowledgement.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapturedSupplementalTimers {
    pub version: u32,
    pub pending: CapturedPendingTimers,
    pub rows: Vec<SupplementalCallbackRow>,
    pub receipt: SupplementalTimerReceipt,
}

impl CapturedSupplementalTimers {
    pub const MAX_DURABLE_BYTES: usize =
        CapturedPendingTimers::MAX_DURABLE_BYTES + MAX_BYTES + MAX_CALLBACKS + 4096;

    pub fn verify(
        &self,
        expected: &SupplementalTimerReceipt,
        scope: &[(Venue, String)],
    ) -> Result<(), TimerReplayError> {
        if self.version != expected.version || &self.receipt != expected {
            return Err(TimerReplayError::Receipt);
        }
        expected.verify(&self.pending, scope, &self.rows)
    }

    pub fn encode_durable(&self, scope: &[(Venue, String)]) -> Result<Vec<u8>, TimerReplayError> {
        self.verify(&self.receipt, scope)?;
        crate::bounded_evidence_json::encode(self, Self::MAX_DURABLE_BYTES).map_err(|error| {
            match error {
                crate::bounded_evidence_json::EncodeError::Capacity => TimerReplayError::Capacity,
                crate::bounded_evidence_json::EncodeError::Encoding => TimerReplayError::Encoding,
            }
        })
    }

    pub fn decode_verified(
        bytes: &[u8],
        expected: &SupplementalTimerReceipt,
        scope: &[(Venue, String)],
    ) -> Result<Self, TimerReplayError> {
        if bytes.is_empty() || bytes.len() > Self::MAX_DURABLE_BYTES {
            return Err(TimerReplayError::Capacity);
        }
        let evidence: Self =
            serde_json::from_slice(bytes).map_err(|_| TimerReplayError::Encoding)?;
        evidence.verify(expected, scope)?;
        if evidence.encode_durable(scope)? != bytes {
            return Err(TimerReplayError::Encoding);
        }
        Ok(evidence)
    }

    /// Exclusive new private file, synced with its parent directory. An I/O
    /// failure may leave a partial file but never acknowledges retention.
    pub fn retain_verified_new(
        &self,
        path: &std::path::Path,
        expected: &SupplementalTimerReceipt,
        scope: &[(Venue, String)],
    ) -> std::io::Result<()> {
        self.verify(expected, scope)
            .map_err(std::io::Error::other)?;
        let bytes = self.encode_durable(scope).map_err(std::io::Error::other)?;
        crate::timer_observations::retain_new_bytes(path, &bytes)
    }
}

/// Incremental bounded collection of actual returned callback payloads.
/// Latch capture errors; never interrupt the existing notification or
/// acknowledgement sequence in the middle of a batch.
#[derive(Default)]
pub(crate) struct SupplementalCapture {
    after_turn: usize,
    rows: Vec<SupplementalCallbackRow>,
    bytes: usize,
    error: Option<TimerReplayError>,
}

impl SupplementalCapture {
    pub(crate) fn begin(&mut self, after_turn: usize) {
        self.after_turn = after_turn;
    }

    pub(crate) fn refuse(&mut self, error: TimerReplayError) {
        if self.error.is_none() {
            self.error = Some(error);
        }
    }

    pub(crate) fn fill_returned(&mut self, outcome: &FillOutcome<'_>) {
        if self.error.is_some() {
            return;
        }
        if outcome.source != FillSource::Supplemental {
            self.refuse(TimerReplayError::Order);
            return;
        }
        if outcome.fill.symbol.len() > 128
            || outcome
                .fill
                .fee_currency
                .as_ref()
                .is_some_and(|s| s.len() > 128)
        {
            self.refuse(TimerReplayError::Capacity);
            return;
        }
        self.record(
            outcome.at,
            SupplementalCallback::Fill {
                fill: outcome.fill.clone(),
                intent_id: outcome.intent_id.map(|id| id.0),
                parent_id: outcome.parent_id.map(|id| id.0),
                parent_executed_quantity: outcome.parent_executed_quantity,
            },
        );
    }

    pub(crate) fn terminal_returned(&mut self, outcome: &TerminalOutcome<'_>) {
        if self.error.is_some() {
            return;
        }
        let TerminalKind::Live {
            order,
            status,
            parent_id,
            dispatch_id,
        } = outcome.kind
        else {
            self.refuse(TimerReplayError::Order);
            return;
        };
        if terminal_status(order) != Some(status) {
            self.refuse(TimerReplayError::Order);
            return;
        }
        if order.symbol.len() > 128
            || order
                .exchange_order_id
                .as_ref()
                .is_some_and(|id| id.len() > 256)
        {
            self.refuse(TimerReplayError::Capacity);
            return;
        }
        self.record(
            outcome.at,
            SupplementalCallback::Terminal {
                order: order.clone(),
                intent_id: outcome.intent_id.map(|id| id.0),
                parent_id: parent_id.map(|id| id.0),
                dispatch_id,
            },
        );
    }

    fn record(&mut self, at: DateTime<Utc>, callback: SupplementalCallback) {
        if self.rows.len() >= MAX_CALLBACKS {
            self.refuse(TimerReplayError::Capacity);
            return;
        }
        let row = SupplementalCallbackRow {
            ordinal: self.rows.len() as u64 + 1,
            after_turn: self.after_turn,
            at,
            callback,
        };
        let Ok(bytes) = serde_json::to_vec(&row) else {
            self.refuse(TimerReplayError::Encoding);
            return;
        };
        let Some(total) = self.bytes.checked_add(bytes.len()) else {
            self.refuse(TimerReplayError::Capacity);
            return;
        };
        if bytes.len() > MAX_CALLBACK_BYTES || total > MAX_BYTES {
            self.refuse(TimerReplayError::Capacity);
            return;
        }
        self.bytes = total;
        self.rows.push(row);
    }

    pub(crate) fn finish_nonempty(
        self,
        pending: CapturedPendingTimers,
        scope: &[(Venue, String)],
    ) -> Result<CapturedSupplementalTimers, TimerReplayError> {
        if self.rows.is_empty() {
            return Err(self.error.unwrap_or(TimerReplayError::Capacity));
        }
        self.finish(pending, scope)
    }

    pub(crate) fn finish(
        self,
        pending: CapturedPendingTimers,
        scope: &[(Venue, String)],
    ) -> Result<CapturedSupplementalTimers, TimerReplayError> {
        if let Some(error) = self.error {
            return Err(error);
        }
        let receipt = SupplementalTimerReceipt::build(&pending, scope, &self.rows)?;
        Ok(CapturedSupplementalTimers {
            version: receipt.version,
            pending,
            rows: self.rows,
            receipt,
        })
    }
}

/// Verify the independently selected receipt before invoking any callbacks.
/// Replay supplemental notifications in the captured inter-turn order, not
/// through the OMS or risk pipeline. The market closure must reproduce the
/// caller's complete market decision path, including its own callbacks.
/// Discard the isolated candidate on any error.
pub fn qualify_supplemental_timer_replay<S: Strategy>(
    expected: &SupplementalTimerReceipt,
    evidence: &CapturedPendingTimers,
    scope: &[(Venue, String)],
    rows: &[SupplementalCallbackRow],
    strategy: &mut S,
    market: impl FnMut(&mut S, &MarketEvent, DateTime<Utc>) -> Result<(), ApexesError>,
) -> Result<(), TimerReplayError> {
    expected.verify(evidence, scope, rows)?;
    let receipt = &evidence.capture.receipt;
    if strategy.timer_capacity() != Some(receipt.capacity) {
        return Err(TimerReplayError::Schedule);
    }
    let schedule =
        crate::timer_dispatch::initialize(strategy, receipt.capacity, receipt.started_at)?;
    replay_with_schedule(evidence, rows, strategy, schedule, market)
}

pub(crate) fn replay_with_schedule<S: Strategy>(
    evidence: &CapturedPendingTimers,
    rows: &[SupplementalCallbackRow],
    strategy: &mut S,
    mut schedule: apexes_strategy::timer::TimerSchedule,
    mut market: impl FnMut(&mut S, &MarketEvent, DateTime<Utc>) -> Result<(), ApexesError>,
) -> Result<(), TimerReplayError> {
    let mut callbacks = rows.iter().peekable();
    for anchor in 0..=evidence.capture.turns.len() {
        while callbacks.peek().is_some_and(|r| r.after_turn == anchor) {
            let row = callbacks.next().ok_or(TimerReplayError::Order)?;
            match &row.callback {
                SupplementalCallback::Fill {
                    fill,
                    intent_id,
                    parent_id,
                    parent_executed_quantity,
                } => {
                    strategy.on_fill(&FillOutcome {
                        fill,
                        intent_id: intent_id.map(IntentId),
                        parent_id: parent_id.map(ParentOrderId),
                        parent_executed_quantity: *parent_executed_quantity,
                        at: row.at,
                        source: FillSource::Supplemental,
                    });
                }
                SupplementalCallback::Terminal {
                    order,
                    intent_id,
                    parent_id,
                    dispatch_id,
                } => {
                    strategy.on_order_terminal(&TerminalOutcome {
                        intent_id: intent_id.map(IntentId),
                        at: row.at,
                        kind: TerminalKind::Live {
                            order,
                            status: terminal_status(order).ok_or(TimerReplayError::Order)?,
                            parent_id: parent_id.map(ParentOrderId),
                            dispatch_id: *dispatch_id,
                        },
                    });
                }
            }
        }
        if let Some(turn) = evidence.capture.turns.get(anchor) {
            crate::timer_observations::replay_one_timer_turn(
                strategy,
                &mut schedule,
                turn,
                &mut market,
            )?;
        }
    }
    if callbacks.next().is_some()
        || schedule
            .snapshot()
            .map_err(|_| TimerReplayError::Schedule)?
            != evidence.pending
    {
        return Err(TimerReplayError::Schedule);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::timer_observations::{
        CapturedTimerTurns, PendingTimerReceipt, TimerReceipt, TimerTurn,
    };
    use apexes_core::{AssetClass, FillId, OrderId, OrderType, Side, TradeEvent};
    use apexes_strategy::{
        OrderIntent, StrategyContext,
        timer::{TimerError, TimerObservation, TimerRegistration, TimerSchedule},
    };

    fn at(s: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(s, 0).unwrap()
    }
    fn scope() -> [(Venue, String); 1] {
        [(Venue::Binance, "BTCUSDT".into())]
    }
    fn sample() -> (CapturedPendingTimers, Vec<SupplementalCallbackRow>) {
        let mut schedule = TimerSchedule::new(at(0), 3).unwrap();
        schedule.schedule(at(2)).unwrap();
        let due = schedule.advance(at(2)).unwrap();
        schedule.schedule(at(9)).unwrap();
        schedule.advance(at(4)).unwrap();
        let turns = vec![
            TimerTurn {
                ordinal: 1,
                observed_at: at(2),
                due,
                market: None,
            },
            TimerTurn {
                ordinal: 2,
                observed_at: at(4),
                due: vec![],
                market: Some(MarketEvent::Trade(TradeEvent {
                    symbol: "BTCUSDT".into(),
                    venue: Venue::Binance,
                    price: Decimal::ONE,
                    quantity: Decimal::ONE,
                    side: None,
                    trade_id: None,
                    timestamp: at(4),
                })),
            },
        ];
        let receipt = TimerReceipt::build(at(0), 3, &scope(), &turns).unwrap();
        let pending = schedule.snapshot().unwrap();
        let pending_receipt =
            PendingTimerReceipt::build(&receipt, &scope(), &turns, &pending).unwrap();
        let evidence = CapturedPendingTimers {
            version: 1,
            capture: CapturedTimerTurns { receipt, turns },
            pending,
            receipt: pending_receipt,
        };
        let order_id = OrderId(Uuid::from_u128(1));
        let fill = Fill {
            id: FillId(Uuid::from_u128(2)),
            order_id,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            side: Side::Buy,
            price: Decimal::ONE,
            quantity: Decimal::ONE,
            fee: Decimal::ZERO,
            fee_currency: None,
            filled_at: at(0),
            leverage: None,
            margin_mode: None,
        };
        let order = Order {
            reduce_only: false,
            id: order_id,
            exchange_order_id: Some("exchange-1".into()),
            symbol: fill.symbol.clone(),
            venue: fill.venue,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Market,
            quantity: Decimal::ONE,
            price: None,
            stop_price: None,
            leverage: None,
            margin_mode: None,
            filled_quantity: Decimal::ONE,
            status: OrderStatus::Filled,
            created_at: at(0),
            updated_at: at(2),
        };
        let mut next_fill = fill.clone();
        next_fill.id = FillId(Uuid::from_u128(3));
        next_fill.order_id = OrderId(Uuid::from_u128(4));
        let rows = vec![
            SupplementalCallbackRow {
                ordinal: 1,
                after_turn: 0,
                at: at(1),
                callback: SupplementalCallback::Fill {
                    fill,
                    intent_id: Some(1),
                    parent_id: None,
                    parent_executed_quantity: None,
                },
            },
            SupplementalCallbackRow {
                ordinal: 2,
                after_turn: 1,
                at: at(2),
                callback: SupplementalCallback::Terminal {
                    order,
                    intent_id: Some(1),
                    parent_id: None,
                    dispatch_id: None,
                },
            },
            SupplementalCallbackRow {
                ordinal: 3,
                after_turn: 2,
                at: at(6),
                callback: SupplementalCallback::Fill {
                    fill: next_fill,
                    intent_id: None,
                    parent_id: Some(Uuid::from_u128(5)),
                    parent_executed_quantity: Some(Decimal::ONE),
                },
            },
        ];
        (evidence, rows)
    }

    #[derive(Default)]
    struct Fixture {
        trace: Vec<(&'static str, DateTime<Utc>)>,
        fills: usize,
    }
    impl Strategy for Fixture {
        fn timer_capacity(&self) -> Option<usize> {
            Some(3)
        }
        fn initialize_timers(&mut self, r: &mut TimerRegistration<'_>) -> Result<(), TimerError> {
            r.schedule(at(2))?;
            Ok(())
        }
        fn on_timer(
            &mut self,
            t: TimerObservation,
            r: &mut TimerRegistration<'_>,
        ) -> Result<(), TimerError> {
            self.trace.push(("timer", t.observed_at));
            // A preceding supplemental fill affects the timer's subsequent
            // registration. Missing that callback changes pending state.
            r.schedule(if self.fills == 1 { at(9) } else { at(10) })?;
            Ok(())
        }
        fn on_fill(&mut self, outcome: &FillOutcome<'_>) {
            assert_eq!(outcome.source, FillSource::Supplemental);
            assert_eq!(outcome.fill.price, Decimal::ONE);
            if self.fills == 0 {
                assert_eq!(outcome.intent_id, Some(IntentId(1)));
                assert!(outcome.parent_id.is_none());
            } else {
                assert_eq!(outcome.parent_id, Some(ParentOrderId(Uuid::from_u128(5))));
                assert_eq!(outcome.parent_executed_quantity, Some(Decimal::ONE));
            }
            self.fills += 1;
            self.trace.push(("fill", outcome.at));
        }
        fn on_order_terminal(&mut self, outcome: &TerminalOutcome<'_>) {
            assert_eq!(outcome.intent_id, Some(IntentId(1)));
            assert!(matches!(
                outcome.kind,
                TerminalKind::Live {
                    status: LiveTerminalStatus::Filled,
                    ..
                }
            ));
            self.trace.push(("terminal", outcome.at));
        }
        fn on_market_event(&mut self, _: &MarketEvent, _: &StrategyContext) -> Vec<OrderIntent> {
            Vec::new()
        }
    }
    fn market(s: &mut Fixture, _: &MarketEvent, at: DateTime<Utc>) -> Result<(), ApexesError> {
        s.trace.push(("market", at));
        Ok(())
    }

    #[test]
    fn supplemental_receipt_metadata_requires_exact_version_count_and_hashes() {
        let empty = SupplementalTimerReceipt {
            version: 2,
            pending_sha256: "a".repeat(64),
            callbacks: 0,
            sha256: "b".repeat(64),
        };
        assert!(empty.validate_metadata().is_ok());
        let full = SupplementalTimerReceipt {
            version: 1,
            callbacks: MAX_CALLBACKS,
            ..empty.clone()
        };
        assert!(full.validate_metadata().is_ok());
        for invalid in [
            SupplementalTimerReceipt {
                version: 1,
                ..empty.clone()
            },
            SupplementalTimerReceipt {
                version: 2,
                ..full.clone()
            },
            SupplementalTimerReceipt {
                version: 3,
                ..empty.clone()
            },
            SupplementalTimerReceipt {
                callbacks: MAX_CALLBACKS + 1,
                ..full.clone()
            },
            SupplementalTimerReceipt {
                pending_sha256: "A".repeat(64),
                ..empty.clone()
            },
            SupplementalTimerReceipt {
                sha256: "b".repeat(63),
                ..empty.clone()
            },
            SupplementalTimerReceipt {
                sha256: "g".repeat(64),
                ..empty.clone()
            },
        ] {
            assert!(invalid.validate_metadata().is_err());
        }
    }

    #[test]
    fn inter_turn_replay_keeps_callback_payload_and_order_without_advancing_timer_clock() {
        let (evidence, rows) = sample();
        let receipt = SupplementalTimerReceipt::build(&evidence, &scope(), &rows).unwrap();
        let bytes = serde_json::to_vec(&rows).unwrap();
        let rows: Vec<SupplementalCallbackRow> = serde_json::from_slice(&bytes).unwrap();
        let mut strategy = Fixture::default();
        qualify_supplemental_timer_replay(
            &receipt,
            &evidence,
            &scope(),
            &rows,
            &mut strategy,
            market,
        )
        .unwrap();
        assert_eq!(
            strategy.trace,
            vec![
                ("fill", at(1)),
                ("timer", at(2)),
                ("terminal", at(2)),
                ("market", at(4)),
                ("fill", at(6))
            ]
        );
        assert_eq!(evidence.pending.watermark, at(4));
    }

    #[test]
    fn changed_valid_anchor_refuses_independent_receipt_and_rebuilt_missing_callback_fails_schedule()
     {
        let (evidence, rows) = sample();
        let receipt = SupplementalTimerReceipt::build(&evidence, &scope(), &rows).unwrap();
        let mut changed = rows.clone();
        changed[0].at = at(2);
        changed[0].after_turn = 1;
        let mut strategy = Fixture::default();
        assert!(matches!(
            qualify_supplemental_timer_replay(
                &receipt,
                &evidence,
                &scope(),
                &changed,
                &mut strategy,
                market
            ),
            Err(TimerReplayError::Receipt)
        ));
        assert!(strategy.trace.is_empty());

        // A structurally valid new receipt with the initial fill omitted
        // still fails exact pending-state qualification after replay.
        let mut missing = rows.clone();
        missing.remove(0);
        missing
            .iter_mut()
            .enumerate()
            .for_each(|(i, r)| r.ordinal = i as u64 + 1);
        let rebuilt = SupplementalTimerReceipt::build(&evidence, &scope(), &missing).unwrap();
        // This candidate records calls without requiring the original
        // attribution sequence (the missing first fill is deliberate).
        let mut candidate = DivergentFixture(Fixture::default());
        assert!(matches!(
            qualify_supplemental_timer_replay(
                &rebuilt,
                &evidence,
                &scope(),
                &missing,
                &mut candidate,
                |_, _, _| Ok(())
            ),
            Err(TimerReplayError::Schedule)
        ));
    }

    struct DivergentFixture(Fixture);
    impl Strategy for DivergentFixture {
        fn timer_capacity(&self) -> Option<usize> {
            Some(3)
        }
        fn initialize_timers(&mut self, r: &mut TimerRegistration<'_>) -> Result<(), TimerError> {
            self.0.initialize_timers(r)
        }
        fn on_timer(
            &mut self,
            t: TimerObservation,
            r: &mut TimerRegistration<'_>,
        ) -> Result<(), TimerError> {
            self.0.on_timer(t, r)
        }
        fn on_fill(&mut self, _: &FillOutcome<'_>) {
            self.0.fills += 1;
        }
        fn on_market_event(&mut self, _: &MarketEvent, _: &StrategyContext) -> Vec<OrderIntent> {
            Vec::new()
        }
    }

    #[test]
    fn durable_envelope_checks_independent_receipt_and_refuses_overwrite() {
        let (pending, rows) = sample();
        let receipt = SupplementalTimerReceipt::build(&pending, &scope(), &rows).unwrap();
        let evidence = CapturedSupplementalTimers {
            version: 1,
            pending,
            rows,
            receipt: receipt.clone(),
        };
        let bytes = evidence.encode_durable(&scope()).unwrap();
        assert_eq!(
            CapturedSupplementalTimers::decode_verified(&bytes, &receipt, &scope()).unwrap(),
            evidence
        );
        let mut wrong = receipt.clone();
        wrong.sha256 = "0".repeat(64);
        let dir = std::env::temp_dir().join(format!("apexes-supplemental-{}", Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("supplemental.json");
        assert!(
            evidence
                .retain_verified_new(&path, &wrong, &scope())
                .is_err()
        );
        assert!(!path.exists());
        evidence
            .retain_verified_new(&path, &receipt, &scope())
            .unwrap();
        assert!(
            evidence
                .retain_verified_new(&path, &receipt, &scope())
                .is_err()
        );
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        let mut noncanonical = bytes.clone();
        noncanonical.push(b'\n');
        assert!(
            CapturedSupplementalTimers::decode_verified(&noncanonical, &receipt, &scope()).is_err()
        );
        let mut changed = evidence.clone();
        changed.rows[0].at = at(2);
        assert!(
            CapturedSupplementalTimers::decode_verified(
                &serde_json::to_vec(&changed).unwrap(),
                &receipt,
                &scope()
            )
            .is_err()
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn incremental_capture_latches_capacity_and_cannot_publish_partial_rows() {
        let (pending, rows) = sample();
        let mut capture = SupplementalCapture::default();
        for _ in 0..=MAX_CALLBACKS {
            capture.record(rows[0].at, rows[0].callback.clone());
        }
        assert_eq!(capture.rows.len(), MAX_CALLBACKS);
        assert!(matches!(capture.error, Some(TimerReplayError::Capacity)));
        assert!(matches!(
            capture.finish(pending, &scope()),
            Err(TimerReplayError::Capacity)
        ));
    }

    #[test]
    fn invalid_order_scope_duplicate_and_capacity_are_refused() {
        let (evidence, rows) = sample();
        for case in 0..9 {
            let mut bad = rows.clone();
            match case {
                0 => bad[1].ordinal = 1,
                1 => bad[1].after_turn = 3,
                2 => bad[1].at = at(5),
                3 => bad[2].after_turn = 0,
                4 => bad[2].callback = bad[0].callback.clone(),
                5 => bad[2].callback = bad[1].callback.clone(),
                6 => {
                    if let SupplementalCallback::Fill { fill, .. } = &mut bad[0].callback {
                        fill.symbol = "ETHUSDT".into();
                    }
                }
                7 => {
                    if let SupplementalCallback::Terminal { order, .. } = &mut bad[1].callback {
                        order.status = OrderStatus::New;
                    }
                }
                8 => {
                    if let SupplementalCallback::Fill { fill, .. } = &mut bad[2].callback {
                        fill.order_id = OrderId(Uuid::from_u128(1));
                    }
                }
                _ => unreachable!(),
            }
            assert!(
                SupplementalTimerReceipt::build(&evidence, &scope(), &bad).is_err(),
                "case {case}"
            );
        }
        let empty = SupplementalTimerReceipt::build(&evidence, &scope(), &[]).unwrap();
        assert_eq!(empty.version, 2);
        assert_eq!(empty.callbacks, 0);
        assert!(empty.verify(&evidence, &scope(), &rows).is_err());
        let mut forged = empty.clone();
        forged.version = 1;
        assert!(forged.verify(&evidence, &scope(), &[]).is_err());
        let captured = CapturedSupplementalTimers {
            version: 2,
            pending: evidence.clone(),
            rows: vec![],
            receipt: empty.clone(),
        };
        let bytes = captured.encode_durable(&scope()).unwrap();
        assert_eq!(
            CapturedSupplementalTimers::decode_verified(&bytes, &empty, &scope()).unwrap(),
            captured
        );
        let mut refused = SupplementalCapture::default();
        refused.refuse(TimerReplayError::Order);
        assert!(refused.finish(evidence.clone(), &scope()).is_err());
        assert!(
            SupplementalCapture::default()
                .finish_nonempty(evidence.clone(), &scope())
                .is_err()
        );
        let oversized = vec![rows[0].clone(); MAX_CALLBACKS + 1];
        assert!(matches!(
            SupplementalTimerReceipt::build(&evidence, &scope(), &oversized),
            Err(TimerReplayError::Capacity)
        ));
    }
}
