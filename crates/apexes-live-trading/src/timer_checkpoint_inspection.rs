//! F04.02: detached timer replay against an independently selected,
//! acknowledged coherent direct-Spot checkpoint. No publication, startup
//! claim, or execution authority. Existing managed timer refusal stays in place.
use apexes_backtest::{
    observation_receipt::{CapturedObservations, ObservationClock, ObservationError},
    supplemental_timer_evidence::{
        CapturedSupplementalTimers, SupplementalCallback, SupplementalTimerReceipt,
        qualify_supplemental_timer_replay,
    },
    timer_observations::TimerReplayError,
};
use apexes_core::{ApexesError, Fill, MarketEvent, Venue};
use apexes_oms::{CoherentCheckpointReceipt, CoherentRecoverySnapshot, OrderStore};
use apexes_strategy::{
    Strategy,
    checkpoint::{CheckpointError, CheckpointReceipt, capture, verify_checkpoint},
};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};

#[derive(Debug, thiserror::Error)]
pub enum TimerCheckpointInspectionError {
    #[error("coherent timer checkpoint selection refused: {0}")]
    Selection(#[from] crate::StrategyRecoveryError),
    #[error("coherent journal inspection refused: {0}")]
    Store(#[from] apexes_oms::CheckpointStoreError),
    #[error("independently selected timer evidence refused: {0}")]
    Timer(#[from] TimerReplayError),
    #[error("durable market observation evidence refused: {0}")]
    Observations(#[from] ObservationError),
    #[error("timer projection differs from the durable market prefix")]
    MarketPrefix,
    #[error("supplemental callbacks differ from the durable direct execution prefix")]
    ExecutionPrefix,
    #[error("strategy checkpoint refused: {0}")]
    Checkpoint(#[from] CheckpointError),
    #[error("strategy state differs from independently selected checkpoint")]
    State,
}

type Result<T> = std::result::Result<T, TimerCheckpointInspectionError>;

/// Both receipts must be selected independently of the supplied transcript
/// and database head. The coherent boundary is selected by the caller's
/// original recovery selection. Only an isolated strategy may be supplied.
pub struct TimerReplaySelection<'a> {
    pub expected: &'a SupplementalTimerReceipt,
    pub evidence: &'a CapturedSupplementalTimers,
    pub scope: &'a [(Venue, String)],
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// Compare the projection, not timer-turn ordinal to market cursor ordinal.
/// No-op wakes and callbacks inside market turns are outside this transcript.
fn verify_market_prefix(
    predecessor: &CheckpointReceipt,
    boundary: &CoherentCheckpointReceipt,
    selected: &TimerReplaySelection<'_>,
    snapshot: &CoherentRecoverySnapshot,
) -> Result<CapturedObservations> {
    use TimerCheckpointInspectionError::MarketPrefix;
    let bytes = snapshot.capture.as_ref().ok_or(MarketPrefix)?;
    if boundary.capture_sha256.as_deref() != Some(digest(bytes).as_str()) {
        return Err(MarketPrefix);
    }
    let captured = CapturedObservations::decode_durable(
        bytes,
        predecessor.cursor,
        boundary.checkpoint.cursor,
    )?;
    verify_market_projection(predecessor, selected, &captured)?;
    Ok(captured)
}

pub(crate) fn verify_market_projection(
    predecessor: &CheckpointReceipt,
    selected: &TimerReplaySelection<'_>,
    captured: &CapturedObservations,
) -> Result<()> {
    use TimerCheckpointInspectionError::MarketPrefix;
    let timing = &selected.evidence.pending.capture;
    let market = timing
        .turns
        .iter()
        .filter_map(|turn| turn.market.as_ref().map(|event| (turn.observed_at, event)));
    if captured.receipt.clock != ObservationClock::ConsumerUtc
        || timing.receipt.started_at < predecessor.cursor.observed_at
        || captured.scope.iter().collect::<HashSet<_>>() != selected.scope.iter().collect()
        || !market.eq(captured
            .records
            .iter()
            .map(|r| (r.cursor.observed_at, &r.event)))
    {
        return Err(MarketPrefix);
    }
    Ok(())
}

/// This initial qualification deliberately requires complete direct
/// execution coverage, without EMS or market-internal execution callbacks.
fn verify_execution_prefix(
    selected: &TimerReplaySelection<'_>,
    snapshot: &CoherentRecoverySnapshot,
    captured: &CapturedObservations,
) -> Result<()> {
    use TimerCheckpointInspectionError::ExecutionPrefix as E;
    if selected.evidence.rows.is_empty()
        && (!snapshot.orders.is_empty() || !snapshot.fills.is_empty())
    {
        return Err(E);
    }
    let fills: HashMap<_, _> = snapshot
        .fills
        .iter()
        .cloned()
        .map(|r| Fill::try_from(r).map(|f| (f.id, f)))
        .collect::<std::result::Result<_, _>>()
        .map_err(|_| E)?;
    let orders: HashMap<_, _> = snapshot.orders.iter().map(|o| (o.id.0, o)).collect();
    let intents: HashMap<_, _> = snapshot.accepted_intents.iter().copied().collect();
    let prefixes = captured.fill_observation_prefixes.as_ref().ok_or(E)?;
    if fills.len() != snapshot.fills.len()
        || orders.len() != snapshot.orders.len()
        || intents.len() != snapshot.accepted_intents.len()
        || snapshot.orders.iter().any(|order| {
            !selected
                .scope
                .iter()
                .any(|(venue, symbol)| *venue == order.venue && symbol == &order.symbol)
        })
        || prefixes.len() != fills.len()
    {
        return Err(E);
    }
    let mut market_counts = vec![0usize];
    for turn in &selected.evidence.pending.capture.turns {
        market_counts
            .push(market_counts.last().copied().ok_or(E)? + usize::from(turn.market.is_some()));
    }
    let mut fill_ids = Vec::new();
    let mut terminal_ids = Vec::new();
    for row in &selected.evidence.rows {
        match &row.callback {
            SupplementalCallback::Fill {
                fill,
                intent_id,
                parent_id,
                parent_executed_quantity,
            } => {
                let intent = intent_id.map(Decimal::from).ok_or(E)?;
                let prefix = prefixes.get(fill_ids.len()).ok_or(E)?;
                if parent_id.is_some()
                    || parent_executed_quantity.is_some()
                    || fills.get(&fill.id) != Some(fill)
                    || intents.get(&fill.order_id.0) != Some(&intent)
                    || prefix.fill_id != fill.id
                    || market_counts.get(row.after_turn) != Some(&prefix.observations)
                {
                    return Err(E);
                }
                fill_ids.push(fill.id.0);
            }
            SupplementalCallback::Terminal {
                order,
                intent_id,
                parent_id,
                dispatch_id,
            } => {
                let intent = intent_id.map(Decimal::from).ok_or(E)?;
                if parent_id.is_some()
                    || dispatch_id.is_some()
                    || orders.get(&order.id.0) != Some(&order)
                    || intents.get(&order.id.0) != Some(&intent)
                {
                    return Err(E);
                }
                terminal_ids.push(order.id.0);
            }
        }
    }
    if fill_ids != snapshot.fill_delivery_order
        || terminal_ids != snapshot.terminal_delivery_order
        || fill_ids.len() != fills.len()
        || terminal_ids.len() != intents.len()
    {
        return Err(E);
    }
    Ok(())
}

pub(crate) fn qualify_snapshot<S: Strategy>(
    predecessor: &CheckpointReceipt,
    boundary: &CoherentCheckpointReceipt,
    selected: &TimerReplaySelection<'_>,
    snapshot: &CoherentRecoverySnapshot,
    candidate: S,
    market: impl FnMut(&mut S, &MarketEvent, DateTime<Utc>) -> std::result::Result<(), ApexesError>,
) -> Result<()> {
    let observations = verify_market_prefix(predecessor, boundary, selected, snapshot)?;
    qualify_candidate_state(
        predecessor,
        &boundary.checkpoint,
        selected,
        snapshot,
        &observations,
        candidate,
        market,
    )
    .map(|_| ())
}

pub(crate) fn qualify_candidate_state<S: Strategy>(
    predecessor: &CheckpointReceipt,
    closing: &CheckpointReceipt,
    selected: &TimerReplaySelection<'_>,
    snapshot: &CoherentRecoverySnapshot,
    observations: &CapturedObservations,
    mut candidate: S,
    market: impl FnMut(&mut S, &MarketEvent, DateTime<Utc>) -> std::result::Result<(), ApexesError>,
) -> Result<S> {
    // Refuse mismatched independent receipts and all durable prefix
    // discrepancies before invoking any strategy hook.
    selected
        .evidence
        .verify(selected.expected, selected.scope)?;
    let actual = verify_checkpoint(&snapshot.envelope, &closing.identity, closing.cursor)?;
    if &actual != closing
        || predecessor.identity != closing.identity
        || observations.receipt.predecessor != predecessor.cursor
        || observations.receipt.through != closing.cursor
    {
        return Err(TimerCheckpointInspectionError::State);
    }
    verify_market_projection(predecessor, selected, observations)?;
    verify_execution_prefix(selected, snapshot, observations)?;
    let opening = capture(&candidate, predecessor.identity.clone(), predecessor.cursor)?;
    if digest(&opening) != predecessor.envelope_sha256 {
        return Err(TimerCheckpointInspectionError::State);
    }
    qualify_supplemental_timer_replay(
        selected.expected,
        &selected.evidence.pending,
        selected.scope,
        &selected.evidence.rows,
        &mut candidate,
        market,
    )?;
    let closing = capture(&candidate, closing.identity.clone(), closing.cursor)?;
    if closing != snapshot.envelope {
        return Err(TimerCheckpointInspectionError::State);
    }
    Ok(candidate)
}

/// Read-only inspection of the selected durable boundary before and after
/// replay. The candidate is discarded. The caller must provide an isolated
/// candidate whose initial payload matches the predecessor, and reproduce
/// the complete market decision path without external side effects.
/// This is a comparison to an existing boundary, not proof that timers ran
/// in that managed session or a new timer-aware durable checkpoint writer.
impl crate::CoherentRecoverySelection {
    pub async fn inspect_timer_checkpoint_replay<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        selected: TimerReplaySelection<'_>,
        candidate: S,
        market: impl FnMut(&mut S, &MarketEvent, DateTime<Utc>) -> std::result::Result<(), ApexesError>,
    ) -> Result<()> {
        self.encode()?;
        selected
            .evidence
            .verify(selected.expected, selected.scope)?;
        let snapshot = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                self.receipt(),
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        qualify_snapshot(
            self.predecessor.receipt(),
            self.receipt(),
            &selected,
            &snapshot,
            candidate,
            market,
        )?;
        drop(snapshot);
        store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                self.receipt(),
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_backtest::{
        observation_receipt::{CompletedObservation, FillObservationPrefix, ObservationReceipt},
        supplemental_timer_evidence::SupplementalCallbackRow,
        timer_observations::{
            CapturedPendingTimers, CapturedTimerTurns, PendingTimerReceipt, TimerReceipt, TimerTurn,
        },
    };
    use apexes_core::{
        AssetClass, FillId, Order, OrderId, OrderStatus, OrderType, Side, TradeEvent,
    };
    use apexes_oms::schema::FillRow;
    use apexes_strategy::{
        FillOutcome, OrderIntent, StrategyContext, TerminalOutcome,
        checkpoint::{StateCursor, StateIdentity},
        timer::{TimerError, TimerObservation, TimerRegistration, TimerSchedule},
    };
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use uuid::Uuid;

    fn at(s: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(s, 0).unwrap()
    }
    fn scope() -> [(Venue, String); 1] {
        [(Venue::Binance, "BTCUSDT".into())]
    }
    fn trade(s: i64) -> MarketEvent {
        MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            price: Decimal::ONE,
            quantity: Decimal::ONE,
            side: None,
            trade_id: None,
            timestamp: at(s),
        })
    }

    struct Candidate {
        state: String,
        initialized: Arc<AtomicUsize>,
        divergent: bool,
    }
    impl Candidate {
        fn new(state: &str) -> Self {
            Self {
                state: state.into(),
                initialized: Arc::new(AtomicUsize::new(0)),
                divergent: false,
            }
        }
    }
    impl Strategy for Candidate {
        fn checkpoint_schema_version(&self) -> Option<u32> {
            Some(1)
        }
        fn checkpoint_payload(&self) -> std::result::Result<String, CheckpointError> {
            Ok(self.state.clone())
        }
        fn timer_capacity(&self) -> Option<usize> {
            Some(3)
        }
        fn initialize_timers(
            &mut self,
            r: &mut TimerRegistration<'_>,
        ) -> std::result::Result<(), TimerError> {
            self.initialized.fetch_add(1, Ordering::SeqCst);
            r.schedule(at(3))?;
            Ok(())
        }
        fn on_timer(
            &mut self,
            _: TimerObservation,
            r: &mut TimerRegistration<'_>,
        ) -> std::result::Result<(), TimerError> {
            self.state.push('t');
            r.schedule(at(9))?;
            Ok(())
        }
        fn on_fill(&mut self, _: &FillOutcome<'_>) {
            self.state.push('f');
        }
        fn on_order_terminal(&mut self, _: &TerminalOutcome<'_>) {
            self.state.push(if self.divergent { 'z' } else { 'x' });
        }
        fn on_market_event(&mut self, _: &MarketEvent, _: &StrategyContext) -> Vec<OrderIntent> {
            unreachable!()
        }
    }

    struct Fixture {
        previous: CheckpointReceipt,
        boundary: CoherentCheckpointReceipt,
        snapshot: CoherentRecoverySnapshot,
        evidence: CapturedSupplementalTimers,
    }
    fn fixture() -> Fixture {
        let identity = StateIdentity {
            strategy: "timer-fixture".into(),
            revision: "v1".into(),
            config_sha256: "a".repeat(64),
            scope: "selected-owner".into(),
            payload_version: 1,
        };
        let previous_cursor = StateCursor {
            ordinal: 4,
            observed_at: at(0),
        };
        let closing_cursor = StateCursor {
            ordinal: 6,
            observed_at: at(4),
        };
        let opening = capture(&Candidate::new("open"), identity.clone(), previous_cursor).unwrap();
        let previous = verify_checkpoint(&opening, &identity, previous_cursor).unwrap();
        let envelope = capture(
            &Candidate::new("openmftfmx"),
            identity.clone(),
            closing_cursor,
        )
        .unwrap();
        let checkpoint = verify_checkpoint(&envelope, &identity, closing_cursor).unwrap();
        let mut schedule = TimerSchedule::new(at(1), 3).unwrap();
        schedule.schedule(at(3)).unwrap();
        schedule.advance(at(2)).unwrap();
        let due = schedule.advance(at(3)).unwrap();
        schedule.schedule(at(9)).unwrap();
        schedule.advance(at(4)).unwrap();
        let turns = vec![
            TimerTurn {
                ordinal: 1,
                observed_at: at(2),
                due: vec![],
                market: Some(trade(2)),
            },
            TimerTurn {
                ordinal: 2,
                observed_at: at(3),
                due,
                market: None,
            },
            TimerTurn {
                ordinal: 3,
                observed_at: at(4),
                due: vec![],
                market: Some(trade(4)),
            },
        ];
        let receipt = TimerReceipt::build(at(1), 3, &scope(), &turns).unwrap();
        let pending = schedule.snapshot().unwrap();
        let pending_receipt =
            PendingTimerReceipt::build(&receipt, &scope(), &turns, &pending).unwrap();
        let evidence = CapturedPendingTimers {
            version: 1,
            capture: CapturedTimerTurns { receipt, turns },
            pending,
            receipt: pending_receipt,
        };
        let order = Order {
            reduce_only: false,
            id: OrderId(Uuid::from_u128(1)),
            exchange_order_id: Some("fixture".into()),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Market,
            quantity: Decimal::TWO,
            price: None,
            stop_price: None,
            leverage: None,
            margin_mode: None,
            filled_quantity: Decimal::TWO,
            status: OrderStatus::Filled,
            created_at: at(1),
            updated_at: at(5),
        };
        let fill = Fill {
            id: FillId(Uuid::from_u128(2)),
            order_id: order.id,
            symbol: order.symbol.clone(),
            venue: order.venue,
            side: order.side,
            price: Decimal::ONE,
            quantity: Decimal::ONE,
            fee: Decimal::ZERO,
            fee_currency: None,
            filled_at: at(2),
            leverage: None,
            margin_mode: None,
        };
        let second = Fill {
            id: FillId(Uuid::from_u128(3)),
            filled_at: at(3),
            ..fill.clone()
        };
        let rows = vec![
            SupplementalCallbackRow {
                ordinal: 1,
                after_turn: 1,
                at: at(2),
                callback: SupplementalCallback::Fill {
                    fill: fill.clone(),
                    intent_id: Some(1),
                    parent_id: None,
                    parent_executed_quantity: None,
                },
            },
            SupplementalCallbackRow {
                ordinal: 2,
                after_turn: 2,
                at: at(3),
                callback: SupplementalCallback::Fill {
                    fill: second.clone(),
                    intent_id: Some(1),
                    parent_id: None,
                    parent_executed_quantity: None,
                },
            },
            SupplementalCallbackRow {
                ordinal: 3,
                after_turn: 3,
                at: at(5),
                callback: SupplementalCallback::Terminal {
                    order: order.clone(),
                    intent_id: Some(1),
                    parent_id: None,
                    dispatch_id: None,
                },
            },
        ];
        let receipt = SupplementalTimerReceipt::build(&evidence, &scope(), &rows).unwrap();
        let evidence = CapturedSupplementalTimers {
            version: 1,
            pending: evidence,
            rows,
            receipt,
        };
        let records = vec![
            CompletedObservation {
                cursor: StateCursor {
                    ordinal: 5,
                    observed_at: at(2),
                },
                event: trade(2),
            },
            CompletedObservation {
                cursor: closing_cursor,
                event: trade(4),
            },
        ];
        let instrument = apexes_core::Instrument {
            symbol: "BTCUSDT".into(),
            market_type: apexes_core::MarketType::Crypto,
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            base_currency: Some("BTC".into()),
            quote_currency: Some("USDT".into()),
            tick_size: Decimal::ONE,
            lot_size: Decimal::ONE,
            multiplier: Decimal::ONE,
        };
        let mut ledger = apexes_backtest::ledger::PortfolioLedger::new(
            [(instrument.symbol.clone(), instrument)]
                .into_iter()
                .collect(),
            [("USDT".into(), Decimal::from(100))].into_iter().collect(),
        );
        ledger.observe_spot_price("BTCUSDT", at(2), Decimal::ONE);
        ledger.apply_fill(&fill).unwrap();
        ledger.apply_fill(&second).unwrap();
        ledger.observe_spot_price("BTCUSDT", at(4), Decimal::ONE);
        let observations = CapturedObservations {
            receipt: ObservationReceipt::build(
                previous_cursor,
                closing_cursor,
                ObservationClock::ConsumerUtc,
                &scope(),
                &records,
            )
            .unwrap(),
            scope: scope().to_vec(),
            records,
            registered_risk: None,
            market_monitor_unqualified: false,
            margin_monitor_unqualified: false,
            market_monitor: None,
            margin_tiers: None,
            funding_settlements: None,
            ledger: Some(ledger.inspect_evidence().unwrap()),
            opening_ledger: None,
            fill_observation_prefixes: Some(vec![
                FillObservationPrefix {
                    fill_id: fill.id,
                    observations: 1,
                },
                FillObservationPrefix {
                    fill_id: second.id,
                    observations: 1,
                },
            ]),
            opening_risk: None,
            closing_risk_captured_at: None,
            equity_observations: None,
            order_acceptances: None,
            risk_fill_observations: None,
            margin_ticks: None,
        };
        let bytes = observations.encode_durable().unwrap();
        let boundary = CoherentCheckpointReceipt {
            version: 1,
            checkpoint,
            run_scope: Uuid::from_u128(4),
            last_intent: 1,
            fill_sequence: 2,
            terminal_sequence: 1,
            order_count: 1,
            fill_count: 2,
            journal_sha256: "b".repeat(64),
            capture_sha256: Some(digest(&bytes)),
            ems: None,
        };
        let snapshot = CoherentRecoverySnapshot {
            envelope,
            orders: vec![order.clone()],
            fills: vec![
                FillRow::from_fill(&fill, "1"),
                FillRow::from_fill(&second, "2"),
            ],
            capture: Some(bytes),
            accepted_intents: vec![(order.id.0, Decimal::ONE)],
            fill_delivery_order: vec![fill.id.0, second.id.0],
            terminal_delivery_order: vec![order.id.0],
            ems: None,
        };
        Fixture {
            previous,
            boundary,
            snapshot,
            evidence,
        }
    }

    fn qualify(
        f: &Fixture,
        expected: &SupplementalTimerReceipt,
        candidate: Candidate,
    ) -> Result<()> {
        qualify_snapshot(
            &f.previous,
            &f.boundary,
            &TimerReplaySelection {
                expected,
                evidence: &f.evidence,
                scope: &scope(),
            },
            &f.snapshot,
            candidate,
            |s, _, _| {
                s.state.push('m');
                Ok(())
            },
        )
    }

    #[test]
    fn exact_market_projection_and_direct_callback_prefix_reproduce_strategy_state() {
        let f = fixture();
        qualify(&f, &f.evidence.receipt, Candidate::new("open")).unwrap();
        let mut candidate = Candidate::new("open");
        candidate.divergent = true;
        assert!(matches!(
            qualify(&f, &f.evidence.receipt, candidate),
            Err(TimerCheckpointInspectionError::State)
        ));
        let candidate = Candidate::new("wrong opening");
        let initialized = candidate.initialized.clone();
        assert!(matches!(
            qualify(&f, &f.evidence.receipt, candidate),
            Err(TimerCheckpointInspectionError::State)
        ));
        assert_eq!(initialized.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn combined_attachment_is_canonical_and_independently_selected() {
        use crate::timer_checkpoint_attachment::{
            TimerAttachmentSelection, attachment_sha256, decode_attachment, encode_attachment,
        };
        use apexes_strategy::{
            PeriodicExecutionPrefix,
            periodic_journal::{PeriodicFillRow, PeriodicJournalRows, PeriodicOrderRow},
        };
        let f = fixture();
        let rows = PeriodicJournalRows {
            orders: vec![PeriodicOrderRow {
                id: f.snapshot.orders[0].id.0,
                intent: 1,
                terminal_sequence: Some(1),
                sha256: [1; 32],
            }],
            fills: f
                .snapshot
                .fills
                .iter()
                .enumerate()
                .map(|(i, fill)| PeriodicFillRow {
                    id: fill.id,
                    order_id: fill.order_id,
                    delivery_sequence: i as i64 + 1,
                    sha256: [2; 32],
                })
                .collect(),
        };
        let execution = PeriodicExecutionPrefix {
            owner_sha256: "a".repeat(64),
            run_scope: f.boundary.run_scope,
            last_intent: 1,
            fill_sequence: 2,
            terminal_sequence: 1,
            order_count: 1,
            fill_count: 2,
            journal_sha256: rows.journal_sha256(),
            rows,
            ems: None,
        };
        let selected = TimerAttachmentSelection {
            predecessor: &f.previous,
            closing: &f.boundary.checkpoint,
            execution: &execution,
            timer: &f.evidence.receipt,
            scope: &scope(),
        };
        let market = CapturedObservations::decode_durable(
            f.snapshot.capture.as_ref().unwrap(),
            f.previous.cursor,
            f.boundary.checkpoint.cursor,
        )
        .unwrap();
        let bytes = encode_attachment(&selected, &market, &f.evidence).unwrap();
        let digest = attachment_sha256(&bytes);
        let (decoded, timers) = decode_attachment(&bytes, &digest, &selected).unwrap();
        assert_eq!(
            decoded.encode_durable().unwrap(),
            market.encode_durable().unwrap()
        );
        assert_eq!(timers, f.evidence);
        assert!(decode_attachment(&bytes, &"0".repeat(64), &selected).is_err());
        for mut changed in [
            bytes[..bytes.len() - 1].to_vec(),
            [bytes.as_slice(), b"x"].concat(),
            bytes.clone(),
            bytes.clone(),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, mut bytes)| {
            if i == 2 {
                bytes[0] ^= 1;
            }
            if i == 3 {
                bytes[8] ^= 0x80;
            }
            bytes
        }) {
            let forged = attachment_sha256(&changed);
            assert!(decode_attachment(&changed, &forged, &selected).is_err());
            changed.clear();
        }
        let mut reordered = execution.clone();
        reordered.rows.fills[0].delivery_sequence = 2;
        reordered.rows.fills[1].delivery_sequence = 1;
        assert!(reordered.valid_rows());
        let wrong = TimerAttachmentSelection {
            execution: &reordered,
            ..selected
        };
        assert!(decode_attachment(&bytes, &digest, &wrong).is_err());
        assert!(encode_attachment(&wrong, &market, &f.evidence).is_err());
    }

    #[test]
    fn independent_selection_and_durable_discrepancies_refuse_before_timer_hooks() {
        for case in 0..6 {
            let mut f = fixture();
            let mut expected = f.evidence.receipt.clone();
            match case {
                0 => expected.sha256 = "0".repeat(64),
                1 => f.snapshot.fill_delivery_order.reverse(),
                2 => f.snapshot.terminal_delivery_order.clear(),
                3 => f.snapshot.accepted_intents[0].1 = Decimal::TWO,
                4 => {
                    // Structurally valid, independently reselected evidence,
                    // but wrong market prefix for this actual fill.
                    f.evidence.rows[0].after_turn = 0;
                    f.evidence.rows[0].at = at(2);
                    f.evidence.receipt = SupplementalTimerReceipt::build(
                        &f.evidence.pending,
                        &scope(),
                        &f.evidence.rows,
                    )
                    .unwrap();
                    expected = f.evidence.receipt.clone();
                }
                _ => f.boundary.capture_sha256 = Some("0".repeat(64)),
            }
            let candidate = Candidate::new("open");
            let initialized = candidate.initialized.clone();
            assert!(qualify(&f, &expected, candidate).is_err(), "case {case}");
            assert_eq!(initialized.load(Ordering::SeqCst), 0, "case {case}");
        }
    }
}
