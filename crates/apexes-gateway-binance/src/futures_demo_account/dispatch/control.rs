//! Operator-controlled drain, authenticated lookup and single-order
//! cancellation. Never cancel all, never retry an ambiguous mutation,
//! and never turn exchange absence into a cleared ownership marker.

use super::super::reconciliation::cancellation_ack;
use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DemoOperatorState {
    Observing,
    Ready,
    Working,
    Draining,
    Stopped,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DemoOperatorSnapshot {
    pub state: DemoOperatorState,
    pub pending_order: Option<OrderId>,
    pub verified_exchange_id: Option<i64>,
    pub cancel_attempted: bool,
    pub position_quantity: Decimal,
    pub durable_unresolved: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum DemoCancelOutcome {
    /// The order was already terminal on authenticated lookup.
    AlreadySettled(Box<DemoSessionUpdate>),
    /// A matching cancel ACK only. Fills/status require reconciliation.
    Acknowledged { order_id: OrderId, exchange_id: i64 },
    /// Unknown mutation outcome. Do not repeat DELETE.
    Uncertain { order_id: OrderId, exchange_id: i64 },
}

fn state(
    ended: bool,
    draining: bool,
    pending: bool,
    phase: FuturesDemoOwnershipPhase,
) -> DemoOperatorState {
    if ended {
        DemoOperatorState::Stopped
    } else if draining {
        DemoOperatorState::Draining
    } else if pending {
        DemoOperatorState::Working
    } else if phase == FuturesDemoOwnershipPhase::Observing {
        DemoOperatorState::Observing
    } else {
        DemoOperatorState::Ready
    }
}

/// Cancel only a confirmed, still-working, exact native client order.
/// Both IDs are pinned by a fresh independent authenticated lookup.
/// No caller-controlled request path, query fragment or account scope.
fn cancel_query(
    order: &Order,
    exchange_id: i64,
    timestamp: i64,
) -> Result<String, DemoDispatchError> {
    if exchange_id <= 0
        || timestamp <= 0
        || order.id.0.is_nil()
        || order.exchange_order_id.as_deref() != Some(exchange_id.to_string().as_str())
        || !matches!(
            order.status,
            OrderStatus::New | OrderStatus::PartiallyFilled
        )
        || order.filled_quantity < Decimal::ZERO
        || order.filled_quantity >= order.quantity
        || !apexes_core::order::reduce_only_scope(
            order.asset_class,
            order.venue,
            &order.symbol,
            order.order_type,
            order.quantity,
            order.price,
            order.stop_price,
        )
    {
        return Err(DemoDispatchError::Configuration);
    }
    Ok(format!(
        "symbol={}&orderId={exchange_id}&origClientOrderId={}&timestamp={timestamp}&recvWindow=5000",
        order.symbol, order.id.0
    ))
}

impl PrivatePump {
    pub(super) fn healthy(&self) -> Result<(), DemoDispatchError> {
        if self.task.is_finished() || self.events.is_closed() {
            return Err(DemoDispatchError::Stream);
        }
        Ok(())
    }
}

impl BinanceFuturesDemoAccount {
    async fn cancel_once(&self, order: &Order, exchange_id: i64, pump: &PrivatePump) -> bool {
        let start = Instant::now();
        let before = Utc::now().timestamp_millis();
        let Ok(clock) = self.get::<Clock>("/fapi/v1/time", None).await else {
            return false;
        };
        let after = Utc::now().timestamp_millis();
        if check_clock(clock.server_time, before, after, start.elapsed()).is_err()
            || pump.healthy().is_err()
        {
            return false;
        }
        let Ok(query) = cancel_query(order, exchange_id, after) else {
            return false;
        };
        let signature = sign_query_string(&self.secret, &query);
        let Ok(mut response) = self
            .client
            .delete(format!(
                "{}/fapi/v1/order?{query}&signature={signature}",
                self.host()
            ))
            .header("X-MBX-APIKEY", self.api_key.clone())
            .send()
            .await
        else {
            return false;
        };
        if response.status() != reqwest::StatusCode::OK
            || response
                .content_length()
                .is_some_and(|n| n > MAX_BODY as u64)
        {
            return false;
        }
        let mut body = Vec::new();
        loop {
            match response.chunk().await {
                Ok(Some(chunk)) if chunk.len() <= MAX_BODY - body.len() => {
                    body.extend_from_slice(&chunk)
                }
                Ok(None) => break,
                _ => return false,
            }
        }
        cancellation_ack(&body, order, exchange_id, Utc::now().timestamp_millis())
    }
}

impl DemoDispatchSession {
    /// Local observation only, never authoritative exchange status.
    pub fn operator_snapshot(&self) -> DemoOperatorSnapshot {
        let phase = self.lease.phase();
        DemoOperatorSnapshot {
            state: state(
                self.ended || self.pump.healthy().is_err(),
                self.draining,
                self.pending.is_some(),
                phase,
            ),
            pending_order: self.pending_order(),
            verified_exchange_id: self.pending.as_ref().and_then(|p| p.ack),
            cancel_attempted: self.pending.as_ref().is_some_and(|p| p.cancel_attempted),
            position_quantity: self.position_quantity(),
            durable_unresolved: phase == FuturesDemoOwnershipPhase::ExecutionUnresolved,
        }
    }

    /// Irreversible in-session drain: no further opening OR reducing
    /// submissions. Does not flatten, cancel or clear durable ownership.
    pub fn begin_drain(&mut self) {
        self.draining = true;
    }

    /// Explicit authenticated REST reconciliation for a known pending
    /// client UUID, including lost submission/cancellation ACKs. It
    /// never fabricates a private event. Requires the original live
    /// stream, actual writer lease and exact durable prefix.
    pub async fn reconcile_pending(&mut self) -> Result<DemoSessionUpdate, DemoDispatchError> {
        if self.ended {
            return Err(DemoDispatchError::Ended);
        }
        self.pump.healthy()?;
        if self.pump.staged.is_some() {
            return Err(DemoDispatchError::Pending);
        }
        if self.pending.is_none() {
            return Err(DemoDispatchError::Pending);
        }
        self.ended = true;
        let result = self.lookup_pending().await;
        if result.is_ok() {
            self.ended = false;
        }
        result
    }

    async fn lookup_pending(&mut self) -> Result<DemoSessionUpdate, DemoDispatchError> {
        let pending = self.pending.as_ref().ok_or(DemoDispatchError::Pending)?;
        let id = pending.id;
        let exchange_id = pending.ack;
        let receipt = self
            .account
            .lookup_and_commit_owned_order(
                &self.pump.scope,
                &self.policy,
                &self.configuration_sha256,
                &mut self.lease,
                id,
                exchange_id,
            )
            .await
            .map_err(|_| DemoDispatchError::Durable)?;
        let exchange_id = receipt
            .order
            .exchange_order_id
            .as_deref()
            .and_then(|id| id.parse::<i64>().ok())
            .filter(|n| *n > 0)
            .ok_or(DemoDispatchError::Foreign)?;
        self.pump.healthy()?;
        self.apply_receipt(receipt, id, exchange_id, false).await
    }

    /// Operator-only cancellation. First drain, then authenticate and
    /// commit current order history. If still working, issue exactly
    /// one DELETE against its pinned identity. Set the attempt latch
    /// before I/O; cancellation of the future ends the session.
    pub async fn cancel_pending(&mut self) -> Result<DemoCancelOutcome, DemoDispatchError> {
        if self.ended {
            return Err(DemoDispatchError::Ended);
        }
        self.pump.healthy()?;
        if self.pump.staged.is_some() {
            return Err(DemoDispatchError::Pending);
        }
        let pending = self.pending.as_ref().ok_or(DemoDispatchError::Pending)?;
        if pending.cancel_attempted {
            return Err(DemoDispatchError::CancelAttempted);
        }
        self.draining = true;
        self.ended = true;
        let result = self.cancel_inner().await;
        if result.is_ok() {
            self.ended = false;
        }
        result
    }

    async fn cancel_inner(&mut self) -> Result<DemoCancelOutcome, DemoDispatchError> {
        let update = self.lookup_pending().await?;
        let order = match update {
            DemoSessionUpdate::Settled { .. } => {
                return Ok(DemoCancelOutcome::AlreadySettled(Box::new(update)));
            }
            DemoSessionUpdate::OrderCommitted { order, .. } => order,
            DemoSessionUpdate::AccountObserved | DemoSessionUpdate::FundingSettled(_) => {
                return Err(DemoDispatchError::Foreign);
            }
        };
        let pending = self.pending.as_mut().ok_or(DemoDispatchError::Foreign)?;
        let exchange_id = pending.ack.ok_or(DemoDispatchError::Foreign)?;
        if pending.id != order.id || pending.cancel_attempted {
            return Err(DemoDispatchError::Foreign);
        }
        // Verify scope and exact query before latching the one mutation.
        cancel_query(&order, exchange_id, Utc::now().timestamp_millis())?;
        pending.cancel_attempted = true;
        self.lease
            .verify()
            .await
            .map_err(|_| DemoDispatchError::Durable)?;
        self.pump.healthy()?;
        let acknowledged = self
            .account
            .cancel_once(&order, exchange_id, &self.pump)
            .await;
        Ok(if acknowledged {
            DemoCancelOutcome::Acknowledged {
                order_id: order.id,
                exchange_id,
            }
        } else {
            DemoCancelOutcome::Uncertain {
                order_id: order.id,
                exchange_id,
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::AssetClass;
    use rust_decimal_macros::dec;
    use serde_json::json;

    const NOW: i64 = 1_800_000_000_000;
    fn working() -> Order {
        let now = Utc.timestamp_millis_opt(NOW).single().unwrap();
        Order {
            id: OrderId(Uuid::new_v4()),
            exchange_order_id: Some("42".into()),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Perpetual,
            side: Side::Sell,
            order_type: OrderType::Limit,
            quantity: dec!(2),
            price: Some(dec!(100)),
            stop_price: None,
            leverage: Some(dec!(2)),
            margin_mode: Some(MarginMode::Isolated),
            reduce_only: true,
            filled_quantity: dec!(1),
            status: OrderStatus::PartiallyFilled,
            created_at: now,
            updated_at: now,
        }
    }

    #[test]
    fn operator_state_never_reports_ready_after_drain_or_stop() {
        use DemoOperatorState::*;
        use FuturesDemoOwnershipPhase::ExecutionUnresolved;
        assert_eq!(
            state(false, false, false, FuturesDemoOwnershipPhase::Observing),
            DemoOperatorState::Observing
        );
        assert_eq!(state(false, false, false, ExecutionUnresolved), Ready);
        assert_eq!(state(false, false, true, ExecutionUnresolved), Working);
        for pending in [true, false] {
            assert_eq!(state(false, true, pending, ExecutionUnresolved), Draining);
            assert_eq!(state(true, true, pending, ExecutionUnresolved), Stopped);
        }
    }

    #[test]
    fn cancellation_wire_is_exact_and_scoped_to_both_ids() {
        let o = working();
        let q = cancel_query(&o, 42, NOW).unwrap();
        assert_eq!(
            q,
            format!(
                "symbol=BTCUSDT&orderId=42&origClientOrderId={}&timestamp={NOW}&recvWindow=5000",
                o.id.0
            )
        );
        assert!(!q.contains("quantity"));
        assert!(!q.contains("reduceOnly"));
        assert!(!q.contains("cancelAll"));
    }

    #[test]
    fn cancellation_refuses_terminal_unknown_and_foreign_identity() {
        let o = working();
        assert!(cancel_query(&o, 43, NOW).is_err());
        assert!(cancel_query(&o, 42, 0).is_err());
        for status in [
            OrderStatus::Filled,
            OrderStatus::Cancelled,
            OrderStatus::Rejected,
        ] {
            let mut bad = o.clone();
            bad.status = status;
            assert!(cancel_query(&bad, 42, NOW).is_err());
        }
        for identity in [None, Some("042".into()), Some("0".into())] {
            let mut bad = o.clone();
            bad.exchange_order_id = identity;
            assert!(cancel_query(&bad, 42, NOW).is_err());
        }
        let mut bad = o.clone();
        bad.symbol = "BTCUSDT&orderId=99".into();
        assert!(cancel_query(&bad, 42, NOW).is_err());
        let mut bad = o.clone();
        bad.asset_class = AssetClass::Spot;
        assert!(cancel_query(&bad, 42, NOW).is_err());
        let mut bad = o.clone();
        bad.filled_quantity = bad.quantity;
        assert!(cancel_query(&bad, 42, NOW).is_err());
    }

    #[test]
    fn cancellation_ack_does_not_prove_committed_fill_or_wallet_state() {
        let o = working();
        let body = json!({"orderId":42,"clientOrderId":o.id.0.to_string(),
            "symbol":"BTCUSDT","side":"SELL","type":"LIMIT","origType":"LIMIT",
            "positionSide":"BOTH","reduceOnly":true,"closePosition":false,
            "origQty":"2","price":"100","stopPrice":"0","executedQty":"1.5",
            "status":"CANCELED","time":NOW,"updateTime":NOW+1});
        assert!(cancellation_ack(
            body.to_string().as_bytes(),
            &o,
            42,
            NOW + 1
        ));
        // ACK validation deliberately returns only a boolean and leaves
        // the original durable fill prefix and order status untouched.
        assert_eq!(o.status, OrderStatus::PartiallyFilled);
        assert_eq!(o.filled_quantity, Decimal::ONE);
    }

    #[tokio::test]
    async fn cancellation_can_observe_queued_events_but_not_closed_stream() {
        let (sender, events) = mpsc::channel(1);
        let pump = PrivatePump {
            scope: DemoUserScope::new(
                "DemoApiKeyFixture123456789",
                "BTCUSDT",
                MarginMode::Isolated,
            )
            .unwrap(),
            events,
            staged: None,
            task: tokio::spawn(std::future::pending::<()>()),
        };
        sender
            .try_send(DemoPrivateObservation {
                event_ms: NOW,
                transaction_ms: NOW,
                event: DemoPrivateEvent::Account(DemoAccountDelta {
                    reason: DemoAccountReason::Order,
                    balance: None,
                    position: None,
                }),
            })
            .unwrap();
        assert_eq!(pump.healthy(), Ok(()));
        assert_eq!(pump.quiet(), Err(DemoDispatchError::Pending));
        drop(sender);
        assert_eq!(pump.healthy(), Err(DemoDispatchError::Stream));
    }
}
