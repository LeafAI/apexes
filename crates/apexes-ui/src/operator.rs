//! Operator console state: everything the console decides, with no
//! rendering and no networking, so the safety rules are unit-testable.
//!
//! The rules (the point of this module):
//! - **Halt is one click.** Stopping trading must never sit behind a
//!   confirmation dialog.
//! - **Anything that adds risk or destroys state needs a second click:**
//!   resuming trading, halt-with-flatten (fires market orders), stopping the
//!   session.
//! - **A viewer cannot command**, and the console says so instead of
//!   pretending: no command is produced.
//! - **Nothing is sent while disconnected**, so a stale click can never be
//!   replayed against a reconnected engine.

use chrono::{DateTime, Utc};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;
#[path = "operator/parameter_requests.rs"]
mod parameter_requests;
pub use parameter_requests::PendingParameter;
use parameter_requests::{Admission, ParameterObservation};

use apexes_backtest::{SessionCommand, SessionSnapshot};
use apexes_core::{OrderType, Side};
use apexes_engine::{EngineStatus, SessionMessage};
use rust_decimal::Decimal;

use crate::client::ConnectionStatus;

/// Something the operator asked for.
#[derive(Debug, Clone, PartialEq)]
pub enum OperatorAction {
    /// Stop new orders and cancel resting ones.
    Halt,
    /// Halt, then close open futures positions with market orders.
    HaltAndFlatten,
    /// Release the halt.
    ResumeTrading,
    /// Pause/resume strategy dispatch (does not touch orders).
    PauseStrategy,
    ResumeStrategy,
    /// Terminate the session without cancelling venue orders.
    Stop,
    /// Cancel resting orders and verify the live scope before termination.
    StopAndCancel,
    SetParam {
        name: String,
        value: Decimal,
    },
    ManualOrder {
        symbol: String,
        side: Side,
        order_type: OrderType,
        quantity: Decimal,
        price: Option<Decimal>,
    },
    CancelOrder {
        order_id: String,
    },
    UpdateRiskLimits {
        limits: apexes_risk::RiskLimits,
    },
}

impl OperatorAction {
    /// Whether this needs an explicit confirmation before being sent.
    pub fn needs_confirmation(&self) -> bool {
        matches!(
            self,
            OperatorAction::HaltAndFlatten
                | OperatorAction::ResumeTrading
                | OperatorAction::Stop
                | OperatorAction::StopAndCancel
                | OperatorAction::ManualOrder { .. }
                | OperatorAction::CancelOrder { .. }
                | OperatorAction::UpdateRiskLimits { .. }
        )
    }

    /// Operator-facing explanation shown while awaiting confirmation.
    pub fn warning(&self) -> &'static str {
        match self {
            OperatorAction::HaltAndFlatten => {
                "Halt trading, cancel all orders and CLOSE all open futures positions with market orders?"
            }
            OperatorAction::ResumeTrading => "Resume trading? New orders will be accepted again.",
            OperatorAction::Stop => {
                "Stop this session? Resting venue orders and holdings may remain; use Cancel + stop to verify cancellation first."
            }
            OperatorAction::StopAndCancel => {
                "Halt, cancel managed orders and stop only after scoped exchange readback is empty? Positions and Spot holdings remain."
            }
            OperatorAction::ManualOrder { .. } => {
                "Submit this manual order to the live exchange? It will pass through the session risk checks."
            }
            OperatorAction::CancelOrder { .. } => {
                "Cancel this working exchange order? A fill may race with cancellation."
            }
            OperatorAction::UpdateRiskLimits { .. } => {
                "Apply these validated risk limits to the running live session?"
            }
            _ => "",
        }
    }

    fn command(&self) -> SessionCommand {
        match self {
            OperatorAction::Halt => SessionCommand::Halt {
                reason: "operator console".to_string(),
                flatten: false,
            },
            OperatorAction::HaltAndFlatten => SessionCommand::Halt {
                reason: "operator console (flatten)".to_string(),
                flatten: true,
            },
            OperatorAction::ResumeTrading => SessionCommand::ResumeTrading,
            OperatorAction::PauseStrategy => SessionCommand::Pause,
            OperatorAction::ResumeStrategy => SessionCommand::Resume,
            OperatorAction::Stop => SessionCommand::Stop,
            OperatorAction::StopAndCancel => SessionCommand::StopAndCancel,
            OperatorAction::SetParam { name, value } => SessionCommand::SetParam {
                name: name.clone(),
                value: *value,
            },
            OperatorAction::ManualOrder {
                symbol,
                side,
                order_type,
                quantity,
                price,
            } => SessionCommand::ManualOrder {
                symbol: symbol.clone(),
                side: *side,
                order_type: *order_type,
                quantity: *quantity,
                price: *price,
            },
            OperatorAction::CancelOrder { order_id } => SessionCommand::CancelOrder {
                order_id: order_id.clone(),
            },
            OperatorAction::UpdateRiskLimits { limits } => SessionCommand::UpdateRiskLimits {
                limits: limits.clone(),
            },
        }
    }
}

/// Result of asking the state machine to perform an action.
#[derive(Debug, Clone, PartialEq)]
pub enum Requested {
    /// Send this command now.
    Send(SessionCommand),
    /// Waiting for the operator to confirm (see `pending`).
    NeedsConfirmation,
    /// Refused; the reason is also in `notice`.
    Refused(String),
}

#[derive(Debug, Default)]
pub struct OperatorState {
    pub connection: ConnectionStatus,
    pub snapshot: Option<SessionSnapshot>,
    pub status: Option<EngineStatus>,
    pub monitoring: crate::operator_monitoring::OperatorMonitoring,
    /// Local acknowledgements for currently active monitoring alerts.
    pub acknowledged_alerts: BTreeSet<String>,
    /// Latest refusal/engine error, shown until the next successful action.
    pub notice: Option<String>,
    /// An action awaiting the operator's confirmation.
    pub pending: Option<OperatorAction>,
    /// Text being typed into each parameter's edit box.
    pub param_edits: BTreeMap<String, String>,
    /// Values sent to the engine but not yet confirmed by a later snapshot.
    /// Enqueueing a command is not proof that the strategy accepted it.
    pub pending_params: BTreeMap<String, PendingParameter>,
    parameter_observation: ParameterObservation,
    /// Which chart the card shows. Kept here so it survives tab switches.
    pub chart: crate::chart_view::ChartView,
    /// The engine this console talks to, for the connection's hover text.
    pub engine_url: String,
    pub manual_order_symbol: String,
    pub manual_order_quantity: String,
    pub manual_order_price: String,
    pub manual_order_side: String,
    pub manual_order_type: String,
    pub risk_limit_edits: BTreeMap<String, String>,
    risk_limits_last_snapshot: Option<apexes_risk::RiskLimits>,
    risk_limits_session_id: Option<String>,
}

impl OperatorState {
    pub fn set_connection(&mut self, connection: ConnectionStatus) {
        if self.connection != connection {
            self.monitoring.reset();
        }
        self.connection = connection;
        if connection != ConnectionStatus::Connected {
            // Whatever was awaiting confirmation belongs to a session we
            // can no longer vouch for; a stale status must not linger.
            self.pending = None;
            self.reset_parameters();
            self.status = None;
        }
    }

    /// Drop all state derived from an earlier socket. Preserve local
    /// preferences (monitor thresholds, acknowledgements and chart choice).
    pub fn reset_transport(&mut self) {
        self.set_connection(ConnectionStatus::Disconnected);
        self.snapshot = None;
        self.status = None;
        self.monitoring.reset();
        self.pending = None;
        self.reset_parameters();
        self.risk_limit_edits.clear();
        self.risk_limits_last_snapshot = None;
        self.risk_limits_session_id = None;
        self.manual_order_symbol.clear();
        self.manual_order_quantity.clear();
        self.manual_order_price.clear();
        self.manual_order_side.clear();
        self.manual_order_type.clear();
        self.notice = Some("connection changed; review current engine state before acting".into());
    }

    fn reset_parameters(&mut self) {
        self.pending_params.clear();
        self.param_edits.clear();
        self.parameter_observation = ParameterObservation::default();
    }

    fn uncertain_parameters(&mut self) {
        for pending in self.pending_params.values_mut() {
            pending.mark_uncertain();
        }
    }

    fn observe_parameters(
        &mut self,
        snapshot: &SessionSnapshot,
        now: Instant,
        wall: DateTime<Utc>,
    ) {
        if self
            .snapshot
            .as_ref()
            .is_some_and(|previous| previous.identity != snapshot.identity)
        {
            self.reset_parameters();
        }
        if !self.connected() {
            self.reset_parameters();
            return;
        }
        let admission =
            self.parameter_observation
                .admit(self.snapshot.as_ref(), snapshot, now, wall);
        match admission {
            Admission::Refused => {
                self.param_edits.clear();
                self.uncertain_parameters();
            }
            Admission::Duplicate => {}
            Admission::New => {
                // Preserve drafts only while their previously displayed value
                // remains unchanged. Another operator's change invalidates it.
                self.param_edits.retain(|name, _| {
                    snapshot.params.get(name).is_some_and(|value| {
                        self.snapshot
                            .as_ref()
                            .is_none_or(|prior| prior.params.get(name) == Some(value))
                    })
                });
                self.pending_params
                    .retain(|name, pending| !pending.observes(snapshot, name));
                for (name, pending) in &mut self.pending_params {
                    if !snapshot.params.contains_key(name) {
                        pending.mark_uncertain();
                    }
                }
            }
        }
    }

    pub fn parameters_fresh(&self) -> bool {
        self.parameters_fresh_at(Instant::now(), Utc::now())
    }

    fn parameters_fresh_at(&self, now: Instant, wall: DateTime<Utc>) -> bool {
        self.can_command()
            && self
                .parameter_observation
                .fresh(self.snapshot.as_ref(), now, wall)
    }

    pub fn can_review_parameter(&self, name: &str) -> bool {
        self.can_review_parameter_at(name, Instant::now(), Utc::now())
    }

    fn can_review_parameter_at(&self, name: &str, now: Instant, wall: DateTime<Utc>) -> bool {
        self.parameters_fresh_at(now, wall)
            && self.snapshot.as_ref().is_some_and(|snapshot| {
                self.pending_params
                    .get(name)
                    .is_some_and(|pending| pending.can_review(snapshot, now))
            })
    }

    pub fn review_parameter(&mut self, name: &str) {
        self.review_parameter_at(name, Instant::now(), Utc::now());
    }

    fn review_parameter_at(&mut self, name: &str, now: Instant, wall: DateTime<Utc>) {
        if self.can_review_parameter_at(name, now, wall) {
            self.pending_params.remove(name);
            self.param_edits.remove(name);
            self.notice = Some(
                "Current parameter observation reviewed; previous command outcome is not proven."
                    .into(),
            );
        }
    }

    /// A local queue rejection proves this command was not queued, unlike
    /// an engine error or a lost transport after an accepted enqueue.
    pub fn parameter_not_queued(&mut self, name: &str, value: Decimal) {
        if self
            .pending_params
            .get(name)
            .is_some_and(|pending| pending.value == value)
        {
            self.pending_params.remove(name);
            self.param_edits.insert(name.to_owned(), value.to_string());
        }
    }

    fn request_parameter_at(
        &mut self,
        name: String,
        value: Decimal,
        now: Instant,
        wall: DateTime<Utc>,
    ) -> Requested {
        if !self.parameters_fresh_at(now, wall) {
            return self.refuse("strategy parameter tuning requires a fresh engine observation");
        }
        if self.pending_params.contains_key(&name) {
            return self.refuse(
                "previous parameter request remains unresolved; review its current value first",
            );
        }
        let snapshot = self.snapshot.as_ref().expect("fresh snapshot");
        let Some(current) = snapshot.params.get(&name) else {
            return self.refuse("parameter is no longer present in the engine snapshot");
        };
        if *current == value {
            return self.refuse("requested value already matches the current observation");
        }
        self.pending_params.insert(
            name.clone(),
            PendingParameter::new(value, snapshot.timestamp, now),
        );
        self.param_edits.remove(&name);
        self.pending = None;
        self.notice = None;
        Requested::Send(SessionCommand::SetParam { name, value })
    }

    /// Folds one engine message into the state.
    pub fn apply(&mut self, message: SessionMessage) {
        match message {
            // The engine's "nothing pushed yet" value is not account state.
            SessionMessage::Snapshot(snapshot) if snapshot.is_placeholder() => {}
            SessionMessage::Snapshot(snapshot) => {
                self.notice = snapshot.operator_notice.clone();
                let session_id = snapshot
                    .identity
                    .as_ref()
                    .map(|identity| identity.session_id.clone());
                if self.risk_limits_session_id.is_some()
                    && session_id != self.risk_limits_session_id
                {
                    // A confirmation belongs to the session on which it was
                    // reviewed. Never carry it across a multi-session switch.
                    self.pending = None;
                    self.reset_parameters();
                    self.notice = Some("session changed; pending action was discarded".into());
                }
                if session_id != self.risk_limits_session_id
                    || snapshot.risk_limits != self.risk_limits_last_snapshot
                {
                    self.risk_limit_edits.clear();
                    if let Some(limits) = &snapshot.risk_limits {
                        for (key, value) in [
                            (
                                "max_order_quantity",
                                limits
                                    .max_order_quantity
                                    .map(|v| v.to_string())
                                    .unwrap_or_default(),
                            ),
                            (
                                "max_order_notional",
                                limits
                                    .max_order_notional
                                    .map(|v| v.to_string())
                                    .unwrap_or_default(),
                            ),
                            (
                                "max_position_per_symbol",
                                limits
                                    .max_position_per_symbol
                                    .map(|v| v.to_string())
                                    .unwrap_or_default(),
                            ),
                            (
                                "max_daily_trade_count",
                                limits
                                    .max_daily_trade_count
                                    .map(|v| v.to_string())
                                    .unwrap_or_default(),
                            ),
                            (
                                "min_account_equity",
                                limits
                                    .min_account_equity
                                    .map(|v| v.to_string())
                                    .unwrap_or_default(),
                            ),
                            (
                                "max_daily_volume",
                                limits
                                    .max_daily_volume
                                    .map(|v| v.to_string())
                                    .unwrap_or_default(),
                            ),
                        ] {
                            self.risk_limit_edits.insert(key.into(), value);
                        }
                    }
                    self.risk_limits_last_snapshot = snapshot.risk_limits.clone();
                    self.risk_limits_session_id = session_id;
                }
                self.observe_parameters(&snapshot, Instant::now(), Utc::now());
                if self.connected() {
                    self.monitoring.observe_snapshot(&snapshot);
                }
                self.snapshot = Some(snapshot);
            }
            SessionMessage::Status(status) => {
                if self.connected() {
                    self.monitoring.observe_status(std::time::Instant::now());
                }
                if self.status.as_ref().is_some_and(|previous| {
                    previous.actor != status.actor || previous.role != status.role
                }) {
                    self.parameter_observation.invalidate();
                    self.param_edits.clear();
                    self.uncertain_parameters();
                }
                self.status = Some(status);
            }
            SessionMessage::Error { message } => {
                // No command correlation on the legacy wire. Do not
                // guess which in-flight request was refused.
                self.uncertain_parameters();
                self.notice = Some(message);
            }
            SessionMessage::Command(_) => {} // never sent to clients
        }
    }

    pub fn connected(&self) -> bool {
        self.connection == ConnectionStatus::Connected
    }

    pub fn acknowledge_alert(&mut self, id: String) {
        if !id.trim().is_empty() && id.len() <= 512 {
            self.acknowledged_alerts.insert(id);
        }
    }

    pub fn retain_active_alerts(&mut self, active_ids: &BTreeSet<&str>) {
        self.acknowledged_alerts
            .retain(|id| active_ids.contains(id.as_str()));
    }

    /// True only once the engine has said this connection is an operator.
    pub fn can_command(&self) -> bool {
        self.connected() && self.status.as_ref().is_some_and(|s| s.role == "operator")
    }

    pub fn halted(&self) -> bool {
        self.status.as_ref().is_some_and(|s| s.halted)
    }

    /// Older engines and non-live sessions expose no managed health state.
    /// The endpoint independently enforces the same policy.
    pub fn can_cancel_and_stop(&self) -> bool {
        self.can_command()
            && self.status.as_ref().is_some_and(|s| {
                s.resume_blocked
                    && !s.flatten_requested
                    && matches!(
                        s.health_state.as_deref(),
                        Some("Running" | "Degraded" | "Halted")
                    )
            })
    }

    pub fn paused(&self) -> bool {
        self.snapshot.as_ref().is_some_and(|s| s.paused)
    }

    /// The operator asked for `action`.
    pub fn request(&mut self, action: OperatorAction) -> Requested {
        if !self.connected() {
            return self.refuse("not connected to the engine");
        }
        if !self.can_command() {
            return self.refuse("read-only: your token is a viewer");
        }
        if let OperatorAction::SetParam { name, value } = action {
            return self.request_parameter_at(name, value, Instant::now(), Utc::now());
        }
        if matches!(action, OperatorAction::StopAndCancel) && !self.can_cancel_and_stop() {
            return self.refuse(
                "cancel-and-stop requires a managed live session outside startup and flatten",
            );
        }
        if action.needs_confirmation() {
            self.pending = Some(action);
            return Requested::NeedsConfirmation;
        }
        self.pending = None;
        self.notice = None;
        Requested::Send(action.command())
    }

    /// Request a manual live order. Market requires no price; Limit and
    /// post-only LimitMaker require a positive price.
    pub fn request_manual_order(
        &mut self,
        symbol: &str,
        side: Side,
        order_type: OrderType,
        quantity: Decimal,
        price: Option<Decimal>,
    ) -> Requested {
        if !self
            .snapshot
            .as_ref()
            .and_then(|s| s.identity.as_ref())
            .is_some_and(|i| i.mode == "live")
        {
            return self.refuse("manual order entry is available only for a live session");
        }
        let valid = !symbol.trim().is_empty()
            && symbol.trim().len() <= 64
            && quantity > Decimal::ZERO
            && match order_type {
                OrderType::Market => price.is_none(),
                OrderType::Limit | OrderType::LimitMaker => {
                    price.is_some_and(|value| value > Decimal::ZERO)
                }
                _ => false,
            };
        if !valid {
            return self.refuse("invalid manual order: enter a symbol, positive quantity and a valid Market/Limit/LimitMaker price");
        }
        self.request(OperatorAction::ManualOrder {
            symbol: symbol.trim().to_ascii_uppercase(),
            side,
            order_type,
            quantity,
            price,
        })
    }

    /// A cancel request is tied to an order that is still in the latest
    /// authoritative open-order snapshot, not an arbitrary caller ID.
    pub fn request_cancel_order(&mut self, order_id: &str) -> Requested {
        if !self
            .snapshot
            .as_ref()
            .and_then(|s| s.identity.as_ref())
            .is_some_and(|i| i.mode == "live")
        {
            return self.refuse("order cancellation is available only for a live session");
        }
        let exists = self.snapshot.as_ref().is_some_and(|snapshot| {
            snapshot
                .open_orders
                .iter()
                .any(|order| order.id == order_id)
        });
        if !exists {
            return self
                .refuse("order is no longer reported as working; refresh before cancelling");
        }
        self.request(OperatorAction::CancelOrder {
            order_id: order_id.to_string(),
        })
    }

    pub fn request_risk_limit_update(&mut self, limits: apexes_risk::RiskLimits) -> Requested {
        if !self
            .snapshot
            .as_ref()
            .and_then(|s| s.identity.as_ref())
            .is_some_and(|i| i.mode == "live")
        {
            return self.refuse("risk-limit editing is available only for a live session");
        }
        if let Err(field) = apexes_risk::LimitChecker::validate_live(&limits) {
            return self.refuse(&format!(
                "invalid live risk limit: {field} must remain positive/configured"
            ));
        }
        self.request(OperatorAction::UpdateRiskLimits { limits })
    }

    /// The operator confirmed the pending action.
    pub fn confirm(&mut self) -> Option<SessionCommand> {
        let action = self.pending.take()?;
        // Re-check at the moment of confirmation: the connection or role may
        // have changed while the dialog was open.
        if !self.can_command() {
            self.notice = Some("not connected as an operator; nothing sent".to_string());
            return None;
        }
        let live_session = self
            .snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.identity.as_ref())
            .is_some_and(|identity| identity.mode == "live");
        match &action {
            OperatorAction::StopAndCancel if !self.can_cancel_and_stop() => {
                self.notice = Some(
                    "cancel-and-stop is no longer available; review current live status".into(),
                );
                return None;
            }
            OperatorAction::ManualOrder { .. } | OperatorAction::CancelOrder { .. }
                if !live_session =>
            {
                self.notice = Some("selected session is no longer live; nothing sent".into());
                return None;
            }
            OperatorAction::UpdateRiskLimits { limits } => {
                if !live_session {
                    self.notice = Some("selected session is no longer live; nothing sent".into());
                    return None;
                }
                if let Err(field) = apexes_risk::LimitChecker::validate_live(limits) {
                    self.notice = Some(format!("invalid live risk limit: {field}; nothing sent"));
                    return None;
                }
            }
            _ => {}
        }
        if let OperatorAction::CancelOrder { order_id } = &action
            && !self.snapshot.as_ref().is_some_and(|snapshot| {
                snapshot
                    .open_orders
                    .iter()
                    .any(|order| &order.id == order_id)
            })
        {
            self.notice = Some("order is no longer reported as working; nothing sent".to_string());
            return None;
        }
        self.notice = None;
        Some(action.command())
    }

    pub fn cancel(&mut self) {
        self.pending = None;
    }

    fn refuse(&mut self, reason: &str) -> Requested {
        self.pending = None;
        self.notice = Some(reason.to_string());
        Requested::Refused(reason.to_string())
    }

    /// Parses a parameter edit box into a `SetParam` request.
    pub fn request_set_param(&mut self, name: &str) -> Requested {
        let Some(text) = self.param_edits.get(name) else {
            return self.refuse("nothing typed for that parameter");
        };
        if !self
            .snapshot
            .as_ref()
            .is_some_and(|snapshot| snapshot.params.contains_key(name))
        {
            return self.refuse("parameter is no longer present in the engine snapshot");
        }
        match text.trim().parse::<Decimal>() {
            Ok(value) => self.request(OperatorAction::SetParam {
                name: name.to_string(),
                value,
            }),
            Err(_) => self.refuse(&format!("{text:?} is not a number")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use rust_decimal_macros::dec;
    use std::collections::HashMap;

    fn status(role: &str, halted: bool) -> EngineStatus {
        EngineStatus {
            actor: "alice".to_string(),
            role: role.to_string(),
            halted,
            halt_reason: halted.then(|| "why".to_string()),
            flatten_requested: false,
            health_state: None,
            health_reason: None,
            resume_blocked: false,
        }
    }

    fn snapshot(params: &[(&str, Decimal)], paused: bool) -> SessionSnapshot {
        SessionSnapshot {
            identity: None,
            evaluation: None,
            equity_history: Vec::new(),
            recent_orders: Vec::new(),
            price_history: Default::default(),
            equity_priced: true,
            positions: HashMap::new(),
            balances: HashMap::new(),
            equity: dec!(100),
            realized_pnl: HashMap::new(),
            margin_status: HashMap::new(),
            params: params.iter().map(|(k, v)| (k.to_string(), *v)).collect(),
            paused,
            open_orders: Vec::new(),
            risk_limits: None,
            operator_notice: None,
            timestamp: Utc::now(),
        }
    }

    fn operator() -> OperatorState {
        let mut s = OperatorState::default();
        s.set_connection(ConnectionStatus::Connected);
        s.apply(SessionMessage::Status(status("operator", false)));
        s
    }

    fn live_operator() -> OperatorState {
        let mut state = operator();
        let mut current = snapshot(&[], false);
        current.identity = Some(apexes_backtest::SessionIdentity {
            session_id: "live-session".into(),
            network: Some("testnet".into()),
            mode: "live".into(),
            strategy: "manual-test".into(),
            fee_label: None,
            equity_currency: Some("USDT".into()),
        });
        state.apply(SessionMessage::Snapshot(current));
        state
    }

    #[test]
    fn manual_order_requires_live_operator_positive_size_and_confirmation() {
        let mut state = live_operator();
        assert!(matches!(
            state.request_manual_order(
                "btcusdt",
                Side::Buy,
                OrderType::Limit,
                dec!(0.01),
                Some(dec!(50000))
            ),
            Requested::NeedsConfirmation
        ));
        assert!(
            matches!(state.confirm(), Some(SessionCommand::ManualOrder { symbol, .. }) if symbol == "BTCUSDT")
        );
        assert!(matches!(
            state.request_manual_order(
                "BTCUSDT",
                Side::Sell,
                OrderType::LimitMaker,
                dec!(0.01),
                Some(dec!(51000))
            ),
            Requested::NeedsConfirmation
        ));
        assert!(matches!(
            state.confirm(), Some(SessionCommand::ManualOrder { order_type: OrderType::LimitMaker, price: Some(price), .. }) if price == dec!(51000)
        ));
        assert!(matches!(
            state.request_manual_order("BTCUSDT", Side::Buy, OrderType::Market, dec!(0), None),
            Requested::Refused(_)
        ));
        assert!(matches!(
            state.request_manual_order(
                "BTCUSDT",
                Side::Buy,
                OrderType::Market,
                dec!(1),
                Some(dec!(100))
            ),
            Requested::Refused(_)
        ));
    }

    #[test]
    fn cancellation_is_bound_to_latest_open_order_and_rechecked_on_confirm() {
        let mut state = live_operator();
        let id = uuid::Uuid::new_v4().to_string();
        let mut current = state.snapshot.clone().unwrap();
        current.open_orders.push(apexes_backtest::OpenOrderView {
            id: id.clone(),
            symbol: "BTCUSDT".into(),
            side: "Buy".into(),
            order_type: "Limit".into(),
            quantity: dec!(1),
            filled_quantity: Decimal::ZERO,
            price: Some(dec!(50000)),
            status: "New".into(),
            created_at: Utc::now(),
        });
        state.apply(SessionMessage::Snapshot(current.clone()));
        assert_eq!(
            state.request_cancel_order(&id),
            Requested::NeedsConfirmation
        );
        current.open_orders.clear();
        state.apply(SessionMessage::Snapshot(current));
        assert_eq!(state.confirm(), None);
        assert!(state.notice.as_deref().unwrap().contains("no longer"));
    }

    #[test]
    fn live_risk_limits_require_all_mandatory_guards_and_confirmation() {
        let mut state = live_operator();
        let limits = apexes_risk::RiskLimits {
            max_order_quantity: Some(dec!(1)),
            max_order_notional: Some(dec!(100)),
            max_position_per_symbol: Some(dec!(2)),
            max_daily_trade_count: Some(10),
            min_account_equity: None,
            max_daily_volume: None,
        };
        assert_eq!(
            state.request_risk_limit_update(limits.clone()),
            Requested::NeedsConfirmation
        );
        assert!(
            matches!(state.confirm(), Some(SessionCommand::UpdateRiskLimits { limits: sent }) if sent == limits)
        );
        assert!(matches!(
            state.request_risk_limit_update(apexes_risk::RiskLimits::default()),
            Requested::Refused(_)
        ));
    }

    #[test]
    fn pending_live_mutation_is_discarded_when_operator_switches_sessions() {
        let mut state = live_operator();
        assert_eq!(
            state.request_manual_order("BTCUSDT", Side::Buy, OrderType::Market, dec!(0.01), None,),
            Requested::NeedsConfirmation
        );
        let mut other = snapshot(&[], false);
        other.identity = Some(apexes_backtest::SessionIdentity {
            session_id: "paper-session".into(),
            network: None,
            mode: "paper".into(),
            strategy: "paper-strategy".into(),
            fee_label: None,
            equity_currency: Some("USDT".into()),
        });
        state.apply(SessionMessage::Snapshot(other));
        assert!(state.pending.is_none());
        assert!(state.confirm().is_none());
        assert!(state.notice.as_deref().unwrap().contains("session changed"));
    }

    #[test]
    fn halt_is_one_click_but_risk_adding_actions_need_confirmation() {
        let mut s = operator();
        assert!(matches!(
            s.request(OperatorAction::Halt),
            Requested::Send(SessionCommand::Halt { flatten: false, .. })
        ));
        assert!(s.pending.is_none());
        assert!(matches!(
            s.request(OperatorAction::PauseStrategy),
            Requested::Send(SessionCommand::Pause)
        ));

        for action in [
            OperatorAction::HaltAndFlatten,
            OperatorAction::ResumeTrading,
            OperatorAction::Stop,
        ] {
            assert_eq!(s.request(action.clone()), Requested::NeedsConfirmation);
            assert_eq!(s.pending, Some(action.clone()));
            assert!(!action.warning().is_empty());
        }
    }

    #[test]
    fn cancel_and_stop_requires_managed_live_status_and_rechecks_confirmation() {
        let mut s = operator();
        assert!(matches!(
            s.request(OperatorAction::StopAndCancel),
            Requested::Refused(_)
        ));
        let mut live = status("operator", false);
        live.health_state = Some("Running".into());
        live.resume_blocked = true;
        s.apply(SessionMessage::Status(live.clone()));
        assert!(s.can_cancel_and_stop());
        assert_eq!(
            s.request(OperatorAction::StopAndCancel),
            Requested::NeedsConfirmation
        );
        assert_eq!(s.confirm(), Some(SessionCommand::StopAndCancel));

        assert_eq!(
            s.request(OperatorAction::StopAndCancel),
            Requested::NeedsConfirmation
        );
        live.flatten_requested = true;
        s.apply(SessionMessage::Status(live.clone()));
        assert_eq!(s.confirm(), None);
        live.flatten_requested = false;
        live.health_state = Some("Reconciling".into());
        s.apply(SessionMessage::Status(live));
        assert!(matches!(
            s.request(OperatorAction::StopAndCancel),
            Requested::Refused(_)
        ));
        assert!(
            OperatorAction::Stop
                .warning()
                .contains("Resting venue orders")
        );
    }

    #[test]
    fn confirming_sends_the_pending_command_once_and_cancel_discards_it() {
        let mut s = operator();
        s.request(OperatorAction::HaltAndFlatten);
        assert!(matches!(
            s.confirm(),
            Some(SessionCommand::Halt { flatten: true, .. })
        ));
        assert_eq!(s.confirm(), None, "a confirmation is single-use");

        s.request(OperatorAction::Stop);
        s.cancel();
        assert_eq!(s.confirm(), None);
        assert!(s.pending.is_none());
    }

    #[test]
    fn a_viewer_gets_no_commands_not_even_halt() {
        let mut s = OperatorState::default();
        s.set_connection(ConnectionStatus::Connected);
        s.apply(SessionMessage::Status(status("viewer", false)));
        assert!(!s.can_command());
        for action in [
            OperatorAction::Halt,
            OperatorAction::HaltAndFlatten,
            OperatorAction::Stop,
            OperatorAction::StopAndCancel,
            OperatorAction::SetParam {
                name: "x".into(),
                value: dec!(1),
            },
        ] {
            assert!(matches!(s.request(action), Requested::Refused(_)));
            assert!(s.pending.is_none());
        }
        assert!(s.notice.as_deref().unwrap().contains("read-only"));
    }

    #[test]
    fn nothing_is_sent_before_the_engine_has_identified_the_connection_or_while_disconnected() {
        let mut s = OperatorState::default();
        assert!(matches!(
            s.request(OperatorAction::Halt),
            Requested::Refused(_)
        ));

        // Connected but no Status frame yet: role unknown => no commands.
        s.set_connection(ConnectionStatus::Connected);
        assert!(matches!(
            s.request(OperatorAction::Halt),
            Requested::Refused(_)
        ));

        s.apply(SessionMessage::Status(status("operator", false)));
        assert!(matches!(
            s.request(OperatorAction::Halt),
            Requested::Send(_)
        ));

        s.set_connection(ConnectionStatus::Reconnecting);
        assert!(
            s.status.is_none(),
            "stale status must not outlive the connection"
        );
        assert!(matches!(
            s.request(OperatorAction::Halt),
            Requested::Refused(_)
        ));
    }

    #[test]
    fn dropping_the_connection_cancels_a_pending_confirmation() {
        let mut s = operator();
        s.request(OperatorAction::Stop);
        s.set_connection(ConnectionStatus::Disconnected);
        assert!(s.pending.is_none());
        s.set_connection(ConnectionStatus::Connected);
        s.apply(SessionMessage::Status(status("operator", false)));
        assert_eq!(
            s.confirm(),
            None,
            "a dialog from before the drop must not fire"
        );
    }

    #[test]
    fn confirmation_rechecks_that_we_can_still_command() {
        let mut s = operator();
        s.request(OperatorAction::Stop);
        // Role downgraded while the dialog was open.
        s.apply(SessionMessage::Status(status("viewer", false)));
        assert_eq!(s.confirm(), None);
        assert!(s.notice.is_some());
    }

    #[test]
    fn engine_status_and_errors_are_surfaced() {
        let mut s = operator();
        assert!(!s.halted());
        s.apply(SessionMessage::Status(status("operator", true)));
        assert!(s.halted());
        s.apply(SessionMessage::Error {
            message: "refused".into(),
        });
        assert_eq!(s.notice.as_deref(), Some("refused"));
        // A successful action clears the stale notice.
        s.request(OperatorAction::PauseStrategy);
        assert_eq!(s.notice, None);
    }

    #[test]
    fn param_edits_parse_validate_and_clear_on_send() {
        let mut s = operator();
        s.apply(SessionMessage::Snapshot(snapshot(
            &[("threshold", dec!(5))],
            false,
        )));

        s.param_edits.insert("threshold".into(), "  7.5 ".into());
        assert_eq!(
            s.request_set_param("threshold"),
            Requested::Send(SessionCommand::SetParam {
                name: "threshold".into(),
                value: dec!(7.5)
            })
        );
        assert!(s.param_edits.is_empty(), "sent edit is cleared");
        assert_eq!(
            s.pending_params.get("threshold").map(|p| p.value),
            Some(dec!(7.5))
        );
        s.apply(SessionMessage::Snapshot(snapshot(
            &[("threshold", dec!(5))],
            false,
        )));
        assert_eq!(
            s.pending_params.get("threshold").map(|p| p.value),
            Some(dec!(7.5))
        );
        s.apply(SessionMessage::Snapshot(snapshot(
            &[("threshold", dec!(7.5))],
            false,
        )));
        assert!(!s.pending_params.contains_key("threshold"));

        s.param_edits.insert("threshold".into(), "abc".into());
        assert!(matches!(
            s.request_set_param("threshold"),
            Requested::Refused(_)
        ));
        assert!(
            s.param_edits.contains_key("threshold"),
            "bad input is kept for fixing"
        );
        assert!(matches!(
            s.request_set_param("missing"),
            Requested::Refused(_)
        ));
    }

    #[test]
    fn operator_notices_from_engine_snapshots_are_visible_to_the_console() {
        let mut state = operator();
        let mut current = snapshot(&[], false);
        current.operator_notice = Some("Manual order refused by risk checks".into());
        state.apply(SessionMessage::Snapshot(current));
        assert_eq!(
            state.notice.as_deref(),
            Some("Manual order refused by risk checks")
        );
    }

    #[test]
    fn the_engines_placeholder_snapshot_is_never_shown_as_real_state() {
        let mut s = operator();
        let mut placeholder = snapshot(&[], false);
        placeholder.timestamp = chrono::DateTime::<Utc>::UNIX_EPOCH;
        s.apply(SessionMessage::Snapshot(placeholder));
        assert!(
            s.snapshot.is_none(),
            "an all-zero placeholder must not look like a flat account"
        );

        s.apply(SessionMessage::Snapshot(snapshot(&[], false)));
        assert!(s.snapshot.is_some());
    }

    #[test]
    fn snapshots_drop_edits_for_parameters_that_no_longer_exist() {
        let mut s = operator();
        s.param_edits.insert("gone".into(), "1".into());
        s.param_edits.insert("kept".into(), "2".into());
        s.apply(SessionMessage::Snapshot(snapshot(
            &[("kept", dec!(2))],
            false,
        )));
        assert!(s.param_edits.contains_key("kept") && !s.param_edits.contains_key("gone"));
        assert!(!s.paused());
        s.apply(SessionMessage::Snapshot(snapshot(&[], true)));
        assert!(s.paused());
    }
    #[test]
    fn pending_parameter_confirmation_never_crosses_a_disconnect() {
        let mut s = operator();
        s.apply(SessionMessage::Snapshot(snapshot(
            &[("threshold", dec!(5))],
            false,
        )));
        s.param_edits.insert("threshold".into(), "7".into());
        assert!(matches!(
            s.request_set_param("threshold"),
            Requested::Send(SessionCommand::SetParam { .. })
        ));
        assert!(s.pending_params.contains_key("threshold"));

        s.set_connection(ConnectionStatus::Disconnected);
        assert!(s.pending_params.is_empty());
    }

    #[test]
    fn removed_parameter_is_not_sent_from_a_stale_edit_box() {
        let mut s = operator();
        s.apply(SessionMessage::Snapshot(snapshot(
            &[("threshold", dec!(5))],
            false,
        )));
        s.param_edits.insert("threshold".into(), "7".into());
        s.apply(SessionMessage::Snapshot(snapshot(&[], false)));
        assert!(matches!(
            s.request_set_param("threshold"),
            Requested::Refused(_)
        ));
        assert!(s.pending_params.is_empty());
    }
    mod parameter_tests {
        include!("operator/parameter_tests.rs");
    }
}

#[cfg(test)]
mod alert_acknowledgement_tests {
    use super::*;

    #[test]
    fn acknowledgement_is_retained_until_its_alert_clears() {
        let mut state = OperatorState::default();
        let id = "session-a:heartbeat:stale".to_string();
        state.acknowledge_alert(id.clone());
        state.retain_active_alerts(&BTreeSet::from([id.as_str()]));
        assert!(state.acknowledged_alerts.contains(&id));
        state.retain_active_alerts(&BTreeSet::new());
        assert!(!state.acknowledged_alerts.contains(&id));
    }
}
