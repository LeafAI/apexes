//! [`CompositeRiskChecker`]: runs multiple `PreTradeCheck`/
//! `InTradeMonitor` implementations in sequence, aggregating every
//! violation from every checker into one combined result -- so a caller
//! (e.g. `run_backtest`) only needs to hold and invoke one object
//! regardless of how many individual risk rules are configured.

use std::collections::HashMap;
use std::sync::Mutex;

use apexes_core::{Fill, Order, OrderId};
use apexes_strategy::{OrderIntent, Position, PositionMarginStatus};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;

use crate::error::RiskViolation;
use crate::in_trade::InTradeMonitor;
use crate::market_condition_monitor::MarketConditionEventMonitor;
use crate::position_monitor::PositionMonitor;
use crate::pre_trade::PreTradeCheck;

/// All fields are `Mutex`-wrapped so `check`/`on_fill`/`on_tick` can take `&self`
/// (not `&mut self`) -- required for `CompositeRiskChecker` to be
/// storable as `Arc<CompositeRiskChecker>` in
/// `apexes_core::registry::Registry` (sub-project #9's registry
/// retrofit), since `Arc` only ever grants shared (`&T`) access.
/// `in_trade_monitors` genuinely needs this (`InTradeMonitor::on_fill`
/// requires `&mut self` on each individual monitor); `pre_trade_checks`
/// is Mutex-wrapped too for consistency even though `PreTradeCheck::
/// check` already takes `&self` and needs no mutation here.
#[derive(Default)]
pub struct CompositeRiskChecker {
    pre_trade_checks: Mutex<Vec<Box<dyn PreTradeCheck>>>,
    in_trade_monitors: Mutex<Vec<Box<dyn InTradeMonitor>>>,
    position_monitors: Mutex<Vec<Box<dyn PositionMonitor>>>,
    market_condition_monitors: Mutex<Vec<Box<dyn MarketConditionEventMonitor>>>,
}

impl CompositeRiskChecker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Replace all registered risk components from an isolated, already
    /// validated candidate while holding every registration lock. The caller
    /// must invoke this only at a quiescent startup boundary after its durable
    /// recovery claim succeeds; all existing Arc holders then observe the same
    /// restored checker state.
    pub fn replace_from_candidate(
        &self,
        mut candidate: CompositeRiskChecker,
    ) -> Result<(), crate::RiskStateError> {
        use crate::RiskStateError as E;
        candidate.inspect_registered_state()?;
        let mut pre_trade = self.pre_trade_checks.lock().map_err(|_| E::Poisoned)?;
        let mut in_trade = self.in_trade_monitors.lock().map_err(|_| E::Poisoned)?;
        let mut position = self.position_monitors.lock().map_err(|_| E::Poisoned)?;
        let mut market = self
            .market_condition_monitors
            .lock()
            .map_err(|_| E::Poisoned)?;
        let candidate_pre_trade = std::mem::take(
            candidate
                .pre_trade_checks
                .get_mut()
                .map_err(|_| E::Poisoned)?,
        );
        let candidate_in_trade = std::mem::take(
            candidate
                .in_trade_monitors
                .get_mut()
                .map_err(|_| E::Poisoned)?,
        );
        let candidate_position = std::mem::take(
            candidate
                .position_monitors
                .get_mut()
                .map_err(|_| E::Poisoned)?,
        );
        let candidate_market = std::mem::take(
            candidate
                .market_condition_monitors
                .get_mut()
                .map_err(|_| E::Poisoned)?,
        );
        *pre_trade = candidate_pre_trade;
        *in_trade = candidate_in_trade;
        *position = candidate_position;
        *market = candidate_market;
        Ok(())
    }

    /// Atomically replace every registered live-limit checker after strict
    /// validation. Returns an error if no checker accepts live limit updates.
    pub fn update_live_limits(&self, limits: crate::RiskLimits) -> Result<(), &'static str> {
        crate::LimitChecker::validate_live(&limits)?;
        let mut checks = self
            .pre_trade_checks
            .lock()
            .map_err(|_| "risk checker lock poisoned")?;
        let mut updated = 0usize;
        for check in checks.iter_mut() {
            if check.update_live_limits(&limits) {
                updated += 1;
            }
        }
        if updated == 0 {
            return Err("no live limit checker is registered");
        }
        Ok(())
    }

    pub fn with_pre_trade_check(self, check: Box<dyn PreTradeCheck>) -> Self {
        self.pre_trade_checks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(check);
        self
    }

    pub fn with_in_trade_monitor(self, monitor: Box<dyn InTradeMonitor>) -> Self {
        self.in_trade_monitors
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(monitor);
        self
    }

    pub fn with_position_monitor(self, monitor: Box<dyn PositionMonitor>) -> Self {
        self.position_monitors
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(monitor);
        self
    }

    pub fn with_market_condition_monitor(
        self,
        monitor: Box<dyn MarketConditionEventMonitor>,
    ) -> Self {
        self.market_condition_monitors
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(monitor);
        self
    }

    /// Inspect actual registered slots at the caller's quiescent
    /// boundary. No risk decision, counter reset or trip clearing.
    /// Built-in shared monitor locks are held together at inspection;
    /// independent custom state and the database commit are not covered.
    pub fn inspect_registered_state(
        &self,
    ) -> Result<crate::RegisteredRiskSnapshot, crate::RiskStateError> {
        use crate::RiskStateError as E;
        let pre = self.pre_trade_checks.lock().map_err(|_| E::Poisoned)?;
        let in_trade = self.in_trade_monitors.lock().map_err(|_| E::Poisoned)?;
        let position = self.position_monitors.lock().map_err(|_| E::Poisoned)?;
        let market = self
            .market_condition_monitors
            .lock()
            .map_err(|_| E::Poisoned)?;
        if [pre.len(), in_trade.len(), position.len(), market.len()]
            .into_iter()
            .any(|n| n > 128)
        {
            return Err(E::Invalid);
        }
        use crate::shared_inspection::{InspectionPlan, resolve};
        let mut plan = InspectionPlan::default();
        let pre_slots = pre
            .iter()
            .map(|m| plan.add(m.shared_monitor(), || m.inspect_registered_state()))
            .collect::<Result<Vec<_>, _>>()?;
        let in_slots = in_trade
            .iter()
            .map(|m| plan.add(m.shared_monitor(), || m.inspect_registered_state()))
            .collect::<Result<Vec<_>, _>>()?;
        let position_slots = position
            .iter()
            .map(|m| plan.add(m.shared_monitor(), || m.inspect_registered_state()))
            .collect::<Result<Vec<_>, _>>()?;
        let market_slots = market
            .iter()
            .map(|m| plan.add(m.shared_monitor(), || m.inspect_registered_state()))
            .collect::<Result<Vec<_>, _>>()?;
        let shared = plan.inspect()?;
        let (pre_trade, pre_ids) = resolve(pre_slots, &shared)?;
        let (in_trade, in_ids) = resolve(in_slots, &shared)?;
        let (position, position_ids) = resolve(position_slots, &shared)?;
        let (market_condition, market_ids) = resolve(market_slots, &shared)?;
        let snapshot = crate::RegisteredRiskSnapshot {
            version: 1,
            pre_trade,
            in_trade,
            position_monitor_count: position.len(),
            position: (!position.is_empty()).then_some(position),
            market_condition_monitor_count: market_condition.len(),
            market_condition: (!market_condition.is_empty()).then_some(market_condition),
            aliases: Some(crate::RegisteredAliases {
                pre_trade: pre_ids,
                in_trade: in_ids,
                position: position_ids,
                market_condition: market_ids,
            }),
        };
        snapshot.validate()?;
        Ok(snapshot)
    }

    /// Runs every registered `PreTradeCheck`, collecting every
    /// violation from every checker (not stopping at the first
    /// checker that fails) into one combined `Vec`.
    pub fn check(
        &self,
        intent: &OrderIntent,
        positions: &HashMap<String, Position>,
        balances: &HashMap<String, Decimal>,
        open_orders: &HashMap<OrderId, Order>,
        now: DateTime<Utc>,
    ) -> Result<(), Vec<RiskViolation>> {
        let checks = self
            .pre_trade_checks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let violations: Vec<RiskViolation> = checks
            .iter()
            .filter_map(|checker| {
                checker
                    .check(intent, positions, balances, open_orders, now)
                    .err()
            })
            .flatten()
            .collect();

        if violations.is_empty() {
            Ok(())
        } else {
            Err(violations)
        }
    }

    /// Recheck execution risk on an already admitted parent's child.
    /// Do not charge another strategy-level daily allowance.
    pub fn check_child(
        &self,
        intent: &OrderIntent,
        positions: &HashMap<String, Position>,
        balances: &HashMap<String, Decimal>,
        open_orders: &HashMap<OrderId, Order>,
        now: DateTime<Utc>,
    ) -> Result<(), Vec<RiskViolation>> {
        let checks = self
            .pre_trade_checks
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let violations: Vec<_> = checks
            .iter()
            .filter_map(|check| {
                check
                    .check_child(intent, positions, balances, open_orders, now)
                    .err()
            })
            .flatten()
            .collect();
        if violations.is_empty() {
            Ok(())
        } else {
            Err(violations)
        }
    }

    /// Tells every pre-trade check that `intent` was accepted for execution,
    /// so stateful limits (orders and volume per day) can advance. Call once
    /// per accepted order, from the layer that owns the submission. See
    /// `PreTradeCheck::on_order_accepted`.
    pub fn on_order_accepted(&self, intent: &OrderIntent, now: DateTime<Utc>) {
        let checks = self
            .pre_trade_checks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for checker in checks.iter() {
            checker.on_order_accepted(intent, now);
        }
    }

    /// Runs every registered `InTradeMonitor`'s `on_fill`, collecting
    /// every violation from every monitor into one combined `Vec`.
    pub fn on_fill(
        &self,
        fill: &Fill,
        positions: &HashMap<String, Position>,
        balances: &HashMap<String, Decimal>,
    ) -> Result<(), Vec<RiskViolation>> {
        let mut monitors = self
            .in_trade_monitors
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let violations: Vec<RiskViolation> = monitors
            .iter_mut()
            .filter_map(|monitor| monitor.on_fill(fill, positions, balances).err())
            .flatten()
            .collect();

        if violations.is_empty() {
            Ok(())
        } else {
            Err(violations)
        }
    }

    /// Runs every registered `PositionMonitor::on_tick`, collecting
    /// every violation from every monitor into one combined result.
    /// Called once per event-loop tick, independent of fills (see
    /// `PositionMonitor`'s own doc comment for why).
    pub fn on_tick(
        &self,
        margin_status: &HashMap<String, PositionMarginStatus>,
    ) -> Result<(), Vec<RiskViolation>> {
        let mut monitors = self
            .position_monitors
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let violations: Vec<RiskViolation> = monitors
            .iter_mut()
            .filter_map(|monitor| monitor.on_tick(margin_status).err())
            .flatten()
            .collect();

        if violations.is_empty() {
            Ok(())
        } else {
            Err(violations)
        }
    }

    /// Runs each distinct actual shared market monitor once and each
    /// independently registered nonshared event monitor once,
    /// collecting every violation from every monitor into one combined
    /// result. Called once per event-loop event (not once per tick like
    /// `on_tick`, since market-condition detection needs the raw event
    /// stream, not a derived per-tick snapshot).
    pub fn on_market_event(
        &self,
        event: &apexes_core::MarketEvent,
    ) -> Result<(), Vec<RiskViolation>> {
        self.dispatch_market_monitors(|monitor| monitor.on_market_event(event))
    }

    /// Feed the same ledger equity sample to each distinct registered
    /// event monitor. No execution authority is inferred from violations.
    pub fn on_equity_update(&self, equity: Decimal) -> Result<(), Vec<RiskViolation>> {
        self.dispatch_market_monitors(|monitor| monitor.on_equity_update(equity))
    }

    fn dispatch_market_monitors(
        &self,
        mut dispatch: impl FnMut(&mut dyn MarketConditionEventMonitor) -> Result<(), Vec<RiskViolation>>,
    ) -> Result<(), Vec<RiskViolation>> {
        let mut monitors = self
            .market_condition_monitors
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // Use actual ephemeral handle identity, not matching configuration
        // or serialized alias numbers. Custom nonshared slots each run.
        let mut seen = std::collections::HashSet::new();
        let mut violations = Vec::new();
        for monitor in monitors.iter_mut() {
            if let Some(shared) = monitor.shared_monitor()
                && !seen.insert(shared.key())
            {
                continue;
            }
            if let Err(errors) = dispatch(monitor.as_mut()) {
                violations.extend(errors);
            }
        }

        if violations.is_empty() {
            Ok(())
        } else {
            Err(violations)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{AssetClass, OrderType, Side, Venue};
    use chrono::TimeZone;
    use rust_decimal_macros::dec;
    use uuid::Uuid;

    struct AlwaysRejectPreTrade(RiskViolation);

    impl PreTradeCheck for AlwaysRejectPreTrade {
        fn check(
            &self,
            _intent: &OrderIntent,
            _positions: &HashMap<String, Position>,
            _balances: &HashMap<String, Decimal>,
            _open_orders: &HashMap<OrderId, Order>,
            _now: DateTime<Utc>,
        ) -> Result<(), Vec<RiskViolation>> {
            Err(vec![self.0.clone()])
        }
    }

    struct AlwaysPassPreTrade;

    impl PreTradeCheck for AlwaysPassPreTrade {
        fn check(
            &self,
            _intent: &OrderIntent,
            _positions: &HashMap<String, Position>,
            _balances: &HashMap<String, Decimal>,
            _open_orders: &HashMap<OrderId, Order>,
            _now: DateTime<Utc>,
        ) -> Result<(), Vec<RiskViolation>> {
            Ok(())
        }
    }

    struct AlwaysRejectInTrade(RiskViolation);

    impl InTradeMonitor for AlwaysRejectInTrade {
        fn on_fill(
            &mut self,
            _fill: &Fill,
            _positions: &HashMap<String, Position>,
            _balances: &HashMap<String, Decimal>,
        ) -> Result<(), Vec<RiskViolation>> {
            Err(vec![self.0.clone()])
        }
    }

    struct AlwaysRejectPositionMonitor(RiskViolation);

    impl PositionMonitor for AlwaysRejectPositionMonitor {
        fn on_tick(
            &mut self,
            _margin_status: &HashMap<String, PositionMarginStatus>,
        ) -> Result<(), Vec<RiskViolation>> {
            Err(vec![self.0.clone()])
        }
    }

    fn now() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap()
    }

    fn sample_intent() -> OrderIntent {
        OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Market,
            quantity: dec!(1),
            price: None,
            stop_price: None,
            execution_algo: None,
            routing: apexes_strategy::OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        }
    }

    fn sample_fill() -> Fill {
        Fill {
            id: apexes_core::FillId(Uuid::new_v4()),
            order_id: apexes_core::OrderId(Uuid::new_v4()),
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            side: Side::Buy,
            price: dec!(100),
            quantity: dec!(1),
            fee: dec!(0),
            fee_currency: None,
            filled_at: now(),
            leverage: None,
            margin_mode: None,
        }
    }

    #[test]
    fn offline_candidate_requires_pristine_exact_configuration_and_topology() {
        use crate::{CircuitBreaker, LimitChecker, RiskLimits};
        let limits = RiskLimits {
            max_daily_trade_count: Some(2),
            min_account_equity: Some(dec!(100)),
            ..Default::default()
        };
        let make = |limits: RiskLimits, split: bool| {
            let (pre, monitor) = CircuitBreaker::new(limits.clone()).split();
            let mut checker = CompositeRiskChecker::new()
                .with_pre_trade_check(Box::new(LimitChecker::new(limits.clone())))
                .with_pre_trade_check(Box::new(pre));
            if split {
                checker = checker.with_in_trade_monitor(Box::new(monitor));
            } else {
                checker = checker.with_in_trade_monitor(Box::new(CircuitBreaker::new(limits)));
            }
            checker
        };
        let active = make(limits.clone(), true);
        active.on_order_accepted(&sample_intent(), now());
        active
            .on_fill(&sample_fill(), &HashMap::new(), &HashMap::new())
            .unwrap_err();
        let retained = active.inspect_registered_state().unwrap();
        let fresh = make(limits.clone(), true);
        let before = fresh.inspect_registered_state().unwrap();
        retained.qualify_offline_candidate(&before).unwrap();
        retained.qualify_isolated_restoration(&before).unwrap();
        assert_eq!(before, fresh.inspect_registered_state().unwrap());
        assert_eq!(retained, active.inspect_registered_state().unwrap());
        assert!(retained.qualify_offline_candidate(&retained).is_err());
        assert!(retained.qualify_isolated_restoration(&retained).is_err());
        assert!(
            retained
                .qualify_offline_candidate(
                    &make(limits.clone(), false)
                        .inspect_registered_state()
                        .unwrap()
                )
                .is_err()
        );
        let mut changed = limits;
        changed.max_daily_trade_count = Some(3);
        assert!(
            retained
                .qualify_offline_candidate(&make(changed, true).inspect_registered_state().unwrap())
                .is_err()
        );
        let mut legacy = retained.clone();
        legacy.aliases = None;
        assert!(legacy.qualify_offline_candidate(&before).is_err());
        assert!(legacy.qualify_isolated_restoration(&before).is_err());
        let mut unsupported = retained;
        unsupported.pre_trade[0] = crate::RegisteredRiskState::Unsupported;
        assert!(unsupported.qualify_offline_candidate(&before).is_err());
        assert!(unsupported.qualify_isolated_restoration(&before).is_err());
    }

    #[test]
    fn isolated_risk_candidate_can_replace_shared_runtime_checker_after_claim() {
        use crate::{CircuitBreaker, LimitChecker, RiskLimits};
        let limits = RiskLimits {
            max_daily_trade_count: Some(2),
            min_account_equity: Some(dec!(100)),
            ..Default::default()
        };
        let make = || {
            let (pre, monitor) = CircuitBreaker::new(limits.clone()).split();
            CompositeRiskChecker::new()
                .with_pre_trade_check(Box::new(LimitChecker::new(limits.clone())))
                .with_pre_trade_check(Box::new(pre))
                .with_in_trade_monitor(Box::new(monitor))
        };
        let shared = std::sync::Arc::new(make());
        shared.on_order_accepted(&sample_intent(), now());
        shared
            .on_fill(&sample_fill(), &HashMap::new(), &HashMap::new())
            .unwrap_err();
        let retained = shared.inspect_registered_state().unwrap();
        let pristine = make().inspect_registered_state().unwrap();
        let candidate = retained.restore_candidate(&pristine).unwrap();
        let same_arc = std::sync::Arc::clone(&shared);
        shared.replace_from_candidate(candidate).unwrap();
        assert_eq!(same_arc.inspect_registered_state().unwrap(), retained);
        let positions = HashMap::new();
        let balances = HashMap::from([("USDT".to_string(), dec!(1000))]);
        let open_orders = HashMap::new();
        assert!(
            same_arc
                .check(&sample_intent(), &positions, &balances, &open_orders, now())
                .is_err(),
            "the existing Arc must enforce the retained circuit-breaker trip"
        );
        assert!(
            make()
                .check(&sample_intent(), &positions, &balances, &open_orders, now())
                .is_ok(),
            "a pristine checker must not inherit the retained trip"
        );
    }

    #[test]
    fn registered_aliases_distinguish_identical_independent_monitors() {
        use crate::MarginMonitor;
        let (first_pre, first_position) = MarginMonitor::new(dec!(1.5)).split();
        let (second_pre, second_position) = MarginMonitor::new(dec!(1.5)).split();
        let composite = CompositeRiskChecker::new()
            .with_pre_trade_check(Box::new(first_pre))
            .with_pre_trade_check(Box::new(second_pre))
            .with_position_monitor(Box::new(second_position))
            .with_position_monitor(Box::new(first_position));
        let state = composite.inspect_registered_state().unwrap();
        assert_eq!(state.pre_trade[0], state.pre_trade[1]);
        let ids = state.aliases.as_ref().unwrap();
        assert_eq!(ids.pre_trade, vec![Some(0), Some(1)]);
        assert_eq!(ids.position, vec![Some(1), Some(0)]);
        assert_eq!(state, composite.inspect_registered_state().unwrap());
        let mut invalid = state.clone();
        invalid.aliases.as_mut().unwrap().pre_trade[0] = Some(2);
        assert!(invalid.validate().is_err());
        let mut invalid = state.clone();
        invalid.aliases.as_mut().unwrap().position.pop();
        assert!(invalid.validate().is_err());
        let mut invalid = state;
        invalid.aliases.as_mut().unwrap().position[0] = None;
        assert!(invalid.validate().is_err());
    }

    #[test]
    fn registered_capture_preserves_slots_budgets_and_shared_circuit_state() {
        use crate::{CircuitBreaker, LimitChecker, RegisteredRiskState, RiskLimits};
        let limits = RiskLimits {
            max_daily_trade_count: Some(2),
            min_account_equity: Some(dec!(100)),
            ..Default::default()
        };
        let (pre, monitor) = CircuitBreaker::new(limits.clone()).split();
        let composite = CompositeRiskChecker::new()
            .with_pre_trade_check(Box::new(LimitChecker::new(limits.clone())))
            .with_pre_trade_check(Box::new(AlwaysPassPreTrade))
            .with_pre_trade_check(Box::new(pre))
            .with_in_trade_monitor(Box::new(monitor));
        composite.on_order_accepted(&sample_intent(), now());
        composite
            .on_fill(&sample_fill(), &HashMap::new(), &HashMap::new())
            .unwrap_err();
        let captured = composite.inspect_registered_state().unwrap();
        assert!(captured.has_unsupported_slots());
        assert_eq!(captured.pre_trade.len(), 3);
        assert_eq!(captured.in_trade.len(), 1);
        assert!(
            matches!(&captured.pre_trade[0],RegisteredRiskState::Limits(s) if s.trade_count==1 && s.traded_volume==dec!(1) && s.limits==limits)
        );
        assert_eq!(captured.pre_trade[1], RegisteredRiskState::Unsupported);
        assert!(
            matches!(&captured.pre_trade[2],RegisteredRiskState::Circuit(s) if s.account_tripped)
        );
        assert_eq!(captured.pre_trade[2], captured.in_trade[0]);
        assert_eq!(captured, composite.inspect_registered_state().unwrap());
    }

    #[test]
    fn registered_capture_preserves_config_and_actual_margin_trips() {
        use crate::{
            ListMode, ListState, MarginMonitor, RegisteredRiskState, SelfTradePreventer,
            SymbolVenueList,
        };
        let (pre, position) = MarginMonitor::new(dec!(1.5)).split();
        let composite = CompositeRiskChecker::new()
            .with_pre_trade_check(Box::new(SymbolVenueList::new(
                ListMode::Whitelist(
                    ["ETHUSDT".to_string(), "BTCUSDT".to_string()]
                        .into_iter()
                        .collect(),
                ),
                ListMode::Blacklist([Venue::Okx, Venue::Binance].into_iter().collect()),
            )))
            .with_pre_trade_check(Box::new(SelfTradePreventer))
            .with_pre_trade_check(Box::new(pre))
            .with_position_monitor(Box::new(position));
        composite
            .on_tick(&HashMap::from([
                (
                    "ETHUSDT".into(),
                    PositionMarginStatus {
                        margin_ratio: Some(dec!(1.1)),
                        liquidation_price: None,
                    },
                ),
                (
                    "BTCUSDT".into(),
                    PositionMarginStatus {
                        margin_ratio: Some(dec!(1.4)),
                        liquidation_price: None,
                    },
                ),
            ]))
            .unwrap_err();
        let state = composite.inspect_registered_state().unwrap();
        assert!(!state.has_unsupported_slots());
        assert!(
            matches!(&state.pre_trade[0], RegisteredRiskState::SymbolVenueList(s)
            if s.symbols == ListState::Whitelist(vec!["BTCUSDT".into(),"ETHUSDT".into()])
            && s.venues == ListState::Blacklist(vec![Venue::Binance,Venue::Okx]))
        );
        assert_eq!(
            state.pre_trade[1],
            RegisteredRiskState::SelfTradePreventer { version: 1 }
        );
        assert!(matches!(&state.pre_trade[2], RegisteredRiskState::Margin(s)
            if s.warning_threshold==dec!(1.5) && s.tripped_symbols==vec!["BTCUSDT","ETHUSDT"]));
        assert_eq!(
            state.position.as_ref().unwrap(),
            &vec![state.pre_trade[2].clone()]
        );
        assert_eq!(state, composite.inspect_registered_state().unwrap());
        let mut old = state.clone();
        old.position = None;
        old.aliases = None;
        assert!(old.has_unsupported_slots());
        old.validate().unwrap();
        let mut invalid = state.clone();
        invalid.position_monitor_count = 0;
        assert!(invalid.validate().is_err());
        let mut invalid = state;
        invalid
            .in_trade
            .push(RegisteredRiskState::SelfTradePreventer { version: 1 });
        assert!(invalid.validate().is_err());
    }

    #[test]
    fn registered_capture_distinguishes_empty_and_unsupported_position_slots() {
        let empty = CompositeRiskChecker::new()
            .inspect_registered_state()
            .unwrap();
        assert!(!empty.has_unsupported_slots());
        let c = CompositeRiskChecker::new().with_position_monitor(Box::new(
            AlwaysRejectPositionMonitor(RiskViolation::EquityFloorBreached {
                actual: dec!(0),
                floor: dec!(1),
            }),
        ));
        let snapshot = c.inspect_registered_state().unwrap();
        assert_eq!(snapshot.position_monitor_count, 1);
        assert!(snapshot.has_unsupported_slots());
    }

    #[test]
    fn no_checkers_registered_always_passes() {
        let composite = CompositeRiskChecker::new();
        let result = composite.check(
            &sample_intent(),
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            now(),
        );
        assert!(result.is_ok());
    }

    #[test]
    fn violations_from_multiple_checkers_are_all_aggregated() {
        let composite = CompositeRiskChecker::new()
            .with_pre_trade_check(Box::new(AlwaysRejectPreTrade(
                RiskViolation::SymbolBlacklisted {
                    symbol: "BTCUSDT".to_string(),
                },
            )))
            .with_pre_trade_check(Box::new(AlwaysRejectPreTrade(
                RiskViolation::SelfTradeRisk {
                    symbol: "BTCUSDT".to_string(),
                },
            )));
        let result = composite.check(
            &sample_intent(),
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            now(),
        );
        let violations = result.expect_err("expected both checkers' violations");
        assert_eq!(violations.len(), 2);
    }

    #[test]
    fn one_failing_checker_among_passing_ones_still_rejects() {
        let composite = CompositeRiskChecker::new()
            .with_pre_trade_check(Box::new(AlwaysPassPreTrade))
            .with_pre_trade_check(Box::new(AlwaysRejectPreTrade(
                RiskViolation::SymbolBlacklisted {
                    symbol: "BTCUSDT".to_string(),
                },
            )))
            .with_pre_trade_check(Box::new(AlwaysPassPreTrade));
        let result = composite.check(
            &sample_intent(),
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            now(),
        );
        assert!(result.is_err());
    }

    #[test]
    fn all_checkers_passing_returns_ok() {
        let composite = CompositeRiskChecker::new()
            .with_pre_trade_check(Box::new(AlwaysPassPreTrade))
            .with_pre_trade_check(Box::new(AlwaysPassPreTrade));
        let result = composite.check(
            &sample_intent(),
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            now(),
        );
        assert!(result.is_ok());
    }

    #[test]
    fn on_fill_aggregates_violations_from_multiple_monitors() {
        let composite = CompositeRiskChecker::new()
            .with_in_trade_monitor(Box::new(AlwaysRejectInTrade(
                RiskViolation::EquityFloorBreached {
                    actual: dec!(0),
                    floor: dec!(100),
                },
            )))
            .with_in_trade_monitor(Box::new(AlwaysRejectInTrade(
                RiskViolation::PositionLimitExceeded {
                    symbol: "BTCUSDT".to_string(),
                    projected: dec!(20),
                    limit: dec!(10),
                },
            )));
        let result = composite.on_fill(&sample_fill(), &HashMap::new(), &HashMap::new());
        let violations = result.expect_err("expected both monitors' violations");
        assert_eq!(violations.len(), 2);
    }

    #[test]
    fn on_tick_aggregates_violations_from_multiple_monitors() {
        let composite = CompositeRiskChecker::new()
            .with_position_monitor(Box::new(AlwaysRejectPositionMonitor(
                RiskViolation::MarginRatioBreached {
                    symbol: "BTCUSDT".to_string(),
                    ratio: dec!(1.2),
                    threshold: dec!(1.5),
                },
            )))
            .with_position_monitor(Box::new(AlwaysRejectPositionMonitor(
                RiskViolation::MarginRatioBreached {
                    symbol: "ETHUSDT".to_string(),
                    ratio: dec!(1.3),
                    threshold: dec!(1.5),
                },
            )));
        let result = composite.on_tick(&HashMap::new());
        let violations = result.expect_err("expected both monitors' violations");
        assert_eq!(violations.len(), 2);
    }

    #[test]
    fn circuit_breaker_split_adapters_share_state_through_composite() {
        use crate::circuit_breaker::CircuitBreaker;
        use crate::limits::RiskLimits;

        let breaker = CircuitBreaker::new(RiskLimits {
            max_position_per_symbol: Some(dec!(10)),
            ..Default::default()
        });
        let (pre_trade_adapter, in_trade_adapter) = breaker.split();

        let composite = CompositeRiskChecker::new()
            .with_pre_trade_check(Box::new(pre_trade_adapter))
            .with_in_trade_monitor(Box::new(in_trade_adapter));

        let intent = sample_intent();
        assert!(
            composite
                .check(
                    &intent,
                    &HashMap::new(),
                    &HashMap::new(),
                    &HashMap::new(),
                    now()
                )
                .is_ok()
        );

        let mut positions = HashMap::new();
        positions.insert(
            "BTCUSDT".to_string(),
            Position {
                symbol: "BTCUSDT".to_string(),
                quantity: dec!(15),
                average_entry_price: dec!(100),
                leverage: None,
                margin_mode: None,
                allocated_margin: Decimal::ZERO,
            },
        );
        composite
            .on_fill(&sample_fill(), &positions, &HashMap::new())
            .unwrap_err();

        assert!(
            composite
                .check(
                    &intent,
                    &HashMap::new(),
                    &HashMap::new(),
                    &HashMap::new(),
                    now()
                )
                .is_err()
        );
    }

    struct AlwaysRejectMarketCondition(RiskViolation);

    impl MarketConditionEventMonitor for AlwaysRejectMarketCondition {
        fn on_market_event(
            &mut self,
            _event: &apexes_core::MarketEvent,
        ) -> Result<(), Vec<RiskViolation>> {
            Err(vec![self.0.clone()])
        }
    }

    #[test]
    fn validated_live_limit_update_changes_the_registered_pretrade_gate() {
        let checker = CompositeRiskChecker::new().with_pre_trade_check(Box::new(
            crate::LimitChecker::new(crate::RiskLimits {
                max_order_quantity: Some(dec!(10)),
                max_order_notional: Some(dec!(1000)),
                max_position_per_symbol: Some(dec!(20)),
                max_daily_trade_count: Some(100),
                min_account_equity: None,
                max_daily_volume: None,
            }),
        ));
        let intent = sample_intent();
        assert!(
            checker
                .check(
                    &intent,
                    &HashMap::new(),
                    &HashMap::new(),
                    &HashMap::new(),
                    now()
                )
                .is_ok()
        );
        checker
            .update_live_limits(crate::RiskLimits {
                max_order_quantity: Some(dec!(0.5)),
                max_order_notional: Some(dec!(50)),
                max_position_per_symbol: Some(dec!(1)),
                max_daily_trade_count: Some(10),
                min_account_equity: None,
                max_daily_volume: None,
            })
            .unwrap();
        assert!(
            checker
                .check(
                    &intent,
                    &HashMap::new(),
                    &HashMap::new(),
                    &HashMap::new(),
                    now()
                )
                .is_err()
        );
        assert_eq!(
            checker.update_live_limits(crate::RiskLimits::default()),
            Err("max_order_quantity")
        );
    }

    #[test]
    fn on_market_event_aggregates_violations_from_multiple_monitors() {
        let composite = CompositeRiskChecker::new()
            .with_market_condition_monitor(Box::new(AlwaysRejectMarketCondition(
                RiskViolation::MarketConditionBreached {
                    symbol: "BTCUSDT".to_string(),
                    reduce_fraction: dec!(0.5),
                },
            )))
            .with_market_condition_monitor(Box::new(AlwaysRejectMarketCondition(
                RiskViolation::AccountWideMarketConditionBreached {
                    reduce_fraction: dec!(0.3),
                },
            )));

        let event = apexes_core::MarketEvent::Trade(apexes_core::TradeEvent {
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            price: dec!(100),
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp: Utc::now(),
        });

        let result = composite.on_market_event(&event);
        assert_eq!(result.unwrap_err().len(), 2);
    }
    #[test]
    fn market_dispatch_deduplicates_actual_shared_handle_not_configuration() {
        use crate::market_condition_monitor::MarketConditionEventAdapter;
        use crate::{
            MarketConditionConfig, MarketConditionMonitor, PriceSource, RegisteredRiskState,
        };
        let config = MarketConditionConfig {
            volatility_window: 3,
            volatility_threshold: dec!(1),
            jump_threshold_pct: dec!(0.05),
            sensitivity: dec!(1),
            price_source: PriceSource::Trade,
            account_equity_volatility_threshold: Some(dec!(1)),
            include_spot: true,
        };
        let (pre, event, _) = MarketConditionMonitor::new(config.clone()).split();
        let duplicate = MarketConditionEventAdapter(event.0.clone());
        let (other_pre, other_event, _) = MarketConditionMonitor::new(config).split();
        let composite = CompositeRiskChecker::new()
            .with_pre_trade_check(Box::new(pre))
            .with_pre_trade_check(Box::new(other_pre))
            .with_market_condition_monitor(Box::new(event))
            .with_market_condition_monitor(Box::new(duplicate))
            .with_market_condition_monitor(Box::new(other_event));
        let event = apexes_core::MarketEvent::Trade(apexes_core::TradeEvent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            price: dec!(100),
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp: Utc::now(),
        });
        composite.on_market_event(&event).unwrap();
        composite.on_equity_update(dec!(100)).unwrap();
        let snapshot = composite.inspect_registered_state().unwrap();
        let aliases = snapshot.aliases.as_ref().unwrap();
        assert_eq!(aliases.market_condition[0], aliases.market_condition[1]);
        assert_ne!(aliases.market_condition[0], aliases.market_condition[2]);
        let states = snapshot.market_condition.as_ref().unwrap();
        assert_eq!(states[0], snapshot.pre_trade[0]);
        assert_eq!(states[2], snapshot.pre_trade[1]);
        for state in states {
            assert!(matches!(state, RegisteredRiskState::MarketCondition(s)
                if s.symbols.len() == 1 && s.symbols[0].volatility.sample_count() == 1
                    && s.equity_volatility.as_ref().is_some_and(|w| w.sample_count() == 1 && w.last() == Some(dec!(100)))));
        }
        composite.on_equity_update(dec!(110)).unwrap();
        let violations = composite.on_equity_update(dec!(120)).unwrap_err();
        assert_eq!(violations.len(), 2);
        let snapshot = composite.inspect_registered_state().unwrap();
        let states = snapshot.market_condition.as_ref().unwrap();
        assert_eq!(states[0], states[1]);
        assert_eq!(states[0], snapshot.pre_trade[0]);
        assert_eq!(states[2], snapshot.pre_trade[1]);
        for state in states {
            assert!(matches!(state, RegisteredRiskState::MarketCondition(s)
                if s.account_wide_reduce_fraction.is_some()
                    && s.equity_volatility.as_ref().is_some_and(|w| w.sample_count() == 3 && w.last() == Some(dec!(120)))));
        }
    }
}
