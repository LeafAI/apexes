//! F04.05 — reconstruct built-in risk candidates from retained snapshots.
//! Candidates remain isolated until the enclosing durable recovery claim succeeds.
use crate::{
    CircuitBreaker, CircuitBreakerInTradeAdapter, CircuitBreakerPreTradeAdapter,
    CompositeRiskChecker, LimitChecker, ListMode, ListState, MarginMonitor,
    MarginMonitorPositionAdapter, MarginMonitorPreTradeAdapter, MarketConditionEventAdapter,
    MarketConditionMonitor, MarketConditionPreTradeAdapter, RegisteredRiskSnapshot,
    RegisteredRiskState, RiskStateError as E,
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

enum Shared {
    Circuit(Arc<Mutex<CircuitBreaker>>),
    Margin(Arc<Mutex<MarginMonitor>>),
    Market(Arc<Mutex<MarketConditionMonitor>>),
}

fn list<T: Clone + Eq + std::hash::Hash>(state: &ListState<T>) -> ListMode<T> {
    match state {
        ListState::Disabled => ListMode::Disabled,
        ListState::Blacklist(v) => ListMode::Blacklist(v.iter().cloned().collect()),
        ListState::Whitelist(v) => ListMode::Whitelist(v.iter().cloned().collect()),
    }
}

fn shared<'a>(
    groups: &'a mut HashMap<u16, Shared>,
    id: u16,
    state: &RegisteredRiskState,
) -> Result<&'a Shared, E> {
    use std::collections::hash_map::Entry;
    Ok(match groups.entry(id) {
        Entry::Occupied(entry) => entry.into_mut(),
        Entry::Vacant(entry) => entry.insert(match state {
            RegisteredRiskState::Circuit(s) => Shared::Circuit(Arc::new(Mutex::new(
                CircuitBreaker::reconstruct_offline(s)?,
            ))),
            RegisteredRiskState::Margin(s) => {
                Shared::Margin(Arc::new(Mutex::new(MarginMonitor::reconstruct_offline(s)?)))
            }
            RegisteredRiskState::MarketCondition(s) => Shared::Market(Arc::new(Mutex::new(
                MarketConditionMonitor::reconstruct_offline(s)?,
            ))),
            _ => return Err(E::Invalid),
        }),
    })
}

fn reconstruct(snapshot: &RegisteredRiskSnapshot) -> Result<CompositeRiskChecker, E> {
    snapshot.validate()?;
    if snapshot.has_unsupported_slots() {
        return Err(E::Invalid);
    }
    let aliases = snapshot.aliases.as_ref().ok_or(E::Invalid)?;
    let mut groups = HashMap::new();
    let mut result = CompositeRiskChecker::new();
    for (state, id) in snapshot.pre_trade.iter().zip(&aliases.pre_trade) {
        use RegisteredRiskState::*;
        let check: Box<dyn crate::PreTradeCheck> = match (state, id) {
            (Limits(s), None) => Box::new(LimitChecker::reconstruct_offline(s)?),
            (Circuit(s), None) => Box::new(CircuitBreaker::reconstruct_offline(s)?),
            (SymbolVenueList(s), None) => Box::new(crate::SymbolVenueList::new(
                list(&s.symbols),
                list(&s.venues),
            )),
            (SelfTradePreventer { version: 1 }, None) => Box::new(crate::SelfTradePreventer),
            (_, Some(id)) => match shared(&mut groups, *id, state)? {
                Shared::Circuit(m) => Box::new(CircuitBreakerPreTradeAdapter(Arc::clone(m))),
                Shared::Margin(m) => Box::new(MarginMonitorPreTradeAdapter(Arc::clone(m))),
                Shared::Market(m) => Box::new(MarketConditionPreTradeAdapter(Arc::clone(m))),
            },
            _ => return Err(E::Invalid),
        };
        result = result.with_pre_trade_check(check);
    }
    for (state, id) in snapshot.in_trade.iter().zip(&aliases.in_trade) {
        let monitor: Box<dyn crate::InTradeMonitor> = match (state, id) {
            (RegisteredRiskState::Circuit(s), None) => {
                Box::new(CircuitBreaker::reconstruct_offline(s)?)
            }
            (_, Some(id)) => match shared(&mut groups, *id, state)? {
                Shared::Circuit(m) => Box::new(CircuitBreakerInTradeAdapter(Arc::clone(m))),
                _ => return Err(E::Invalid),
            },
            _ => return Err(E::Invalid),
        };
        result = result.with_in_trade_monitor(monitor);
    }
    for (state, id) in snapshot
        .position
        .as_deref()
        .unwrap_or_default()
        .iter()
        .zip(&aliases.position)
    {
        match shared(&mut groups, id.ok_or(E::Invalid)?, state)? {
            Shared::Margin(m) => {
                result = result
                    .with_position_monitor(Box::new(MarginMonitorPositionAdapter(Arc::clone(m))))
            }
            _ => return Err(E::Invalid),
        }
    }
    for (state, id) in snapshot
        .market_condition
        .as_deref()
        .unwrap_or_default()
        .iter()
        .zip(&aliases.market_condition)
    {
        match shared(&mut groups, id.ok_or(E::Invalid)?, state)? {
            Shared::Market(m) => {
                result = result.with_market_condition_monitor(Box::new(
                    MarketConditionEventAdapter(Arc::clone(m)),
                ))
            }
            _ => return Err(E::Invalid),
        }
    }
    Ok(result)
}

impl RegisteredRiskSnapshot {
    /// Reconstruct a private runtime candidate from retained built-in state.
    /// The independently configured pristine snapshot must match the exact
    /// registration topology and configuration. Callers must keep the returned
    /// checker isolated until the enclosing durable recovery claim succeeds.
    pub fn restore_candidate(&self, pristine: &Self) -> Result<CompositeRiskChecker, E> {
        self.qualify_offline_candidate(pristine)?;
        let reconstructed = reconstruct(self)?;
        if reconstructed.inspect_registered_state()? != *self {
            return Err(E::Mismatch);
        }
        Ok(reconstructed)
    }

    /// Validate isolated reconstruction without returning the runnable candidate.
    pub fn qualify_isolated_restoration(&self, pristine: &Self) -> Result<(), E> {
        self.restore_candidate(pristine).map(drop)
    }
}

impl crate::MarketConditionSnapshot {
    /// Reconstruct the separate market monitor from retained state after
    /// requiring an independently configured pristine monitor. Keep it
    /// isolated until the enclosing durable recovery claim succeeds.
    pub fn restore_candidate(&self, pristine: &Self) -> Result<MarketConditionMonitor, E> {
        self.qualify_offline_candidate(pristine)?;
        let reconstructed = MarketConditionMonitor::reconstruct_offline(self)?;
        if reconstructed.inspect_checkpoint()? != *self {
            return Err(E::Mismatch);
        }
        Ok(reconstructed)
    }

    /// Validate isolated reconstruction without returning the runnable candidate.
    pub fn qualify_isolated_restoration(&self, pristine: &Self) -> Result<(), E> {
        self.restore_candidate(pristine).map(drop)
    }
}

// Conservative bounds for the ordinary indicator and reduction-fraction
// arithmetic. Existing snapshot validation bounds all retained windows.
fn replay_value(value: rust_decimal::Decimal) -> bool {
    use rust_decimal::Decimal;
    value >= Decimal::new(1, 6) && value <= Decimal::from(1_000_000_000_000_u64)
}

fn replay_market_config(state: &crate::MarketConditionSnapshot) -> Result<(), E> {
    use rust_decimal::Decimal;
    let c = &state.config;
    if !replay_value(c.volatility_threshold)
        || !replay_value(c.jump_threshold_pct)
        || c.account_equity_volatility_threshold
            .is_some_and(|v| !replay_value(v))
        || c.sensitivity > Decimal::from(1_000_000)
        || state.symbols.iter().any(|s| !replay_value(s.last_price))
    {
        return Err(E::Invalid);
    }
    Ok(())
}

fn validate_replay_inputs(
    events: &[(&apexes_core::MarketEvent, rust_decimal::Decimal)],
) -> Result<(), E> {
    use apexes_core::MarketEvent;
    if events.is_empty()
        || events.len() > 8192
        || events.iter().any(|(event, equity)| {
            !replay_value(*equity)
                || match event {
                    MarketEvent::Trade(t) => !replay_value(t.price),
                    MarketEvent::MarkPrice(m) => !replay_value(m.mark_price),
                    _ => false,
                }
        })
    {
        return Err(E::Invalid);
    }
    Ok(())
}

fn market_slots(
    snapshot: &RegisteredRiskSnapshot,
) -> impl Iterator<Item = &crate::MarketConditionSnapshot> {
    snapshot
        .pre_trade
        .iter()
        .chain(snapshot.market_condition.as_deref().unwrap_or_default())
        .filter_map(|s| match s {
            RegisteredRiskState::MarketCondition(m) => Some(m),
            _ => None,
        })
}

/// A read-only market slot projection with its original role and alias.
/// No non-market slot or runnable handle is returned.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegisteredMarketSlot {
    pub pre_trade: bool,
    pub index: usize,
    pub alias: u16,
    pub state: crate::MarketConditionSnapshot,
}

impl RegisteredRiskSnapshot {
    /// Select only the market slots from validated built-in registration.
    pub fn inspect_market_slots(&self) -> Result<Vec<RegisteredMarketSlot>, E> {
        self.validate()?;
        if self.has_unsupported_slots() {
            return Err(E::Invalid);
        }
        let aliases = self.aliases.as_ref().ok_or(E::Invalid)?;
        let mut result = Vec::new();
        for (pre_trade, states, ids) in [
            (
                true,
                self.pre_trade.as_slice(),
                aliases.pre_trade.as_slice(),
            ),
            (
                false,
                self.market_condition.as_deref().unwrap_or_default(),
                aliases.market_condition.as_slice(),
            ),
        ] {
            for (index, (state, id)) in states.iter().zip(ids).enumerate() {
                if let RegisteredRiskState::MarketCondition(state) = state {
                    result.push(RegisteredMarketSlot {
                        pre_trade,
                        index,
                        alias: id.ok_or(E::Invalid)?,
                        state: state.clone(),
                    });
                }
            }
        }
        Ok(result)
    }

    /// Project market callbacks on private built-ins, preserving shared aliases.
    /// Returned rows describe only market slots; other slots are not replayed.
    pub fn project_market_replay(
        &self,
        pristine: &Self,
        events: &[(&apexes_core::MarketEvent, rust_decimal::Decimal)],
    ) -> Result<Vec<RegisteredMarketSlot>, E> {
        self.qualify_offline_candidate(pristine)?;
        validate_replay_inputs(events)?;
        for state in market_slots(self) {
            replay_market_config(state)?;
        }
        let reconstructed = reconstruct(self)?;
        if reconstructed.inspect_registered_state()? != *self {
            return Err(E::Mismatch);
        }
        for (event, equity) in events {
            let _ = reconstructed.on_market_event(event);
            let _ = reconstructed.on_equity_update(*equity);
        }
        reconstructed
            .inspect_registered_state()?
            .inspect_market_slots()
    }

    /// Replay market and equity callbacks on private built-ins only.
    /// Other risk slots are configuration-qualified, not progression-qualified.
    pub fn qualify_market_replay(
        &self,
        closing: &Self,
        pristine: &Self,
        events: &[(&apexes_core::MarketEvent, rust_decimal::Decimal)],
    ) -> Result<(), E> {
        closing.qualify_offline_candidate(pristine)?;
        if self.project_market_replay(pristine, events)? != closing.inspect_market_slots()? {
            return Err(E::Mismatch);
        }
        Ok(())
    }
}

impl crate::MarketConditionSnapshot {
    /// Replay the separate loop-local monitor privately; return only
    /// its inspected snapshot, never a monitor or de-risking handle.
    pub fn project_market_replay(
        &self,
        pristine: &Self,
        events: &[(&apexes_core::MarketEvent, rust_decimal::Decimal)],
    ) -> Result<Self, E> {
        use crate::MarketConditionEventMonitor;
        self.qualify_offline_candidate(pristine)?;
        validate_replay_inputs(events)?;
        replay_market_config(self)?;
        let (_, mut event_monitor, read) =
            MarketConditionMonitor::reconstruct_offline(self)?.split();
        if read.inspect_checkpoint()? != *self {
            return Err(E::Mismatch);
        }
        for (event, equity) in events {
            let _ = event_monitor.on_market_event(event);
            let _ = read.on_equity_update(*equity);
        }
        read.inspect_checkpoint()
    }

    /// Independently compare actual closing evidence against private replay.
    pub fn qualify_market_replay(
        &self,
        closing: &Self,
        pristine: &Self,
        events: &[(&apexes_core::MarketEvent, rust_decimal::Decimal)],
    ) -> Result<(), E> {
        closing.qualify_offline_candidate(pristine)?;
        if self.project_market_replay(pristine, events)? != *closing {
            return Err(E::Mismatch);
        }
        Ok(())
    }
}

impl RegisteredRiskSnapshot {
    /// Independently advance daily limit counters using only the actual
    /// accepted quantity and logical UTC callback time. No other risk
    /// slot is progression-qualified and no runnable checker is returned.
    pub fn qualify_limit_counter_replay(
        &self,
        closing: &Self,
        pristine: &Self,
        accepted: &[(chrono::DateTime<chrono::Utc>, rust_decimal::Decimal)],
    ) -> Result<(), E> {
        use rust_decimal::Decimal;
        self.qualify_offline_candidate(pristine)?;
        closing.qualify_offline_candidate(pristine)?;
        if accepted.len() > 8192
            || accepted.windows(2).any(|w| w[0].0 > w[1].0)
            || accepted.iter().any(|(_, q)| {
                *q <= Decimal::ZERO
                    || *q > Decimal::from(1_000_000_000_u64)
                    || q.normalize().scale() > 12
            })
        {
            return Err(E::Invalid);
        }
        for (opening, expected) in self.pre_trade.iter().zip(&closing.pre_trade) {
            if let RegisteredRiskState::Limits(opening) = opening {
                let RegisteredRiskState::Limits(expected) = expected else {
                    return Err(E::Mismatch);
                };
                let mut state = opening.clone();
                if state.traded_volume > Decimal::from(1_000_000_000_000_u64)
                    || state.traded_volume.normalize().scale() > 12
                {
                    return Err(E::Invalid);
                }
                for (at, quantity) in accepted {
                    let day = at.date_naive();
                    if state.day.is_some_and(|previous| previous > day) {
                        return Err(E::Invalid);
                    }
                    if state.day != Some(day) {
                        state.day = Some(day);
                        state.trade_count = 0;
                        state.traded_volume = Decimal::ZERO;
                    }
                    state.trade_count = state.trade_count.saturating_add(1);
                    state.traded_volume = state
                        .traded_volume
                        .checked_add(*quantity)
                        .ok_or(E::Invalid)?;
                }
                if &state != expected {
                    return Err(E::Mismatch);
                }
            }
        }
        Ok(())
    }
}

/// The circuit breaker consumes only the fill symbol, its actual post-
/// application position quantity, and the unpriced sum of ledger balances.
/// This is not an account equity valuation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CircuitFillInput {
    pub symbol: String,
    pub quantity: rust_decimal::Decimal,
    pub total_balance: rust_decimal::Decimal,
}

/// Read-only circuit slot with its original role and optional shared alias.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegisteredCircuitSlot {
    pub pre_trade: bool,
    pub index: usize,
    pub alias: Option<u16>,
    pub state: crate::CircuitStateSnapshot,
}

impl RegisteredRiskSnapshot {
    pub fn inspect_circuit_slots(&self) -> Result<Vec<RegisteredCircuitSlot>, E> {
        self.validate()?;
        if self.has_unsupported_slots() {
            return Err(E::Invalid);
        }
        let aliases = self.aliases.as_ref().ok_or(E::Invalid)?;
        let mut rows = Vec::new();
        for (pre_trade, slots, ids) in [
            (
                true,
                self.pre_trade.as_slice(),
                aliases.pre_trade.as_slice(),
            ),
            (false, self.in_trade.as_slice(), aliases.in_trade.as_slice()),
        ] {
            for (index, (slot, alias)) in slots.iter().zip(ids).enumerate() {
                if let RegisteredRiskState::Circuit(state) = slot {
                    rows.push(RegisteredCircuitSlot {
                        pre_trade,
                        index,
                        alias: *alias,
                        state: state.clone(),
                    });
                }
            }
        }
        Ok(rows)
    }

    /// Isolated circuit projection with explicitly supplied floor inputs.
    /// Actual callers supply unpriced balances; hypothetical callers may
    /// supply marked equity. Neither can mutate a live trip.
    pub fn project_circuit_replay(
        &self,
        pristine: &Self,
        fills: &[CircuitFillInput],
    ) -> Result<Vec<RegisteredCircuitSlot>, E> {
        use rust_decimal::Decimal;
        self.qualify_offline_candidate(pristine)?;
        if fills.len() > 8192
            || fills.iter().any(|f| {
                f.symbol.is_empty()
                    || f.symbol.len() > 128
                    || f.symbol.chars().any(char::is_control)
                    || f.quantity.abs() > Decimal::from(1_000_000_000_u64)
                    || f.total_balance.abs() > Decimal::from(128_000_000_000_u64)
            })
        {
            return Err(E::Invalid);
        }
        let aliases = self.aliases.as_ref().ok_or(E::Invalid)?;
        let mut slots = self.inspect_circuit_slots()?;
        for slot in &mut slots {
            if slot.pre_trade && !(slot.alias.is_some() && aliases.in_trade.contains(&slot.alias)) {
                continue;
            }
            let result = &mut slot.state;
            for fill in fills {
                if let Some(max) = result.limits.max_position_per_symbol {
                    let found = result.tripped_symbols.binary_search(&fill.symbol);
                    match (fill.quantity.abs() > max, found) {
                        (true, Err(i)) => result.tripped_symbols.insert(i, fill.symbol.clone()),
                        (false, Ok(i)) => {
                            result.tripped_symbols.remove(i);
                        }
                        _ => (),
                    }
                }
                if let Some(floor) = result.limits.min_account_equity {
                    result.account_tripped = fill.total_balance < floor;
                }
            }
            result.validate()?;
        }
        Ok(slots)
    }

    /// Compare actual circuit slots only; preserve shared aliases and
    /// standalone pre-trade slots which never receive fill callbacks.
    pub fn qualify_circuit_replay(
        &self,
        closing: &Self,
        pristine: &Self,
        fills: &[CircuitFillInput],
    ) -> Result<(), E> {
        closing.qualify_offline_candidate(pristine)?;
        if self.project_circuit_replay(pristine, fills)? != closing.inspect_circuit_slots()? {
            return Err(E::Mismatch);
        }
        Ok(())
    }
}

impl RegisteredRiskSnapshot {
    /// Replay only the margin monitor slots on private reconstructed
    /// built-ins, preserving actual aliases. No runnable state escapes.
    pub fn qualify_margin_replay(
        &self,
        closing: &Self,
        pristine: &Self,
        ticks: &[Vec<(String, apexes_strategy::PositionMarginStatus)>],
    ) -> Result<(), E> {
        self.qualify_offline_candidate(pristine)?;
        closing.qualify_offline_candidate(pristine)?;
        if ticks.len() > 8192
            || ticks.iter().any(|tick| {
                tick.len() > 128
                    || !tick.windows(2).all(|w| w[0].0 < w[1].0)
                    || tick.iter().any(|(s, _)| {
                        s.is_empty() || s.len() > 128 || s.chars().any(char::is_control)
                    })
            })
        {
            return Err(E::Invalid);
        }
        let reconstructed = reconstruct(self)?;
        if reconstructed.inspect_registered_state()? != *self {
            return Err(E::Mismatch);
        }
        for tick in ticks {
            let statuses = tick.iter().cloned().collect();
            let _ = reconstructed.on_tick(&statuses);
        }
        let actual = reconstructed.inspect_registered_state()?;
        fn slots(
            snapshot: &RegisteredRiskSnapshot,
        ) -> impl Iterator<Item = &crate::MarginStateSnapshot> {
            snapshot
                .pre_trade
                .iter()
                .chain(snapshot.position.as_deref().unwrap_or_default())
                .filter_map(|s| match s {
                    RegisteredRiskState::Margin(m) => Some(m),
                    _ => None,
                })
        }
        if !slots(&actual).eq(slots(closing)) {
            return Err(E::Mismatch);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MarketConditionConfig, PriceSource, RiskLimits};
    use apexes_core::{MarketEvent, TradeEvent, Venue};
    use apexes_indicators::{Indicator, RollingStdDev};
    use chrono::{DateTime, Utc};
    use rust_decimal_macros::dec;

    #[test]
    fn reconstructs_all_roles_and_actual_shared_aliases_with_exact_indicator_state() {
        let config = MarketConditionConfig {
            volatility_window: 3,
            volatility_threshold: dec!(1),
            jump_threshold_pct: dec!(0.05),
            sensitivity: dec!(1),
            price_source: PriceSource::Trade,
            account_equity_volatility_threshold: Some(dec!(1)),
            include_spot: false,
        };
        let limits = RiskLimits {
            max_daily_trade_count: Some(1),
            max_position_per_symbol: Some(dec!(1)),
            min_account_equity: Some(dec!(10)),
            ..Default::default()
        };
        let (cpre, cin) = CircuitBreaker::new(limits.clone()).split();
        let (mpre, mpos) = MarginMonitor::new(dec!(1.5)).split();
        let (vpre, vevent, _) = MarketConditionMonitor::new(config.clone()).split();
        let fresh = CompositeRiskChecker::new()
            .with_pre_trade_check(Box::new(LimitChecker::new(limits.clone())))
            .with_pre_trade_check(Box::new(cpre))
            .with_pre_trade_check(Box::new(mpre))
            .with_pre_trade_check(Box::new(vpre))
            .with_pre_trade_check(Box::new(crate::SelfTradePreventer))
            .with_pre_trade_check(Box::new(crate::SymbolVenueList::new(
                ListMode::Whitelist(["BTCUSDT".into()].into_iter().collect()),
                ListMode::Disabled,
            )))
            .with_in_trade_monitor(Box::new(cin))
            .with_in_trade_monitor(Box::new(CircuitBreaker::new(limits)))
            .with_position_monitor(Box::new(mpos))
            .with_market_condition_monitor(Box::new(vevent));
        let pristine = fresh.inspect_registered_state().unwrap();
        let mut retained = pristine.clone();
        if let RegisteredRiskState::Limits(s) = &mut retained.pre_trade[0] {
            s.day = Some(
                DateTime::<Utc>::from_timestamp(1_800_000_000, 0)
                    .unwrap()
                    .date_naive(),
            );
            s.trade_count = 2;
            s.traded_volume = dec!(100);
        }
        if let RegisteredRiskState::Circuit(s) = &mut retained.pre_trade[1] {
            s.tripped_symbols = vec!["BTCUSDT".into()];
            s.account_tripped = true;
        }
        retained.in_trade[0] = retained.pre_trade[1].clone();
        if let RegisteredRiskState::Margin(s) = &mut retained.pre_trade[2] {
            s.tripped_symbols = vec!["BTCUSDT".into()];
        }
        retained.position.as_mut().unwrap()[0] = retained.pre_trade[2].clone();
        let mut volatility = RollingStdDev::new(3);
        for value in [dec!(100), dec!(105), dec!(120)] {
            volatility.update(value);
        }
        let state = apexes_indicators::checkpoint::StddevState::capture(&volatility);
        if let RegisteredRiskState::MarketCondition(s) = &mut retained.pre_trade[3] {
            s.symbols = vec![crate::MarketSymbolSnapshot {
                symbol: "BTCUSDT".into(),
                last_price: dec!(120),
                volatility: state.clone(),
                reduce_fraction: Some(dec!(0.5)),
            }];
            s.equity_volatility = Some(state);
            s.account_wide_reduce_fraction = Some(dec!(0.25));
        }
        retained.market_condition.as_mut().unwrap()[0] = retained.pre_trade[3].clone();
        retained.qualify_isolated_restoration(&pristine).unwrap();
        assert_eq!(fresh.inspect_registered_state().unwrap(), pristine);
        let restored = retained.restore_candidate(&pristine).unwrap();
        assert_eq!(restored.inspect_registered_state().unwrap(), retained);
        // A new event mutates the actual shared market state in both roles.
        let event = MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            price: dec!(121),
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp: DateTime::<Utc>::from_timestamp(1_800_000_001, 0).unwrap(),
        });
        let _ = restored.on_market_event(&event);
        let next = restored.inspect_registered_state().unwrap();
        assert_ne!(next.pre_trade[3], retained.pre_trade[3]);
        assert_eq!(next.pre_trade[3], next.market_condition.unwrap()[0]);
        assert_eq!(fresh.inspect_registered_state().unwrap(), pristine);
        let mut broken = retained.clone();
        broken.aliases.as_mut().unwrap().in_trade[0] = None;
        assert!(broken.qualify_isolated_restoration(&pristine).is_err());
        let mut broken = retained.clone();
        broken.pre_trade[1] = pristine.pre_trade[1].clone();
        assert!(broken.qualify_isolated_restoration(&pristine).is_err());
        if let (RegisteredRiskState::MarketCondition(s), RegisteredRiskState::MarketCondition(p)) =
            (&retained.pre_trade[3], &pristine.pre_trade[3])
        {
            s.qualify_isolated_restoration(p).unwrap();
            let restored = s.restore_candidate(p).unwrap();
            assert_eq!(restored.inspect_checkpoint().unwrap(), *s);
            assert!(s.qualify_isolated_restoration(s).is_err());
        } else {
            panic!("market role missing");
        }
    }
    #[test]
    fn market_replay_preserves_shared_aliases_and_rejects_wrong_closing_state() {
        use crate::MarketConditionEventMonitor;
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
        let (other_pre, other_event, _) = MarketConditionMonitor::new(config.clone()).split();
        let checker = CompositeRiskChecker::new()
            .with_pre_trade_check(Box::new(pre))
            .with_pre_trade_check(Box::new(other_pre))
            .with_market_condition_monitor(Box::new(event))
            .with_market_condition_monitor(Box::new(duplicate))
            .with_market_condition_monitor(Box::new(other_event));
        let (_, mut local_event, local_read) = MarketConditionMonitor::new(config).split();
        let pristine = checker.inspect_registered_state().unwrap();
        let local_pristine = local_read.inspect_checkpoint().unwrap();
        let events = [dec!(90), dec!(95), dec!(100), dec!(125)].map(|price| {
            MarketEvent::Trade(TradeEvent {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                price,
                quantity: dec!(1),
                side: None,
                trade_id: None,
                timestamp: Utc::now(),
            })
        });
        for event in &events[..2] {
            let _ = checker.on_market_event(event);
            let _ = checker.on_equity_update(dec!(90000));
            let _ = local_event.on_market_event(event);
            let _ = local_read.on_equity_update(dec!(90000));
        }
        let opening = checker.inspect_registered_state().unwrap();
        let local_opening = local_read.inspect_checkpoint().unwrap();
        let inputs = [(&events[2], dec!(95000)), (&events[3], dec!(100000))];
        for (event, equity) in inputs {
            let _ = checker.on_market_event(event);
            let _ = checker.on_equity_update(equity);
            let _ = local_event.on_market_event(event);
            let _ = local_read.on_equity_update(equity);
        }
        let closing = checker.inspect_registered_state().unwrap();
        let local_closing = local_read.inspect_checkpoint().unwrap();
        assert_ne!(opening, closing);
        opening
            .qualify_market_replay(&closing, &pristine, &inputs)
            .unwrap();
        local_opening
            .qualify_market_replay(&local_closing, &local_pristine, &inputs)
            .unwrap();
        assert_eq!(checker.inspect_registered_state().unwrap(), closing);
        assert_eq!(local_read.inspect_checkpoint().unwrap(), local_closing);
        let projection = opening.project_market_replay(&pristine, &inputs).unwrap();
        assert_eq!(projection, closing.inspect_market_slots().unwrap());
        assert_eq!(projection.len(), 5);
        assert_eq!(
            (
                projection[0].pre_trade,
                projection[0].index,
                projection[0].alias
            ),
            (true, 0, 0)
        );
        assert_eq!(
            (
                projection[2].pre_trade,
                projection[2].index,
                projection[2].alias
            ),
            (false, 0, 0)
        );
        assert_eq!(projection[2].state, projection[3].state);
        assert_eq!(projection[0].state, projection[2].state);
        assert_ne!(projection[1].alias, projection[0].alias);
        let seeded = [(&events[2], dec!(96000)), (&events[3], dec!(101000))];
        let counterfactual = opening.project_market_replay(&pristine, &seeded).unwrap();
        assert_ne!(counterfactual, projection);
        assert_eq!(counterfactual[0].state.symbols, projection[0].state.symbols);
        assert_eq!(counterfactual[0].state, counterfactual[3].state);
        let local_projection = local_opening
            .project_market_replay(&local_pristine, &inputs)
            .unwrap();
        assert_eq!(local_projection, local_closing);
        let local_seeded = local_opening
            .project_market_replay(&local_pristine, &seeded)
            .unwrap();
        assert_eq!(local_seeded, counterfactual[0].state);
        assert_ne!(local_seeded, local_closing);
        assert!(
            local_opening
                .project_market_replay(&local_closing, &seeded)
                .is_err()
        );
        let mut changed_pristine = local_pristine.clone();
        changed_pristine.config.volatility_threshold = dec!(2);
        assert!(
            local_opening
                .project_market_replay(&changed_pristine, &seeded)
                .is_err()
        );
        assert!(
            local_opening
                .project_market_replay(&local_pristine, &[(&events[2], dec!(0))])
                .is_err()
        );
        assert_eq!(local_read.inspect_checkpoint().unwrap(), local_closing);
        let mut unsupported = opening.clone();
        unsupported.market_condition.as_mut().unwrap()[0] = RegisteredRiskState::Unsupported;
        assert!(
            unsupported
                .project_market_replay(&pristine, &seeded)
                .is_err()
        );
        let mut legacy = opening.clone();
        legacy.aliases = None;
        assert!(legacy.project_market_replay(&pristine, &seeded).is_err());
        assert_eq!(
            opening.project_market_replay(&pristine, &[(&events[2], dec!(0))]),
            Err(E::Invalid)
        );
        let reversed = [inputs[1], inputs[0]];
        assert_eq!(
            opening.qualify_market_replay(&closing, &pristine, &reversed),
            Err(E::Mismatch)
        );
        assert_eq!(
            local_opening.qualify_market_replay(&local_closing, &local_pristine, &reversed),
            Err(E::Mismatch)
        );
        assert_eq!(
            opening.qualify_market_replay(&opening, &pristine, &inputs),
            Err(E::Mismatch)
        );
        assert_eq!(
            pristine.qualify_market_replay(&closing, &pristine, &inputs),
            Err(E::Mismatch)
        );
        assert_eq!(
            local_opening.qualify_market_replay(
                &local_closing,
                &local_pristine,
                &[(&events[2], dec!(0))]
            ),
            Err(E::Invalid)
        );
    }
    #[test]
    fn limit_replay_matches_actual_callbacks_across_utc_rollover() {
        use apexes_core::{AssetClass, OrderType, Side};
        use apexes_strategy::{OrderIntent, OrderRouting};
        let checker = CompositeRiskChecker::new()
            .with_pre_trade_check(Box::new(LimitChecker::new(RiskLimits::default())));
        let pristine = checker.inspect_registered_state().unwrap();
        let day1 = DateTime::parse_from_rfc3339("2026-11-28T23:59:58Z")
            .unwrap()
            .with_timezone(&Utc);
        let day2 = day1 + chrono::TimeDelta::seconds(2);
        let mut intent = OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Market,
            quantity: dec!(2),
            price: None,
            stop_price: None,
            execution_algo: None,
            routing: OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        };
        checker.on_order_accepted(&intent, day1);
        let opening = checker.inspect_registered_state().unwrap();
        intent.quantity = dec!(3);
        checker.on_order_accepted(&intent, day1);
        intent.quantity = dec!(4);
        checker.on_order_accepted(&intent, day2);
        intent.quantity = dec!(5);
        checker.on_order_accepted(&intent, day2);
        let closing = checker.inspect_registered_state().unwrap();
        let inputs = [(day1, dec!(3)), (day2, dec!(4)), (day2, dec!(5))];
        opening
            .qualify_limit_counter_replay(&closing, &pristine, &inputs)
            .unwrap();
        assert!(
            matches!(&closing.pre_trade[0], RegisteredRiskState::Limits(s)
            if s.day == Some(day2.date_naive()) && s.trade_count == 2 && s.traded_volume == dec!(9))
        );
        assert_eq!(
            opening.qualify_limit_counter_replay(&closing, &pristine, &inputs[..2]),
            Err(E::Mismatch)
        );
        let wrong = [(day1, dec!(3)), (day2, dec!(4)), (day2, dec!(6))];
        assert_eq!(
            opening.qualify_limit_counter_replay(&closing, &pristine, &wrong),
            Err(E::Mismatch)
        );
        let reversed = [inputs[1], inputs[0]];
        assert_eq!(
            opening.qualify_limit_counter_replay(&closing, &pristine, &reversed),
            Err(E::Invalid)
        );
        opening
            .qualify_limit_counter_replay(&opening, &pristine, &[])
            .unwrap();
        assert_eq!(checker.inspect_registered_state().unwrap(), closing);
    }
    #[test]
    fn circuit_replay_matches_shared_trip_and_reset_callbacks() {
        use apexes_core::{Fill, FillId, OrderId, Side};
        let limits = RiskLimits {
            max_position_per_symbol: Some(dec!(2)),
            min_account_equity: Some(dec!(100)),
            ..Default::default()
        };
        let (pre, monitor) = CircuitBreaker::new(limits.clone()).split();
        let checker = CompositeRiskChecker::new()
            .with_pre_trade_check(Box::new(pre))
            .with_pre_trade_check(Box::new(CircuitBreaker::new(limits)))
            .with_in_trade_monitor(Box::new(monitor));
        let pristine = checker.inspect_registered_state().unwrap();
        let fill = Fill {
            id: FillId("00000000-0000-0000-0000-000000000001".parse().unwrap()),
            order_id: OrderId("00000000-0000-0000-0000-000000000002".parse().unwrap()),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            side: Side::Buy,
            quantity: dec!(1),
            price: dec!(100),
            fee: dec!(0),
            fee_currency: None,
            filled_at: Utc::now(),
            leverage: None,
            margin_mode: None,
        };
        let _ = checker.on_fill(&fill, &HashMap::new(), &HashMap::new());
        let tripped = checker.inspect_registered_state().unwrap();
        let input = CircuitFillInput {
            symbol: fill.symbol.clone(),
            quantity: dec!(0),
            total_balance: dec!(0),
        };
        pristine
            .qualify_circuit_replay(&tripped, &pristine, std::slice::from_ref(&input))
            .unwrap();
        assert!(
            matches!(&tripped.pre_trade[0], RegisteredRiskState::Circuit(s) if s.account_tripped)
        );
        assert!(
            matches!(&tripped.pre_trade[1], RegisteredRiskState::Circuit(s) if !s.account_tripped)
        );
        assert_eq!(tripped.pre_trade[0], tripped.in_trade[0]);
        let actual = pristine
            .project_circuit_replay(&pristine, std::slice::from_ref(&input))
            .unwrap();
        assert_eq!(actual, tripped.inspect_circuit_slots().unwrap());
        assert_eq!(
            (actual[0].pre_trade, actual[0].index, actual[0].alias),
            (true, 0, Some(0))
        );
        assert_eq!(actual[1].alias, None);
        assert_eq!(actual[2].alias, Some(0));
        let hypothetical = pristine
            .project_circuit_replay(
                &pristine,
                &[CircuitFillInput {
                    total_balance: dec!(150),
                    quantity: input.quantity,
                    ..input.clone()
                }],
            )
            .unwrap();
        assert!(!hypothetical[0].state.account_tripped);
        assert_eq!(
            hypothetical[0].state.tripped_symbols,
            actual[0].state.tripped_symbols
        );
        assert_eq!(hypothetical[0].state, hypothetical[2].state);
        assert_eq!(hypothetical[1], actual[1]);
        assert_ne!(hypothetical, actual);
        assert_eq!(checker.inspect_registered_state().unwrap(), tripped);
        let mut unsupported = pristine.clone();
        unsupported.in_trade[0] = RegisteredRiskState::Unsupported;
        assert!(unsupported.project_circuit_replay(&pristine, &[]).is_err());
        let mut legacy = pristine.clone();
        legacy.aliases = None;
        assert!(legacy.project_circuit_replay(&pristine, &[]).is_err());
        let _ = checker.on_fill(
            &fill,
            &HashMap::new(),
            &HashMap::from([("USDT".into(), dec!(100))]),
        );
        let cleared = checker.inspect_registered_state().unwrap();
        let reset = CircuitFillInput {
            total_balance: dec!(100),
            ..input.clone()
        };
        tripped
            .qualify_circuit_replay(&cleared, &pristine, std::slice::from_ref(&reset))
            .unwrap();
        assert_eq!(cleared, pristine);
        assert_eq!(
            pristine.qualify_circuit_replay(&tripped, &pristine, &[]),
            Err(E::Mismatch)
        );
        assert_eq!(
            tripped.qualify_circuit_replay(&cleared, &pristine, &[input]),
            Err(E::Mismatch)
        );
    }
    #[test]
    fn margin_replay_preserves_trips_until_explicit_healthy_tick() {
        use apexes_strategy::PositionMarginStatus;
        let (pre, monitor) = MarginMonitor::new(dec!(1.5)).split();
        let checker = CompositeRiskChecker::new()
            .with_pre_trade_check(Box::new(pre))
            .with_position_monitor(Box::new(monitor));
        let pristine = checker.inspect_registered_state().unwrap();
        let breached = vec![(
            "BTCUSDT".into(),
            PositionMarginStatus {
                margin_ratio: Some(dec!(1.5)),
                liquidation_price: Some(dec!(80)),
            },
        )];
        let _ = checker.on_tick(&breached.iter().cloned().collect());
        let opening = checker.inspect_registered_state().unwrap();
        let missing = vec![(
            "BTCUSDT".into(),
            PositionMarginStatus {
                margin_ratio: None,
                liquidation_price: None,
            },
        )];
        let _ = checker.on_tick(&missing.iter().cloned().collect());
        let _ = checker.on_tick(&HashMap::new());
        assert_eq!(checker.inspect_registered_state().unwrap(), opening);
        opening
            .qualify_margin_replay(&opening, &pristine, &[missing.clone(), vec![]])
            .unwrap();
        let healthy = vec![(
            "BTCUSDT".into(),
            PositionMarginStatus {
                margin_ratio: Some(dec!(2)),
                liquidation_price: Some(dec!(80)),
            },
        )];
        let _ = checker.on_tick(&healthy.iter().cloned().collect());
        let closing = checker.inspect_registered_state().unwrap();
        assert_eq!(closing, pristine);
        opening
            .qualify_margin_replay(&closing, &pristine, &[missing, vec![], healthy.clone()])
            .unwrap();
        assert_eq!(
            opening.qualify_margin_replay(&closing, &pristine, &[vec![]]),
            Err(E::Mismatch)
        );
        assert_eq!(
            opening.qualify_margin_replay(&closing, &pristine, &[healthy, breached]),
            Err(E::Mismatch)
        );
    }
}
