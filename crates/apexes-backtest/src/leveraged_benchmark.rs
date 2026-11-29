//! F03.05: synthetic fixed-unit, long-only linear leveraged buy-and-hold.
//!
//! Reference costs are explicit assumptions, not observed exchange funding or
//! executable fills. Holding charges use opening notional and elapsed UTC time
//! (ACT/24h). No constant-leverage rebalancing or liquidation is simulated;
//! observed collateral exhaustion makes this methodology unavailable.
use crate::{BacktestConfig, BacktestReport, benchmark::BenchmarkEvidence};
use apexes_core::{AssetClass, Fill, MarketEvent, Side, TradeEvent, Venue};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

const OVERFLOW: &str = "leveraged benchmark Decimal arithmetic overflow or precision loss";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeveragedBenchmarkPolicy {
    pub symbol: String,
    pub leverage: Decimal,
    pub max_end_age_ms: u32,
    pub entry_cost_bps: Decimal,
    pub exit_cost_bps: Decimal,
    /// Explicit synthetic charge on opening notional, not exchange funding.
    pub holding_cost_bps_per_day: Decimal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeveragedBenchmarkMethod {
    FixedUnitLinearBuyAndHold,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeveragedComparison {
    pub method: LeveragedBenchmarkMethod,
    pub quote_currency: String,
    pub start_at: DateTime<Utc>,
    pub end_at: DateTime<Utc>,
    pub last_reference_at: DateTime<Utc>,
    pub start_price: Decimal,
    pub end_price: Decimal,
    pub initial_equity: Decimal,
    pub final_strategy_equity: Decimal,
    pub final_benchmark_equity: Decimal,
    pub units: Decimal,
    pub opening_notional: Decimal,
    pub closing_notional: Decimal,
    pub gross_pnl: Decimal,
    pub entry_cost: Decimal,
    pub exit_cost: Decimal,
    pub holding_cost: Decimal,
    pub strategy_return: Decimal,
    pub benchmark_return: Decimal,
    pub unleveraged_price_return: Decimal,
    pub cash_return: Decimal,
    pub excess_vs_cash: Decimal,
    pub excess_vs_benchmark: Decimal,
}

pub(crate) struct LeveragedReference {
    comparison: LeveragedComparison,
    venue: Venue,
    expected_points: usize,
}

struct Scope {
    quote: String,
    venue: Venue,
    capital: Decimal,
}

struct Horizon<'a> {
    first: &'a TradeEvent,
    last: &'a TradeEvent,
    end: DateTime<Utc>,
}

struct ReferencePosition {
    first: TradeEvent,
    capital: Decimal,
    units: Decimal,
    opening: Decimal,
    entry: Decimal,
}

struct ReferenceValue {
    closing: Decimal,
    pnl: Decimal,
    exit: Decimal,
    holding: Decimal,
    equity: Decimal,
}

fn rate(end: Decimal, start: Decimal) -> Result<Decimal, String> {
    end.checked_sub(start)
        .and_then(|v| v.checked_div(start))
        .ok_or_else(|| OVERFLOW.into())
}

fn apply_component(prior: Decimal, delta: Decimal) -> Result<Decimal, String> {
    prior
        .checked_add(delta)
        .filter(|next| delta.is_zero() || *next != prior)
        .ok_or_else(|| OVERFLOW.into())
}

impl LeveragedBenchmarkPolicy {
    pub(crate) fn prepare(
        &self,
        config: &BacktestConfig,
        events: &[MarketEvent],
        verified: bool,
        event_time: bool,
    ) -> Result<LeveragedReference, String> {
        let scope = self.scope(config, verified)?;
        let horizon = self.horizon(config, events, event_time, scope.venue)?;
        let position = ReferencePosition::new(self, scope.capital, horizon.first)?;
        self.verify_path(&position, events)?;
        let value = self.value(&position, horizon.last, horizon.end, true)?;
        Ok(LeveragedReference {
            venue: scope.venue,
            expected_points: events.len().checked_add(1).ok_or(OVERFLOW)?,
            comparison: comparison(scope, horizon, position, value)?,
        })
    }

    fn validate(&self) -> Result<(), String> {
        if self.symbol.trim().is_empty()
            || self.max_end_age_ms == 0
            || self.leverage < Decimal::ONE
            || [
                self.entry_cost_bps,
                self.exit_cost_bps,
                self.holding_cost_bps_per_day,
            ]
            .iter()
            .any(|c| *c < Decimal::ZERO)
        {
            return Err(
                "configure symbol, positive freshness, leverage at least one and nonnegative costs"
                    .into(),
            );
        }
        Ok(())
    }

    fn scope(&self, config: &BacktestConfig, verified: bool) -> Result<Scope, String> {
        if !verified || config.control.is_some() {
            return Err(
                "leveraged benchmark requires verified replay without external control".into(),
            );
        }
        self.validate()?;
        let [instrument] = config.instruments.as_slice() else {
            return Err("leveraged benchmark requires one instrument".into());
        };
        let quote = instrument
            .quote_currency
            .as_deref()
            .filter(|q| !q.trim().is_empty())
            .ok_or("missing quote currency")?;
        if instrument.symbol != self.symbol
            || instrument.multiplier != Decimal::ONE
            || !matches!(
                instrument.asset_class,
                AssetClass::Spot | AssetClass::Perpetual
            )
            || instrument
                .base_currency
                .as_deref()
                .is_none_or(|b| b.trim().is_empty() || b == quote)
        {
            return Err("leveraged benchmark requires unit-multiplier linear Spot or Perpetual with distinct base and quote".into());
        }
        let capital = config
            .initial_balances
            .get(quote)
            .copied()
            .filter(|c| *c > Decimal::ZERO)
            .ok_or("positive starting quote cash required")?;
        if config
            .initial_balances
            .iter()
            .any(|(asset, amount)| asset != quote && !amount.is_zero())
        {
            return Err("leveraged benchmark requires cash-only initial balances".into());
        }
        Ok(Scope {
            quote: quote.into(),
            venue: instrument.venue,
            capital,
        })
    }

    fn horizon<'a>(
        &self,
        config: &BacktestConfig,
        events: &'a [MarketEvent],
        event_time: bool,
        venue: Venue,
    ) -> Result<Horizon<'a>, String> {
        crate::replay_identity::validate_observation_order(events, event_time)?;
        let Some(MarketEvent::Trade(first)) = events.first() else {
            return Err("first-event trade reference required".into());
        };
        let end = replay_end(config, events)?;
        let last = events.iter().try_fold(first, |previous, event| {
            let MarketEvent::Trade(trade) = event else {
                return Ok(previous);
            };
            if trade.symbol != self.symbol || trade.venue != venue || trade.price <= Decimal::ZERO {
                return Err("invalid trade reference in leveraged benchmark scope".to_string());
            }
            Ok(trade)
        })?;
        if end - last.timestamp > TimeDelta::milliseconds(i64::from(self.max_end_age_ms)) {
            return Err("final leveraged reference is stale".into());
        }
        Ok(Horizon { first, last, end })
    }

    fn verify_path(
        &self,
        position: &ReferencePosition,
        events: &[MarketEvent],
    ) -> Result<(), String> {
        events
            .iter()
            .try_fold(&position.first, |previous, event| {
                let price = match event {
                    MarketEvent::Trade(trade) => trade,
                    _ => previous,
                };
                self.value(
                    position,
                    price,
                    crate::market_data_source::observation_timestamp(event),
                    false,
                )?;
                Ok::<_, String>(price)
            })
            .map(|_| ())
    }

    fn value(
        &self,
        position: &ReferencePosition,
        last: &TradeEvent,
        end: DateTime<Utc>,
        terminal: bool,
    ) -> Result<ReferenceValue, String> {
        let closing = position.units.checked_mul(last.price).ok_or(OVERFLOW)?;
        let pnl = last
            .price
            .checked_sub(position.first.price)
            .and_then(|v| position.units.checked_mul(v))
            .filter(|pnl| last.price == position.first.price || !pnl.is_zero())
            .ok_or(OVERFLOW)?;
        let exit = if terminal {
            cost(closing, self.exit_cost_bps)?
        } else {
            Decimal::ZERO
        };
        let holding = self.holding_cost(position, end)?;
        let equity = [pnl, -position.entry, -exit, -holding]
            .into_iter()
            .try_fold(position.capital, apply_component)?;
        if equity <= Decimal::ZERO {
            return Err(
                "reference collateral exhausted; liquidation methodology unsupported".into(),
            );
        }
        Ok(ReferenceValue {
            closing,
            pnl,
            exit,
            holding,
            equity,
        })
    }

    fn holding_cost(
        &self,
        position: &ReferencePosition,
        end: DateTime<Utc>,
    ) -> Result<Decimal, String> {
        let elapsed = Decimal::from((end - position.first.timestamp).num_milliseconds());
        position
            .opening
            .checked_mul(self.holding_cost_bps_per_day)
            .and_then(|v| v.checked_mul(elapsed))
            .and_then(|v| v.checked_div(Decimal::from(864_000_000_000_u64)))
            .filter(|v| {
                self.holding_cost_bps_per_day.is_zero() || elapsed.is_zero() || !v.is_zero()
            })
            .ok_or_else(|| OVERFLOW.into())
    }

    pub(crate) fn finish(
        self,
        reference: Result<LeveragedReference, String>,
        report: &BacktestReport,
    ) -> BenchmarkEvidence {
        match reference.and_then(|r| r.compare(&self.symbol, report)) {
            Ok(comparison) => BenchmarkEvidence::LeveragedAvailable {
                policy: self,
                comparison: Box::new(comparison),
            },
            Err(reason) => BenchmarkEvidence::LeveragedUnavailable {
                policy: self,
                reason,
            },
        }
    }
}

impl ReferencePosition {
    fn new(
        policy: &LeveragedBenchmarkPolicy,
        capital: Decimal,
        first: &TradeEvent,
    ) -> Result<Self, String> {
        let opening = capital.checked_mul(policy.leverage).ok_or(OVERFLOW)?;
        let units = opening
            .checked_div(first.price)
            .filter(|u| *u > Decimal::ZERO)
            .ok_or(OVERFLOW)?;
        if units.checked_mul(first.price) != Some(opening) {
            return Err(OVERFLOW.into());
        }
        Ok(Self {
            first: first.clone(),
            capital,
            units,
            opening,
            entry: cost(opening, policy.entry_cost_bps)?,
        })
    }
}

fn replay_end(config: &BacktestConfig, events: &[MarketEvent]) -> Result<DateTime<Utc>, String> {
    let end = events
        .last()
        .map(crate::market_data_source::observation_timestamp)
        .ok_or("empty horizon")?;
    let declared_end = config
        .date_range
        .end
        .and_hms_opt(0, 0, 0)
        .ok_or("invalid replay end date")?
        .and_utc();
    if end > declared_end {
        return Err("observation extends beyond verified replay range".into());
    }
    Ok(end)
}

fn comparison(
    scope: Scope,
    horizon: Horizon<'_>,
    position: ReferencePosition,
    value: ReferenceValue,
) -> Result<LeveragedComparison, String> {
    Ok(LeveragedComparison {
        method: LeveragedBenchmarkMethod::FixedUnitLinearBuyAndHold,
        quote_currency: scope.quote,
        start_at: horizon.first.timestamp,
        end_at: horizon.end,
        last_reference_at: horizon.last.timestamp,
        start_price: horizon.first.price,
        end_price: horizon.last.price,
        initial_equity: position.capital,
        final_strategy_equity: position.capital,
        final_benchmark_equity: value.equity,
        units: position.units,
        opening_notional: position.opening,
        closing_notional: value.closing,
        gross_pnl: value.pnl,
        entry_cost: position.entry,
        exit_cost: value.exit,
        holding_cost: value.holding,
        strategy_return: Decimal::ZERO,
        benchmark_return: rate(value.equity, position.capital)?,
        unleveraged_price_return: rate(horizon.last.price, horizon.first.price)?,
        cash_return: Decimal::ZERO,
        excess_vs_cash: Decimal::ZERO,
        excess_vs_benchmark: Decimal::ZERO,
    })
}

fn cost(notional: Decimal, bps: Decimal) -> Result<Decimal, String> {
    notional
        .checked_mul(bps)
        .and_then(|v| v.checked_div(Decimal::from(10_000)))
        .filter(|v| bps.is_zero() || !v.is_zero())
        .ok_or_else(|| OVERFLOW.into())
}

impl LeveragedReference {
    fn compare(self, symbol: &str, report: &BacktestReport) -> Result<LeveragedComparison, String> {
        let final_equity = self.validate_horizon(report)?;
        let execution_equity = self.execution_equity(symbol, &report.trades)?;
        let accounted = self.funded_equity(symbol, execution_equity, report)?;
        if accounted != final_equity {
            return Err(
                "strategy final equity does not reconcile to quote-valued fills and funding".into(),
            );
        }
        let strategy_return = rate(final_equity, self.comparison.initial_equity)?;
        Ok(LeveragedComparison {
            final_strategy_equity: final_equity,
            strategy_return,
            excess_vs_cash: strategy_return,
            excess_vs_benchmark: strategy_return
                .checked_sub(self.comparison.benchmark_return)
                .ok_or(OVERFLOW)?,
            ..self.comparison
        })
    }

    fn validate_horizon(&self, report: &BacktestReport) -> Result<Decimal, String> {
        let c = &self.comparison;
        let &(end, final_equity) = report.equity_curve.last().ok_or("empty equity curve")?;
        if report.equity_curve.len() != self.expected_points
            || report.equity_curve.first() != Some(&(c.start_at, c.initial_equity))
            || end != c.end_at
            || report
                .event_latency
                .as_ref()
                .is_some_and(|r| r.regressing_events != 0)
        {
            return Err("strategy equity curve does not cover verified replay horizon".into());
        }
        Ok(final_equity)
    }

    fn execution_equity(&self, symbol: &str, fills: &[Fill]) -> Result<Decimal, String> {
        let c = &self.comparison;
        fills.iter().try_fold(c.initial_equity, |equity, fill| {
            if fill.symbol != symbol
                || fill.venue != self.venue
                || fill.quantity <= Decimal::ZERO
                || fill.price <= Decimal::ZERO
                || !(c.start_at..=c.end_at).contains(&fill.filled_at)
                || fill.leverage.is_some_and(|l| l < Decimal::ONE)
                || (!fill.fee.is_zero()
                    && fill
                        .fee_currency
                        .as_deref()
                        .is_some_and(|a| a != c.quote_currency))
            {
                return Err("incompatible strategy execution economics or fee valuation".into());
            }
            let delta = match fill.side {
                Side::Buy => c.end_price.checked_sub(fill.price),
                Side::Sell => fill.price.checked_sub(c.end_price),
            }
            .and_then(|v| v.checked_mul(fill.quantity))
            .ok_or(OVERFLOW)?;
            apply_component(apply_component(equity, delta)?, -fill.fee)
        })
    }

    fn funded_equity(
        &self,
        symbol: &str,
        equity: Decimal,
        report: &BacktestReport,
    ) -> Result<Decimal, String> {
        let Some(funding) = &report.funding else {
            return Ok(equity);
        };
        funding
            .settlements
            .iter()
            .try_fold(equity, |prior, settlement| {
                let m = &settlement.movement;
                if m.symbol != symbol
                    || m.venue != self.venue
                    || m.quote_currency != self.comparison.quote_currency
                {
                    return Err("incompatible funding currency or scope".into());
                }
                apply_component(prior, m.balance_delta)
            })
    }
}
