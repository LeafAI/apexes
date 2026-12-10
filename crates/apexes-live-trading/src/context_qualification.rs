//! F04.03 read-only source qualification through the actual managed executor.
//! This is an isolated observation session, never a trading startup.
use crate::order_executor_adapter::OrderManagerExecutor;
use apexes_core::{AssetClass, Instrument, MarketDataProvider, MarketEvent, Side};
use apexes_oms::{KillSwitch, OrderManager};
use apexes_strategy::{
    DepthBookIntegrity, InstrumentContext, LiveDepthCostContext, OrderExecutor, StrategyContext,
    UsdmCostScenario, health_context::HealthPhase,
};
use chrono::{DateTime, TimeDelta, Utc};
mod source_window;
use futures::StreamExt;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use source_window::SourceWindow;
pub use source_window::{ResponseInterval, TransportInterval};
use std::{collections::HashMap, sync::Arc, time::Duration};

const SOURCE_TIMEOUT: Duration = Duration::from_secs(10);
const MARKET_TIMEOUT: Duration = Duration::from_secs(20);
const MAX_EVENTS: usize = 50_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContextSelection {
    pub instrument: Instrument,
    pub order_quantity: Decimal,
    /// Explicit hypothetical magnitude, never inferred from the wallet or position.
    pub funding_boundary_quantity: Option<Decimal>,
}

impl ContextSelection {
    pub fn valid(&self) -> bool {
        let i = &self.instrument;
        let supported = match i.asset_class {
            AssetClass::Spot => {
                apexes_core::spot_wallet::wallet_pair(i).is_some()
                    && self.funding_boundary_quantity.is_none()
            }
            AssetClass::Perpetual => {
                apexes_core::UsdmPositionRiskObservation::supports(i)
                    && self
                        .funding_boundary_quantity
                        .is_some_and(|q| q > Decimal::ZERO)
            }
            _ => false,
        };
        supported
            && i.tick_size > Decimal::ZERO
            && i.lot_size > Decimal::ZERO
            && self.order_quantity > Decimal::ZERO
            && self.order_quantity.checked_rem(i.lot_size) == Some(Decimal::ZERO)
    }
}

/// Redacted proof of the strategy-facing venue capital projection. This
/// deliberately retains no amounts, balances, position counts or account ID.
#[derive(Debug, Clone, Serialize)]
pub struct CapitalViewEvidence {
    pub kind: &'static str,
    pub wallet_requested_at: DateTime<Utc>,
    pub wallet_received_at: DateTime<Utc>,
    pub local_ledger_available: bool,
    pub local_reservations_available: bool,
    pub local_allocations_qualified: bool,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct CallbackEvidence {
    pub decision_at: Option<DateTime<Utc>>,
    pub wallet_transport: Option<&'static str>,
    pub commission_transport: Option<&'static str>,
    pub wallet_transport_interval: Option<TransportInterval>,
    pub commission_transport_interval: Option<TransportInterval>,
    pub wallet_response_interval: Option<ResponseInterval>,
    pub position_risk_response_interval: Option<ResponseInterval>,
    pub isolated_managed_gate_running: bool,
    pub wallet_context_available: bool,
    pub capital_view: Option<CapitalViewEvidence>,
    pub position_risk_context_available: Option<bool>,
    pub fee_observed_at: Option<DateTime<Utc>>,
    pub depth_sequence: Option<u64>,
    pub depth_observed_at: Option<DateTime<Utc>>,
    pub depth_integrity: Option<&'static str>,
    pub depth_source: Option<String>,
    pub buy_cost_available: bool,
    pub sell_cost_available: bool,
    pub funding_received_at: Option<DateTime<Utc>>,
    pub funding_payload_sha256: Option<String>,
    pub funding_boundary: Option<DateTime<Utc>>,
    pub long_funding_scenario_available: Option<bool>,
    pub short_funding_scenario_available: Option<bool>,
}

impl CallbackEvidence {
    fn complete(&self, product: AssetClass) -> bool {
        let Some(decision) = self.decision_at else {
            return false;
        };
        self.isolated_managed_gate_running
            && self.wallet_transport == Some("succeeded")
            && self.commission_transport == Some("succeeded")
            && self.wallet_context_available
            && self
                .wallet_transport_interval
                .is_some_and(|r| r.outcome == "succeeded")
            && self
                .commission_transport_interval
                .is_some_and(|r| r.outcome == "succeeded")
            && self.wallet_response_interval.is_some()
            && self.capital_view.as_ref().is_some_and(|view| {
                view.kind
                    == match product {
                        AssetClass::Spot => "spot_venue_only",
                        AssetClass::Perpetual => "usdm_margin_venue_only",
                        _ => return false,
                    }
                    && !view.local_ledger_available
                    && !view.local_reservations_available
                    && !view.local_allocations_qualified
                    && view.wallet_requested_at <= view.wallet_received_at
                    && view.wallet_received_at <= decision
                    && decision - view.wallet_requested_at <= TimeDelta::seconds(30)
                    && view.wallet_received_at - view.wallet_requested_at <= TimeDelta::seconds(5)
            })
            && self
                .fee_observed_at
                .is_some_and(|at| at <= decision && decision - at <= TimeDelta::seconds(300))
            && self.depth_sequence.is_some_and(|seq| seq > 0)
            && self
                .depth_observed_at
                .is_some_and(|at| at <= decision && decision - at <= TimeDelta::seconds(1))
            && matches!(
                (product, self.depth_source.as_deref(), self.depth_integrity),
                (
                    AssetClass::Spot,
                    Some("BinanceNativeRangeL2"),
                    Some("verified_ranges")
                ) | (
                    AssetClass::Spot | AssetClass::Perpetual,
                    Some("BinanceBarterSynchronizedL2"),
                    Some("contiguous")
                )
            )
            && self.buy_cost_available
            && self.sell_cost_available
            && match product {
                AssetClass::Spot => {
                    self.position_risk_context_available.is_none()
                        && self.position_risk_response_interval.is_none()
                        && self.funding_received_at.is_none()
                        && self.funding_payload_sha256.is_none()
                        && self.funding_boundary.is_none()
                        && self.long_funding_scenario_available.is_none()
                        && self.short_funding_scenario_available.is_none()
                }
                AssetClass::Perpetual => {
                    self.position_risk_context_available == Some(true)
                        && self.position_risk_response_interval.is_some()
                        && self.funding_received_at.is_some_and(|at| {
                            at <= decision && decision - at <= TimeDelta::seconds(5)
                        })
                        && self.funding_boundary.is_some_and(|at| at > decision)
                        && self.funding_payload_sha256.as_ref().is_some_and(|sha| {
                            sha.len() == 64
                                && sha
                                    .bytes()
                                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                        })
                        && self.long_funding_scenario_available == Some(true)
                        && self.short_funding_scenario_available == Some(true)
                }
                _ => false,
            }
    }

    fn coverage(&self) -> usize {
        [
            self.isolated_managed_gate_running,
            self.wallet_transport == Some("succeeded"),
            self.commission_transport == Some("succeeded"),
            self.wallet_context_available,
            self.capital_view.is_some(),
            self.position_risk_context_available == Some(true),
            self.fee_observed_at.is_some(),
            matches!(self.depth_integrity, Some("contiguous" | "verified_ranges")),
            self.buy_cost_available,
            self.sell_cost_available,
            self.funding_payload_sha256.is_some(),
            self.long_funding_scenario_available == Some(true),
            self.short_funding_scenario_available == Some(true),
        ]
        .into_iter()
        .filter(|v| *v)
        .count()
    }
}

#[derive(Debug, Serialize)]
pub struct ContextQualification {
    pub schema_version: u32,
    pub symbol: String,
    pub asset_class: AssetClass,
    pub started_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
    pub fee_refresh: bool,
    pub wallet_refresh: bool,
    pub position_risk_refresh: Option<bool>,
    pub market_events: usize,
    pub valid_top_of_book_seen: bool,
    pub best_joint_callback: Option<CallbackEvidence>,
    pub complete_selected_source_observation: bool,
    pub termination: &'static str,
    // Deliberately separate qualification of read-only transport and callback
    // sources from a claim about any production session's readiness.
    pub actual_production_session_qualified: bool,
    pub local_ledger_reconciled_to_venue: bool,
    pub historical_archive_authenticated: bool,
    pub trading_authorization: bool,
}

/// Exercise the same capital APIs available to an actual strategy. A
/// wallet-only isolated callback must not imply a reconciled local ledger.
/// Match the complete original wallet value, not just its timestamp.
fn capital_view(
    selected: &ContextSelection,
    event: &MarketEvent,
    ctx: &StrategyContext<'_>,
) -> Option<CapitalViewEvidence> {
    let instrument = &selected.instrument;
    let market = ctx.market_for_event(event)?;
    if market.instrument() != instrument {
        return None;
    }
    // This is an intentionally isolated observation session. Never
    // advertise a local position or reservation as externally qualified.
    if !ctx.positions.is_empty()
        || !ctx.balances.is_empty()
        || !ctx.open_orders.is_empty()
        || !ctx.open_parent_orders.is_empty()
        || !ctx.margin_status.is_empty()
        || ctx.capital.is_some()
    {
        return None;
    }
    let (kind, requested, received) = match instrument.asset_class {
        AssetClass::Spot => {
            let wallet = market.spot_wallet(ctx.now)?;
            let view = ctx.spot_capital(event)?;
            if view.venue_wallet != Some(wallet)
                || Some(view.base_currency.as_str()) != instrument.base_currency.as_deref()
                || Some(view.quote_currency.as_str()) != instrument.quote_currency.as_deref()
                || view.local_base.is_some()
                || view.local_quote.is_some()
                || ctx.margin_capital(event).is_some()
            {
                return None;
            }
            (
                "spot_venue_only",
                wallet.requested_at(),
                wallet.received_at(),
            )
        }
        AssetClass::Perpetual => {
            let wallet = market.usdm_wallet(ctx.now)?;
            let view = ctx.margin_capital(event)?;
            if view.venue_wallet.as_ref() != Some(wallet)
                || Some(view.quote_currency.as_str()) != instrument.quote_currency.as_deref()
                || view.local_source.is_some()
                || view.local_allocation().is_some()
                || view.demo_account.is_some()
                || view.ledger_balance.is_some()
                || view.unallocated_quote.is_some()
                || view.allocation_shortfall.is_some()
                || view.event_margin_mode.is_some()
                || ctx.spot_capital(event).is_some()
                || ctx.event_margin(event).is_some()
            {
                return None;
            }
            (
                "usdm_margin_venue_only",
                wallet.requested_at(),
                wallet.received_at(),
            )
        }
        _ => return None,
    };
    Some(CapitalViewEvidence {
        kind,
        wallet_requested_at: requested,
        wallet_received_at: received,
        local_ledger_available: false,
        local_reservations_available: false,
        local_allocations_qualified: false,
    })
}

fn evaluate(
    selected: &ContextSelection,
    event: &MarketEvent,
    ctx: &StrategyContext<'_>,
    started: DateTime<Utc>,
) -> CallbackEvidence {
    let window = SourceWindow {
        started,
        decision: ctx.now,
    };
    let product = selected.instrument.asset_class;
    let usdm = product == AssetClass::Perpetual;
    let market = ctx
        .market_for_event(event)
        .filter(|m| m.instrument() == &selected.instrument);
    let health = ctx.health;
    let wallet_interval = market
        .and_then(|m| match product {
            AssetClass::Spot => m
                .spot_wallet(ctx.now)
                .map(|w| (w.requested_at(), w.received_at())),
            AssetClass::Perpetual => m
                .usdm_wallet(ctx.now)
                .map(|w| (w.requested_at(), w.received_at())),
            _ => None,
        })
        .filter(|(requested, received)| window.contains_interval(*requested, *received));
    let wallet = wallet_interval.is_some();
    let position_interval = market
        .and_then(|m| m.usdm_position_risk(ctx.now))
        .map(|r| (r.requested_at(), r.received_at()))
        .filter(|(requested, received)| window.contains_interval(*requested, *received));
    let position = position_interval.is_some();
    let capital = capital_view(selected, event, ctx).filter(|view| {
        wallet_interval == Some((view.wallet_requested_at, view.wallet_received_at))
    });
    let book = ctx.depth_book.as_ref().filter(|book| {
        book.matches_at(event, ctx.now)
            && book.matches_instrument(&selected.instrument)
            && book.asset_class == Some(product)
            && window.fresh(book.observed_at, TimeDelta::seconds(1))
            && market.is_some()
    });
    let fee_at = ctx
        .costs
        .as_ref()
        .filter(|c| market.is_some() && c.matches_at(event, &selected.instrument, ctx.now))
        .and_then(|c| c.observed_at())
        .filter(|at| window.fresh(*at, TimeDelta::seconds(300)));
    let cost = LiveDepthCostContext::for_event(event, ctx)
        .filter(|c| book.is_some() && window.fresh(c.fee_observed_at(), TimeDelta::seconds(300)));
    let buy_cost = cost
        .as_ref()
        .and_then(|c| c.estimate(Side::Buy, selected.order_quantity));
    let sell_cost = cost
        .as_ref()
        .and_then(|c| c.estimate(Side::Sell, selected.order_quantity));
    let scenario = UsdmCostScenario::for_event(event, ctx).filter(|s| {
        cost.is_some()
            && window.fresh(s.funding().received_at(), TimeDelta::seconds(5))
            && ctx.now < s.funding().next_boundary()
    });
    let funding = scenario.as_ref().map(UsdmCostScenario::funding);
    let estimate = |side, exposure| {
        scenario
            .as_ref()
            .and_then(|s| s.estimate(side, selected.order_quantity, exposure))
            .is_some()
    };
    let wallet_transport_interval = window.transport_interval(
        health.and_then(|h| h.account_wallet_queries),
        product,
        wallet_interval,
    );
    let commission_transport_interval = window.transport_interval(
        health.and_then(|h| h.account_commission_queries),
        product,
        fee_at.map(|at| (at, at)),
    );
    CallbackEvidence {
        decision_at: Some(ctx.now),
        wallet_transport: wallet_transport_interval.map(|r| r.outcome),
        commission_transport: commission_transport_interval.map(|r| r.outcome),
        wallet_transport_interval,
        commission_transport_interval,
        wallet_response_interval: wallet_interval.map(ResponseInterval::from),
        position_risk_response_interval: position_interval.map(ResponseInterval::from),
        isolated_managed_gate_running: health.is_some_and(|h| {
            h.phase == Some(HealthPhase::Running) && !h.kill_switch_engaged && !h.blocks_submissions
        }),
        wallet_context_available: wallet,
        capital_view: capital,
        position_risk_context_available: usdm.then_some(position),
        fee_observed_at: fee_at,
        depth_sequence: book.map(|b| b.sequence),
        depth_observed_at: book.map(|b| b.observed_at),
        depth_integrity: book.map(|b| match b.integrity {
            DepthBookIntegrity::SnapshotOnly => "snapshot_only",
            DepthBookIntegrity::Contiguous => "contiguous",
            DepthBookIntegrity::VerifiedRanges => "verified_ranges",
        }),
        depth_source: book.map(|b| format!("{:?}", b.source)),
        buy_cost_available: buy_cost.is_some(),
        sell_cost_available: sell_cost.is_some(),
        funding_received_at: funding.map(|f| f.received_at()),
        funding_payload_sha256: funding.map(|f| f.payload_sha256().to_owned()),
        funding_boundary: funding.map(|f| f.next_boundary()),
        long_funding_scenario_available: usdm.then(|| {
            selected
                .funding_boundary_quantity
                .is_some_and(|q| estimate(Side::Buy, q) && estimate(Side::Sell, q))
        }),
        short_funding_scenario_available: usdm.then(|| {
            selected
                .funding_boundary_quantity
                .is_some_and(|q| estimate(Side::Buy, -q) && estimate(Side::Sell, -q))
        }),
    }
}

fn available_at(event: &MarketEvent) -> DateTime<Utc> {
    match event {
        MarketEvent::Tick(e) => e.timestamp,
        MarketEvent::Depth(e) => e.timestamp,
        MarketEvent::Trade(e) => e.timestamp,
        MarketEvent::MarkPrice(e) => e.timestamp,
        MarketEvent::Bar(e) => e.close_time,
    }
}

fn callback(
    executor: &OrderManagerExecutor,
    selected: &ContextSelection,
    event: &MarketEvent,
    now: DateTime<Utc>,
    started: DateTime<Utc>,
    health: Option<apexes_strategy::HealthObservation>,
) -> (CallbackEvidence, bool) {
    let i = &selected.instrument;
    let rules = HashMap::new();
    let market = InstrumentContext::for_event(event, std::slice::from_ref(i), &rules);
    // Drive the production live caches on every frame before selecting the
    // callback view. Invalidations are not filtered out of the stream.
    let depth_book = executor.depth_book_observation(event, now);
    let funding = executor.live_next_funding_observation(event, i, now);
    let book = executor.book_observation(event, now);
    let wallet = executor.usdm_wallet_observation(i, now);
    let risk = executor.usdm_position_risk_observation(i, now);
    let market = market.map(|m| {
        m.with_spot_wallet(executor.spot_wallet_observation(i, now), now)
            .with_usdm_wallet(wallet.as_ref(), now)
            .with_usdm_position_risk(risk.as_ref(), now)
            .with_live_next_funding(funding.as_ref().and_then(Option::as_ref), now)
    });
    let tick = book.as_ref().is_some_and(|b| b.matches_at(event, now)) && market.is_some();
    let ctx = StrategyContext {
        positions: &HashMap::new(),
        balances: &HashMap::new(),
        open_orders: &HashMap::new(),
        open_parent_orders: &HashMap::new(),
        margin_status: &HashMap::new(),
        now,
        market,
        book,
        depth_book,
        costs: executor
            .cost_observation(i)
            .filter(|c| c.matches_at(event, i, now)),
        capital: None,
        health,
    };
    (evaluate(selected, event, &ctx, started), tick)
}

/// Exercise the actual owned live adapter. Caller must supply an isolated
/// empty store/manager with the appropriate Spot inventory binding, not a
/// production session. No strategy is run; no submit/cancel/reconcile path
/// is invoked. The isolated gate permits read-only observation and is halted
/// before return. The provider and gateway are caller-selected.
pub async fn qualify_read_only_context(
    manager: OrderManager,
    provider: &dyn MarketDataProvider,
    selected: &ContextSelection,
) -> Result<ContextQualification, &'static str> {
    if !selected.valid() {
        return Err("unsupported qualification selection");
    }
    let i = &selected.instrument;
    let usdm = i.asset_class == AssetClass::Perpetual;
    let scope = std::slice::from_ref(i);
    let gate = Arc::new(KillSwitch::managed());
    gate.begin_reconciliation();
    gate.startup_ready();
    let manager = manager.with_kill_switch(gate.clone());
    let executor = OrderManagerExecutor::with_submission_gate(
        Arc::new(tokio::sync::Mutex::new(manager)),
        Some(gate.clone()),
    )
    .with_usdm_wallet_scope(scope)
    .with_usdm_position_risk_scope(scope);
    let mut report = ContextQualification {
        schema_version: 3,
        symbol: i.symbol.clone(),
        asset_class: i.asset_class,
        started_at: Utc::now(),
        finished_at: Utc::now(),
        fee_refresh: false,
        wallet_refresh: false,
        position_risk_refresh: usdm.then_some(false),
        market_events: 0,
        valid_top_of_book_seen: false,
        best_joint_callback: None,
        complete_selected_source_observation: false,
        termination: "refresh_timeout",
        actual_production_session_qualified: false,
        local_ledger_reconciled_to_venue: false,
        historical_archive_authenticated: false,
        trading_authorization: false,
    };
    let refresh = tokio::time::timeout(SOURCE_TIMEOUT, async {
        tokio::join!(
            executor.refresh_live_cost_observations(scope),
            async {
                if usdm {
                    executor.refresh_usdm_wallet().await
                } else {
                    executor.refresh_spot_wallet(scope).await
                }
            },
            async {
                if usdm {
                    Some(executor.refresh_usdm_position_risk().await)
                } else {
                    None
                }
            },
        )
    })
    .await;
    if let Ok((fee, wallet, risk)) = refresh {
        report.fee_refresh = fee == 1;
        report.wallet_refresh = wallet;
        report.position_risk_refresh = risk;
        report.termination = "market_timeout";
        let work = tokio::time::timeout(MARKET_TIMEOUT, async {
            let Ok(mut stream) = provider.subscribe(scope).await else {
                report.termination = "market_subscription_unavailable";
                return;
            };
            while report.market_events < MAX_EVENTS {
                let Some(event) = stream.next().await else {
                    report.termination = "market_stream_ended";
                    return;
                };
                report.market_events += 1;
                // Sample transport state before fixing the callback decision
                // time, so sampled_at is causal rather than future evidence.
                let health = executor.health_observation();
                let now = Utc::now();
                if now < report.started_at
                    || !event.matches_instrument(i)
                    || available_at(&event) > now
                {
                    report.termination = "invalid_market_event_scope_or_time";
                    report.complete_selected_source_observation = false;
                    return;
                }
                let (sample, tick) =
                    callback(&executor, selected, &event, now, report.started_at, health);
                report.valid_top_of_book_seen |= tick;
                let complete = sample.complete(i.asset_class);
                if report
                    .best_joint_callback
                    .as_ref()
                    .is_none_or(|prior| sample.coverage() >= prior.coverage())
                {
                    report.best_joint_callback = Some(sample);
                }
                // Require a complete joint sample and an actual valid
                // ticker from the same selected single-product session.
                if complete
                    && report.valid_top_of_book_seen
                    && report.fee_refresh
                    && report.wallet_refresh
                    && report.position_risk_refresh != Some(false)
                {
                    report.complete_selected_source_observation = true;
                    report.termination = "selected_sources_observed";
                    return;
                }
            }
            report.termination = "event_capacity";
        })
        .await;
        if work.is_err() {
            report.termination = "market_timeout";
        }
    }
    gate.fault("read-only qualification finished");
    report.finished_at = Utc::now();
    Ok(report)
}

#[cfg(test)]
mod tests;
