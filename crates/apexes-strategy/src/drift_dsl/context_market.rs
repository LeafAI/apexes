//! F04.03 — Detached data-only Drift market metadata, no exchange actions.
use crate::{BookIntegrity, BookObservation, InstrumentContext, StrategyContext};
use apexes_core::{AssetClass, MarketEvent, SymbolRules};
use drift_script::DriftValue;
use rust_decimal::Decimal;
use std::{collections::HashMap, sync::Arc};

fn string(value: &str) -> DriftValue {
    DriftValue::String(Arc::new(value.to_owned()))
}

fn number(value: Decimal) -> DriftValue {
    f64::try_from(value)
        .ok()
        .map_or(DriftValue::Null, DriftValue::Number)
}

fn object<const N: usize>(fields: [(&str, DriftValue); N]) -> DriftValue {
    DriftValue::Object(
        fields
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v))
            .collect::<HashMap<_, _>>(),
    )
}

fn rules_value(rules: &SymbolRules) -> DriftValue {
    object([
        ("quantity_step", number(rules.quantity_step)),
        ("min_quantity", number(rules.min_quantity)),
        ("max_quantity", number(rules.max_quantity)),
        ("price_tick", number(rules.price_tick)),
        ("min_notional", number(rules.min_notional)),
    ])
}

fn historical_rules_value(evidence: &crate::HistoricalRuleContext) -> DriftValue {
    object([
        ("source_id", string(&evidence.source_id)),
        ("expected_sha256", string(&evidence.expected_sha256)),
        ("published_at", string(&evidence.published_at.to_rfc3339())),
        (
            "effective_from",
            string(&evidence.effective_from.to_rfc3339()),
        ),
        (
            "effective_until_exclusive",
            string(&evidence.effective_until_exclusive.to_rfc3339()),
        ),
    ])
}

fn observed_funding_value(observation: &crate::ObservedFundingContext) -> DriftValue {
    let snapshot = observation.clone();
    let estimate: drift_script::NativeFn = Arc::new(move |args| {
        let snapshot = snapshot.clone();
        Box::pin(async move {
            let [DriftValue::Number(quantity)] = args.as_slice() else {
                return DriftValue::Undefined;
            };
            Decimal::try_from(*quantity)
                .ok()
                .and_then(|q| snapshot.estimate_payment(q))
                .map_or(DriftValue::Null, number)
        })
    });
    object([
        ("source", string("historical_final_settlement")),
        ("source_id", string(&observation.source_id)),
        ("symbol", string(&observation.symbol)),
        (
            "venue",
            string(super::convert::venue_to_str(observation.venue)),
        ),
        ("quote_currency", string(&observation.quote_currency)),
        ("boundary", string(&observation.boundary.to_rfc3339())),
        (
            "published_at",
            string(&observation.published_at.to_rfc3339()),
        ),
        ("rate_bps", number(observation.rate_bps)),
        ("settlement_price", number(observation.settlement_price)),
        ("estimate_payment", DriftValue::NativeFunction(estimate)),
    ])
}

fn instrument_value(instrument: &apexes_core::Instrument) -> DriftValue {
    let asset_class = match instrument.asset_class {
        AssetClass::Spot => "spot",
        AssetClass::Perpetual => "perpetual",
        AssetClass::Future => "future",
        AssetClass::Option => "option",
        AssetClass::Equity => "equity",
    };
    object([
        ("symbol", string(&instrument.symbol)),
        (
            "venue",
            string(super::convert::venue_to_str(instrument.venue)),
        ),
        ("asset_class", string(asset_class)),
        (
            "base_currency",
            instrument
                .base_currency
                .as_deref()
                .map_or(DriftValue::Null, string),
        ),
        (
            "quote_currency",
            instrument
                .quote_currency
                .as_deref()
                .map_or(DriftValue::Null, string),
        ),
        ("tick_size", number(instrument.tick_size)),
        ("lot_size", number(instrument.lot_size)),
        ("multiplier", number(instrument.multiplier)),
    ])
}

/// Only immutable constructor metadata, not a session rule or account snapshot.
pub(super) fn configured_market_value(
    event: &MarketEvent,
    instruments: &[apexes_core::Instrument],
) -> DriftValue {
    let rules = HashMap::new();
    InstrumentContext::for_event(event, instruments, &rules).map_or(DriftValue::Null, |market| {
        instrument_value(market.instrument())
    })
}

fn market_value(market: InstrumentContext<'_>) -> DriftValue {
    let DriftValue::Object(mut fields) = instrument_value(market.instrument()) else {
        unreachable!("instrument metadata is an object");
    };
    let DriftValue::Object(extra) = object([
        (
            "rules",
            market.rules().map_or(DriftValue::Null, rules_value),
        ),
        (
            "observed_funding",
            market
                .observed_funding()
                .map_or(DriftValue::Null, observed_funding_value),
        ),
        (
            "historical_rules",
            market
                .historical_rules()
                .map_or(DriftValue::Null, historical_rules_value),
        ),
        (
            "rules_source",
            market
                .rules_source()
                .map_or(DriftValue::Null, |source| match source {
                    crate::RuleContextSource::SessionSupplied => string("session_supplied"),
                    crate::RuleContextSource::SimulatedBoundedSpotIoc => {
                        string("simulated_bounded_spot_ioc")
                    }
                    crate::RuleContextSource::SelectedHistoricalSimulatedIoc => {
                        string("selected_historical_simulated_ioc")
                    }
                }),
        ),
    ]) else {
        unreachable!("additional market metadata is an object");
    };
    fields.extend(extra);
    DriftValue::Object(fields)
}

fn level_value(level: apexes_core::PriceLevel) -> DriftValue {
    object([
        ("price", number(level.price)),
        ("quantity", number(level.quantity)),
    ])
}

fn book_estimator(
    book: &BookObservation,
    estimate: fn(&BookObservation, apexes_core::Side, Decimal) -> Option<Decimal>,
) -> drift_script::NativeFn {
    let snapshot = book.clone();
    Arc::new(move |args| {
        let snapshot = snapshot.clone();
        Box::pin(async move {
            let [DriftValue::String(side), DriftValue::Number(quantity)] = args.as_slice() else {
                return DriftValue::Undefined;
            };
            let side = match side.as_str() {
                "buy" => apexes_core::Side::Buy,
                "sell" => apexes_core::Side::Sell,
                _ => return DriftValue::Undefined,
            };
            Decimal::try_from(*quantity)
                .ok()
                .and_then(|q| estimate(&snapshot, side, q))
                .map_or(DriftValue::Null, number)
        })
    })
}

fn book_value(book: &BookObservation) -> DriftValue {
    let integrity = match book.integrity {
        BookIntegrity::SnapshotOnly => "snapshot_only",
        BookIntegrity::TopOfBookQuote => "top_of_book_quote",
        BookIntegrity::Contiguous => "contiguous",
        BookIntegrity::VerifiedRanges => "verified_ranges",
    };
    object([
        ("symbol", string(&book.symbol)),
        ("venue", string(super::convert::venue_to_str(book.venue))),
        (
            "source",
            string(match book.source {
                crate::BookSource::SimulatedRemainingDepth => "simulated_remaining_depth",
                crate::BookSource::LiveTopOfBookTicker => "live_top_of_book_ticker",
            }),
        ),
        ("observed_at", string(&book.observed_at.to_rfc3339())),
        ("decision_at", string(&book.decision_at.to_rfc3339())),
        ("age_ms", DriftValue::Number(book.age_ms() as f64)),
        ("max_age_ms", DriftValue::Number(f64::from(book.max_age_ms))),
        ("integrity", string(integrity)),
        // u64 exchange sequence IDs are not necessarily exact f64 values.
        (
            "sequence",
            book.sequence
                .map_or(DriftValue::Null, |seq| string(&seq.to_string())),
        ),
        (
            "best_bid",
            book.best_bid.map_or(DriftValue::Null, level_value),
        ),
        (
            "best_ask",
            book.best_ask.map_or(DriftValue::Null, level_value),
        ),
        ("spread", book.spread().map_or(DriftValue::Null, number)),
        (
            "estimate_top_of_book_slippage_bps",
            DriftValue::NativeFunction(book_estimator(
                book,
                BookObservation::estimate_top_of_book_slippage_bps,
            )),
        ),
        (
            "estimate_top_of_book_crossing_cost",
            DriftValue::NativeFunction(book_estimator(
                book,
                BookObservation::estimate_top_of_book_crossing_cost,
            )),
        ),
    ])
}

fn crossing_value(crossing: crate::ModeledCrossingContext) -> DriftValue {
    let snapshot = crossing.clone();
    let estimate: drift_script::NativeFn = Arc::new(move |args| {
        let snapshot = snapshot.clone();
        Box::pin(async move {
            let [DriftValue::String(side), DriftValue::Number(quantity)] = args.as_slice() else {
                return DriftValue::Undefined;
            };
            let side = match side.as_str() {
                "buy" => apexes_core::Side::Buy,
                "sell" => apexes_core::Side::Sell,
                _ => return DriftValue::Undefined,
            };
            Decimal::try_from(*quantity)
                .ok()
                .and_then(|q| snapshot.estimate(side, q))
                .map_or(DriftValue::Null, |result| {
                    object([
                        ("quantity", number(result.quantity)),
                        ("fill_price", number(result.fill_price)),
                        ("quote_notional", number(result.quote_notional)),
                        (
                            "midpoint_crossing_cost",
                            number(result.midpoint_crossing_cost),
                        ),
                        ("taker_fee", number(result.taker_fee)),
                        ("combined_cost", number(result.combined_cost)),
                    ])
                })
        })
    });
    object([
        (
            "source",
            string("simulated_top_of_book_and_frozen_taker_fee"),
        ),
        ("symbol", string(crossing.symbol())),
        (
            "venue",
            string(super::convert::venue_to_str(crossing.venue())),
        ),
        ("quote_currency", string(crossing.quote_currency())),
        ("observed_at", string(&crossing.observed_at().to_rfc3339())),
        ("decision_at", string(&crossing.decision_at().to_rfc3339())),
        ("taker_fee_bps", number(crossing.taker_fee_bps())),
        ("estimate", DriftValue::NativeFunction(estimate)),
    ])
}

fn cost_value(costs: &crate::CostObservation) -> DriftValue {
    let snapshot = costs.clone();
    let estimate: drift_script::NativeFn = Arc::new(move |args| {
        let snapshot = snapshot.clone();
        Box::pin(async move {
            let [DriftValue::Number(notional), DriftValue::String(role)] = args.as_slice() else {
                return DriftValue::Undefined;
            };
            let role = match role.as_str() {
                "maker" => crate::FeeRole::Maker,
                "taker" => crate::FeeRole::Taker,
                _ => return DriftValue::Undefined,
            };
            Decimal::try_from(*notional)
                .ok()
                .and_then(|n| snapshot.estimate_fee(n, role))
                .map_or(DriftValue::Null, number)
        })
    });
    let funding_snapshot = costs.clone();
    let estimate_funding: drift_script::NativeFn = Arc::new(move |args| {
        let snapshot = funding_snapshot.clone();
        Box::pin(async move {
            let [DriftValue::Number(notional)] = args.as_slice() else {
                return DriftValue::Undefined;
            };
            Decimal::try_from(*notional)
                .ok()
                .and_then(|n| snapshot.estimate_funding_payment(n))
                .map_or(DriftValue::Null, number)
        })
    });
    let source = match costs.source() {
        crate::CostSource::FrozenSimulated => "frozen_simulated_fees",
        crate::CostSource::LiveBinanceAccountCommission => "live_binance_account_commission",
    };
    object([
        ("symbol", string(costs.symbol())),
        ("venue", string(super::convert::venue_to_str(costs.venue()))),
        ("source", string(source)),
        (
            "fee_estimate_basis",
            string(match costs.source() {
                crate::CostSource::FrozenSimulated => "frozen_simulated_rates",
                crate::CostSource::LiveBinanceAccountCommission => "undiscounted_worst_case_roles",
            }),
        ),
        (
            "discount_balance_verified",
            if costs.source() == crate::CostSource::LiveBinanceAccountCommission
                && costs.discount_asset().is_some()
            {
                DriftValue::Bool(false)
            } else {
                DriftValue::Null
            },
        ),
        (
            "observed_at",
            costs
                .observed_at()
                .map_or(DriftValue::Null, |observed| string(&observed.to_rfc3339())),
        ),
        ("quote_currency", string(costs.quote_currency())),
        ("maker_fee_bps", number(costs.maker_fee_bps())),
        ("taker_fee_bps", number(costs.taker_fee_bps())),
        (
            "discount_asset",
            costs.discount_asset().map_or(DriftValue::Null, string),
        ),
        (
            "discounted_maker_fee_bps",
            costs
                .discounted_maker_fee_bps()
                .map_or(DriftValue::Null, number),
        ),
        (
            "discounted_taker_fee_bps",
            costs
                .discounted_taker_fee_bps()
                .map_or(DriftValue::Null, number),
        ),
        ("estimate_fee", DriftValue::NativeFunction(estimate)),
        (
            "funding_source",
            costs
                .funding_rate_bps()
                .map_or(DriftValue::Null, |_| string("fixed_modeled_funding")),
        ),
        (
            "funding_rate_bps",
            costs.funding_rate_bps().map_or(DriftValue::Null, number),
        ),
        (
            "estimate_funding_payment",
            DriftValue::NativeFunction(estimate_funding),
        ),
    ])
}

fn capital_value(capital: &HashMap<String, crate::CapitalObservation>) -> DriftValue {
    let snapshot = Arc::new(capital.clone());
    let lookup: drift_script::NativeFn = Arc::new(move |args| {
        let snapshot = Arc::clone(&snapshot);
        Box::pin(async move {
            let [DriftValue::String(asset)] = args.as_slice() else {
                return DriftValue::Undefined;
            };
            snapshot
                .get(asset.as_str())
                .map_or(DriftValue::Null, |entry| {
                    object([
                        ("ledger_balance", number(entry.ledger_balance)),
                        ("reserved", number(entry.reserved)),
                        ("unreserved", number(entry.unreserved)),
                        (
                            "reservation_shortfall",
                            entry
                                .reservation_shortfall()
                                .map_or(DriftValue::Null, number),
                        ),
                    ])
                })
        })
    });
    object([
        ("source", string("simulated_spot_reservations")),
        ("get", DriftValue::NativeFunction(lookup)),
    ])
}

fn margin_coverage_value(coverage: crate::MarginInputCoverage) -> DriftValue {
    object([
        (
            "scoped_positions",
            DriftValue::Number(coverage.scoped_positions as f64),
        ),
        (
            "maintenance_requirements_known",
            DriftValue::Number(coverage.maintenance_requirements_known as f64),
        ),
        (
            "positive_marks_present",
            DriftValue::Number(coverage.positive_marks_present as f64),
        ),
        (
            "maintenance_complete",
            DriftValue::Bool(coverage.maintenance_complete()),
        ),
        (
            "marks_complete",
            DriftValue::Bool(coverage.marks_complete()),
        ),
    ])
}

fn margin_value(margin: crate::MarginObservation) -> DriftValue {
    object([
        ("source", string("local_ledger_margin")),
        (
            "input_coverage",
            margin
                .input_coverage
                .map_or(DriftValue::Null, margin_coverage_value),
        ),
        (
            "mode",
            string(match margin.mode {
                apexes_core::MarginMode::Isolated => "isolated",
                apexes_core::MarginMode::Cross => "cross",
            }),
        ),
        ("leverage", number(margin.leverage)),
        ("allocated_margin", number(margin.allocated_margin)),
        (
            "margin_ratio",
            margin.margin_ratio.map_or(DriftValue::Null, number),
        ),
        (
            "liquidation_price",
            margin.liquidation_price.map_or(DriftValue::Null, number),
        ),
    ])
}

fn health_value(health: &crate::HealthObservation) -> DriftValue {
    use crate::HealthPhase;
    let phase = health.phase.map_or(DriftValue::Null, |phase| {
        string(match phase {
            HealthPhase::Initializing => "initializing",
            HealthPhase::Reconciling => "reconciling",
            HealthPhase::Running => "running",
            HealthPhase::Degraded => "degraded",
            HealthPhase::Halted => "halted",
        })
    });
    object([
        ("source", string("oms_submission_gate")),
        ("phase", phase),
        (
            "managed_gate_ready",
            health
                .managed_gate_ready()
                .map_or(DriftValue::Null, DriftValue::Bool),
        ),
        (
            "kill_switch_engaged",
            DriftValue::Bool(health.kill_switch_engaged),
        ),
        (
            "blocks_submissions",
            DriftValue::Bool(health.blocks_submissions),
        ),
    ])
}

pub(super) fn attach(ctx: &mut DriftValue, event: &MarketEvent, context: &StrategyContext<'_>) {
    if let DriftValue::Object(fields) = ctx {
        fields.insert(
            "health".into(),
            context
                .health
                .as_ref()
                .map_or(DriftValue::Null, health_value),
        );
        let market = context.market.filter(|m| m.matches(event));
        fields.insert(
            "margin".into(),
            context
                .event_margin(event)
                .map_or(DriftValue::Null, margin_value),
        );
        fields.insert(
            "market".into(),
            market.map_or(DriftValue::Null, market_value),
        );
        let book = context
            .book
            .as_ref()
            .filter(|book| market.is_some() && book.matches_at(event, context.now));
        fields.insert("book".into(), book.map_or(DriftValue::Null, book_value));
        let costs = context
            .costs
            .as_ref()
            .filter(|c| market.is_some_and(|m| c.matches_at(event, m.instrument(), context.now)));
        fields.insert("costs".into(), costs.map_or(DriftValue::Null, cost_value));
        fields.insert(
            "modeled_crossing".into(),
            crate::ModeledCrossingContext::for_event(event, context)
                .map_or(DriftValue::Null, crossing_value),
        );
        fields.insert(
            "capital".into(),
            context
                .capital
                .as_ref()
                .map_or(DriftValue::Null, capital_value),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::BookSource;
    use apexes_core::{PriceLevel, Venue};
    use chrono::{TimeDelta, Utc};
    use rust_decimal_macros::dec;

    #[test]
    fn cost_value_exposes_live_source_time_and_discount_availability() {
        let instrument = apexes_core::Instrument::new(
            "BTCUSDT",
            apexes_core::MarketType::Crypto,
            Venue::Binance,
            apexes_core::AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap();
        let observed_at = Utc::now();
        let schedule = apexes_core::SpotFeeSchedule {
            symbol: "BTCUSDT".into(),
            maker_rate: dec!(0.001),
            taker_rate: dec!(0.0012),
            discounted_maker_rate: dec!(0.00075),
            discounted_taker_rate: dec!(0.0009),
            observed_at,
            discount_asset: Some("BNB".into()),
        };
        let costs = crate::CostObservation::from_live_spot_fee_schedule(&instrument, &schedule)
            .expect("valid live fee observation");
        let DriftValue::Object(fields) = cost_value(&costs) else {
            panic!("cost context must be an object");
        };
        assert!(matches!(
            fields.get("source"),
            Some(DriftValue::String(source)) if source.as_str() == "live_binance_account_commission"
        ));
        assert!(matches!(
            fields.get("observed_at"),
            Some(DriftValue::String(value)) if value.as_str() == observed_at.to_rfc3339()
        ));
        assert!(matches!(
            fields.get("discount_asset"),
            Some(DriftValue::String(asset)) if asset.as_str() == "BNB"
        ));
        assert!(matches!(
            fields.get("discount_balance_verified"),
            Some(DriftValue::Bool(false))
        ));
        assert!(matches!(
            fields.get("fee_estimate_basis"),
            Some(DriftValue::String(basis)) if basis.as_str() == "undiscounted_worst_case_roles"
        ));
        assert!(matches!(
            fields.get("discounted_maker_fee_bps"),
            Some(DriftValue::Number(value)) if (*value - 7.5).abs() < f64::EPSILON
        ));
        assert!(matches!(
            fields.get("funding_rate_bps"),
            Some(DriftValue::Null)
        ));
    }

    #[test]
    fn book_value_preserves_live_source_and_top_of_book_only_integrity() {
        let at = Utc::now();
        let book = BookObservation {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            observed_at: at,
            decision_at: at + TimeDelta::milliseconds(10),
            max_age_ms: 1000,
            integrity: BookIntegrity::TopOfBookQuote,
            source: BookSource::LiveTopOfBookTicker,
            sequence: None,
            best_bid: Some(PriceLevel {
                price: dec!(100),
                quantity: dec!(2),
            }),
            best_ask: Some(PriceLevel {
                price: dec!(101),
                quantity: dec!(3),
            }),
        };
        let DriftValue::Object(fields) = book_value(&book) else {
            panic!("book context must be an object");
        };
        assert!(matches!(
            fields.get("source"),
            Some(DriftValue::String(source)) if source.as_str() == "live_top_of_book_ticker"
        ));
        assert!(matches!(
            fields.get("integrity"),
            Some(DriftValue::String(integrity)) if integrity.as_str() == "top_of_book_quote"
        ));
        assert!(matches!(fields.get("sequence"), Some(DriftValue::Null)));
    }
}
