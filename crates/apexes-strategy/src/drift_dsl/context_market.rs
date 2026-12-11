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
        (
            "instrument_scope_bound",
            DriftValue::Bool(evidence.instrument_scope.is_some()),
        ),
        (
            "evidence_version",
            DriftValue::Number(if evidence.instrument_scope.is_some() {
                2.0
            } else {
                1.0
            }),
        ),
        (
            "max_reference_age_ms",
            DriftValue::Number(f64::from(evidence.max_reference_age_ms)),
        ),
        (
            "selected_rule_count",
            DriftValue::Number(evidence.selected_rules.len() as f64),
        ),
        ("source_id", string(&evidence.source_id)),
        ("expected_sha256", string(&evidence.expected_sha256)),
        (
            "archive",
            evidence
                .archive
                .as_ref()
                .map_or(DriftValue::Null, |archive| {
                    object([
                        (
                            "historical_rule_sha256",
                            string(&archive.historical_rule_sha256),
                        ),
                        ("declaration_sha256", string(&archive.declaration_sha256)),
                        ("response_sha256", string(&archive.response_sha256)),
                        (
                            "declared_capture_at",
                            string(&archive.declared_capture_at.to_rfc3339()),
                        ),
                        ("selected_modeled_rules_match", DriftValue::Bool(true)),
                        ("source_authenticity_verified", DriftValue::Bool(false)),
                        ("publication_time_authenticated", DriftValue::Bool(false)),
                        (
                            "effective_interval_continuity_verified",
                            DriftValue::Bool(false),
                        ),
                        ("trading_authorization", DriftValue::Bool(false)),
                    ])
                }),
        ),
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

fn next_funding_value(context: crate::NextFundingContext) -> DriftValue {
    let snapshot = context.clone();
    let estimate: drift_script::NativeFn = Arc::new(move |args| {
        let snapshot = snapshot.clone();
        Box::pin(async move {
            let [DriftValue::Number(quantity)] = args.as_slice() else {
                return DriftValue::Undefined;
            };
            Decimal::try_from(*quantity)
                .ok()
                .and_then(|quantity| snapshot.estimate_payment(quantity))
                .map_or(DriftValue::Null, number)
        })
    });
    object([
        ("source", string("indicative_mark_price_funding")),
        ("retained_live", DriftValue::Bool(context.retained_live())),
        ("source_id", string(context.source_id())),
        ("symbol", string(context.symbol())),
        ("venue", string("binance")),
        ("quote_currency", string(context.quote_currency())),
        ("payload_sha256", string(context.payload_sha256())),
        ("event_at", string(&context.event_at().to_rfc3339())),
        ("received_at", string(&context.received_at().to_rfc3339())),
        ("decision_at", string(&context.decision_at().to_rfc3339())),
        (
            "next_boundary",
            string(&context.next_boundary().to_rfc3339()),
        ),
        ("mark_price", number(context.mark_price())),
        ("rate", number(context.rate())),
        (
            "rate_bps",
            context.rate_bps().map_or(DriftValue::Null, number),
        ),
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

fn modeled_depth_cost_value(context: &crate::ModeledDepthCostContext) -> DriftValue {
    let snapshot = Arc::new(context.clone());
    let estimate: drift_script::NativeFn = Arc::new(move |args| {
        let snapshot = Arc::clone(&snapshot);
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
                        ("levels_used", DriftValue::Number(result.levels_used as f64)),
                        ("vwap", number(result.vwap)),
                        ("midpoint", number(result.midpoint)),
                        ("quote_notional", number(result.quote_notional)),
                        (
                            "midpoint_crossing_cost",
                            number(result.midpoint_crossing_cost),
                        ),
                        ("slippage_bps", number(result.slippage_bps)),
                        ("taker_fee", number(result.taker_fee)),
                        ("combined_cost", number(result.combined_cost)),
                    ])
                })
        })
    });
    let book = context.book();
    object([
        (
            "source",
            string("simulated_remaining_depth_and_frozen_taker_fee"),
        ),
        ("symbol", string(&book.symbol)),
        ("venue", string(super::convert::venue_to_str(book.venue))),
        ("quote_currency", string(context.quote_currency())),
        ("observed_at", string(&book.observed_at.to_rfc3339())),
        ("decision_at", string(&book.decision_at.to_rfc3339())),
        (
            "sequence",
            book.sequence
                .map_or(DriftValue::Null, |seq| string(&seq.to_string())),
        ),
        (
            "integrity",
            string(match book.integrity {
                BookIntegrity::SnapshotOnly => "snapshot_only",
                BookIntegrity::Contiguous => "contiguous",
                BookIntegrity::VerifiedRanges => "verified_ranges",
                BookIntegrity::TopOfBookQuote => "top_of_book_quote",
            }),
        ),
        (
            "bid_levels",
            DriftValue::Number(context.bid_levels() as f64),
        ),
        (
            "ask_levels",
            DriftValue::Number(context.ask_levels() as f64),
        ),
        ("taker_fee_bps", number(context.taker_fee_bps())),
        ("estimate", DriftValue::NativeFunction(estimate)),
    ])
}

fn usdm_working_exposure_value(context: crate::UsdmWorkingExposure) -> DriftValue {
    object([
        (
            "source",
            string("local_tracked_usdm_working_quantity_envelope"),
        ),
        ("symbol", string(&context.symbol)),
        ("quote_currency", string(&context.quote_currency)),
        ("decision_at", string(&context.decision_at.to_rfc3339())),
        (
            "local_position_present",
            DriftValue::Bool(context.local_position_present),
        ),
        (
            "local_signed_quantity",
            number(context.local_signed_quantity),
        ),
        (
            "working_orders",
            DriftValue::Number(context.working_orders as f64),
        ),
        ("remaining_buy", number(context.remaining_buy)),
        ("remaining_sell", number(context.remaining_sell)),
        ("reduce_only_buy", number(context.reduce_only_buy)),
        ("reduce_only_sell", number(context.reduce_only_sell)),
        (
            "minimum_signed_quantity",
            number(context.minimum_signed_quantity),
        ),
        (
            "maximum_signed_quantity",
            number(context.maximum_signed_quantity),
        ),
        (
            "conditional_reduce_only_minimum",
            number(context.conditional_reduce_only_minimum),
        ),
        (
            "conditional_reduce_only_maximum",
            number(context.conditional_reduce_only_maximum),
        ),
        ("venue_order_coverage_verified", DriftValue::Bool(false)),
        ("reduce_only_enforcement_verified", DriftValue::Bool(false)),
        ("trading_authorization", DriftValue::Bool(false)),
        (
            "mark",
            context.mark.map_or(DriftValue::Null, |mark| {
                object([
                    ("source", string("retained_live_indicative_funding_mark")),
                    ("price", number(mark.price)),
                    ("event_at", string(&mark.event_at.to_rfc3339())),
                    ("received_at", string(&mark.received_at.to_rfc3339())),
                    ("payload_sha256", string(&mark.payload_sha256)),
                    ("next_boundary", string(&mark.next_boundary.to_rfc3339())),
                    (
                        "maximum_absolute_quote_notional",
                        number(mark.maximum_absolute_quote_notional),
                    ),
                    (
                        "conditional_maximum_absolute_quote_notional",
                        number(mark.conditional_maximum_absolute_quote_notional),
                    ),
                ])
            }),
        ),
    ])
}

fn usdm_cost_scenario_value(context: crate::UsdmCostScenario) -> DriftValue {
    let snapshot = context.clone();
    let estimate: drift_script::NativeFn = Arc::new(move |args| {
        let snapshot = snapshot.clone();
        Box::pin(async move {
            let [
                DriftValue::String(side),
                DriftValue::Number(quantity),
                DriftValue::Number(exposure),
            ] = args.as_slice()
            else {
                return DriftValue::Undefined;
            };
            let side = match side.as_str() {
                "buy" => apexes_core::Side::Buy,
                "sell" => apexes_core::Side::Sell,
                _ => return DriftValue::Undefined,
            };
            Decimal::try_from(*quantity)
                .ok()
                .zip(Decimal::try_from(*exposure).ok())
                .and_then(|(quantity, exposure)| snapshot.estimate(side, quantity, exposure))
                .map_or(DriftValue::Null, |result| {
                    object([
                        ("order_quantity", number(result.execution.quantity)),
                        ("execution_vwap", number(result.execution.vwap)),
                        ("execution_midpoint", number(result.execution.midpoint)),
                        (
                            "execution_quote_notional",
                            number(result.execution.quote_notional),
                        ),
                        (
                            "midpoint_crossing_cost",
                            number(result.execution.midpoint_crossing_cost),
                        ),
                        ("slippage_bps", number(result.execution.slippage_bps)),
                        (
                            "taker_fee_quote_equivalent",
                            number(result.execution.taker_fee_quote_equivalent),
                        ),
                        (
                            "execution_combined_quote_equivalent",
                            number(result.execution.combined_quote_equivalent),
                        ),
                        (
                            "signed_boundary_quantity",
                            number(result.signed_boundary_quantity),
                        ),
                        (
                            "indicative_boundary_notional",
                            number(result.indicative_boundary_notional),
                        ),
                        (
                            "indicative_funding_payment",
                            number(result.indicative_funding_payment),
                        ),
                        (
                            "net_hypothetical_cost",
                            number(result.net_hypothetical_cost),
                        ),
                    ])
                })
        })
    });
    let funding = context.funding();
    let execution = context.execution();
    object([
        (
            "source",
            string("live_usdm_depth_commission_indicative_funding_scenario"),
        ),
        ("symbol", string(funding.symbol())),
        ("venue", string("binance")),
        ("asset_class", string("perpetual")),
        ("quote_currency", string(funding.quote_currency())),
        ("decision_at", string(&context.decision_at().to_rfc3339())),
        (
            "depth_observed_at",
            string(&execution.book().observed_at.to_rfc3339()),
        ),
        (
            "depth_sequence",
            string(&execution.book().sequence.to_string()),
        ),
        (
            "fee_observed_at",
            string(&execution.fee_observed_at().to_rfc3339()),
        ),
        ("taker_fee_bps", number(execution.taker_fee_bps())),
        ("funding_event_at", string(&funding.event_at().to_rfc3339())),
        (
            "funding_received_at",
            string(&funding.received_at().to_rfc3339()),
        ),
        ("funding_payload_sha256", string(funding.payload_sha256())),
        (
            "next_boundary",
            string(&funding.next_boundary().to_rfc3339()),
        ),
        ("indicative_mark_price", number(funding.mark_price())),
        ("indicative_funding_rate", number(funding.rate())),
        ("boundary_exposure_explicit", DriftValue::Bool(true)),
        ("settlement_verified", DriftValue::Bool(false)),
        ("trading_authorization", DriftValue::Bool(false)),
        ("estimate", DriftValue::NativeFunction(estimate)),
    ])
}

fn live_depth_cost_value(context: crate::LiveDepthCostContext) -> DriftValue {
    let snapshot = context.clone();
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
                        ("vwap", number(result.vwap)),
                        ("midpoint", number(result.midpoint)),
                        ("quote_notional", number(result.quote_notional)),
                        (
                            "midpoint_crossing_cost",
                            number(result.midpoint_crossing_cost),
                        ),
                        ("slippage_bps", number(result.slippage_bps)),
                        (
                            "taker_fee_quote_equivalent",
                            number(result.taker_fee_quote_equivalent),
                        ),
                        (
                            "combined_quote_equivalent",
                            number(result.combined_quote_equivalent),
                        ),
                    ])
                })
        })
    });
    let book = context.book();
    object([
        (
            "source",
            string(match context.fee_source() {
                crate::CostSource::LiveBinanceUsdmCommission => {
                    "live_usdm_depth_and_account_commission"
                }
                _ => "live_depth_and_undiscounted_account_commission",
            }),
        ),
        (
            "asset_class",
            match book.asset_class {
                Some(apexes_core::AssetClass::Spot) => string("spot"),
                Some(apexes_core::AssetClass::Perpetual) => string("perpetual"),
                _ => DriftValue::Null,
            },
        ),
        ("symbol", string(&book.symbol)),
        ("venue", string(super::convert::venue_to_str(book.venue))),
        ("quote_currency", string(context.quote_currency())),
        ("depth_observed_at", string(&book.observed_at.to_rfc3339())),
        ("decision_at", string(&book.decision_at.to_rfc3339())),
        (
            "fee_observed_at",
            string(&context.fee_observed_at().to_rfc3339()),
        ),
        ("sequence", string(&book.sequence.to_string())),
        (
            "depth_source",
            string(match book.source {
                crate::DepthBookSource::BinanceBarterSynchronizedL2 => {
                    "binance_barter_synchronized_l2"
                }
                crate::DepthBookSource::BinanceNativeRangeL2 => "binance_native_range_l2",
            }),
        ),
        (
            "depth_integrity",
            string(match book.integrity {
                crate::DepthBookIntegrity::SnapshotOnly => "snapshot_only",
                crate::DepthBookIntegrity::Contiguous => "contiguous",
                crate::DepthBookIntegrity::VerifiedRanges => "verified_ranges",
            }),
        ),
        ("taker_fee_bps", number(context.taker_fee_bps())),
        ("estimate", DriftValue::NativeFunction(estimate)),
    ])
}

fn depth_book_value(book: &crate::DepthBookObservation) -> DriftValue {
    let snapshot = book.clone();
    let estimate_slippage: drift_script::NativeFn = Arc::new(move |args| {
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
                .and_then(|quantity| snapshot.estimate_walk_slippage_bps(side, quantity))
                .map_or(DriftValue::Null, number)
        })
    });
    let quote_snapshot = book.clone();
    let estimate_quote_notional: drift_script::NativeFn = Arc::new(move |args| {
        let snapshot = quote_snapshot.clone();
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
                .and_then(|quantity| snapshot.estimate_walk_quote_notional(side, quantity))
                .map_or(DriftValue::Null, number)
        })
    });
    object([
        (
            "asset_class",
            match book.asset_class {
                Some(apexes_core::AssetClass::Spot) => string("spot"),
                Some(apexes_core::AssetClass::Perpetual) => string("perpetual"),
                _ => DriftValue::Null,
            },
        ),
        ("symbol", string(&book.symbol)),
        ("venue", string(super::convert::venue_to_str(book.venue))),
        (
            "source",
            string(match book.source {
                crate::DepthBookSource::BinanceBarterSynchronizedL2 => {
                    "binance_barter_synchronized_l2"
                }
                crate::DepthBookSource::BinanceNativeRangeL2 => "binance_native_range_l2",
            }),
        ),
        (
            "integrity",
            string(match book.integrity {
                crate::DepthBookIntegrity::SnapshotOnly => "snapshot_only",
                crate::DepthBookIntegrity::Contiguous => "contiguous",
                crate::DepthBookIntegrity::VerifiedRanges => "verified_ranges",
            }),
        ),
        ("observed_at", string(&book.observed_at.to_rfc3339())),
        ("decision_at", string(&book.decision_at.to_rfc3339())),
        ("age_ms", DriftValue::Number(book.age_ms() as f64)),
        ("max_age_ms", DriftValue::Number(f64::from(book.max_age_ms))),
        ("sequence", string(&book.sequence.to_string())),
        (
            "best_bid",
            book.bids
                .first()
                .copied()
                .map_or(DriftValue::Null, level_value),
        ),
        (
            "best_ask",
            book.asks
                .first()
                .copied()
                .map_or(DriftValue::Null, level_value),
        ),
        (
            "bids",
            DriftValue::Array(book.bids.iter().copied().map(level_value).collect()),
        ),
        (
            "asks",
            DriftValue::Array(book.asks.iter().copied().map(level_value).collect()),
        ),
        (
            "estimate_walk_slippage_bps",
            DriftValue::NativeFunction(estimate_slippage),
        ),
        (
            "estimate_walk_quote_notional",
            DriftValue::NativeFunction(estimate_quote_notional),
        ),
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
        crate::CostSource::LiveBinanceUsdmCommission => "live_binance_usdm_commission",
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
                crate::CostSource::LiveBinanceUsdmCommission => "account_usdm_quote_notional_roles",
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

fn spot_wallet_value(wallet: apexes_core::SpotWalletObservation) -> DriftValue {
    let balance = |b: apexes_core::SpotWalletBalance| {
        object([
            ("free", number(b.free)),
            ("locked", number(b.locked)),
            ("total", b.total().map_or(DriftValue::Null, number)),
        ])
    };
    object([
        ("source", string("authenticated_spot_wallet")),
        ("requested_at", string(&wallet.requested_at().to_rfc3339())),
        ("received_at", string(&wallet.received_at().to_rfc3339())),
        ("base", balance(wallet.base())),
        ("quote", balance(wallet.quote())),
    ])
}

fn usdm_wallet_value(wallet: &apexes_core::UsdmWalletObservation) -> DriftValue {
    let b = wallet.balance();
    object([
        ("source", string("authenticated_usdm_wallet")),
        ("quote_currency", string(wallet.quote_currency())),
        ("requested_at", string(&wallet.requested_at().to_rfc3339())),
        ("received_at", string(&wallet.received_at().to_rfc3339())),
        (
            "updated_at",
            b.updated_at
                .map_or(DriftValue::Null, |at| string(&at.to_rfc3339())),
        ),
        ("wallet", number(b.wallet)),
        ("cross_wallet", number(b.cross_wallet)),
        ("cross_unrealized_pnl", number(b.cross_unrealized_pnl)),
        ("available", number(b.available)),
        ("max_withdraw", number(b.max_withdraw)),
        ("margin_available", DriftValue::Bool(b.margin_available)),
    ])
}

fn usdm_position_row_fields(row: &apexes_core::UsdmPositionRiskRow) -> DriftValue {
    object([
        (
            "updated_at",
            row.updated_at
                .map_or(DriftValue::Null, |at| string(&at.to_rfc3339())),
        ),
        ("signed_quantity", number(row.signed_quantity)),
        ("entry_price", number(row.entry_price)),
        ("break_even_price", number(row.break_even_price)),
        ("mark_price", number(row.mark_price)),
        ("signed_notional", number(row.signed_notional)),
        ("unrealized_pnl", number(row.unrealized_pnl)),
        ("liquidation_price", number(row.liquidation_price)),
        ("leverage", number(row.leverage)),
        (
            "margin_mode",
            string(match row.margin_mode {
                apexes_core::MarginMode::Cross => "cross",
                apexes_core::MarginMode::Isolated => "isolated",
            }),
        ),
        ("isolated_margin", number(row.isolated_margin)),
        ("isolated_wallet", number(row.isolated_wallet)),
    ])
}

fn usdm_position_risk_value(observation: &apexes_core::UsdmPositionRiskObservation) -> DriftValue {
    let DriftValue::Object(mut value) = object([
        ("source", string("scoped_usdm_position_risk")),
        ("symbol", string(&observation.instrument().symbol)),
        (
            "quote_currency",
            string(
                observation
                    .instrument()
                    .quote_currency
                    .as_deref()
                    .unwrap_or_default(),
            ),
        ),
        (
            "requested_at",
            string(&observation.requested_at().to_rfc3339()),
        ),
        (
            "received_at",
            string(&observation.received_at().to_rfc3339()),
        ),
        (
            "account_position_coverage_verified",
            DriftValue::Bool(false),
        ),
        ("local_ledger_reconciled", DriftValue::Bool(false)),
        ("trading_authorization", DriftValue::Bool(false)),
    ]) else {
        unreachable!()
    };
    if let Some(row) = observation.row() {
        let DriftValue::Object(row) = usdm_position_row_fields(row) else {
            unreachable!()
        };
        value.extend(row);
        value.insert("position_mode".into(), string("one_way"));
        value.insert("long".into(), DriftValue::Null);
        value.insert("short".into(), DriftValue::Null);
    } else if let Some((long, short)) = observation.hedge_rows() {
        // Preserve legacy one-way keys as explicit nulls: an old strategy
        // must not accidentally consume one side as account net exposure.
        let DriftValue::Object(row) = usdm_position_row_fields(long) else {
            unreachable!()
        };
        value.extend(row.into_keys().map(|key| (key, DriftValue::Null)));
        value.insert("position_mode".into(), string("hedge"));
        value.insert("long".into(), usdm_position_row_fields(long));
        value.insert("short".into(), usdm_position_row_fields(short));
    }
    DriftValue::Object(value)
}

fn demo_account_value(account: &crate::DemoAccountObservation) -> DriftValue {
    let amounts = account.amounts();
    let source = match account.source() {
        crate::DemoAccountSource::FlatStartup => "demo_flat_startup",
        crate::DemoAccountSource::TerminalReconciliation => "demo_terminal_reconciliation",
        crate::DemoAccountSource::QuiescentReconciliation => "demo_quiescent_reconciliation",
    };
    object([
        ("source", string(source)),
        ("symbol", string(account.symbol())),
        ("quote_currency", string("USDT")),
        ("requested_at", string(&account.requested_at().to_rfc3339())),
        ("received_at", string(&account.received_at().to_rfc3339())),
        ("wallet_usdt", number(amounts.wallet_usdt)),
        ("available_usdt", number(amounts.available_usdt)),
        ("isolated_wallet_usdt", number(amounts.isolated_wallet_usdt)),
        ("position_quantity", number(amounts.position_quantity)),
    ])
}

fn capital_entry_value(entry: &crate::CapitalObservation) -> DriftValue {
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
}

fn spot_capital_value(capital: crate::SpotCapitalObservation) -> DriftValue {
    object([
        ("base_currency", string(&capital.base_currency)),
        ("quote_currency", string(&capital.quote_currency)),
        (
            "local_source",
            capital
                .local_source
                .map_or(DriftValue::Null, |source| string(source.as_str())),
        ),
        (
            "local_base",
            capital
                .local_base
                .as_ref()
                .map_or(DriftValue::Null, capital_entry_value),
        ),
        (
            "local_quote",
            capital
                .local_quote
                .as_ref()
                .map_or(DriftValue::Null, capital_entry_value),
        ),
        (
            "venue_wallet",
            capital
                .venue_wallet
                .map_or(DriftValue::Null, spot_wallet_value),
        ),
    ])
}

fn capital_comparison_value(comparison: crate::SpotCapitalComparison) -> DriftValue {
    fn row(value: crate::CapitalAmountComparison) -> DriftValue {
        object([
            ("ledger_balance", number(value.ledger_balance)),
            ("venue_total", number(value.venue_total)),
            ("difference", string(value.difference.as_str())),
            // Decimal strings retain exact differences even where the DSL's
            // floating-point numeric representation cannot.
            (
                "absolute_difference",
                string(&value.absolute_difference.to_string()),
            ),
        ])
    }
    object([
        ("source", string("managed_oms_quiescent_wallet_comparison")),
        ("base_currency", string(&comparison.base_currency)),
        ("quote_currency", string(&comparison.quote_currency)),
        ("decision_at", string(&comparison.decision_at.to_rfc3339())),
        (
            "wallet_requested_at",
            string(&comparison.wallet_requested_at.to_rfc3339()),
        ),
        (
            "wallet_received_at",
            string(&comparison.wallet_received_at.to_rfc3339()),
        ),
        ("base", row(comparison.base)),
        ("quote", row(comparison.quote)),
        (
            "amounts_match",
            DriftValue::Bool(comparison.amounts_match()),
        ),
        ("reconciliation_verified", DriftValue::Bool(false)),
    ])
}

fn capital_value(context: &StrategyContext<'_>) -> DriftValue {
    let Some(capital) = context.capital.as_ref() else {
        return DriftValue::Null;
    };
    // Freeze only valid ledger-bound entries. The closure must not retain
    // the live context, and an empty managed map is distinct from null.
    let snapshot = Arc::new(
        capital
            .rows()
            .keys()
            .filter_map(|asset| context.local_capital(asset).map(|row| (asset.clone(), row)))
            .collect::<HashMap<_, _>>(),
    );
    let lookup: drift_script::NativeFn = Arc::new(move |args| {
        let snapshot = Arc::clone(&snapshot);
        Box::pin(async move {
            let [DriftValue::String(asset)] = args.as_slice() else {
                return DriftValue::Undefined;
            };
            snapshot
                .get(asset.as_str())
                .map_or(DriftValue::Null, capital_entry_value)
        })
    });
    object([
        ("source", string(capital.source().as_str())),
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

fn margin_capital_value(capital: crate::MarginCapitalObservation) -> DriftValue {
    let local = capital.local_allocation();
    let source = if local.is_some() {
        "local_ledger_margin_allocation"
    } else if capital.venue_wallet.is_some() || capital.venue_position_risk.is_some() {
        "usdm_venue_observations_only"
    } else {
        "unavailable"
    };
    let amount = |f: fn(crate::LocalMarginAllocation) -> Decimal| {
        local.map_or(DriftValue::Null, |row| number(f(row)))
    };
    let count = |f: fn(crate::LocalMarginAllocation) -> usize| {
        local.map_or(DriftValue::Null, |row| DriftValue::Number(f(row) as f64))
    };
    object([
        ("source", string(source)),
        ("quote_currency", string(&capital.quote_currency)),
        (
            "local_source",
            local.map_or(DriftValue::Null, |row| string(row.source.as_str())),
        ),
        (
            "local_allocations_available",
            DriftValue::Bool(local.is_some()),
        ),
        (
            "allocation_scope",
            local.map_or(DriftValue::Null, |_| {
                string("configured_ledger_quote_currency")
            }),
        ),
        ("scoped_positions", count(|r| r.scoped_positions)),
        ("other_quote_positions", count(|r| r.other_quote_positions)),
        (
            "ledger_balance",
            local
                .and_then(|r| r.ledger_balance)
                .map_or(DriftValue::Null, number),
        ),
        (
            "total_allocated_margin",
            amount(|r| r.total_allocated_margin),
        ),
        (
            "cross_allocated_margin",
            amount(|r| r.cross_allocated_margin),
        ),
        (
            "isolated_allocated_margin",
            amount(|r| r.isolated_allocated_margin),
        ),
        ("cross_positions", count(|r| r.cross_positions)),
        ("isolated_positions", count(|r| r.isolated_positions)),
        (
            "event_allocated_margin",
            amount(|r| r.event_allocated_margin),
        ),
        (
            "event_margin_mode",
            local
                .and_then(|r| r.event_margin_mode)
                .map_or(DriftValue::Null, |mode| {
                    string(match mode {
                        apexes_core::MarginMode::Cross => "cross",
                        apexes_core::MarginMode::Isolated => "isolated",
                    })
                }),
        ),
        (
            "venue_wallet",
            capital
                .venue_wallet
                .as_ref()
                .map_or(DriftValue::Null, usdm_wallet_value),
        ),
        (
            "venue_position_risk",
            capital
                .venue_position_risk
                .as_ref()
                .map_or(DriftValue::Null, usdm_position_risk_value),
        ),
        (
            "demo_account",
            capital
                .demo_account
                .as_ref()
                .map_or(DriftValue::Null, demo_account_value),
        ),
        (
            "unallocated_quote",
            local
                .and_then(|r| r.unallocated_quote)
                .map_or(DriftValue::Null, number),
        ),
        (
            "allocation_shortfall",
            local
                .and_then(|r| r.allocation_shortfall)
                .map_or(DriftValue::Null, number),
        ),
        (
            "input_coverage",
            local
                .and_then(|r| r.input_coverage)
                .map_or(DriftValue::Null, margin_coverage_value),
        ),
        ("local_ledger_reconciled", DriftValue::Bool(false)),
        ("trading_authorization", DriftValue::Bool(false)),
    ])
}

fn open_order_query_value(observation: crate::OpenOrderQueryObservation) -> DriftValue {
    use crate::OpenOrderQueryOutcome;
    object([
        (
            "outcome",
            string(match observation.outcome {
                OpenOrderQueryOutcome::Pending => "pending",
                OpenOrderQueryOutcome::Succeeded => "succeeded",
                OpenOrderQueryOutcome::NotFound => "not_found",
                OpenOrderQueryOutcome::Failed => "failed",
                OpenOrderQueryOutcome::Cancelled => "cancelled",
            }),
        ),
        ("started_at", string(&observation.started_at.to_rfc3339())),
        (
            "completed_at",
            observation
                .completed_at
                .map_or(DriftValue::Null, |at| string(&at.to_rfc3339())),
        ),
        ("sampled_at", string(&observation.sampled_at.to_rfc3339())),
        ("age_ms", DriftValue::Number(f64::from(observation.age_ms))),
        ("elapsed_ms", number(Decimal::from(observation.elapsed_ms))),
        (
            "max_age_ms",
            DriftValue::Number(f64::from(crate::OPEN_ORDER_QUERY_MAX_AGE_MS)),
        ),
    ])
}

fn query_health_value(queries: Option<crate::OpenOrderQueryHealth>, source: &str) -> DriftValue {
    queries.map_or(DriftValue::Null, |queries| {
        object([
            ("source", string(source)),
            (
                "spot",
                queries
                    .spot
                    .map_or(DriftValue::Null, open_order_query_value),
            ),
            (
                "perpetual",
                queries
                    .perpetual
                    .map_or(DriftValue::Null, open_order_query_value),
            ),
        ])
    })
}

fn user_stream_health_value(health: Option<crate::UserStreamHealth>) -> DriftValue {
    use crate::UserStreamState;
    let Some(health) = health else {
        return DriftValue::Null;
    };
    let row = |observation: Option<crate::UserStreamObservation>| {
        let Some(observation) = observation else {
            return DriftValue::Null;
        };
        let timestamp = |at: Option<chrono::DateTime<chrono::Utc>>| {
            at.map_or(DriftValue::Null, |at| string(&at.to_rfc3339()))
        };
        object([
            (
                "state",
                string(match observation.state {
                    UserStreamState::Connecting => "connecting",
                    UserStreamState::Connected => "connected",
                    UserStreamState::Disconnected => "disconnected",
                }),
            ),
            ("observed_at", timestamp(Some(observation.observed_at))),
            ("sampled_at", timestamp(Some(observation.sampled_at))),
            ("connected_at", timestamp(observation.connected_at)),
            ("last_frame_at", timestamp(observation.last_frame_at)),
            ("age_ms", DriftValue::Number(f64::from(observation.age_ms))),
            (
                "max_age_ms",
                DriftValue::Number(f64::from(crate::USER_STREAM_MAX_AGE_MS)),
            ),
        ])
    };
    object([
        ("source", string("oms_gateway_user_data_transport")),
        ("spot", row(health.spot)),
        ("perpetual", row(health.perpetual)),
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
        (
            "open_order_queries",
            query_health_value(health.open_order_queries, "oms_gateway_open_orders_query"),
        ),
        (
            "order_status_queries",
            query_health_value(
                health.order_status_queries,
                "oms_gateway_order_status_query",
            ),
        ),
        (
            "client_id_queries",
            query_health_value(health.client_id_queries, "oms_gateway_client_id_query"),
        ),
        (
            "protective_identity_queries",
            query_health_value(
                health.protective_identity_queries,
                "oms_gateway_protective_identity_query",
            ),
        ),
        (
            "execution_snapshot_queries",
            query_health_value(
                health.execution_snapshot_queries,
                "oms_gateway_execution_snapshot_query",
            ),
        ),
        (
            "fill_history_queries",
            query_health_value(
                health.fill_history_queries,
                "oms_gateway_fill_history_query",
            ),
        ),
        (
            "foreign_open_order_queries",
            query_health_value(
                health.foreign_open_order_queries,
                "oms_gateway_foreign_open_orders_query",
            ),
        ),
        (
            "account_wallet_queries",
            query_health_value(
                health.account_wallet_queries,
                "oms_gateway_account_wallet_query",
            ),
        ),
        (
            "account_commission_queries",
            query_health_value(
                health.account_commission_queries,
                "oms_gateway_account_commission_query",
            ),
        ),
        (
            "user_streams",
            user_stream_health_value(health.user_streams),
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
        let market = context.market_for_event(event);
        fields.insert(
            "spot_wallet".into(),
            context
                .event_spot_wallet(event)
                .map_or(DriftValue::Null, spot_wallet_value),
        );
        fields.insert(
            "spot_capital".into(),
            context
                .spot_capital(event)
                .map_or(DriftValue::Null, spot_capital_value),
        );
        fields.insert(
            "spot_capital_comparison".into(),
            context
                .spot_capital_comparison(event)
                .map_or(DriftValue::Null, capital_comparison_value),
        );
        fields.insert(
            "usdm_wallet".into(),
            market
                .and_then(|m| m.usdm_wallet(context.now))
                .map_or(DriftValue::Null, usdm_wallet_value),
        );
        fields.insert(
            "usdm_position_risk".into(),
            market
                .and_then(|m| m.usdm_position_risk(context.now))
                .map_or(DriftValue::Null, usdm_position_risk_value),
        );
        fields.insert(
            "demo_account".into(),
            market
                .and_then(|m| m.demo_account(context.now))
                .map_or(DriftValue::Null, demo_account_value),
        );
        fields.insert(
            "margin".into(),
            context
                .event_margin(event)
                .map_or(DriftValue::Null, margin_value),
        );
        fields.insert(
            "margin_capital".into(),
            context
                .margin_capital(event)
                .map_or(DriftValue::Null, margin_capital_value),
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
        let depth_book = context.depth_book.as_ref().filter(|book| {
            market.is_some_and(|m| {
                book.matches_at(event, context.now) && book.matches_instrument(m.instrument())
            })
        });
        fields.insert(
            "depth_book".into(),
            depth_book.map_or(DriftValue::Null, depth_book_value),
        );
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
            "modeled_depth_cost".into(),
            crate::ModeledDepthCostContext::for_event(event, context)
                .map_or(DriftValue::Null, modeled_depth_cost_value),
        );
        fields.insert(
            "live_depth_cost".into(),
            crate::LiveDepthCostContext::for_event(event, context)
                .map_or(DriftValue::Null, live_depth_cost_value),
        );
        fields.insert(
            "usdm_working_exposure".into(),
            crate::UsdmWorkingExposure::for_event(event, context)
                .map_or(DriftValue::Null, usdm_working_exposure_value),
        );
        fields.insert(
            "usdm_cost_scenario".into(),
            crate::UsdmCostScenario::for_event(event, context)
                .map_or(DriftValue::Null, usdm_cost_scenario_value),
        );
        fields.insert(
            "next_funding".into(),
            crate::NextFundingContext::for_event(event, context)
                .map_or(DriftValue::Null, next_funding_value),
        );
        fields.insert("capital".into(), capital_value(context));
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn managed_capital_source_and_comparison_are_distinct_from_simulated_and_venue_only() {
        use crate::{CapitalObservation, CapitalSnapshot, HealthObservation, HealthPhase};
        use apexes_core::{
            AssetClass, Instrument, MarketType, SpotWalletBalance, SpotWalletSnapshot, Tick,
        };
        let instrument = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap();
        let now = Utc::now();
        let event = MarketEvent::Tick(Tick {
            symbol: instrument.symbol.clone(),
            venue: instrument.venue,
            timestamp: now,
            bid_price: dec!(99),
            ask_price: dec!(101),
            bid_size: Decimal::ONE,
            ask_size: Decimal::ONE,
        });
        let rules = HashMap::new();
        let wallet = SpotWalletSnapshot::new(
            now,
            now,
            [
                (
                    "BTC".into(),
                    SpotWalletBalance {
                        free: dec!(2),
                        locked: Decimal::ZERO,
                    },
                ),
                (
                    "USDT".into(),
                    SpotWalletBalance {
                        free: Decimal::new(1, 28),
                        locked: Decimal::ZERO,
                    },
                ),
            ],
        )
        .unwrap();
        let market =
            InstrumentContext::for_event(&event, std::slice::from_ref(&instrument), &rules)
                .unwrap()
                .with_spot_wallet(wallet.observation(&instrument, now), now);
        let balances = HashMap::from([("BTC".into(), dec!(2)), ("USDT".into(), dec!(2))]);
        let rows = balances
            .iter()
            .map(|(asset, amount): (&String, &Decimal)| {
                (
                    asset.clone(),
                    CapitalObservation::from_balances(*amount, Decimal::ZERO).unwrap(),
                )
            })
            .collect::<HashMap<_, _>>();
        let mut context = StrategyContext {
            positions: &HashMap::new(),
            balances: &balances,
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now,
            market: Some(market),
            book: None,
            depth_book: None,
            costs: None,
            capital: Some(CapitalSnapshot::managed_oms(rows.clone())),
            health: Some(HealthObservation {
                phase: Some(HealthPhase::Running),
                kill_switch_engaged: false,
                blocks_submissions: false,
                open_order_queries: None,
                order_status_queries: None,
                client_id_queries: None,
                protective_identity_queries: None,
                execution_snapshot_queries: None,
                fill_history_queries: None,
                foreign_open_order_queries: None,
                account_wallet_queries: None,
                account_commission_queries: None,
                user_streams: None,
            }),
        };
        let get_fields = |ctx: &StrategyContext<'_>| {
            let mut projected = DriftValue::Object(HashMap::new());
            attach(&mut projected, &event, ctx);
            let DriftValue::Object(fields) = projected else {
                panic!("context")
            };
            fields
        };
        let fields = get_fields(&context);
        let Some(DriftValue::Object(capital)) = fields.get("capital") else {
            panic!("capital")
        };
        assert_eq!(
            capital.get("source"),
            Some(&string("managed_oms_spot_reservations"))
        );
        let Some(DriftValue::Object(pair)) = fields.get("spot_capital") else {
            panic!("pair")
        };
        assert_eq!(
            pair.get("local_source"),
            Some(&string("managed_oms_spot_reservations"))
        );
        let Some(DriftValue::Object(comparison)) = fields.get("spot_capital_comparison") else {
            panic!("comparison")
        };
        assert_eq!(
            comparison.get("reconciliation_verified"),
            Some(&DriftValue::Bool(false))
        );
        assert_eq!(
            comparison.get("amounts_match"),
            Some(&DriftValue::Bool(false))
        );
        let Some(DriftValue::Object(quote)) = comparison.get("quote") else {
            panic!("quote")
        };
        assert_eq!(quote.get("difference"), Some(&string("local_excess")));
        assert_eq!(
            quote.get("absolute_difference"),
            Some(&string("1.9999999999999999999999999999"))
        );

        context.capital = Some(CapitalSnapshot::simulated(rows));
        let fields = get_fields(&context);
        let Some(DriftValue::Object(pair)) = fields.get("spot_capital") else {
            panic!("pair")
        };
        assert_eq!(
            pair.get("local_source"),
            Some(&string("simulated_spot_reservations"))
        );
        assert_eq!(
            fields.get("spot_capital_comparison"),
            Some(&DriftValue::Null)
        );
        context.capital = None;
        let fields = get_fields(&context);
        let Some(DriftValue::Object(pair)) = fields.get("spot_capital") else {
            panic!("venue")
        };
        assert_eq!(pair.get("local_source"), Some(&DriftValue::Null));
        assert_eq!(
            fields.get("spot_capital_comparison"),
            Some(&DriftValue::Null)
        );
        context.capital = Some(CapitalSnapshot::managed_oms(HashMap::new()));
        let fields = get_fields(&context);
        let Some(DriftValue::Object(capital)) = fields.get("capital") else {
            panic!("empty managed")
        };
        assert_eq!(
            capital.get("source"),
            Some(&string("managed_oms_spot_reservations"))
        );
        assert_eq!(
            fields.get("spot_capital_comparison"),
            Some(&DriftValue::Null)
        );
    }

    #[test]
    fn local_capital_lookup_and_frozen_drift_view_refuse_inconsistent_rows() {
        use crate::CapitalObservation;
        use rust_decimal_macros::dec;
        let valid = CapitalObservation::from_balances(dec!(10), dec!(3)).unwrap();
        let stale = CapitalObservation::from_balances(dec!(5), dec!(1)).unwrap();
        let inconsistent = CapitalObservation {
            ledger_balance: dec!(7),
            reserved: dec!(2),
            unreserved: dec!(6),
        };
        let zero = CapitalObservation::from_balances(Decimal::ZERO, Decimal::ZERO).unwrap();
        let balances = HashMap::from([
            ("USDT".into(), dec!(10)),
            ("BTC".into(), dec!(6)),
            ("ETH".into(), dec!(7)),
            ("ZERO".into(), Decimal::ZERO),
            ("LEDGER_ONLY".into(), dec!(1)),
            ("".into(), dec!(10)),
        ]);
        let rows = HashMap::from([
            ("USDT".into(), valid),
            ("BTC".into(), stale),
            ("ETH".into(), inconsistent),
            ("ZERO".into(), zero),
            ("MISSING_LEDGER".into(), valid),
            ("".into(), valid),
        ]);
        let mut context = StrategyContext {
            positions: &HashMap::new(),
            balances: &balances,
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now: Utc::now(),
            market: None,
            book: None,
            depth_book: None,
            costs: None,
            capital: Some(crate::CapitalSnapshot::simulated(rows)),
            health: None,
        };
        assert_eq!(context.local_capital("USDT"), Some(valid));
        assert_eq!(context.local_capital("ZERO"), Some(zero));
        let DriftValue::Object(fields) = capital_value(&context) else {
            panic!("managed")
        };
        let Some(DriftValue::NativeFunction(get)) = fields.get("get") else {
            panic!("get")
        };
        for asset in ["BTC", "ETH", "MISSING_LEDGER", "LEDGER_ONLY", "UNKNOWN", ""] {
            assert!(context.local_capital(asset).is_none());
            assert_eq!(
                futures::executor::block_on(get(vec![string(asset)])),
                DriftValue::Null
            );
        }
        context.capital = None;
        assert_eq!(capital_value(&context), DriftValue::Null);
        assert!(context.local_capital("USDT").is_none());
        // Previously built closure contains only the qualified frozen view.
        let DriftValue::Object(row) = futures::executor::block_on(get(vec![string("USDT")])) else {
            panic!("valid")
        };
        assert_eq!(row.get("unreserved"), Some(&DriftValue::Number(7.0)));
        let DriftValue::Object(row) = futures::executor::block_on(get(vec![string("ZERO")])) else {
            panic!("known zero")
        };
        assert_eq!(
            row.get("reservation_shortfall"),
            Some(&DriftValue::Number(0.0))
        );
        context.capital = Some(crate::CapitalSnapshot::simulated(HashMap::new()));
        let DriftValue::Object(fields) = capital_value(&context) else {
            panic!("managed empty")
        };
        let Some(DriftValue::NativeFunction(get)) = fields.get("get") else {
            panic!("get")
        };
        assert_eq!(
            futures::executor::block_on(get(vec![string("USDT")])),
            DriftValue::Null
        );
        assert_eq!(
            futures::executor::block_on(get(vec![])),
            DriftValue::Undefined
        );
    }

    use super::*;
    use crate::{
        BookSource, DepthBookIntegrity, DepthBookObservation, DepthBookSource, InstrumentContext,
        StrategyContext,
    };
    use apexes_core::{PriceLevel, Venue};
    use chrono::{TimeDelta, Utc};
    use rust_decimal_macros::dec;

    #[test]
    fn usdm_position_risk_callback_is_distinct_from_local_position_and_rechecks_age() {
        use crate::usdm_working_exposure::tests::Fixture;
        use apexes_core::{MarginMode, UsdmPositionRiskObservation, UsdmPositionRiskRow};
        let mut fixture = Fixture::new(Some(dec!(2)));
        let row = UsdmPositionRiskRow {
            symbol: fixture.instrument.symbol.clone(),
            signed_quantity: dec!(-3),
            entry_price: dec!(100),
            break_even_price: dec!(99),
            mark_price: dec!(110),
            signed_notional: dec!(-330),
            unrealized_pnl: dec!(-30),
            liquidation_price: dec!(150),
            leverage: dec!(5),
            margin_mode: MarginMode::Cross,
            isolated_margin: Decimal::ZERO,
            isolated_wallet: Decimal::ZERO,
            updated_at: None,
        };
        let observation =
            UsdmPositionRiskObservation::new(&fixture.instrument, fixture.now, fixture.now, row)
                .unwrap();
        let project = |fixture: &Fixture, attach_observation: bool| {
            fixture.with_context(|ctx| {
                let market = ctx.market.map(|market| {
                    market.with_usdm_position_risk(
                        attach_observation.then_some(&observation),
                        fixture.now,
                    )
                });
                let context = StrategyContext {
                    market,
                    book: None,
                    depth_book: None,
                    costs: None,
                    capital: None,
                    ..*ctx
                };
                let mut value = DriftValue::Object(HashMap::new());
                attach(&mut value, &fixture.event, &context);
                let DriftValue::Object(fields) = value else {
                    panic!("context")
                };
                fields
            })
        };
        assert_eq!(
            project(&fixture, false).get("usdm_position_risk"),
            Some(&DriftValue::Null)
        );
        let fields = project(&fixture, true);
        let Some(DriftValue::Object(view)) = fields.get("usdm_position_risk") else {
            panic!("position risk")
        };
        assert_eq!(view.get("signed_quantity"), Some(&DriftValue::Number(-3.0)));
        assert_eq!(
            view.get("signed_notional"),
            Some(&DriftValue::Number(-330.0))
        );
        assert_eq!(view.get("unrealized_pnl"), Some(&DriftValue::Number(-30.0)));
        assert_eq!(view.get("updated_at"), Some(&DriftValue::Null));
        assert_eq!(
            view.get("local_ledger_reconciled"),
            Some(&DriftValue::Bool(false))
        );
        assert_eq!(
            view.get("account_position_coverage_verified"),
            Some(&DriftValue::Bool(false))
        );
        assert_eq!(
            view.get("trading_authorization"),
            Some(&DriftValue::Bool(false))
        );
        let Some(DriftValue::Object(local)) = fields.get("usdm_working_exposure") else {
            panic!("local exposure")
        };
        assert_eq!(
            local.get("local_signed_quantity"),
            Some(&DriftValue::Number(2.0))
        );
        fixture.now += TimeDelta::seconds(31);
        assert_eq!(
            project(&fixture, true).get("usdm_position_risk"),
            Some(&DriftValue::Null)
        );
    }

    #[test]
    fn hedge_position_risk_projection_preserves_legs_without_scalar_net() {
        use crate::usdm_working_exposure::tests::Fixture;
        use apexes_core::{MarginMode, UsdmPositionRiskObservation, UsdmPositionRiskRow};
        let fixture = Fixture::new(Some(dec!(2)));
        let mut short = UsdmPositionRiskRow {
            symbol: fixture.instrument.symbol.clone(),
            signed_quantity: dec!(-3),
            entry_price: dec!(100),
            break_even_price: dec!(99),
            mark_price: dec!(110),
            signed_notional: dec!(-330),
            unrealized_pnl: dec!(-30),
            liquidation_price: dec!(150),
            leverage: dec!(5),
            margin_mode: MarginMode::Cross,
            isolated_margin: Decimal::ZERO,
            isolated_wallet: Decimal::ZERO,
            updated_at: None,
        };
        let mut long = short.clone();
        long.signed_quantity = dec!(3);
        long.signed_notional = dec!(330);
        long.unrealized_pnl = dec!(30);
        long.liquidation_price = dec!(50);
        short.liquidation_price = dec!(150);
        let observation = UsdmPositionRiskObservation::new_hedge(
            &fixture.instrument,
            fixture.now,
            fixture.now,
            long,
            short,
        )
        .unwrap();
        let DriftValue::Object(fields) = usdm_position_risk_value(&observation) else {
            panic!("position view")
        };
        assert_eq!(fields.get("position_mode"), Some(&string("hedge")));
        assert_eq!(fields.get("signed_quantity"), Some(&DriftValue::Null));
        assert_eq!(fields.get("signed_notional"), Some(&DriftValue::Null));
        assert_eq!(fields.get("liquidation_price"), Some(&DriftValue::Null));
        assert_eq!(
            fields.get("trading_authorization"),
            Some(&DriftValue::Bool(false))
        );
        assert_eq!(
            fields.get("local_ledger_reconciled"),
            Some(&DriftValue::Bool(false))
        );
        let Some(DriftValue::Object(long)) = fields.get("long") else {
            panic!("long leg")
        };
        let Some(DriftValue::Object(short)) = fields.get("short") else {
            panic!("short leg")
        };
        assert_eq!(long.get("signed_quantity"), Some(&DriftValue::Number(3.0)));
        assert_eq!(
            short.get("signed_quantity"),
            Some(&DriftValue::Number(-3.0))
        );
        assert_eq!(
            long.get("liquidation_price"),
            Some(&DriftValue::Number(50.0))
        );
        assert_eq!(
            short.get("liquidation_price"),
            Some(&DriftValue::Number(150.0))
        );
    }

    #[test]
    fn usdm_wallet_callback_preserves_signed_amounts_and_never_infers_capital() {
        use apexes_core::{
            AssetClass, Instrument, MarketType, UsdmWalletBalance, UsdmWalletSnapshot,
        };
        let now = Utc::now();
        let instrument = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Perpetual,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.1),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap();
        let event = MarketEvent::Tick(apexes_core::Tick {
            symbol: instrument.symbol.clone(),
            venue: Venue::Binance,
            timestamp: now,
            bid_price: dec!(100),
            bid_size: dec!(1),
            ask_price: dec!(101),
            ask_size: dec!(1),
        });
        let rules = HashMap::new();
        let market =
            InstrumentContext::for_event(&event, std::slice::from_ref(&instrument), &rules)
                .unwrap();
        let wallet = UsdmWalletSnapshot::new(
            now,
            now,
            [(
                "USDT".into(),
                UsdmWalletBalance {
                    wallet: dec!(100),
                    cross_wallet: dec!(90),
                    cross_unrealized_pnl: dec!(-5),
                    available: dec!(-1),
                    max_withdraw: Decimal::ZERO,
                    margin_available: false,
                    updated_at: None,
                },
            )],
        )
        .unwrap()
        .observation(&instrument, now)
        .unwrap();
        assert!(
            market
                .with_usdm_wallet(Some(&wallet), now - TimeDelta::nanoseconds(1))
                .usdm_wallet(now)
                .is_none()
        );
        let mut other = instrument.clone();
        other.tick_size = dec!(0.2);
        let changed =
            InstrumentContext::for_event(&event, std::slice::from_ref(&other), &rules).unwrap();
        assert!(
            changed
                .with_usdm_wallet(Some(&wallet), now)
                .usdm_wallet(now)
                .is_none()
        );
        let mut context = StrategyContext {
            positions: &HashMap::new(),
            balances: &HashMap::new(),
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now,
            market: Some(market),
            book: None,
            depth_book: None,
            costs: None,
            capital: None,
            health: None,
        };
        let mut value = DriftValue::Object(HashMap::new());
        attach(&mut value, &event, &context);
        let DriftValue::Object(fields) = value else {
            panic!("context object")
        };
        assert!(matches!(fields.get("usdm_wallet"), Some(DriftValue::Null)));
        context.market = Some(market.with_usdm_wallet(Some(&wallet), now));
        let mut value = DriftValue::Object(HashMap::new());
        attach(&mut value, &event, &context);
        let DriftValue::Object(fields) = value else {
            panic!("context object")
        };
        let Some(DriftValue::Object(view)) = fields.get("usdm_wallet") else {
            panic!("wallet")
        };
        assert_eq!(
            view.get("source"),
            Some(&string("authenticated_usdm_wallet"))
        );
        assert_eq!(view.get("quote_currency"), Some(&string("USDT")));
        assert_eq!(view.get("available"), Some(&DriftValue::Number(-1.0)));
        assert_eq!(
            view.get("cross_unrealized_pnl"),
            Some(&DriftValue::Number(-5.0))
        );
        assert_eq!(view.get("max_withdraw"), Some(&DriftValue::Number(0.0)));
        assert_eq!(view.get("margin_available"), Some(&DriftValue::Bool(false)));
        assert!(matches!(view.get("updated_at"), Some(DriftValue::Null)));
        assert!(matches!(fields.get("spot_wallet"), Some(DriftValue::Null)));
        assert!(matches!(fields.get("demo_account"), Some(DriftValue::Null)));
        let Some(DriftValue::Object(capital)) = fields.get("margin_capital") else {
            panic!("local margin capital")
        };
        assert_eq!(capital.get("venue_wallet"), fields.get("usdm_wallet"));
        assert_eq!(
            capital.get("source"),
            Some(&string("usdm_venue_observations_only"))
        );
        assert_eq!(capital.get("local_source"), Some(&DriftValue::Null));
        assert_eq!(
            capital.get("local_allocations_available"),
            Some(&DriftValue::Bool(false))
        );
        for key in [
            "allocation_scope",
            "scoped_positions",
            "other_quote_positions",
            "total_allocated_margin",
            "cross_allocated_margin",
            "isolated_allocated_margin",
            "cross_positions",
            "isolated_positions",
            "event_allocated_margin",
        ] {
            assert_eq!(capital.get(key), Some(&DriftValue::Null), "{key}");
        }
        assert_eq!(capital.get("ledger_balance"), Some(&DriftValue::Null));
        assert_eq!(capital.get("unallocated_quote"), Some(&DriftValue::Null));
        assert_eq!(capital.get("allocation_shortfall"), Some(&DriftValue::Null));
        assert_eq!(capital.get("event_margin_mode"), Some(&DriftValue::Null));
        assert!(context.capital.is_none());
        context.now += TimeDelta::seconds(31);
        let mut value = DriftValue::Object(HashMap::new());
        attach(&mut value, &event, &context);
        let DriftValue::Object(fields) = value else {
            panic!("context object")
        };
        assert!(matches!(fields.get("usdm_wallet"), Some(DriftValue::Null)));
        let Some(DriftValue::Object(capital)) = fields.get("margin_capital") else {
            panic!("local capital survives stale wallet")
        };
        assert_eq!(capital.get("venue_wallet"), Some(&DriftValue::Null));
        assert_eq!(capital.get("source"), Some(&string("unavailable")));
        assert_eq!(
            capital.get("local_allocations_available"),
            Some(&DriftValue::Bool(false))
        );
    }

    #[test]
    fn spot_wallet_callback_preserves_zero_and_refuses_noncausal_or_wrong_scope() {
        use apexes_core::{
            AssetClass, Instrument, MarketType, SpotWalletBalance, SpotWalletSnapshot,
        };
        let now = Utc::now();
        let instrument = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap();
        let event = MarketEvent::Tick(apexes_core::Tick {
            symbol: instrument.symbol.clone(),
            venue: Venue::Binance,
            timestamp: now,
            bid_price: dec!(100),
            bid_size: dec!(1),
            ask_price: dec!(101),
            ask_size: dec!(1),
        });
        let rules = HashMap::new();
        let market =
            InstrumentContext::for_event(&event, std::slice::from_ref(&instrument), &rules)
                .unwrap();
        let snapshot = SpotWalletSnapshot::new(
            now,
            now,
            [
                (
                    "BTC".into(),
                    SpotWalletBalance {
                        free: dec!(0),
                        locked: dec!(2),
                    },
                ),
                (
                    "USDT".into(),
                    SpotWalletBalance {
                        free: dec!(100),
                        locked: dec!(3),
                    },
                ),
            ],
        )
        .unwrap();
        let wallet = snapshot.observation(&instrument, now).unwrap();
        assert!(
            market
                .with_spot_wallet(Some(wallet), now - TimeDelta::nanoseconds(1))
                .spot_wallet(now)
                .is_none()
        );
        assert!(
            market
                .with_spot_wallet(Some(wallet), now + TimeDelta::seconds(31))
                .spot_wallet(now)
                .is_none()
        );
        let attached = market.with_spot_wallet(Some(wallet), now);
        assert!(attached.spot_wallet(now).is_some());
        assert!(
            attached
                .spot_wallet(now - TimeDelta::nanoseconds(1))
                .is_none()
        );
        assert!(attached.spot_wallet(now + TimeDelta::seconds(31)).is_none());
        let mut context = StrategyContext {
            positions: &HashMap::new(),
            balances: &HashMap::new(),
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now,
            market: Some(market),
            book: None,
            depth_book: None,
            costs: None,
            capital: None,
            health: None,
        };
        let mut value = DriftValue::Object(HashMap::new());
        attach(&mut value, &event, &context);
        let DriftValue::Object(fields) = value else {
            panic!("context object")
        };
        assert!(matches!(fields.get("spot_wallet"), Some(DriftValue::Null)));
        context.market = Some(market.with_spot_wallet(Some(wallet), now));
        let mut value = DriftValue::Object(HashMap::new());
        attach(&mut value, &event, &context);
        let DriftValue::Object(fields) = value else {
            panic!("context object")
        };
        let Some(DriftValue::Object(wallet)) = fields.get("spot_wallet") else {
            panic!("wallet object")
        };
        assert!(
            matches!(wallet.get("source"),Some(DriftValue::String(s)) if s.as_str()=="authenticated_spot_wallet")
        );
        let Some(DriftValue::Object(base)) = wallet.get("base") else {
            panic!("base balance")
        };
        assert!(matches!(base.get("free"),Some(DriftValue::Number(n)) if *n==0.0));
        assert!(matches!(base.get("locked"),Some(DriftValue::Number(n)) if *n==2.0));
        assert!(matches!(base.get("total"),Some(DriftValue::Number(n)) if *n==2.0));
        let Some(DriftValue::Object(quote)) = wallet.get("quote") else {
            panic!("quote balance")
        };
        assert!(matches!(quote.get("free"),Some(DriftValue::Number(n)) if *n==100.0));
        assert!(matches!(quote.get("total"),Some(DriftValue::Number(n)) if *n==103.0));
        assert!(matches!(fields.get("capital"), Some(DriftValue::Null)));
        let mut other = instrument.clone();
        other.asset_class = AssetClass::Perpetual;
        let other_market =
            InstrumentContext::for_event(&event, std::slice::from_ref(&other), &rules).unwrap();
        assert!(
            other_market
                .with_spot_wallet(snapshot.observation(&instrument, now), now)
                .spot_wallet(now)
                .is_none()
        );
        context.market = Some(attached);
        context.now = now;
        let mut projected = DriftValue::Object(HashMap::new());
        attach(&mut projected, &event, &context);
        let DriftValue::Object(fields) = projected else {
            panic!("context")
        };
        let Some(DriftValue::Object(capital)) = fields.get("spot_capital") else {
            panic!("venue only")
        };
        assert_eq!(capital.get("local_source"), Some(&DriftValue::Null));
        assert_eq!(capital.get("local_base"), Some(&DriftValue::Null));
        assert_eq!(capital.get("local_quote"), Some(&DriftValue::Null));
        assert_eq!(capital.get("venue_wallet"), fields.get("spot_wallet"));
        context.now = now + TimeDelta::seconds(31);
        let mut projected = DriftValue::Object(HashMap::new());
        attach(&mut projected, &event, &context);
        let DriftValue::Object(fields) = projected else {
            panic!("context")
        };
        assert_eq!(fields.get("spot_wallet"), Some(&DriftValue::Null));
        assert_eq!(fields.get("spot_capital"), Some(&DriftValue::Null));
    }

    #[test]
    fn demo_account_callback_keeps_reconciled_amounts_separate_and_expires() {
        use crate::{DemoAccountAmounts, DemoAccountObservation, DemoAccountSource};
        use apexes_core::{AssetClass, Instrument, MarketType};
        let now = Utc::now();
        let instrument = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Perpetual,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.1),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap();
        let event = MarketEvent::Tick(apexes_core::Tick {
            symbol: instrument.symbol.clone(),
            venue: Venue::Binance,
            timestamp: now,
            bid_price: dec!(100),
            bid_size: dec!(1),
            ask_price: dec!(101),
            ask_size: dec!(1),
        });
        let rules = HashMap::new();
        let market =
            InstrumentContext::for_event(&event, std::slice::from_ref(&instrument), &rules)
                .unwrap();
        let account = DemoAccountObservation::new(
            instrument.symbol.clone(),
            DemoAccountSource::TerminalReconciliation,
            now - TimeDelta::seconds(2),
            now,
            DemoAccountAmounts {
                wallet_usdt: dec!(100),
                available_usdt: dec!(110),
                isolated_wallet_usdt: Decimal::ZERO,
                position_quantity: dec!(-2),
            },
        )
        .unwrap();
        let mut context = StrategyContext {
            positions: &HashMap::new(),
            balances: &HashMap::new(),
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now,
            market: Some(market),
            book: None,
            depth_book: None,
            costs: None,
            capital: None,
            health: None,
        };
        let project = |ctx: &StrategyContext<'_>| {
            let mut value = DriftValue::Object(HashMap::new());
            attach(&mut value, &event, ctx);
            let DriftValue::Object(fields) = value else {
                panic!("context object")
            };
            assert!(matches!(fields.get("capital"), Some(DriftValue::Null)));
            assert!(matches!(fields.get("margin"), Some(DriftValue::Null)));
            assert!(matches!(fields.get("spot_wallet"), Some(DriftValue::Null)));
            fields.get("demo_account").unwrap().clone()
        };
        assert!(matches!(project(&context), DriftValue::Null));
        context.market = Some(market.with_demo_account(Some(&account), now));
        let DriftValue::Object(fields) = project(&context) else {
            panic!("account object")
        };
        assert!(
            matches!(fields.get("source"), Some(DriftValue::String(s)) if s.as_str()=="demo_terminal_reconciliation")
        );
        for (key, expected) in [
            ("wallet_usdt", 100.0),
            ("available_usdt", 110.0),
            ("isolated_wallet_usdt", 0.0),
            ("position_quantity", -2.0),
        ] {
            assert!(matches!(fields.get(key), Some(DriftValue::Number(n)) if *n == expected));
        }
        assert!(
            matches!(fields.get("quote_currency"), Some(DriftValue::String(s)) if s.as_str()=="USDT")
        );
        context.now = now + TimeDelta::seconds(28) + TimeDelta::nanoseconds(1);
        assert!(matches!(project(&context), DriftValue::Null));
        context.now = now - TimeDelta::nanoseconds(1);
        assert!(matches!(project(&context), DriftValue::Null));
        let spot = Instrument {
            asset_class: AssetClass::Spot,
            ..instrument.clone()
        };
        assert!(
            InstrumentContext::for_event(&event, std::slice::from_ref(&spot), &rules)
                .unwrap()
                .with_demo_account(Some(&account), now)
                .demo_account(now)
                .is_none()
        );
    }

    #[test]
    fn live_funding_projection_retains_source_time_and_honors_explicit_refusal() {
        use crate::next_funding_context::tests::{at, instrument, update};
        let instrument = instrument();
        let mark = MarketEvent::MarkPrice(update(dec!(0.001)));
        let mut cache = crate::LiveFundingCache::default();
        let first = cache.observe(&mark, &instrument, at()).unwrap();
        let now = at() + TimeDelta::milliseconds(100);
        let event = MarketEvent::Tick(apexes_core::Tick {
            symbol: instrument.symbol.clone(),
            venue: Venue::Binance,
            bid_price: dec!(999),
            bid_size: Decimal::ONE,
            ask_price: dec!(1001),
            ask_size: Decimal::ONE,
            timestamp: now,
        });
        let retained = cache.observe(&event, &instrument, now).unwrap();
        let rules = HashMap::new();
        let market =
            InstrumentContext::for_event(&event, std::slice::from_ref(&instrument), &rules)
                .unwrap();
        let mut base = StrategyContext {
            positions: &HashMap::new(),
            balances: &HashMap::new(),
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now,
            market: Some(market),
            book: None,
            depth_book: None,
            costs: None,
            capital: None,
            health: None,
        };
        assert!(crate::NextFundingContext::for_event(&event, &base).is_none());
        assert!(first.retained_live());
        assert!(retained.retained_live());
        base.market = Some(market.with_live_next_funding(Some(&retained), now));
        let mut value = DriftValue::Object(HashMap::new());
        attach(&mut value, &event, &base);
        let DriftValue::Object(fields) = value else {
            panic!("context")
        };
        let Some(DriftValue::Object(funding)) = fields.get("next_funding") else {
            panic!("funding")
        };
        assert!(
            matches!(funding.get("event_at"), Some(DriftValue::String(v)) if v.as_str() == first.event_at().to_rfc3339())
        );
        assert!(
            matches!(funding.get("decision_at"), Some(DriftValue::String(v)) if v.as_str() == now.to_rfc3339())
        );
        assert!(
            matches!(funding.get("payload_sha256"), Some(DriftValue::String(v)) if v.as_str() == first.payload_sha256())
        );
        assert!(matches!(
            funding.get("retained_live"),
            Some(DriftValue::Bool(true))
        ));
        let Some(DriftValue::NativeFunction(estimate)) = funding.get("estimate_payment") else {
            panic!("estimate")
        };
        assert!(
            matches!(futures::executor::block_on(estimate(vec![DriftValue::Number(2.0)])), DriftValue::Number(n) if (n - 2.0).abs() < f64::EPSILON)
        );

        base.market = Some(market.with_live_next_funding(Some(&first), now));
        assert!(crate::NextFundingContext::for_event(&event, &base).is_none());
        let mark_market =
            InstrumentContext::for_event(&mark, std::slice::from_ref(&instrument), &rules).unwrap();
        base.market = Some(mark_market.with_live_next_funding(None, now));
        assert!(crate::NextFundingContext::for_event(&mark, &base).is_none());
        let mut value = DriftValue::Object(HashMap::new());
        attach(&mut value, &mark, &base);
        let DriftValue::Object(fields) = value else {
            panic!("context")
        };
        assert!(matches!(fields.get("next_funding"), Some(DriftValue::Null)));
    }

    #[test]
    fn usdm_working_exposure_projection_distinguishes_local_bounds_and_mark() {
        use crate::usdm_working_exposure::tests::Fixture;
        use apexes_core::Side;
        use rust_decimal_macros::dec;
        let mut fixture = Fixture::new(Some(dec!(2)));
        fixture.add(1, Side::Sell, dec!(4), dec!(1), true);
        fixture.add(2, Side::Buy, dec!(3), dec!(1), false);
        let mut value = DriftValue::Object(HashMap::new());
        fixture.with_context(|ctx| attach(&mut value, &fixture.event, ctx));
        let DriftValue::Object(fields) = value else {
            panic!("context")
        };
        let Some(DriftValue::Object(exposure)) = fields.get("usdm_working_exposure") else {
            panic!("exposure")
        };
        assert_eq!(
            exposure.get("local_position_present"),
            Some(&DriftValue::Bool(true))
        );
        assert_eq!(
            exposure.get("minimum_signed_quantity"),
            Some(&DriftValue::Number(-1.0))
        );
        assert_eq!(
            exposure.get("maximum_signed_quantity"),
            Some(&DriftValue::Number(4.0))
        );
        assert_eq!(
            exposure.get("conditional_reduce_only_minimum"),
            Some(&DriftValue::Number(0.0))
        );
        assert_eq!(
            exposure.get("venue_order_coverage_verified"),
            Some(&DriftValue::Bool(false))
        );
        assert_eq!(
            exposure.get("reduce_only_enforcement_verified"),
            Some(&DriftValue::Bool(false))
        );
        assert_eq!(
            exposure.get("trading_authorization"),
            Some(&DriftValue::Bool(false))
        );
        let Some(DriftValue::Object(mark)) = exposure.get("mark") else {
            panic!("mark")
        };
        assert_eq!(
            mark.get("maximum_absolute_quote_notional"),
            Some(&DriftValue::Number(4000.0))
        );
        fixture.funding = None;
        let mut value = DriftValue::Object(HashMap::new());
        fixture.with_context(|ctx| attach(&mut value, &fixture.event, ctx));
        let DriftValue::Object(fields) = value else {
            panic!("context")
        };
        let Some(DriftValue::Object(exposure)) = fields.get("usdm_working_exposure") else {
            panic!("exposure")
        };
        assert_eq!(exposure.get("mark"), Some(&DriftValue::Null));
        fixture.parents.insert(
            crate::ParentOrderId(uuid::Uuid::from_u128(1)),
            crate::ParentOrderStatus::Scheduling,
        );
        let mut value = DriftValue::Object(HashMap::new());
        fixture.with_context(|ctx| attach(&mut value, &fixture.event, ctx));
        let DriftValue::Object(fields) = value else {
            panic!("context")
        };
        assert_eq!(fields.get("usdm_working_exposure"), Some(&DriftValue::Null));
    }

    #[test]
    fn usdm_scenario_requires_explicit_exposure_and_preserves_detached_projection() {
        use crate::usdm_cost_scenario::tests::Fixture;
        use rust_decimal_macros::dec;
        let mut fixture = Fixture::new(dec!(0.01));
        let mut value = DriftValue::Object(HashMap::new());
        fixture.with_context(|ctx| attach(&mut value, &fixture.event, ctx));
        let DriftValue::Object(fields) = value else {
            panic!("context")
        };
        let Some(DriftValue::Object(scenario)) = fields.get("usdm_cost_scenario") else {
            panic!("scenario")
        };
        assert_eq!(
            scenario.get("source"),
            Some(&string(
                "live_usdm_depth_commission_indicative_funding_scenario"
            ))
        );
        assert_eq!(scenario.get("quote_currency"), Some(&string("USDT")));
        assert_eq!(
            scenario.get("boundary_exposure_explicit"),
            Some(&DriftValue::Bool(true))
        );
        assert_eq!(
            scenario.get("settlement_verified"),
            Some(&DriftValue::Bool(false))
        );
        assert_eq!(
            scenario.get("trading_authorization"),
            Some(&DriftValue::Bool(false))
        );
        let Some(DriftValue::NativeFunction(estimate)) = scenario.get("estimate") else {
            panic!("estimate")
        };
        let run = |args| futures::executor::block_on(estimate(args));
        assert!(matches!(
            run(vec![string("buy"), DriftValue::Number(1.0)]),
            DriftValue::Undefined
        ));
        assert!(matches!(
            run(vec![
                string("other"),
                DriftValue::Number(1.0),
                DriftValue::Number(0.0)
            ]),
            DriftValue::Undefined
        ));
        assert!(matches!(
            run(vec![
                string("buy"),
                DriftValue::Number(6.0),
                DriftValue::Number(0.0)
            ]),
            DriftValue::Null
        ));
        assert!(matches!(
            run(vec![
                string("buy"),
                DriftValue::Number(1.0),
                DriftValue::Number(f64::NAN)
            ]),
            DriftValue::Null
        ));
        let args = vec![
            string("buy"),
            DriftValue::Number(1.0),
            DriftValue::Number(-2.0),
        ];
        let DriftValue::Object(result) = run(args.clone()) else {
            panic!("estimate result")
        };
        assert_eq!(
            result.get("indicative_funding_payment"),
            Some(&DriftValue::Number(-20.0))
        );
        assert!(
            matches!(result.get("net_hypothetical_cost"), Some(DriftValue::Number(n)) if (n + 18.899).abs() < 1e-10)
        );
        assert_eq!(
            result.get("signed_boundary_quantity"),
            Some(&DriftValue::Number(-2.0))
        );
        fixture.funding = None;
        let mut unavailable = DriftValue::Object(HashMap::new());
        fixture.with_context(|ctx| attach(&mut unavailable, &fixture.event, ctx));
        let DriftValue::Object(fields) = unavailable else {
            panic!("context")
        };
        assert_eq!(fields.get("usdm_cost_scenario"), Some(&DriftValue::Null));
        // Existing detached closure is a snapshot, not an ongoing subscription.
        assert_eq!(run(args), DriftValue::Object(result));
    }

    #[test]
    fn next_funding_callback_exposes_detached_estimator_and_refuses_noncausal_events() {
        use crate::next_funding_context::tests::{at, instrument, update};
        use std::collections::HashMap;
        let instrument = instrument();
        let event = MarketEvent::MarkPrice(update(dec!(0.001)));
        let rules = HashMap::new();
        let market =
            InstrumentContext::for_event(&event, std::slice::from_ref(&instrument), &rules);
        let context = StrategyContext {
            positions: &HashMap::new(),
            balances: &HashMap::new(),
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now: at(),
            market,
            book: None,
            depth_book: None,
            costs: None,
            capital: None,
            health: None,
        };
        let mut value = DriftValue::Object(HashMap::new());
        attach(&mut value, &event, &context);
        let DriftValue::Object(fields) = value else {
            panic!("context object");
        };
        let Some(DriftValue::Object(funding)) = fields.get("next_funding") else {
            panic!("next funding unavailable");
        };
        assert!(
            matches!(funding.get("source"), Some(DriftValue::String(value)) if value.as_str() == "indicative_mark_price_funding")
        );
        assert!(
            matches!(funding.get("quote_currency"), Some(DriftValue::String(value)) if value.as_str() == "USDT")
        );
        assert!(
            matches!(funding.get("rate_bps"), Some(DriftValue::Number(value)) if *value == 10.0)
        );
        assert!(
            matches!(funding.get("payload_sha256"), Some(DriftValue::String(value)) if value.len() == 64)
        );
        let Some(DriftValue::NativeFunction(estimate)) = funding.get("estimate_payment") else {
            panic!("estimate function");
        };
        for (q, expected) in [(2.0, 2.0), (-2.0, -2.0)] {
            assert!(
                matches!(futures::executor::block_on(estimate(vec![DriftValue::Number(q)])), DriftValue::Number(value) if value == expected)
            );
        }
        assert!(matches!(
            futures::executor::block_on(estimate(vec![DriftValue::Number(0.0)])),
            DriftValue::Null
        ));
        assert!(matches!(
            futures::executor::block_on(estimate(vec![DriftValue::Number(f64::INFINITY)])),
            DriftValue::Null
        ));
        assert!(matches!(
            futures::executor::block_on(estimate(vec![string("invalid")])),
            DriftValue::Undefined
        ));
        let early = StrategyContext {
            now: at() - TimeDelta::milliseconds(75),
            ..context
        };
        let mut value = DriftValue::Object(HashMap::new());
        attach(&mut value, &event, &early);
        let DriftValue::Object(fields) = value else {
            panic!("context object");
        };
        assert!(matches!(fields.get("next_funding"), Some(DriftValue::Null)));
        let tick = MarketEvent::Tick(apexes_core::Tick {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            timestamp: at(),
            bid_price: dec!(999),
            ask_price: dec!(1001),
            bid_size: dec!(1),
            ask_size: dec!(1),
        });
        let mut value = DriftValue::Object(HashMap::new());
        attach(&mut value, &tick, &early);
        let DriftValue::Object(fields) = value else {
            panic!("context object");
        };
        assert!(matches!(fields.get("next_funding"), Some(DriftValue::Null)));
    }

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
    fn cost_value_exposes_distinct_live_usdm_source_and_no_funding_or_discount() {
        let instrument = apexes_core::Instrument::new(
            "BTCUSDT",
            apexes_core::MarketType::Crypto,
            Venue::Binance,
            apexes_core::AssetClass::Perpetual,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap();
        let observed_at = Utc::now();
        let schedule = apexes_core::FuturesFeeSchedule {
            symbol: "BTCUSDT".into(),
            maker_rate: dec!(0.0002),
            taker_rate: dec!(0.0004),
            observed_at,
        };
        let costs =
            crate::CostObservation::from_live_futures_fee_schedule(&instrument, &schedule).unwrap();
        let DriftValue::Object(fields) = cost_value(&costs) else {
            panic!("cost context missing")
        };
        for (field, expected) in [
            ("source", "live_binance_usdm_commission"),
            ("fee_estimate_basis", "account_usdm_quote_notional_roles"),
            ("quote_currency", "USDT"),
        ] {
            assert!(
                matches!(fields.get(field), Some(DriftValue::String(value)) if value.as_str() == expected),
                "{field}"
            );
        }
        for field in [
            "discount_asset",
            "discount_balance_verified",
            "discounted_maker_fee_bps",
            "funding_rate_bps",
        ] {
            assert!(
                matches!(fields.get(field), Some(DriftValue::Null)),
                "{field}"
            );
        }
        assert!(
            matches!(fields.get("maker_fee_bps"), Some(DriftValue::Number(value)) if (*value-2.0).abs() < f64::EPSILON)
        );
        assert!(
            matches!(fields.get("taker_fee_bps"), Some(DriftValue::Number(value)) if (*value-4.0).abs() < f64::EPSILON)
        );
    }

    #[test]
    fn attach_exposes_depth_only_for_matching_event_and_callback_time() {
        use std::collections::HashMap;

        let at = Utc::now();
        let now = at + TimeDelta::milliseconds(10);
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
        let rules = HashMap::new();
        let event = apexes_core::MarketEvent::Tick(apexes_core::Tick {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bid_price: dec!(100),
            bid_size: dec!(1),
            ask_price: dec!(101),
            ask_size: dec!(1),
            timestamp: now,
        });
        let market =
            InstrumentContext::for_event(&event, std::slice::from_ref(&instrument), &rules)
                .expect("unique event instrument");
        let positions = HashMap::new();
        let balances = HashMap::new();
        let open_orders = HashMap::new();
        let open_parent_orders = HashMap::new();
        let margin_status = HashMap::new();
        let depth_book = DepthBookObservation {
            asset_class: Some(apexes_core::AssetClass::Spot),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            observed_at: at,
            decision_at: now,
            max_age_ms: crate::depth_book_context::LIVE_DEPTH_MAX_AGE_MS,
            sequence: 12,
            integrity: DepthBookIntegrity::VerifiedRanges,
            source: DepthBookSource::BinanceNativeRangeL2,
            bids: vec![PriceLevel {
                price: dec!(100),
                quantity: dec!(2),
            }],
            asks: vec![PriceLevel {
                price: dec!(101),
                quantity: dec!(2),
            }],
        };
        let schedule = apexes_core::SpotFeeSchedule {
            symbol: "BTCUSDT".into(),
            maker_rate: dec!(0.001),
            taker_rate: dec!(0.002),
            discounted_maker_rate: dec!(0.0005),
            discounted_taker_rate: dec!(0.001),
            observed_at: at,
            discount_asset: Some("BNB".into()),
        };
        let costs = crate::CostObservation::from_live_spot_fee_schedule(&instrument, &schedule);
        let context = StrategyContext {
            positions: &positions,
            balances: &balances,
            open_orders: &open_orders,
            open_parent_orders: &open_parent_orders,
            margin_status: &margin_status,
            now,
            market: Some(market),
            book: None,
            depth_book: Some(depth_book),
            costs,
            capital: None,
            health: None,
        };
        let mut value = DriftValue::Object(HashMap::new());
        attach(&mut value, &event, &context);
        let DriftValue::Object(fields) = value else {
            panic!("context object")
        };
        assert!(matches!(
            fields.get("depth_book"),
            Some(DriftValue::Object(_))
        ));

        let Some(DriftValue::Object(cost_fields)) = fields.get("live_depth_cost") else {
            panic!("live depth cost context");
        };
        assert!(matches!(
            cost_fields.get("depth_integrity"),
            Some(DriftValue::String(value)) if value.as_str() == "verified_ranges"
        ));
        assert!(matches!(
            cost_fields.get("fee_observed_at"),
            Some(DriftValue::String(value)) if value.as_str() == at.to_rfc3339()
        ));
        let Some(DriftValue::NativeFunction(estimate)) = cost_fields.get("estimate") else {
            panic!("estimate function");
        };
        let result = futures::executor::block_on(estimate(vec![string("buy"), number(dec!(2))]));
        let DriftValue::Object(result) = result else {
            panic!("expected estimate");
        };
        assert!(matches!(result.get("quote_notional"), Some(DriftValue::Number(v)) if *v == 202.0));
        assert!(
            matches!(result.get("taker_fee_quote_equivalent"), Some(DriftValue::Number(v)) if (*v - 0.404).abs() < 1e-12)
        );
        assert!(matches!(
            futures::executor::block_on(estimate(vec![string("buy"), number(dec!(3))])),
            DriftValue::Null
        ));
        assert!(matches!(
            futures::executor::block_on(estimate(vec![string("short"), number(dec!(1))])),
            DriftValue::Undefined
        ));

        let stale_context = StrategyContext {
            depth_book: Some(DepthBookObservation {
                decision_at: now - TimeDelta::milliseconds(1),
                ..context.depth_book.unwrap()
            }),
            ..context
        };
        let mut stale_value = DriftValue::Object(HashMap::new());
        attach(&mut stale_value, &event, &stale_context);
        let DriftValue::Object(stale_fields) = stale_value else {
            panic!("context object")
        };
        assert!(matches!(
            stale_fields.get("depth_book"),
            Some(DriftValue::Null)
        ));
        assert!(matches!(
            stale_fields.get("live_depth_cost"),
            Some(DriftValue::Null)
        ));
    }

    #[test]
    fn modeled_depth_projection_has_distinct_source_and_null_refusal_semantics() {
        use crate::modeled_depth_cost::tests::{at, book, costs, event, fixture, instrument};
        let event = event();
        let instrument = instrument();
        let rules = HashMap::new();
        let modeled = fixture(dec!(10));
        let market =
            InstrumentContext::for_event(&event, std::slice::from_ref(&instrument), &rules)
                .unwrap()
                .with_modeled_depth_cost(Some(&modeled), &event, at());
        let mut context = StrategyContext {
            positions: &HashMap::new(),
            balances: &HashMap::new(),
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now: at(),
            market: Some(market),
            book: Some(book()),
            depth_book: None,
            costs: Some(costs(dec!(10))),
            capital: None,
            health: None,
        };
        let mut value = DriftValue::Object(HashMap::new());
        attach(&mut value, &event, &context);
        let DriftValue::Object(fields) = value else {
            panic!("context object")
        };
        assert!(matches!(
            fields.get("live_depth_cost"),
            Some(DriftValue::Null)
        ));
        let Some(DriftValue::Object(depth)) = fields.get("modeled_depth_cost") else {
            panic!("modeled depth context")
        };
        assert!(
            matches!(depth.get("source"), Some(DriftValue::String(value))
            if value.as_str() == "simulated_remaining_depth_and_frozen_taker_fee")
        );
        assert!(
            matches!(depth.get("sequence"), Some(DriftValue::String(value)) if value.as_str() == "42")
        );
        let Some(DriftValue::NativeFunction(estimate)) = depth.get("estimate") else {
            panic!("estimate function")
        };
        let result = futures::executor::block_on(estimate(vec![string("buy"), number(dec!(4))]));
        let DriftValue::Object(result) = result else {
            panic!("estimate object")
        };
        assert!(matches!(result.get("vwap"), Some(DriftValue::Number(v)) if *v == 102.0));
        assert!(matches!(result.get("levels_used"), Some(DriftValue::Number(v)) if *v == 2.0));
        assert!(
            matches!(result.get("taker_fee"), Some(DriftValue::Number(v)) if (*v - 0.408).abs() < 1e-12)
        );
        assert!(matches!(
            futures::executor::block_on(estimate(vec![string("sell"), number(dec!(6))])),
            DriftValue::Null
        ));
        assert!(matches!(
            futures::executor::block_on(estimate(vec![string("short"), number(dec!(1))])),
            DriftValue::Undefined
        ));
        assert!(matches!(
            futures::executor::block_on(estimate(vec![])),
            DriftValue::Undefined
        ));
        context.costs = None;
        let mut value = DriftValue::Object(HashMap::new());
        attach(&mut value, &event, &context);
        let DriftValue::Object(fields) = value else {
            panic!("context object")
        };
        assert!(matches!(
            fields.get("modeled_depth_cost"),
            Some(DriftValue::Null)
        ));
    }

    #[test]
    fn depth_book_value_exposes_verified_source_levels_and_walk_estimators() {
        let at = Utc::now();
        let book = DepthBookObservation {
            asset_class: Some(apexes_core::AssetClass::Spot),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            observed_at: at,
            decision_at: at + TimeDelta::milliseconds(10),
            max_age_ms: crate::depth_book_context::LIVE_DEPTH_MAX_AGE_MS,
            sequence: 12,
            integrity: DepthBookIntegrity::VerifiedRanges,
            source: DepthBookSource::BinanceNativeRangeL2,
            bids: vec![
                PriceLevel {
                    price: dec!(100),
                    quantity: dec!(2),
                },
                PriceLevel {
                    price: dec!(99),
                    quantity: dec!(3),
                },
            ],
            asks: vec![
                PriceLevel {
                    price: dec!(101),
                    quantity: dec!(2),
                },
                PriceLevel {
                    price: dec!(102),
                    quantity: dec!(3),
                },
            ],
        };
        let DriftValue::Object(fields) = depth_book_value(&book) else {
            panic!("depth book context must be an object");
        };
        assert!(matches!(
            fields.get("source"),
            Some(DriftValue::String(source)) if source.as_str() == "binance_native_range_l2"
        ));
        assert!(matches!(
            fields.get("integrity"),
            Some(DriftValue::String(integrity)) if integrity.as_str() == "verified_ranges"
        ));
        assert!(matches!(
            fields.get("sequence"),
            Some(DriftValue::String(sequence)) if sequence.as_str() == "12"
        ));
        assert!(matches!(
            fields.get("bids"),
            Some(DriftValue::Array(levels)) if levels.len() == 2
        ));
        assert!(matches!(
            fields.get("asks"),
            Some(DriftValue::Array(levels)) if levels.len() == 2
        ));
        assert!(matches!(
            fields.get("estimate_walk_slippage_bps"),
            Some(DriftValue::NativeFunction(_))
        ));
        assert!(matches!(
            fields.get("estimate_walk_quote_notional"),
            Some(DriftValue::NativeFunction(_))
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

    #[test]
    fn margin_capital_value_exposes_allocation_shortfall_and_missing_balance() {
        let obs = crate::MarginCapitalObservation {
            local_source: Some(crate::MarginLedgerSource::UnspecifiedLedgerProjection),
            venue_position_risk: None,
            demo_account: None,
            quote_currency: "USDT".into(),
            ledger_balance: Some(dec!(10000)),
            total_allocated_margin: dec!(6200),
            cross_allocated_margin: dec!(1200),
            isolated_allocated_margin: dec!(5000),
            cross_positions: 1,
            isolated_positions: 1,
            event_margin_mode: Some(apexes_core::MarginMode::Isolated),
            venue_wallet: None,
            scoped_positions: 2,
            other_quote_positions: 1,
            event_allocated_margin: dec!(5000),
            unallocated_quote: Some(dec!(3800)),
            allocation_shortfall: Some(Decimal::ZERO),
            input_coverage: Some(crate::MarginInputCoverage {
                scoped_positions: 1,
                maintenance_requirements_known: 1,
                positive_marks_present: 1,
            }),
        };
        let DriftValue::Object(fields) = margin_capital_value(obs) else {
            panic!("margin_capital context must be an object");
        };
        assert!(matches!(
            fields.get("source"),
            Some(DriftValue::String(s)) if s.as_str() == "local_ledger_margin_allocation"
        ));
        assert!(matches!(
            fields.get("quote_currency"),
            Some(DriftValue::String(s)) if s.as_str() == "USDT"
        ));
        assert!(matches!(
            fields.get("unallocated_quote"),
            Some(DriftValue::Number(v)) if *v == 3800.0
        ));
        assert!(matches!(
            fields.get("allocation_shortfall"),
            Some(DriftValue::Number(v)) if *v == 0.0
        ));

        assert!(matches!(
            fields.get("allocation_scope"),
            Some(DriftValue::String(s)) if s.as_str() == "configured_ledger_quote_currency"
        ));
        assert!(matches!(
            fields.get("scoped_positions"),
            Some(DriftValue::Number(v)) if *v == 2.0
        ));
        assert!(matches!(
            fields.get("other_quote_positions"),
            Some(DriftValue::Number(v)) if *v == 1.0
        ));

        assert_eq!(
            fields.get("cross_allocated_margin"),
            Some(&number(dec!(1200)))
        );
        assert_eq!(
            fields.get("isolated_allocated_margin"),
            Some(&number(dec!(5000)))
        );
        assert_eq!(
            fields.get("cross_positions"),
            Some(&DriftValue::Number(1.0))
        );
        assert_eq!(
            fields.get("isolated_positions"),
            Some(&DriftValue::Number(1.0))
        );
        assert_eq!(fields.get("event_margin_mode"), Some(&string("isolated")));
        assert_eq!(fields.get("venue_wallet"), Some(&DriftValue::Null));

        let missing = crate::MarginCapitalObservation {
            local_source: Some(crate::MarginLedgerSource::UnspecifiedLedgerProjection),
            venue_position_risk: None,
            demo_account: None,
            quote_currency: "USDT".into(),
            ledger_balance: None,
            total_allocated_margin: dec!(1000),
            cross_allocated_margin: dec!(1000),
            isolated_allocated_margin: Decimal::ZERO,
            cross_positions: 1,
            isolated_positions: 0,
            event_margin_mode: Some(apexes_core::MarginMode::Cross),
            venue_wallet: None,
            scoped_positions: 1,
            other_quote_positions: 0,
            event_allocated_margin: dec!(1000),
            unallocated_quote: None,
            allocation_shortfall: None,
            input_coverage: None,
        };
        let DriftValue::Object(missing_fields) = margin_capital_value(missing) else {
            panic!("margin_capital context must be an object");
        };
        assert!(matches!(
            missing_fields.get("ledger_balance"),
            Some(DriftValue::Null)
        ));
        assert!(matches!(
            missing_fields.get("unallocated_quote"),
            Some(DriftValue::Null)
        ));
        assert!(matches!(
            missing_fields.get("allocation_shortfall"),
            Some(DriftValue::Null)
        ));
    }
}

#[cfg(test)]
mod open_order_query_tests {
    use super::*;
    use crate::{
        HealthObservation, HealthPhase, OpenOrderQueryHealth, OpenOrderQueryObservation,
        OpenOrderQueryOutcome,
    };

    #[test]
    fn user_stream_projection_preserves_product_scope_and_detached_evidence() {
        use crate::{UserStreamHealth, UserStreamObservation, UserStreamState};
        let at = chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        assert_eq!(user_stream_health_value(None), DriftValue::Null);
        let mut health = UserStreamHealth {
            spot: Some(UserStreamObservation {
                state: UserStreamState::Connected,
                observed_at: at,
                sampled_at: at,
                connected_at: Some(at),
                last_frame_at: None,
                age_ms: 0,
            }),
            perpetual: None,
        };
        let saved = user_stream_health_value(Some(health));
        health.spot = None;
        let DriftValue::Object(fields) = saved else {
            panic!("stream health object")
        };
        assert_eq!(
            fields.get("source"),
            Some(&string("oms_gateway_user_data_transport"))
        );
        assert_eq!(fields.get("perpetual"), Some(&DriftValue::Null));
        let Some(DriftValue::Object(spot)) = fields.get("spot") else {
            panic!("spot observation")
        };
        assert_eq!(spot.get("state"), Some(&string("connected")));
        assert_eq!(spot.get("connected_at"), Some(&string(&at.to_rfc3339())));
        assert_eq!(spot.get("last_frame_at"), Some(&DriftValue::Null));
        assert_eq!(spot.get("max_age_ms"), Some(&DriftValue::Number(600000.0)));
        let DriftValue::Object(empty) = user_stream_health_value(Some(health)) else {
            panic!("empty group")
        };
        assert_eq!(empty.get("spot"), Some(&DriftValue::Null));
    }

    #[test]
    fn account_read_health_distinguishes_products_outcomes_and_unavailable() {
        let at = chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        let mut health = HealthObservation {
            phase: Some(HealthPhase::Running),
            kill_switch_engaged: false,
            blocks_submissions: false,
            open_order_queries: None,
            order_status_queries: None,
            client_id_queries: None,
            protective_identity_queries: None,
            execution_snapshot_queries: None,
            fill_history_queries: None,
            foreign_open_order_queries: None,
            account_wallet_queries: None,
            account_commission_queries: None,
            user_streams: None,
        };
        for (outcome, label) in [
            (OpenOrderQueryOutcome::Pending, "pending"),
            (OpenOrderQueryOutcome::Succeeded, "succeeded"),
            (OpenOrderQueryOutcome::Failed, "failed"),
            (OpenOrderQueryOutcome::Cancelled, "cancelled"),
        ] {
            let row = OpenOrderQueryObservation {
                outcome,
                started_at: at,
                completed_at: (outcome != OpenOrderQueryOutcome::Pending).then_some(at),
                sampled_at: at,
                age_ms: 0,
                elapsed_ms: 0,
            };
            health.account_wallet_queries = Some(OpenOrderQueryHealth {
                spot: Some(row),
                perpetual: None,
            });
            health.account_commission_queries = Some(OpenOrderQueryHealth {
                spot: None,
                perpetual: Some(row),
            });
            let DriftValue::Object(fields) = health_value(&health) else {
                panic!("health object")
            };
            for (name, source, product, unavailable) in [
                (
                    "account_wallet_queries",
                    "oms_gateway_account_wallet_query",
                    "spot",
                    "perpetual",
                ),
                (
                    "account_commission_queries",
                    "oms_gateway_account_commission_query",
                    "perpetual",
                    "spot",
                ),
            ] {
                let Some(DriftValue::Object(group)) = fields.get(name) else {
                    panic!("group")
                };
                assert_eq!(group.get("source"), Some(&string(source)));
                assert_eq!(group.get(unavailable), Some(&DriftValue::Null));
                let Some(DriftValue::Object(row)) = group.get(product) else {
                    panic!("row")
                };
                assert_eq!(row.get("outcome"), Some(&string(label)));
                assert_eq!(row.get("max_age_ms"), Some(&DriftValue::Number(30000.0)));
                for private_or_inferred in [
                    "symbol",
                    "fee",
                    "balance",
                    "ready",
                    "error",
                    "spendable",
                    "published",
                ] {
                    assert!(!row.contains_key(private_or_inferred));
                }
            }
            assert_eq!(health.managed_gate_ready(), Some(true));
        }
        health.account_wallet_queries = None;
        health.account_commission_queries = Some(OpenOrderQueryHealth::default());
        let DriftValue::Object(fields) = health_value(&health) else {
            panic!("health object")
        };
        assert_eq!(
            fields.get("account_wallet_queries"),
            Some(&DriftValue::Null)
        );
        let Some(DriftValue::Object(group)) = fields.get("account_commission_queries") else {
            panic!("managed group")
        };
        assert_eq!(group.get("spot"), Some(&DriftValue::Null));
        assert_eq!(group.get("perpetual"), Some(&DriftValue::Null));
    }

    #[test]
    fn foreign_order_query_group_has_independent_source_and_no_count_or_ownership_claim() {
        let at = chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        let row = OpenOrderQueryObservation {
            outcome: OpenOrderQueryOutcome::Succeeded,
            started_at: at,
            completed_at: Some(at),
            sampled_at: at,
            age_ms: 0,
            elapsed_ms: 0,
        };
        let mut health = HealthObservation {
            phase: Some(HealthPhase::Running),
            kill_switch_engaged: false,
            blocks_submissions: false,
            open_order_queries: Some(OpenOrderQueryHealth::default()),
            order_status_queries: None,
            client_id_queries: None,
            protective_identity_queries: None,
            execution_snapshot_queries: None,
            fill_history_queries: None,
            foreign_open_order_queries: Some(OpenOrderQueryHealth {
                spot: Some(row),
                perpetual: None,
            }),
            account_wallet_queries: None,
            account_commission_queries: None,
            user_streams: None,
        };
        let DriftValue::Object(fields) = health_value(&health) else {
            panic!("health object")
        };
        let Some(DriftValue::Object(group)) = fields.get("foreign_open_order_queries") else {
            panic!("foreign query group")
        };
        assert_eq!(
            group.get("source"),
            Some(&string("oms_gateway_foreign_open_orders_query"))
        );
        assert_eq!(group.get("perpetual"), Some(&DriftValue::Null));
        let Some(DriftValue::Object(spot)) = group.get("spot") else {
            panic!("spot query")
        };
        assert_eq!(spot.get("outcome"), Some(&string("succeeded")));
        for key in ["count", "foreign_count", "ownership_verified", "reconciled"] {
            assert!(!spot.contains_key(key));
        }
        assert_eq!(health.managed_gate_ready(), Some(true));
        health.foreign_open_order_queries = Some(OpenOrderQueryHealth::default());
        let DriftValue::Object(fields) = health_value(&health) else {
            panic!("health object")
        };
        let Some(DriftValue::Object(empty)) = fields.get("foreign_open_order_queries") else {
            panic!("empty group")
        };
        assert_eq!(empty.get("spot"), Some(&DriftValue::Null));
        assert_eq!(empty.get("perpetual"), Some(&DriftValue::Null));
        health.foreign_open_order_queries = None;
        let DriftValue::Object(fields) = health_value(&health) else {
            panic!("health object")
        };
        assert_eq!(
            fields.get("foreign_open_order_queries"),
            Some(&DriftValue::Null)
        );
    }

    #[test]
    fn execution_query_groups_preserve_source_product_and_unavailable_distinctions() {
        let at = chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        let row = |outcome| OpenOrderQueryObservation {
            outcome,
            started_at: at,
            completed_at: (outcome != OpenOrderQueryOutcome::Pending).then_some(at),
            sampled_at: at,
            age_ms: 0,
            elapsed_ms: 0,
        };
        let mut health = HealthObservation {
            phase: Some(HealthPhase::Running),
            kill_switch_engaged: false,
            blocks_submissions: false,
            open_order_queries: Some(OpenOrderQueryHealth::default()),
            order_status_queries: Some(OpenOrderQueryHealth::default()),
            client_id_queries: Some(OpenOrderQueryHealth::default()),
            protective_identity_queries: Some(OpenOrderQueryHealth {
                spot: None,
                perpetual: Some(row(OpenOrderQueryOutcome::NotFound)),
            }),
            execution_snapshot_queries: Some(OpenOrderQueryHealth {
                spot: Some(row(OpenOrderQueryOutcome::Pending)),
                perpetual: None,
            }),
            fill_history_queries: Some(OpenOrderQueryHealth {
                spot: Some(row(OpenOrderQueryOutcome::Failed)),
                perpetual: Some(row(OpenOrderQueryOutcome::Cancelled)),
            }),
            foreign_open_order_queries: None,
            account_wallet_queries: None,
            account_commission_queries: None,
            user_streams: None,
        };
        let saved = health_value(&health);
        health.protective_identity_queries = None;
        health.execution_snapshot_queries = Some(OpenOrderQueryHealth::default());
        health.fill_history_queries = None;
        let DriftValue::Object(fields) = saved else {
            panic!("health object")
        };
        for (key, source, product, outcome) in [
            (
                "protective_identity_queries",
                "oms_gateway_protective_identity_query",
                "perpetual",
                "not_found",
            ),
            (
                "execution_snapshot_queries",
                "oms_gateway_execution_snapshot_query",
                "spot",
                "pending",
            ),
            (
                "fill_history_queries",
                "oms_gateway_fill_history_query",
                "spot",
                "failed",
            ),
            (
                "fill_history_queries",
                "oms_gateway_fill_history_query",
                "perpetual",
                "cancelled",
            ),
        ] {
            let Some(DriftValue::Object(group)) = fields.get(key) else {
                panic!("query group")
            };
            assert_eq!(group.get("source"), Some(&string(source)));
            let Some(DriftValue::Object(observation)) = group.get(product) else {
                panic!("observation")
            };
            assert_eq!(observation.get("outcome"), Some(&string(outcome)));
        }
        assert_eq!(
            fields.get("managed_gate_ready"),
            Some(&DriftValue::Bool(true))
        );
        let DriftValue::Object(updated) = health_value(&health) else {
            panic!("health object")
        };
        assert_eq!(
            updated.get("protective_identity_queries"),
            Some(&DriftValue::Null)
        );
        assert_eq!(updated.get("fill_history_queries"), Some(&DriftValue::Null));
        let Some(DriftValue::Object(group)) = updated.get("execution_snapshot_queries") else {
            panic!("group")
        };
        assert_eq!(group.get("spot"), Some(&DriftValue::Null));
        assert_eq!(group.get("perpetual"), Some(&DriftValue::Null));
    }

    #[test]
    fn distinct_lookup_sources_and_not_found_are_detached_from_gate_readiness() {
        let at = chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        let observation = OpenOrderQueryObservation {
            outcome: OpenOrderQueryOutcome::NotFound,
            started_at: at,
            completed_at: Some(at),
            sampled_at: at,
            age_ms: 0,
            elapsed_ms: 1,
        };
        let mut health = HealthObservation {
            phase: Some(HealthPhase::Running),
            kill_switch_engaged: false,
            blocks_submissions: false,
            open_order_queries: Some(OpenOrderQueryHealth::default()),
            order_status_queries: Some(OpenOrderQueryHealth {
                spot: None,
                perpetual: Some(observation),
            }),
            client_id_queries: Some(OpenOrderQueryHealth {
                spot: Some(observation),
                perpetual: None,
            }),
            protective_identity_queries: None,
            execution_snapshot_queries: None,
            fill_history_queries: None,
            foreign_open_order_queries: None,
            account_wallet_queries: None,
            account_commission_queries: None,
            user_streams: None,
        };
        let saved = health_value(&health);
        health.client_id_queries = None;
        health.order_status_queries = None;
        let DriftValue::Object(fields) = saved else {
            panic!("health object")
        };
        for (key, source, present, absent) in [
            (
                "order_status_queries",
                "oms_gateway_order_status_query",
                "perpetual",
                "spot",
            ),
            (
                "client_id_queries",
                "oms_gateway_client_id_query",
                "spot",
                "perpetual",
            ),
        ] {
            let Some(DriftValue::Object(view)) = fields.get(key) else {
                panic!("query object")
            };
            assert_eq!(view.get("source"), Some(&string(source)));
            assert_eq!(view.get(absent), Some(&DriftValue::Null));
            let Some(DriftValue::Object(row)) = view.get(present) else {
                panic!("query row")
            };
            assert_eq!(row.get("outcome"), Some(&string("not_found")));
            assert_eq!(row.get("elapsed_ms"), Some(&DriftValue::Number(1.0)));
        }
        assert_eq!(
            fields.get("managed_gate_ready"),
            Some(&DriftValue::Bool(true))
        );
        let DriftValue::Object(updated) = health_value(&health) else {
            panic!("health object")
        };
        assert_eq!(updated.get("client_id_queries"), Some(&DriftValue::Null));
        assert_eq!(updated.get("order_status_queries"), Some(&DriftValue::Null));
    }

    #[test]
    fn health_projection_distinguishes_unmanaged_unobserved_and_query_outcomes() {
        let mut health = HealthObservation {
            phase: None,
            kill_switch_engaged: false,
            blocks_submissions: false,
            open_order_queries: None,
            order_status_queries: None,
            client_id_queries: None,
            protective_identity_queries: None,
            execution_snapshot_queries: None,
            fill_history_queries: None,
            foreign_open_order_queries: None,
            account_wallet_queries: None,
            account_commission_queries: None,
            user_streams: None,
        };
        let DriftValue::Object(fields) = health_value(&health) else {
            panic!("health object")
        };
        assert!(matches!(
            fields.get("open_order_queries"),
            Some(DriftValue::Null)
        ));
        health.phase = Some(HealthPhase::Running);
        health.open_order_queries = Some(OpenOrderQueryHealth::default());
        let DriftValue::Object(fields) = health_value(&health) else {
            panic!("health object")
        };
        let Some(DriftValue::Object(queries)) = fields.get("open_order_queries") else {
            panic!("queries")
        };
        assert!(matches!(queries.get("spot"), Some(DriftValue::Null)));
        assert!(matches!(queries.get("perpetual"), Some(DriftValue::Null)));
        let at = chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        for (outcome, label) in [
            (OpenOrderQueryOutcome::Pending, "pending"),
            (OpenOrderQueryOutcome::Succeeded, "succeeded"),
            (OpenOrderQueryOutcome::Failed, "failed"),
            (OpenOrderQueryOutcome::Cancelled, "cancelled"),
        ] {
            let observation = OpenOrderQueryObservation {
                outcome,
                started_at: at,
                completed_at: (outcome != OpenOrderQueryOutcome::Pending).then_some(at),
                sampled_at: at,
                age_ms: 0,
                elapsed_ms: 0,
            };
            health.open_order_queries = Some(OpenOrderQueryHealth {
                spot: Some(observation),
                perpetual: None,
            });
            let DriftValue::Object(fields) = health_value(&health) else {
                panic!("health object")
            };
            let Some(DriftValue::Object(queries)) = fields.get("open_order_queries") else {
                panic!("queries")
            };
            let Some(DriftValue::Object(spot)) = queries.get("spot") else {
                panic!("spot")
            };
            assert_eq!(spot.get("outcome"), Some(&string(label)));
            assert_eq!(spot.get("age_ms"), Some(&DriftValue::Number(0.0)));
            assert_eq!(spot.get("max_age_ms"), Some(&DriftValue::Number(30_000.0)));
            assert!(matches!(queries.get("perpetual"), Some(DriftValue::Null)));
            assert_eq!(
                fields.get("managed_gate_ready"),
                Some(&DriftValue::Bool(true))
            );
        }
    }
}

#[cfg(test)]
mod callback_readback_tests {
    use super::*;
    use apexes_core::{Instrument, MarkPriceUpdate, MarketType, Tick, Venue};
    use chrono::{DateTime, TimeDelta};
    use rust_decimal_macros::dec;

    #[test]
    fn drift_readback_downgrades_copied_rule_provenance_and_refuses_wrong_product() {
        let now = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        let instrument = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap();
        let scope = [instrument.clone()];
        let rule = SymbolRules {
            quantity_step: dec!(0.001),
            min_quantity: dec!(0.001),
            max_quantity: dec!(100),
            price_tick: dec!(0.01),
            min_notional: dec!(5),
        };
        let evidence = crate::HistoricalRuleContext {
            archive: Some(crate::HistoricalRuleArchiveContext {
                historical_rule_sha256: "a".repeat(64),
                declaration_sha256: "b".repeat(64),
                response_sha256: "c".repeat(64),
                declared_capture_at: now,
            }),
            instrument_scope: Some(scope.to_vec()),
            selected_rules: std::collections::BTreeMap::from([(
                instrument.symbol.clone(),
                rule.clone(),
            )]),
            max_reference_age_ms: 1000,
            source_id: "fixture selected".into(),
            expected_sha256: "a".repeat(64),
            published_at: now,
            effective_from: now,
            effective_until_exclusive: now + TimeDelta::seconds(1),
        };
        let tick = |timestamp| {
            MarketEvent::Tick(Tick {
                symbol: instrument.symbol.clone(),
                venue: instrument.venue,
                bid_price: dec!(99),
                bid_size: Decimal::ONE,
                ask_price: dec!(100),
                ask_size: Decimal::ONE,
                timestamp,
            })
        };
        let event = tick(now);
        let empty = HashMap::new();
        let market = InstrumentContext::for_event(&event, &scope, &empty)
            .unwrap()
            .with_simulated_ioc_rules(&rule)
            .with_historical_ioc_evidence(&evidence, now);
        let mut context = StrategyContext {
            positions: &HashMap::new(),
            balances: &HashMap::new(),
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now,
            market: Some(market),
            book: crate::BookObservation::from_live_tick(&event, now),
            depth_book: None,
            costs: crate::CostObservation::from_frozen_rates(&instrument, dec!(10), dec!(10)),
            capital: None,
            health: None,
        };
        let project = |event: &MarketEvent, context: &StrategyContext<'_>| {
            let mut output = DriftValue::Object(HashMap::new());
            attach(&mut output, event, context);
            let DriftValue::Object(fields) = output else {
                panic!("context object")
            };
            fields
        };
        let fields = project(&event, &context);
        let Some(DriftValue::Object(market_fields)) = fields.get("market") else {
            panic!("market")
        };
        assert!(
            matches!(market_fields.get("rules_source"), Some(DriftValue::String(s)) if s.as_str() == "selected_historical_simulated_ioc")
        );
        let Some(DriftValue::Object(historical)) = market_fields.get("historical_rules") else {
            panic!("historical rules");
        };
        let Some(DriftValue::Object(archive)) = historical.get("archive") else {
            panic!("selected historical archive");
        };
        assert!(
            matches!(archive.get("historical_rule_sha256"), Some(DriftValue::String(s)) if s.as_str() == "a".repeat(64))
        );
        assert!(
            matches!(archive.get("declaration_sha256"), Some(DriftValue::String(s)) if s.as_str() == "b".repeat(64))
        );
        assert!(
            matches!(archive.get("response_sha256"), Some(DriftValue::String(s)) if s.as_str() == "c".repeat(64))
        );
        assert!(matches!(
            archive.get("selected_modeled_rules_match"),
            Some(DriftValue::Bool(true))
        ));
        for flag in [
            "source_authenticity_verified",
            "publication_time_authenticated",
            "effective_interval_continuity_verified",
            "trading_authorization",
        ] {
            assert!(matches!(archive.get(flag), Some(DriftValue::Bool(false))));
        }
        assert!(matches!(fields.get("costs"), Some(DriftValue::Object(_))));
        for (changed, decision) in [
            (event.clone(), evidence.effective_until_exclusive),
            (
                tick(now + TimeDelta::nanoseconds(1)),
                now + TimeDelta::nanoseconds(1),
            ),
            (event.clone(), now - TimeDelta::nanoseconds(1)),
        ] {
            context.now = decision;
            let fields = project(&changed, &context);
            let Some(DriftValue::Object(market_fields)) = fields.get("market") else {
                panic!("market")
            };
            assert!(
                matches!(market_fields.get("rules_source"), Some(DriftValue::String(s)) if s.as_str() == "simulated_bounded_spot_ioc")
            );
            assert!(matches!(
                market_fields.get("historical_rules"),
                Some(DriftValue::Null)
            ));
            assert!(matches!(
                market_fields.get("rules"),
                Some(DriftValue::Object(_))
            ));
        }
        context.now = now;
        let mark = MarketEvent::MarkPrice(MarkPriceUpdate {
            symbol: instrument.symbol.clone(),
            venue: instrument.venue,
            timestamp: now,
            mark_price: dec!(100),
            funding: None,
        });
        let fields = project(&mark, &context);
        for name in [
            "market",
            "book",
            "depth_book",
            "costs",
            "spot_capital",
            "spot_wallet",
            "margin",
            "margin_capital",
            "next_funding",
            "modeled_crossing",
            "modeled_depth_cost",
            "live_depth_cost",
            "usdm_cost_scenario",
            "usdm_working_exposure",
        ] {
            assert!(matches!(fields.get(name), Some(DriftValue::Null)), "{name}");
        }
        assert!(matches!(
            configured_market_value(&mark, &scope),
            DriftValue::Null
        ));
    }
}
