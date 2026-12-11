//! Narrow, exact USD-M demo order-rule admission. The account client reads
//! these rules from the fixed demo host. This is not a Spot SymbolRules
//! conversion: Futures has separate market lots, anchored grids and a
//! mark-relative price filter. Never round an order or infer an absent rule.

use std::collections::HashSet;

use apexes_core::{AssetClass, Instrument, MarkPriceUpdate, MarketType, OrderType, Side, Venue};
use apexes_strategy::{OrderIntent, OrderRouting};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DemoRuleError {
    #[error("invalid or unsupported demo symbol metadata")]
    Metadata,
    #[error("demo contract not trading or restricted")]
    Restricted,
    #[error("intent outside admitted demo contract scope")]
    Scope,
    #[error("intent quantity violates demo lot grid")]
    Quantity,
    #[error("intent price violates demo price grid or mark-relative filter")]
    Price,
    #[error("fresh demo mark observation required")]
    Mark,
    #[error("intent notional below demo minimum")]
    MinimumNotional,
    #[error("intent notional exceeds local or exchange admission cap")]
    MaximumNotional,
    #[error("demo rule arithmetic overflow")]
    Arithmetic,
}

fn exact(s: &str) -> Result<Decimal, DemoRuleError> {
    if s.is_empty() || s.len() > 32 || !s.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        return Err(DemoRuleError::Metadata);
    }
    Decimal::from_str_exact(s).map_err(|_| DemoRuleError::Metadata)
}

fn positive(s: &str) -> Result<Decimal, DemoRuleError> {
    let v = exact(s)?;
    if v <= Decimal::ZERO {
        return Err(DemoRuleError::Metadata);
    }
    Ok(v)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Grid {
    min: Decimal,
    max: Decimal,
    step: Decimal,
}

impl Grid {
    fn new(min: &str, max: &str, step: &str) -> Result<Self, DemoRuleError> {
        // Disabled filters are not needed by the initial supported scope.
        // Refuse them rather than silently inventing usable trading rules.
        let (min, max, step) = (positive(min)?, positive(max)?, positive(step)?);
        if max < min || step > max {
            return Err(DemoRuleError::Metadata);
        }
        Ok(Self { min, max, step })
    }

    fn allows(&self, value: Decimal) -> bool {
        value >= self.min
            && value <= self.max
            && value
                .checked_sub(self.min)
                .and_then(|n| n.checked_rem(self.step))
                == Some(Decimal::ZERO)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DemoSymbolRules {
    symbol: String,
    base: String,
    price: Grid,
    limit_lot: Grid,
    market_lot: Grid,
    min_notional: Decimal,
    up: Decimal,
    down: Decimal,
    market_take_bound: Decimal,
    max_open_orders: u32,
}

/// Selected public prices for a diagnostic market quantity calculation.
/// Callers must independently validate provenance and freshness.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DemoMarketPrices {
    pub reference_close: Decimal,
    pub mark: Decimal,
    pub trade: Decimal,
    pub bid: Decimal,
    pub ask: Decimal,
}

/// Conservative arithmetic only, not an executable order or fill estimate
/// backed by liquidity. The actual owner must still pass native admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct DemoMarketSizing {
    pub quantity: Decimal,
    pub reference_notional: Decimal,
    pub mark_notional: Decimal,
    pub minimum_observed_notional: Decimal,
    pub conservative_notional: Decimal,
}

#[derive(Deserialize)]
pub(crate) struct ExchangeInfo {
    symbols: Vec<Symbol>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Symbol {
    symbol: String,
    pair: String,
    contract_type: String,
    status: String,
    base_asset: String,
    quote_asset: String,
    margin_asset: String,
    order_types: Vec<String>,
    time_in_force: Vec<String>,
    market_take_bound: String,
    filters: Vec<Filter>,
}

#[derive(Deserialize)]
#[serde(tag = "filterType")]
enum Filter {
    #[serde(rename = "PRICE_FILTER")]
    Price {
        #[serde(rename = "minPrice")]
        min: String,
        #[serde(rename = "maxPrice")]
        max: String,
        #[serde(rename = "tickSize")]
        step: String,
    },
    #[serde(rename = "LOT_SIZE")]
    Lot {
        #[serde(rename = "minQty")]
        min: String,
        #[serde(rename = "maxQty")]
        max: String,
        #[serde(rename = "stepSize")]
        step: String,
    },
    #[serde(rename = "MARKET_LOT_SIZE")]
    MarketLot {
        #[serde(rename = "minQty")]
        min: String,
        #[serde(rename = "maxQty")]
        max: String,
        #[serde(rename = "stepSize")]
        step: String,
    },
    #[serde(rename = "MIN_NOTIONAL")]
    Notional { notional: String },
    #[serde(rename = "PERCENT_PRICE")]
    Percent {
        #[serde(rename = "multiplierUp")]
        up: String,
        #[serde(rename = "multiplierDown")]
        down: String,
    },
    #[serde(rename = "MAX_NUM_ORDERS")]
    MaxOrders { limit: u32 },
    #[serde(rename = "MAX_NUM_ALGO_ORDERS")]
    MaxAlgo { limit: u32 },
    #[serde(rename = "POSITION_RISK_CONTROL")]
    Risk {
        #[serde(rename = "positionControlSide")]
        side: String,
    },
    #[serde(other)]
    Unknown,
}

impl Filter {
    fn kind(&self) -> &'static str {
        match self {
            Self::Price { .. } => "price",
            Self::Lot { .. } => "lot",
            Self::MarketLot { .. } => "market_lot",
            Self::Notional { .. } => "notional",
            Self::Percent { .. } => "percent",
            Self::MaxOrders { .. } => "orders",
            Self::MaxAlgo { .. } => "algo",
            Self::Risk { .. } => "risk",
            Self::Unknown => "unknown",
        }
    }
}

fn unique_contains(values: &[String], expected: &str) -> bool {
    let distinct: HashSet<_> = values.iter().collect();
    distinct.len() == values.len() && values.iter().any(|v| v == expected)
}

impl DemoSymbolRules {
    pub(crate) fn select(info: ExchangeInfo, symbol: &str) -> Result<Self, DemoRuleError> {
        let mut rows = info.symbols.into_iter().filter(|row| row.symbol == symbol);
        let row = rows.next().ok_or(DemoRuleError::Metadata)?;
        if rows.next().is_some()
            || row.pair != symbol
            || row.contract_type != "PERPETUAL"
            || row.quote_asset != "USDT"
            || row.margin_asset != "USDT"
            || symbol.strip_suffix("USDT") != Some(row.base_asset.as_str())
            || row.base_asset.is_empty()
            || !unique_contains(&row.order_types, "MARKET")
            || !unique_contains(&row.order_types, "LIMIT")
            || !unique_contains(&row.time_in_force, "GTC")
        {
            return Err(DemoRuleError::Metadata);
        }
        if row.status != "TRADING" {
            return Err(DemoRuleError::Restricted);
        }
        let market_take_bound = positive(&row.market_take_bound)?;
        if market_take_bound > Decimal::ONE {
            return Err(DemoRuleError::Metadata);
        }
        let (
            mut price,
            mut limit_lot,
            mut market_lot,
            mut min_notional,
            mut percent,
            mut max_orders,
        ) = (None, None, None, None, None, None);
        let mut seen = HashSet::new();
        for filter in row.filters {
            if !seen.insert(filter.kind()) {
                return Err(DemoRuleError::Metadata);
            }
            match filter {
                Filter::Price { min, max, step } => price = Some(Grid::new(&min, &max, &step)?),
                Filter::Lot { min, max, step } => limit_lot = Some(Grid::new(&min, &max, &step)?),
                Filter::MarketLot { min, max, step } => {
                    market_lot = Some(Grid::new(&min, &max, &step)?)
                }
                Filter::Notional { notional } => min_notional = Some(positive(&notional)?),
                Filter::Percent { up, down } => {
                    let (up, down) = (positive(&up)?, positive(&down)?);
                    if up < Decimal::ONE || down > Decimal::ONE {
                        return Err(DemoRuleError::Metadata);
                    }
                    percent = Some((up, down));
                }
                Filter::MaxOrders { limit } if limit > 0 => max_orders = Some(limit),
                Filter::MaxAlgo { limit } if limit > 0 => (),
                Filter::Risk { side } => {
                    if side != "NONE" {
                        return Err(DemoRuleError::Restricted);
                    }
                }
                _ => return Err(DemoRuleError::Metadata),
            }
        }
        let (up, down) = percent.ok_or(DemoRuleError::Metadata)?;
        Ok(Self {
            symbol: row.symbol,
            base: row.base_asset,
            price: price.ok_or(DemoRuleError::Metadata)?,
            limit_lot: limit_lot.ok_or(DemoRuleError::Metadata)?,
            market_lot: market_lot.ok_or(DemoRuleError::Metadata)?,
            min_notional: min_notional.ok_or(DemoRuleError::Metadata)?,
            up,
            down,
            market_take_bound,
            max_open_orders: max_orders.ok_or(DemoRuleError::Metadata)?,
        })
    }

    /// Verified identity and actual tick/limit-lot values. The engine must
    /// still use the separate market lot and anchored grids for admission.
    pub fn instrument(&self) -> Result<Instrument, DemoRuleError> {
        Instrument::new(
            &self.symbol,
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Perpetual,
            Some(self.base.clone()),
            Some("USDT".into()),
            self.price.step,
            self.limit_lot.step,
            Decimal::ONE,
        )
        .map_err(|_| DemoRuleError::Metadata)
    }

    pub fn market_quantity_step(&self) -> Decimal {
        self.market_lot.step
    }
    pub fn minimum_notional(&self) -> Decimal {
        self.min_notional
    }
    pub fn max_open_orders(&self) -> u32 {
        self.max_open_orders
    }

    /// Floor the target using the actual market lot step (not the limit
    /// lot). The resulting quantity must also satisfy the anchored grid.
    /// Refuse an incompatible grid, minimum, maximum, or cap; never round
    /// upward, clamp, or silently resize a V7 candidate.
    pub fn preview_market_target(
        &self,
        prices: DemoMarketPrices,
        target: Decimal,
        cap: Decimal,
    ) -> Result<DemoMarketSizing, DemoRuleError> {
        let DemoMarketPrices {
            reference_close,
            mark,
            trade,
            bid,
            ask,
        } = prices;
        if [reference_close, mark, trade, bid, ask]
            .into_iter()
            .any(|v| v <= Decimal::ZERO)
            || bid >= ask
        {
            return Err(DemoRuleError::Price);
        }
        if target <= Decimal::ZERO || cap <= Decimal::ZERO {
            return Err(DemoRuleError::MaximumNotional);
        }
        let multiply = |a: Decimal, b: Decimal| a.checked_mul(b).ok_or(DemoRuleError::Arithmetic);
        // Division may round at Decimal precision. Check the final product
        // as well as the quantity grid before returning a result.
        let quantity = target
            .checked_div(reference_close)
            .and_then(|v| v.checked_div(self.market_lot.step))
            .and_then(|v| v.floor().checked_mul(self.market_lot.step))
            .ok_or(DemoRuleError::Arithmetic)?;
        if !self.market_lot.allows(quantity) {
            return Err(DemoRuleError::Quantity);
        }
        let reference_notional = multiply(reference_close, quantity)?;
        if reference_notional > target {
            return Err(DemoRuleError::Arithmetic);
        }
        let mark_notional = multiply(mark, quantity)?;
        let minimum_observed_notional = multiply(mark.min(trade).min(bid).min(ask), quantity)?;
        if minimum_observed_notional < self.min_notional {
            return Err(DemoRuleError::MinimumNotional);
        }
        let upper = Decimal::ONE
            .checked_add(self.market_take_bound)
            .ok_or(DemoRuleError::Arithmetic)?;
        // This is at least as conservative as the existing native
        // mark-only market-order upper estimate.
        let conservative_notional = multiply(
            multiply(mark.max(trade).max(bid).max(ask), upper)?,
            quantity,
        )?;
        if conservative_notional > cap {
            return Err(DemoRuleError::MaximumNotional);
        }
        Ok(DemoMarketSizing {
            quantity,
            reference_notional,
            mark_notional,
            minimum_observed_notional,
            conservative_notional,
        })
    }

    /// Verify one explicit opening order's exact grid and local notional
    /// bound against a fresh mark from the *qualified demo feed*. The
    /// estimate is not a guaranteed executed price or aggregate exposure
    /// limit. The caller still needs exclusive ownership and current
    /// position/account/risk admission. Never modifies an order.
    pub(crate) fn check_opening(
        &self,
        intent: &OrderIntent,
        mark: &MarkPriceUpdate,
        now: DateTime<Utc>,
        cap: Decimal,
    ) -> Result<Decimal, DemoRuleError> {
        if intent.reduce_only {
            return Err(DemoRuleError::Scope);
        }
        self.check_direct(intent, mark, now, cap)
    }

    /// Exact shared wire rules for direct orders. The caller must
    /// separately enforce signed ownership for a reducing intent.
    pub(crate) fn check_direct(
        &self,
        intent: &OrderIntent,
        mark: &MarkPriceUpdate,
        now: DateTime<Utc>,
        cap: Decimal,
    ) -> Result<Decimal, DemoRuleError> {
        if intent.symbol != self.symbol
            || intent.venue != Venue::Binance
            || intent.asset_class != AssetClass::Perpetual
            || intent.execution_algo.is_some()
            || intent.routing != OrderRouting::Fixed
            || intent.stop_price.is_some()
        {
            return Err(DemoRuleError::Scope);
        }
        let age = now.signed_duration_since(mark.timestamp).num_milliseconds();
        if mark.symbol != self.symbol
            || mark.venue != Venue::Binance
            || mark.mark_price <= Decimal::ZERO
            || !(-2_000..=5_000).contains(&age)
        {
            return Err(DemoRuleError::Mark);
        }
        let multiply = |a: Decimal, b: Decimal| a.checked_mul(b).ok_or(DemoRuleError::Arithmetic);
        let (reference, conservative) = match (intent.order_type, intent.price) {
            (OrderType::Market, None) => {
                if !self.market_lot.allows(intent.quantity) {
                    return Err(DemoRuleError::Quantity);
                }
                let upper = Decimal::ONE
                    .checked_add(self.market_take_bound)
                    .ok_or(DemoRuleError::Arithmetic)?;
                (mark.mark_price, multiply(mark.mark_price, upper)?)
            }
            (OrderType::Limit, Some(price)) => {
                if !self.limit_lot.allows(intent.quantity) {
                    return Err(DemoRuleError::Quantity);
                }
                if !self.price.allows(price) {
                    return Err(DemoRuleError::Price);
                }
                let valid = match intent.side {
                    Side::Buy => price <= multiply(mark.mark_price, self.up)?,
                    Side::Sell => price >= multiply(mark.mark_price, self.down)?,
                };
                if !valid {
                    return Err(DemoRuleError::Price);
                }
                // A sell may receive price improvement; limit notional
                // is not a bound on execution proceeds.
                (price, price.max(mark.mark_price))
            }
            _ => return Err(DemoRuleError::Scope),
        };
        let notional = multiply(reference, intent.quantity)?;
        if notional < self.min_notional {
            return Err(DemoRuleError::MinimumNotional);
        }
        let estimated_upper = multiply(conservative, intent.quantity)?;
        if cap <= Decimal::ZERO || estimated_upper > cap {
            return Err(DemoRuleError::MaximumNotional);
        }
        Ok(estimated_upper)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::MarginMode;
    use rust_decimal_macros::dec;
    use serde_json::{Value, json};

    fn exchange() -> Value {
        json!({"symbols":[{
            "symbol":"BTCUSDT","pair":"BTCUSDT","contractType":"PERPETUAL","status":"TRADING",
            "baseAsset":"BTC","quoteAsset":"USDT","marginAsset":"USDT",
            "orderTypes":["LIMIT","MARKET","STOP"],"timeInForce":["GTC","IOC"],"marketTakeBound":"0.30",
            "filters":[
                {"filterType":"PRICE_FILTER","minPrice":"0.1","maxPrice":"1000000","tickSize":"0.1"},
                {"filterType":"LOT_SIZE","minQty":"0.003","maxQty":"100","stepSize":"0.002"},
                {"filterType":"MARKET_LOT_SIZE","minQty":"0.005","maxQty":"10","stepSize":"0.005"},
                {"filterType":"MIN_NOTIONAL","notional":"5"},
                {"filterType":"PERCENT_PRICE","multiplierUp":"1.10","multiplierDown":"0.90"},
                {"filterType":"MAX_NUM_ORDERS","limit":100},
                {"filterType":"POSITION_RISK_CONTROL","positionControlSide":"NONE"}
            ]
        }]})
    }

    fn select(raw: Value) -> Result<DemoSymbolRules, DemoRuleError> {
        DemoSymbolRules::select(serde_json::from_value(raw).unwrap(), "BTCUSDT")
    }

    fn rules() -> DemoSymbolRules {
        select(exchange()).unwrap()
    }
    fn mark() -> MarkPriceUpdate {
        MarkPriceUpdate {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            mark_price: dec!(1000),
            timestamp: Utc::now(),
            funding: None,
        }
    }
    fn intent() -> OrderIntent {
        OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Perpetual,
            side: Side::Buy,
            order_type: OrderType::Limit,
            quantity: dec!(0.005),
            price: Some(dec!(1000)),
            stop_price: None,
            execution_algo: None,
            routing: OrderRouting::Fixed,
            leverage: Some(dec!(2)),
            margin_mode: Some(MarginMode::Isolated),
        }
    }

    fn v7_prices() -> DemoMarketPrices {
        DemoMarketPrices {
            reference_close: dec!(1000),
            mark: dec!(1000),
            trade: dec!(1000),
            bid: dec!(999),
            ask: dec!(1001),
        }
    }

    #[test]
    fn v7_target_uses_market_lot_and_conservative_price_envelope() {
        let r = rules();
        let prices = DemoMarketPrices {
            reference_close: dec!(1003),
            ..v7_prices()
        };
        let sized = r
            .preview_market_target(prices, dec!(65), dec!(120))
            .unwrap();
        assert_eq!(sized.quantity, dec!(0.060));
        assert_eq!(sized.reference_notional, dec!(60.180));
        assert_eq!(sized.mark_notional, dec!(60));
        assert_eq!(sized.minimum_observed_notional, dec!(59.94));
        assert_eq!(sized.conservative_notional, dec!(78.078));
        assert!(sized.reference_notional <= dec!(65));
        assert!(r.market_lot.allows(sized.quantity));
        assert!(!r.limit_lot.allows(sized.quantity));
    }

    #[test]
    fn v7_never_rounds_up_or_clamps_to_a_grid_or_cap() {
        let r = rules();
        let mut prices = v7_prices();
        assert_eq!(
            r.preview_market_target(prices, dec!(4), dec!(120)),
            Err(DemoRuleError::Quantity)
        );
        assert_eq!(
            r.preview_market_target(prices, dec!(65), dec!(84)),
            Err(DemoRuleError::MaximumNotional)
        );
        prices.bid = dec!(1);
        assert_eq!(
            r.preview_market_target(prices, dec!(65), dec!(120)),
            Err(DemoRuleError::MinimumNotional)
        );
        let mut raw = exchange();
        raw["symbols"][0]["filters"][2]["minQty"] = json!("0.006");
        let anchored = select(raw).unwrap();
        assert_eq!(
            anchored.preview_market_target(v7_prices(), dec!(65), dec!(120)),
            Err(DemoRuleError::Quantity)
        );
        let mut raw = exchange();
        raw["symbols"][0]["filters"][2]["maxQty"] = json!("0.060");
        let bounded = select(raw).unwrap();
        assert_eq!(
            bounded.preview_market_target(v7_prices(), dec!(65), dec!(120)),
            Err(DemoRuleError::Quantity)
        );
    }

    #[test]
    fn v7_btc_fixture_matches_demo_minimum_and_step_without_upward_rounding() {
        // A synthetic regression fixture with the observed BTCUSDT Demo
        // filter shape. This is not a current exchangeInfo receipt.
        let mut raw = exchange();
        raw["symbols"][0]["filters"][2]["minQty"] = json!("0.0001");
        raw["symbols"][0]["filters"][2]["stepSize"] = json!("0.0001");
        raw["symbols"][0]["filters"][2]["maxQty"] = json!("120");
        raw["symbols"][0]["filters"][3]["notional"] = json!("50");
        let r = select(raw).unwrap();
        let prices = DemoMarketPrices {
            reference_close: dec!(46482.8),
            mark: dec!(46490.29601449),
            trade: dec!(46486.40),
            bid: dec!(46483.20),
            ask: dec!(46486.40),
        };
        let result = r
            .preview_market_target(prices, dec!(65), dec!(120))
            .unwrap();
        assert_eq!(result.quantity, dec!(0.0013));
        assert_eq!(result.reference_notional, dec!(60.42764));
        assert!(result.minimum_observed_notional >= dec!(50));
        assert!(result.conservative_notional <= dec!(120));
        let overpriced = DemoMarketPrices {
            reference_close: dec!(100000),
            ..prices
        };
        assert_eq!(
            r.preview_market_target(overpriced, dec!(65), dec!(120)),
            Err(DemoRuleError::MinimumNotional)
        );
    }

    #[test]
    fn v7_price_and_arithmetic_fail_closed() {
        let r = rules();
        for prices in [
            DemoMarketPrices {
                reference_close: Decimal::ZERO,
                ..v7_prices()
            },
            DemoMarketPrices {
                mark: dec!(-1),
                ..v7_prices()
            },
            DemoMarketPrices {
                trade: Decimal::ZERO,
                ..v7_prices()
            },
            DemoMarketPrices {
                bid: dec!(1001),
                ..v7_prices()
            },
            DemoMarketPrices {
                ask: dec!(998),
                ..v7_prices()
            },
        ] {
            assert_eq!(
                r.preview_market_target(prices, dec!(65), dec!(120)),
                Err(DemoRuleError::Price)
            );
        }
        assert_eq!(
            r.preview_market_target(v7_prices(), Decimal::ZERO, dec!(120)),
            Err(DemoRuleError::MaximumNotional)
        );
        assert_eq!(
            r.preview_market_target(v7_prices(), dec!(65), Decimal::ZERO),
            Err(DemoRuleError::MaximumNotional)
        );
        let huge = DemoMarketPrices {
            ask: Decimal::MAX,
            ..v7_prices()
        };
        assert_eq!(
            r.preview_market_target(huge, dec!(65), dec!(120)),
            Err(DemoRuleError::Arithmetic)
        );
    }

    #[test]
    fn v7_sizing_does_not_cross_the_target_at_decimal_rounding_boundary() {
        let r = rules();
        let p = DemoMarketPrices {
            reference_close: dec!(1000.000000000000000001),
            ..v7_prices()
        };
        let s = r.preview_market_target(p, dec!(65), dec!(120)).unwrap();
        assert_eq!(s.quantity, dec!(0.060));
        assert!(s.reference_notional <= dec!(65));
        let p = DemoMarketPrices {
            reference_close: dec!(999.999999999999999999),
            ..v7_prices()
        };
        let s = r.preview_market_target(p, dec!(65), dec!(120)).unwrap();
        assert_eq!(s.quantity, dec!(0.065));
        assert!(s.reference_notional <= dec!(65));
    }

    #[test]
    fn rules_supply_real_instrument_grid_and_distinct_market_lot() {
        let r = rules();
        let i = r.instrument().unwrap();
        assert_eq!(i.asset_class, AssetClass::Perpetual);
        assert_eq!(i.tick_size, dec!(0.1));
        assert_eq!(i.lot_size, dec!(0.002));
        assert_eq!(r.market_quantity_step(), dec!(0.005));
        assert_eq!(r.minimum_notional(), dec!(5));
        assert_eq!(r.max_open_orders(), 100);
    }

    #[test]
    fn selected_symbol_must_be_unique_and_tradable_usdt_perpetual() {
        for (field, value) in [
            ("status", "TRADING_HALT"),
            ("contractType", "CURRENT_QUARTER"),
            ("pair", "ETHUSDT"),
            ("marginAsset", "USDC"),
            ("quoteAsset", "USDC"),
            ("baseAsset", "ETH"),
        ] {
            let mut raw = exchange();
            raw["symbols"][0][field] = json!(value);
            assert!(select(raw).is_err(), "{field}");
        }
        let mut raw = exchange();
        let row = raw["symbols"][0].clone();
        raw["symbols"].as_array_mut().unwrap().push(row);
        assert!(select(raw).is_err());
    }

    #[test]
    fn required_filter_missing_duplicate_or_unknown_refused() {
        for index in 0..6 {
            let mut raw = exchange();
            raw["symbols"][0]["filters"]
                .as_array_mut()
                .unwrap()
                .remove(index);
            assert!(select(raw).is_err(), "{index}");
        }
        let mut raw = exchange();
        let duplicate = raw["symbols"][0]["filters"][0].clone();
        raw["symbols"][0]["filters"]
            .as_array_mut()
            .unwrap()
            .push(duplicate);
        assert!(select(raw).is_err());
        let mut raw = exchange();
        raw["symbols"][0]["filters"]
            .as_array_mut()
            .unwrap()
            .push(json!({"filterType":"NEW_UNKNOWN_FILTER"}));
        assert!(select(raw).is_err());
    }

    #[test]
    fn restricted_symbol_rejects_opening_admission() {
        for side in ["LONG", "SHORT", "BOTH", "UNKNOWN"] {
            let mut raw = exchange();
            raw["symbols"][0]["filters"][6]["positionControlSide"] = json!(side);
            assert_eq!(select(raw), Err(DemoRuleError::Restricted));
        }
    }

    #[test]
    fn invalid_grid_percent_and_market_bound_refused() {
        for (i, field, v) in [
            (0, "tickSize", "0"),
            (1, "stepSize", "1e-3"),
            (1, "maxQty", "0.001"),
            (4, "multiplierUp", "0.99"),
            (4, "multiplierDown", "1.01"),
        ] {
            let mut raw = exchange();
            raw["symbols"][0]["filters"][i][field] = json!(v);
            assert!(select(raw).is_err());
        }
        let mut raw = exchange();
        raw["symbols"][0]["marketTakeBound"] = json!("1.1");
        assert!(select(raw).is_err());
    }

    #[test]
    fn anchored_lot_grid_is_not_zero_origin_grid() {
        let r = rules();
        let m = mark();
        let mut i = intent();
        assert_eq!(r.check_opening(&i, &m, m.timestamp, dec!(100)), Ok(dec!(5)));
        i.quantity = dec!(0.006);
        assert_eq!(
            r.check_opening(&i, &m, m.timestamp, dec!(100)),
            Err(DemoRuleError::Quantity)
        );
        i.quantity = dec!(0.003);
        assert_eq!(
            r.check_opening(&i, &m, m.timestamp, dec!(100)),
            Err(DemoRuleError::MinimumNotional)
        );
    }

    #[test]
    fn market_uses_distinct_grid_mark_minimum_and_conservative_estimate() {
        let r = rules();
        let m = mark();
        let mut i = intent();
        i.order_type = OrderType::Market;
        i.price = None;
        assert_eq!(
            r.check_opening(&i, &m, m.timestamp, dec!(10)),
            Ok(dec!(6.5))
        );
        assert_eq!(
            r.check_opening(&i, &m, m.timestamp, dec!(6)),
            Err(DemoRuleError::MaximumNotional)
        );
        i.quantity = dec!(0.007);
        assert_eq!(
            r.check_opening(&i, &m, m.timestamp, dec!(100)),
            Err(DemoRuleError::Quantity)
        );
    }

    #[test]
    fn percent_price_is_directional_and_limit_grid_is_exact() {
        let r = rules();
        let m = mark();
        let mut i = intent();
        i.price = Some(dec!(1100.1));
        assert_eq!(
            r.check_opening(&i, &m, m.timestamp, dec!(100)),
            Err(DemoRuleError::Price)
        );
        i.side = Side::Sell;
        i.price = Some(dec!(899.9));
        assert_eq!(
            r.check_opening(&i, &m, m.timestamp, dec!(100)),
            Err(DemoRuleError::Price)
        );
        i.price = Some(dec!(1000.05));
        assert_eq!(
            r.check_opening(&i, &m, m.timestamp, dec!(100)),
            Err(DemoRuleError::Price)
        );
    }

    #[test]
    fn stale_foreign_or_future_mark_refused() {
        let r = rules();
        let mut m = mark();
        let i = intent();
        let now = m.timestamp;
        assert_eq!(
            r.check_opening(
                &i,
                &m,
                now + chrono::Duration::milliseconds(5001),
                dec!(100)
            ),
            Err(DemoRuleError::Mark)
        );
        assert_eq!(
            r.check_opening(
                &i,
                &m,
                now - chrono::Duration::milliseconds(2001),
                dec!(100)
            ),
            Err(DemoRuleError::Mark)
        );
        m.symbol = "ETHUSDT".into();
        assert_eq!(
            r.check_opening(&i, &m, now, dec!(100)),
            Err(DemoRuleError::Mark)
        );
    }

    #[test]
    fn unsupported_intent_identity_and_trigger_refused() {
        let r = rules();
        let m = mark();
        let mut i = intent();
        i.asset_class = AssetClass::Spot;
        assert_eq!(
            r.check_opening(&i, &m, m.timestamp, dec!(100)),
            Err(DemoRuleError::Scope)
        );
        i.asset_class = AssetClass::Perpetual;
        i.stop_price = Some(dec!(900));
        assert_eq!(
            r.check_opening(&i, &m, m.timestamp, dec!(100)),
            Err(DemoRuleError::Scope)
        );
    }

    #[test]
    fn startup_inventory_requires_matching_margin_terms_and_local_cap() {
        let inventory = crate::futures_demo_account::DemoFlatInventory {
            symbol: "BTCUSDT".into(),
            leverage: 2,
            margin_mode: MarginMode::Isolated,
            wallet_usdt: dec!(100),
            available_usdt: dec!(100),
            exchange_max_notional: dec!(6),
            credential_fingerprint: "fixture".into(),
            symbol_rules: rules(),
        };
        let m = mark();
        let mut i = intent();
        assert_eq!(
            inventory.validate_opening_intent(&i, &m, m.timestamp, dec!(10)),
            Ok(dec!(5))
        );
        i.leverage = Some(dec!(3));
        assert_eq!(
            inventory.validate_opening_intent(&i, &m, m.timestamp, dec!(10)),
            Err(DemoRuleError::Scope)
        );
        i.leverage = Some(dec!(2));
        i.margin_mode = Some(MarginMode::Cross);
        assert_eq!(
            inventory.validate_opening_intent(&i, &m, m.timestamp, dec!(10)),
            Err(DemoRuleError::Scope)
        );
        i.margin_mode = Some(MarginMode::Isolated);
        i.order_type = OrderType::Market;
        i.price = None;
        assert_eq!(
            inventory.validate_opening_intent(&i, &m, m.timestamp, dec!(10)),
            Err(DemoRuleError::MaximumNotional)
        );
        assert_eq!(
            inventory.validate_opening_intent(&i, &m, m.timestamp, dec!(1001)),
            Err(DemoRuleError::MaximumNotional)
        );
    }

    #[test]
    fn rule_changes_are_detectable_in_repeated_inventory() {
        let mut raw = exchange();
        raw["symbols"][0]["filters"][1]["stepSize"] = json!("0.003");
        assert_ne!(select(raw).unwrap(), rules());
        let mut raw = exchange();
        raw["symbols"][0]["filters"][4]["multiplierUp"] = json!("1.12");
        assert_ne!(select(raw).unwrap(), rules());
    }

    #[test]
    fn invalid_duplicate_wire_filter_fields_refused() {
        let raw = r#"{"symbols":[{"symbol":"BTCUSDT","symbol":"ETHUSDT"}]}"#;
        assert!(serde_json::from_str::<ExchangeInfo>(raw).is_err());
        assert!(
            serde_json::from_str::<Filter>(
                r#"{"filterType":"LOT_SIZE","minQty":"1","minQty":"2","maxQty":"3","stepSize":"1"}"#
            )
            .is_err()
        );
    }
}
