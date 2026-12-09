//! F04.03 — Read-only local ledger margin context for a unique event instrument.
//! Not an exchange balance, available capital calculation or admission decision.
use crate::{InstrumentContext, Position, StrategyContext, depth_arithmetic as exact};
use apexes_core::{AssetClass, Instrument, MarginMode, MarketEvent};
use rust_decimal::Decimal;

/// Coverage of local maintenance inputs, not verification of account equity,
/// mark freshness, exchange rules, or economic validity of the ratio.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MarginInputCoverage {
    pub scoped_positions: usize,
    pub maintenance_requirements_known: usize,
    pub positive_marks_present: usize,
}

impl MarginInputCoverage {
    pub fn maintenance_complete(self) -> bool {
        self.scoped_positions > 0 && self.maintenance_requirements_known == self.scoped_positions
    }

    pub fn marks_complete(self) -> bool {
        self.scoped_positions > 0 && self.positive_marks_present == self.scoped_positions
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MarginObservation {
    pub mode: MarginMode,
    pub leverage: Decimal,
    pub allocated_margin: Decimal,
    pub margin_ratio: Option<Decimal>,
    pub liquidation_price: Option<Decimal>,
    pub input_coverage: Option<MarginInputCoverage>,
}

/// Identifies the producer of a local margin projection, never exchange
/// ownership, reconciliation, collateral availability or order admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarginLedgerSource {
    /// The unified event loop's local accounting ledger, which may be
    /// simulated or execution-derived. Not a venue wallet.
    UnifiedLedgerProjection,
    /// The owned USD-M demo lifecycle's terminal-fill ledger model.
    OwnedDemoLedgerProjection,
    /// Explicit local rows from a caller without producer provenance.
    UnspecifiedLedgerProjection,
}

impl MarginLedgerSource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::UnifiedLedgerProjection => "unified_ledger_projection",
            Self::OwnedDemoLedgerProjection => "owned_demo_ledger_projection",
            Self::UnspecifiedLedgerProjection => "unspecified_ledger_projection",
        }
    }
}

/// Qualified *local projection* only. Zero here means an explicit local
/// zero allocation, not a verified flat exchange account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalMarginAllocation {
    pub source: MarginLedgerSource,
    pub ledger_balance: Option<Decimal>,
    pub total_allocated_margin: Decimal,
    pub cross_allocated_margin: Decimal,
    pub isolated_allocated_margin: Decimal,
    pub cross_positions: usize,
    pub isolated_positions: usize,
    pub scoped_positions: usize,
    pub other_quote_positions: usize,
    pub event_allocated_margin: Decimal,
    pub event_margin_mode: Option<MarginMode>,
    pub unallocated_quote: Option<Decimal>,
    pub allocation_shortfall: Option<Decimal>,
    pub input_coverage: Option<MarginInputCoverage>,
}

/// Local ledger margin-allocation view for a unique perpetual event
/// instrument. Not an exchange free-collateral query or admission decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarginCapitalObservation {
    pub quote_currency: String,
    /// None for an absent local projection. The legacy scalar allocation
    /// fields are compatibility placeholders in that case; use
    /// local_allocation() to distinguish unavailable from explicit zero.
    pub local_source: Option<MarginLedgerSource>,
    pub ledger_balance: Option<Decimal>,
    /// Sum of managed allocations in the selected quote currency only.
    pub total_allocated_margin: Decimal,
    /// Exact local allocations by margin mode, in the same quote currency.
    pub cross_allocated_margin: Decimal,
    pub isolated_allocated_margin: Decimal,
    pub cross_positions: usize,
    pub isolated_positions: usize,
    /// Number of active managed positions in the selected quote.
    pub scoped_positions: usize,
    /// Active managed positions denominated in other known quotes.
    pub other_quote_positions: usize,
    pub event_allocated_margin: Decimal,
    /// Absent for a flat event instrument; never inferred from other positions.
    pub event_margin_mode: Option<MarginMode>,
    /// Independently qualified venue-reported wallet evidence for this
    /// instrument at this callback. Not used in local allocation arithmetic.
    pub venue_wallet: Option<apexes_core::UsdmWalletObservation>,
    /// Separate exact-instrument venue position-risk response, not a
    /// complete account position inventory or atomic pair with the wallet.
    pub venue_position_risk: Option<apexes_core::UsdmPositionRiskObservation>,
    /// Recent owned-demo terminal account evidence, only when it matches
    /// the exact callback wallet and position. Never folded into a live
    /// wallet or used to derive a spendable amount.
    pub demo_account: Option<crate::DemoAccountObservation>,
    pub unallocated_quote: Option<Decimal>,
    pub allocation_shortfall: Option<Decimal>,
    pub input_coverage: Option<MarginInputCoverage>,
}

impl MarginCapitalObservation {
    /// Typed projection; no consumer needs to interpret zero placeholders
    /// when the local allocation source is absent.
    pub fn local_allocation(&self) -> Option<LocalMarginAllocation> {
        Some(LocalMarginAllocation {
            source: self.local_source?,
            ledger_balance: self.ledger_balance,
            total_allocated_margin: self.total_allocated_margin,
            cross_allocated_margin: self.cross_allocated_margin,
            isolated_allocated_margin: self.isolated_allocated_margin,
            cross_positions: self.cross_positions,
            isolated_positions: self.isolated_positions,
            scoped_positions: self.scoped_positions,
            other_quote_positions: self.other_quote_positions,
            event_allocated_margin: self.event_allocated_margin,
            event_margin_mode: self.event_margin_mode,
            unallocated_quote: self.unallocated_quote,
            allocation_shortfall: self.allocation_shortfall,
            input_coverage: self.input_coverage,
        })
    }
}

fn quote(instrument: &Instrument) -> Option<&str> {
    instrument.quote_currency.as_deref().filter(|currency| {
        !currency.is_empty()
            && currency.len() <= 32
            && currency
                .bytes()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
    })
}

/// No inference from a ticker suffix, leverage default or other position.
/// Flat zero-allocation rows do not consume capital. A live unmanaged
/// perpetual or malformed allocation makes the aggregate unavailable.
fn allocation_instrument<'a>(
    market: InstrumentContext<'a>,
    key: &str,
    position: &Position,
) -> Option<Option<&'a Instrument>> {
    if position.symbol != key || position.allocated_margin < Decimal::ZERO {
        return None;
    }
    if position.quantity.is_zero() {
        return position.allocated_margin.is_zero().then_some(None);
    }
    let instrument = market.ledger_instrument(key)?;
    if instrument.asset_class != AssetClass::Perpetual {
        return (position.leverage.is_none()
            && position.margin_mode.is_none()
            && position.allocated_margin.is_zero())
        .then_some(None);
    }
    if position
        .leverage
        .is_none_or(|leverage| leverage <= Decimal::ZERO)
        || position.margin_mode.is_none()
        || instrument.multiplier <= Decimal::ZERO
    {
        return None;
    }
    quote(instrument)?;
    Some(Some(instrument))
}

/// The legacy cross ratio is derived from the whole local ledger's equity
/// and all cross maintenance requirements. Do not project it as meaningful
/// when the currency basis of either side is mixed or unresolved.
fn cross_ratio_scope_is_consistent(
    ctx: &StrategyContext<'_>,
    market: InstrumentContext<'_>,
    currency: &str,
) -> bool {
    if ctx
        .balances
        .iter()
        .any(|(asset, balance)| asset != currency && !balance.is_zero())
    {
        return false;
    }
    ctx.positions.iter().all(
        |(key, position)| match allocation_instrument(market, key, position) {
            Some(Some(instrument)) if position.margin_mode == Some(MarginMode::Cross) => {
                quote(instrument) == Some(currency)
            }
            Some(_) => true,
            None => false,
        },
    )
}

impl StrategyContext<'_> {
    /// The symbol-keyed ledger is usable only for a unique perpetual event
    /// instrument. Missing margin data is unavailable, never zero.
    pub fn event_margin(&self, event: &MarketEvent) -> Option<MarginObservation> {
        let market = self.market.filter(|m| m.matches(event))?;
        let instrument = market.instrument();
        if instrument.asset_class != AssetClass::Perpetual {
            return None;
        }
        let position = self.positions.get(&instrument.symbol)?;
        let status = self.margin_status.get(&instrument.symbol)?;
        let currency = quote(instrument)?;
        allocation_instrument(market, &instrument.symbol, position)??;
        let mode = position.margin_mode?;
        let leverage = position.leverage?;
        if position.symbol != instrument.symbol
            || position.quantity.is_zero()
            || leverage <= Decimal::ZERO
            || position.allocated_margin < Decimal::ZERO
        {
            return None;
        }
        let ratio_scope_valid =
            mode == MarginMode::Isolated || cross_ratio_scope_is_consistent(self, market, currency);
        Some(MarginObservation {
            mode,
            leverage,
            allocated_margin: position.allocated_margin,
            input_coverage: if ratio_scope_valid {
                market.margin_input_coverage()
            } else {
                None
            },
            margin_ratio: if ratio_scope_valid {
                status.margin_ratio
            } else {
                None
            },
            liquidation_price: if mode == MarginMode::Isolated {
                status.liquidation_price
            } else {
                None
            },
        })
    }

    /// Margin-aware local ledger capital for a unique perpetual event
    /// instrument. Missing quote balance remains unavailable, never zero;
    /// Spot instruments and invalid/overflowing ledger values return `None`.
    pub fn margin_capital(&self, event: &MarketEvent) -> Option<MarginCapitalObservation> {
        let market = self.market.filter(|m| m.matches(event))?;
        let instrument = market.instrument();
        if instrument.asset_class != AssetClass::Perpetual {
            return None;
        }
        let quote_currency = quote(instrument)?;
        let mut cross = exact::NonnegativeSum::default();
        let mut isolated = exact::NonnegativeSum::default();
        let mut cross_positions = 0usize;
        let mut isolated_positions = 0usize;
        let mut event_allocated_margin = Decimal::ZERO;
        let mut event_margin_mode = None;
        let mut other_quote_positions = 0usize;
        for (key, position) in self.positions {
            let Some(scoped) = allocation_instrument(market, key, position)? else {
                continue;
            };
            if quote(scoped)? == quote_currency {
                let mode = position.margin_mode?;
                match mode {
                    MarginMode::Cross => {
                        cross.push(position.allocated_margin)?;
                        cross_positions += 1;
                    }
                    MarginMode::Isolated => {
                        isolated.push(position.allocated_margin)?;
                        isolated_positions += 1;
                    }
                }
                if key == &instrument.symbol {
                    event_allocated_margin = position.allocated_margin;
                    event_margin_mode = Some(mode);
                }
            } else {
                other_quote_positions += 1;
            }
        }
        let cross_allocated_margin = cross.finish()?;
        let isolated_allocated_margin = isolated.finish()?;
        let total_allocated_margin = exact::add(cross_allocated_margin, isolated_allocated_margin)?;
        let scoped_positions = cross_positions.checked_add(isolated_positions)?;
        let ledger_balance = match self.balances.get(quote_currency).copied() {
            Some(bal) if bal < Decimal::ZERO => return None,
            other => other,
        };
        let local_source = market.margin_ledger_source().or_else(|| {
            (ledger_balance.is_some() || !self.positions.is_empty())
                .then_some(MarginLedgerSource::UnspecifiedLedgerProjection)
        });
        let demo_account = if local_source == Some(MarginLedgerSource::OwnedDemoLedgerProjection)
            && self.open_orders.is_empty()
            && self.open_parent_orders.is_empty()
            && other_quote_positions == 0
            && self
                .positions
                .iter()
                .all(|(key, p)| key == &instrument.symbol && p.symbol == instrument.symbol)
            && self.balances.len() == 1
        {
            market
                .demo_account(self.now)
                .filter(|a| {
                    ledger_balance.is_some_and(|wallet| {
                        let quantity = self
                            .positions
                            .get(&instrument.symbol)
                            .map_or(Decimal::ZERO, |p| p.quantity);
                        a.matches_projection(wallet, quantity)
                    })
                })
                .cloned()
        } else {
            None
        };
        let (unallocated_quote, allocation_shortfall) = match ledger_balance {
            Some(bal) => {
                let (surplus, deficit) = exact::surplus_deficit(bal, total_allocated_margin)?;
                (Some(surplus), Some(deficit))
            }
            None => (None, None),
        };
        Some(MarginCapitalObservation {
            quote_currency: quote_currency.to_owned(),
            local_source,
            ledger_balance,
            total_allocated_margin,
            cross_allocated_margin,
            isolated_allocated_margin,
            cross_positions,
            isolated_positions,
            scoped_positions,
            other_quote_positions,
            event_allocated_margin,
            event_margin_mode,
            // Owned demo account evidence and ordinary authenticated
            // USD-M snapshots are different acquisition roles. Never
            // compose them merely because their symbol happens to agree.
            venue_wallet: if local_source == Some(MarginLedgerSource::OwnedDemoLedgerProjection) {
                None
            } else {
                market.usdm_wallet(self.now).cloned()
            },
            venue_position_risk: if local_source
                == Some(MarginLedgerSource::OwnedDemoLedgerProjection)
            {
                None
            } else {
                market.usdm_position_risk(self.now).cloned()
            },
            demo_account,
            unallocated_quote,
            allocation_shortfall,
            input_coverage: if local_source.is_none()
                || self
                    .positions
                    .get(&instrument.symbol)
                    .is_some_and(|position| position.margin_mode == Some(MarginMode::Cross))
                    && !cross_ratio_scope_is_consistent(self, market, quote_currency)
            {
                None
            } else {
                market.margin_input_coverage()
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{AssetClass, Instrument, MarketType, TradeEvent, Venue};
    use rust_decimal_macros::dec;
    use std::collections::HashMap;

    fn perp(symbol: &str) -> Instrument {
        Instrument::new(
            symbol,
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Perpetual,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.1),
            dec!(0.001),
            dec!(1),
        )
        .unwrap()
    }

    fn trade(symbol: &str, now: chrono::DateTime<chrono::Utc>) -> MarketEvent {
        MarketEvent::Trade(TradeEvent {
            symbol: symbol.into(),
            venue: Venue::Binance,
            price: dec!(50000),
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp: now,
        })
    }

    fn managed(symbol: &str, amount: Decimal, mode: MarginMode) -> Position {
        Position {
            symbol: symbol.into(),
            quantity: dec!(1),
            average_entry_price: dec!(100),
            leverage: Some(dec!(5)),
            margin_mode: Some(mode),
            allocated_margin: amount,
        }
    }

    fn spot_position(symbol: &str) -> Position {
        Position {
            symbol: symbol.into(),
            quantity: dec!(2),
            average_entry_price: dec!(100),
            leverage: None,
            margin_mode: None,
            allocated_margin: Decimal::ZERO,
        }
    }

    /// Test admission through the real StrategyContext, not just the
    /// aggregation helper. Each callback resolves its instrument afresh.
    struct Fixture {
        instruments: Vec<Instrument>,
        positions: HashMap<String, Position>,
        balances: HashMap<String, Decimal>,
        statuses: HashMap<String, crate::PositionMarginStatus>,
    }

    impl Fixture {
        fn new() -> Self {
            let mut usdc = perp("ETHUSDC");
            usdc.base_currency = Some("ETH".into());
            usdc.quote_currency = Some("USDC".into());
            let mut sol = perp("SOLUSDT");
            sol.base_currency = Some("SOL".into());
            let mut spot = perp("LINKUSDT");
            spot.asset_class = AssetClass::Spot;
            spot.base_currency = Some("LINK".into());
            let positions = [
                managed("BTCUSDT", dec!(50), MarginMode::Cross),
                managed("SOLUSDT", dec!(30), MarginMode::Isolated),
                managed("ETHUSDC", dec!(900), MarginMode::Cross),
                spot_position("LINKUSDT"),
            ]
            .into_iter()
            .map(|p| (p.symbol.clone(), p))
            .collect();
            let statuses = ["BTCUSDT", "SOLUSDT", "ETHUSDC"]
                .into_iter()
                .map(|symbol| {
                    (
                        symbol.into(),
                        crate::PositionMarginStatus {
                            margin_ratio: Some(dec!(3)),
                            liquidation_price: Some(dec!(90)),
                        },
                    )
                })
                .collect();
            Self {
                instruments: vec![perp("BTCUSDT"), sol, usdc, spot],
                positions,
                balances: HashMap::from([("USDT".into(), dec!(100)), ("USDC".into(), dec!(1000))]),
                statuses,
            }
        }

        fn observe(
            &self,
            symbol: &str,
        ) -> (Option<MarginCapitalObservation>, Option<MarginObservation>) {
            self.observe_with_wallet(
                symbol,
                chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap(),
                None,
            )
        }

        fn observe_with_wallet(
            &self,
            symbol: &str,
            now: chrono::DateTime<chrono::Utc>,
            wallet: Option<&apexes_core::UsdmWalletObservation>,
        ) -> (Option<MarginCapitalObservation>, Option<MarginObservation>) {
            let event = trade(symbol, now);
            let rules = HashMap::new();
            let open_orders = HashMap::new();
            let open_parent_orders = HashMap::new();
            let ctx = StrategyContext {
                positions: &self.positions,
                balances: &self.balances,
                open_orders: &open_orders,
                open_parent_orders: &open_parent_orders,
                margin_status: &self.statuses,
                now,
                market: InstrumentContext::for_event(&event, &self.instruments, &rules).map(
                    |market| {
                        market
                            .with_usdm_wallet(wallet, now)
                            .with_margin_input_coverage(Some(MarginInputCoverage {
                                scoped_positions: 2,
                                maintenance_requirements_known: 2,
                                positive_marks_present: 2,
                            }))
                    },
                ),
                book: None,
                depth_book: None,
                costs: None,
                capital: None,
                health: None,
            };
            (ctx.margin_capital(&event), ctx.event_margin(&event))
        }
    }

    #[test]
    fn allocations_do_not_cross_quote_currency_even_for_same_venue() {
        let f = Fixture::new();
        let (btc, margin) = f.observe("BTCUSDT");
        let btc = btc.unwrap();
        assert_eq!(btc.quote_currency, "USDT");
        assert_eq!(btc.total_allocated_margin, dec!(80));
        assert_eq!(btc.event_allocated_margin, dec!(50));
        assert_eq!(btc.ledger_balance, Some(dec!(100)));
        assert_eq!(btc.unallocated_quote, Some(dec!(20)));
        assert_eq!(btc.allocation_shortfall, Some(dec!(0)));
        assert_eq!(btc.scoped_positions, 2);
        assert_eq!(btc.other_quote_positions, 1);
        assert_eq!(btc.input_coverage, None);
        let margin = margin.unwrap();
        assert_eq!(margin.mode, MarginMode::Cross);
        assert_eq!(margin.allocated_margin, dec!(50));
        assert_eq!(margin.margin_ratio, None);
        assert_eq!(margin.input_coverage, None);
        let (eth, margin) = f.observe("ETHUSDC");
        let eth = eth.unwrap();
        assert_eq!(eth.quote_currency, "USDC");
        assert_eq!(eth.total_allocated_margin, dec!(900));
        assert_eq!(eth.event_allocated_margin, dec!(900));
        assert_eq!(eth.scoped_positions, 1);
        assert_eq!(eth.other_quote_positions, 2);
        assert_eq!(eth.unallocated_quote, Some(dec!(100)));
        assert_eq!(margin.unwrap().margin_ratio, None);
        let (sol, margin) = f.observe("SOLUSDT");
        assert_eq!(sol.unwrap().event_allocated_margin, dec!(30));
        let margin = margin.unwrap();
        assert_eq!(margin.margin_ratio, Some(dec!(3)));
        assert_eq!(margin.liquidation_price, Some(dec!(90)));
        assert!(margin.input_coverage.unwrap().maintenance_complete());
    }

    #[test]
    fn same_quote_is_shared_in_local_ledger_even_across_venues() {
        let mut f = Fixture::new();
        f.instruments[1].venue = Venue::Okx;
        let capital = f.observe("BTCUSDT").0.unwrap();
        assert_eq!(capital.total_allocated_margin, dec!(80));
        assert_eq!(capital.scoped_positions, 2);
        // This is a currency-keyed ledger pool, not a venue/account balance.
        assert_eq!(capital.ledger_balance, Some(dec!(100)));
    }

    #[test]
    fn quote_scope_does_not_infer_from_native_symbol_or_other_balance() {
        let mut f = Fixture::new();
        f.instruments[2].quote_currency = Some("USDT".into());
        // Explicit configuration is the only denominator identity.
        let capital = f.observe("BTCUSDT").0.unwrap();
        assert_eq!(capital.total_allocated_margin, dec!(980));
        assert_eq!(capital.allocation_shortfall, Some(dec!(880)));
        assert_eq!(capital.other_quote_positions, 0);
        assert_eq!(capital.scoped_positions, 3);
        f.instruments[2].quote_currency = None;
        assert!(f.observe("BTCUSDT").0.is_none());
        f.instruments[2].quote_currency = Some("usdc".into());
        assert!(f.observe("BTCUSDT").0.is_none());
        f.instruments[2].quote_currency = Some(" USDC".into());
        assert!(f.observe("BTCUSDT").0.is_none());
    }

    #[test]
    fn unresolved_duplicate_or_wrong_key_position_refuses_aggregate() {
        let mut f = Fixture::new();
        let original = f.instruments.clone();
        f.instruments.retain(|i| i.symbol != "ETHUSDC");
        assert!(f.observe("BTCUSDT").0.is_none());
        f.instruments = original.clone();
        let mut duplicate = f.instruments[2].clone();
        duplicate.venue = Venue::Okx;
        f.instruments.push(duplicate);
        assert!(f.observe("BTCUSDT").0.is_none());
        assert!(f.observe("ETHUSDC").0.is_none());
        f.instruments = original;
        f.positions.get_mut("ETHUSDC").unwrap().symbol = "OTHER".into();
        assert!(f.observe("BTCUSDT").0.is_none());
        assert!(f.observe("ETHUSDC").1.is_none());
    }

    #[test]
    fn unmanaged_perpetual_and_non_perpetual_margin_are_not_zero() {
        let mut f = Fixture::new();
        let saved = f.positions["ETHUSDC"].clone();
        let mut unmanaged = spot_position("ETHUSDC");
        f.positions.insert("ETHUSDC".into(), unmanaged.clone());
        assert!(f.observe("BTCUSDT").0.is_none());
        assert_eq!(f.observe("BTCUSDT").1.unwrap().margin_ratio, None);
        unmanaged.leverage = Some(dec!(2));
        f.positions.insert("ETHUSDC".into(), unmanaged);
        assert!(f.observe("BTCUSDT").0.is_none());
        f.positions.insert("ETHUSDC".into(), saved);
        let spot = f.positions.get_mut("LINKUSDT").unwrap();
        spot.allocated_margin = dec!(1);
        assert!(f.observe("BTCUSDT").0.is_none());
        f.positions.get_mut("LINKUSDT").unwrap().allocated_margin = dec!(0);
        assert!(f.observe("BTCUSDT").0.is_some());
    }

    #[test]
    fn flat_position_does_not_count_but_orphaned_margin_refuses() {
        let mut f = Fixture::new();
        let flat = f.positions.get_mut("ETHUSDC").unwrap();
        flat.quantity = dec!(0);
        flat.allocated_margin = dec!(0);
        let capital = f.observe("BTCUSDT").0.unwrap();
        assert_eq!(capital.total_allocated_margin, dec!(80));
        assert_eq!(capital.other_quote_positions, 0);
        assert_eq!(capital.scoped_positions, 2);
        assert!(f.observe("ETHUSDC").1.is_none());
        f.positions.get_mut("ETHUSDC").unwrap().allocated_margin = dec!(10);
        assert!(f.observe("BTCUSDT").0.is_none());
    }

    #[test]
    fn missing_selected_balance_and_shortfall_stay_distinct_from_other_currency() {
        let mut f = Fixture::new();
        f.balances.remove("USDT");
        let capital = f.observe("BTCUSDT").0.unwrap();
        assert_eq!(capital.ledger_balance, None);
        assert_eq!(capital.total_allocated_margin, dec!(80));
        assert_eq!(capital.unallocated_quote, None);
        assert_eq!(capital.allocation_shortfall, None);
        f.balances.insert("USDT".into(), dec!(0));
        let capital = f.observe("BTCUSDT").0.unwrap();
        assert_eq!(capital.ledger_balance, Some(dec!(0)));
        assert_eq!(capital.unallocated_quote, Some(dec!(0)));
        assert_eq!(capital.allocation_shortfall, Some(dec!(80)));
        f.balances.insert("USDT".into(), dec!(-1));
        assert!(f.observe("BTCUSDT").0.is_none());
    }

    #[test]
    fn overflow_is_refused_within_scope_and_not_summed_across_quotes() {
        let mut f = Fixture::new();
        f.positions.get_mut("BTCUSDT").unwrap().allocated_margin = Decimal::MAX;
        assert!(f.observe("BTCUSDT").0.is_none());
        let eth = f.observe("ETHUSDC").0.unwrap();
        assert_eq!(eth.total_allocated_margin, dec!(900));
        f.positions.get_mut("SOLUSDT").unwrap().allocated_margin = dec!(0);
        let btc = f.observe("BTCUSDT").0.unwrap();
        assert_eq!(btc.total_allocated_margin, Decimal::MAX);
    }

    #[test]
    fn cross_ratio_requires_consistent_maintenance_and_equity_scope() {
        let mut f = Fixture::new();
        f.positions.remove("ETHUSDC");
        f.balances.remove("USDC");
        let margin = f.observe("BTCUSDT").1.unwrap();
        assert_eq!(margin.margin_ratio, Some(dec!(3)));
        assert!(margin.input_coverage.unwrap().marks_complete());
        f.balances.insert("USDC".into(), dec!(0));
        assert_eq!(f.observe("BTCUSDT").1.unwrap().margin_ratio, Some(dec!(3)));
        f.balances.insert("USDC".into(), dec!(1));
        let margin = f.observe("BTCUSDT").1.unwrap();
        assert_eq!(margin.margin_ratio, None);
        assert_eq!(margin.input_coverage, None);
        assert_eq!(f.observe("SOLUSDT").1.unwrap().margin_ratio, Some(dec!(3)));
        f.balances.remove("USDC");
        f.positions.insert(
            "ETHUSDC".into(),
            managed("ETHUSDC", dec!(900), MarginMode::Cross),
        );
        assert_eq!(f.observe("BTCUSDT").1.unwrap().margin_ratio, None);
        f.positions.get_mut("ETHUSDC").unwrap().margin_mode = Some(MarginMode::Isolated);
        assert_eq!(f.observe("BTCUSDT").1.unwrap().margin_ratio, Some(dec!(3)));
    }

    #[test]
    fn margin_capital_preserves_missing_balance_shortfall_and_spot_exclusion() {
        let now = chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        let btc_perp = perp("BTCUSDT");
        let eth_perp = perp("ETHUSDT");
        let instruments = vec![btc_perp.clone(), eth_perp];
        let rules = HashMap::new();
        let event = trade("BTCUSDT", now);
        let market = InstrumentContext::for_event(&event, &instruments, &rules)
            .unwrap()
            .with_margin_input_coverage(Some(MarginInputCoverage {
                scoped_positions: 2,
                maintenance_requirements_known: 2,
                positive_marks_present: 2,
            }));

        let positions = HashMap::from([
            (
                "BTCUSDT".into(),
                Position {
                    symbol: "BTCUSDT".into(),
                    quantity: dec!(1),
                    average_entry_price: dec!(50000),
                    leverage: Some(dec!(10)),
                    margin_mode: Some(MarginMode::Isolated),
                    allocated_margin: dec!(5000),
                },
            ),
            (
                "ETHUSDT".into(),
                Position {
                    symbol: "ETHUSDT".into(),
                    quantity: dec!(2),
                    average_entry_price: dec!(3000),
                    leverage: Some(dec!(5)),
                    margin_mode: Some(MarginMode::Cross),
                    allocated_margin: dec!(1200),
                },
            ),
        ]);
        let balances = HashMap::from([("USDT".into(), dec!(10000))]);
        let open_orders = HashMap::new();
        let open_parent_orders = HashMap::new();
        let margin_status = HashMap::new();

        macro_rules! make_ctx {
            ($p:expr, $b:expr, $m:expr) => {
                StrategyContext {
                    positions: $p,
                    balances: $b,
                    open_orders: &open_orders,
                    open_parent_orders: &open_parent_orders,
                    margin_status: &margin_status,
                    now,
                    market: $m,
                    book: None,
                    depth_book: None,
                    costs: None,
                    capital: None,
                    health: None,
                }
            };
        }
        let ctx = make_ctx!(&positions, &balances, Some(market));
        let obs = ctx.margin_capital(&event).unwrap();
        assert_eq!(obs.quote_currency, "USDT");
        assert_eq!(obs.ledger_balance, Some(dec!(10000)));
        assert_eq!(obs.total_allocated_margin, dec!(6200));
        assert_eq!(obs.event_allocated_margin, dec!(5000));
        assert_eq!(obs.unallocated_quote, Some(dec!(3800)));
        assert_eq!(obs.allocation_shortfall, Some(Decimal::ZERO));
        assert!(obs.input_coverage.unwrap().maintenance_complete());

        // Shortfall is visible when allocated_margin exceeds ledger_balance.
        let low_balances = HashMap::from([("USDT".into(), dec!(4000))]);
        let low_ctx = make_ctx!(&positions, &low_balances, Some(market));
        let low_obs = low_ctx.margin_capital(&event).unwrap();
        assert_eq!(low_obs.unallocated_quote, Some(Decimal::ZERO));
        assert_eq!(low_obs.allocation_shortfall, Some(dec!(2200)));

        // Missing quote balance stays unavailable, never zero.
        let empty_balances = HashMap::new();
        let missing_ctx = make_ctx!(&positions, &empty_balances, Some(market));
        let missing_obs = missing_ctx.margin_capital(&event).unwrap();
        assert_eq!(missing_obs.ledger_balance, None);
        assert_eq!(missing_obs.unallocated_quote, None);
        assert_eq!(missing_obs.allocation_shortfall, None);
        assert_eq!(missing_obs.total_allocated_margin, dec!(6200));

        // Negative balance or negative allocated margin refuses.
        let neg_balances = HashMap::from([("USDT".into(), dec!(-1))]);
        assert!(
            make_ctx!(&positions, &neg_balances, Some(market))
                .margin_capital(&event)
                .is_none()
        );
        let mut neg_positions = positions.clone();
        neg_positions.get_mut("ETHUSDT").unwrap().allocated_margin = dec!(-1);
        assert!(
            make_ctx!(&neg_positions, &balances, Some(market))
                .margin_capital(&event)
                .is_none()
        );

        // Spot instruments return None.
        let spot = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            dec!(1),
        )
        .unwrap();
        let spot_instruments = vec![spot];
        let spot_market = InstrumentContext::for_event(&event, &spot_instruments, &rules).unwrap();
        assert!(
            make_ctx!(&positions, &balances, Some(spot_market))
                .margin_capital(&event)
                .is_none()
        );
    }
    mod exact_capital_tests;
}

#[cfg(test)]
#[path = "margin_context/provenance_tests.rs"]
mod provenance_tests;
