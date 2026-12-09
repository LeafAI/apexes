//! F03.05: realized closing-fill economics in explicit quote units.
use crate::exit_attribution::{ClosingSlice, ExitAttribution, FillAttribution};
use apexes_core::{AssetClass, Fill, Instrument, Side};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum SymbolExecutionPerformance {
    Available(Box<ClosingPerformance>),
    Unavailable { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClosingPerformance {
    pub quote_currency: String,
    pub turnover: Decimal,
    pub fees_paid: Decimal,
    pub gross_realized: Decimal,
    /// Net of allocated entry and exit fees; excludes funding.
    pub net_realized: Decimal,
    pub closing_count: u64,
    pub wins: u64,
    pub losses: u64,
    pub breakevens: u64,
    pub net_winning_pnl: Decimal,
    /// Positive magnitude.
    pub net_losing_pnl: Decimal,
    pub win_rate: Option<Decimal>,
    pub expectancy_per_close: Option<Decimal>,
    pub profit_factor: Option<Decimal>,
    pub open_quantity: Decimal,
    pub unallocated_entry_fees: Decimal,
    /// Closing-fill origin and explicit motive, absent in legacy reports.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_attribution: Option<ExitAttribution>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionPerformance {
    pub per_symbol: BTreeMap<String, SymbolExecutionPerformance>,
}

#[derive(Default)]
struct Accumulator {
    qty: Decimal,
    entry: Decimal,
    entry_fees: Decimal,
    turnover: Decimal,
    fees: Decimal,
    gross: Decimal,
    net: Decimal,
    wins: u64,
    losses: u64,
    breakevens: u64,
    profit: Decimal,
    loss: Decimal,
}

impl Accumulator {
    fn apply(&mut self, fill: &Fill) -> Option<Option<ClosingSlice>> {
        let signed = match fill.side {
            Side::Buy => fill.quantity,
            Side::Sell => -fill.quantity,
        };
        self.turnover = self
            .turnover
            .checked_add(fill.price.checked_mul(fill.quantity)?)?;
        self.fees = self.fees.checked_add(fill.fee)?;
        let opposite =
            !self.qty.is_zero() && self.qty.is_sign_positive() != signed.is_sign_positive();
        if !opposite {
            let next = self.qty.checked_add(signed)?;
            self.entry = self
                .qty
                .abs()
                .checked_mul(self.entry)?
                .checked_add(fill.quantity.checked_mul(fill.price)?)?
                .checked_div(next.abs())?;
            self.entry_fees = self.entry_fees.checked_add(fill.fee)?;
            self.qty = next;
            return Some(None);
        }
        self.close(fill, signed)
    }

    fn close(&mut self, fill: &Fill, signed: Decimal) -> Option<Option<ClosingSlice>> {
        let closed = self.qty.abs().min(fill.quantity);
        let opening_fee = if closed == self.qty.abs() {
            self.entry_fees
        } else if let Some(product) = self.entry_fees.checked_mul(closed) {
            product.checked_div(self.qty.abs())?
        } else {
            self.entry_fees
                .checked_mul(closed.checked_div(self.qty.abs())?)?
        };
        let exit_fee = if closed == fill.quantity {
            fill.fee
        } else if let Some(product) = fill.fee.checked_mul(closed) {
            product.checked_div(fill.quantity)?
        } else {
            fill.fee.checked_mul(closed.checked_div(fill.quantity)?)?
        };
        let change = if self.qty.is_sign_positive() {
            fill.price.checked_sub(self.entry)?
        } else {
            self.entry.checked_sub(fill.price)?
        };
        let gross = change.checked_mul(closed)?;
        let net = gross.checked_sub(opening_fee)?.checked_sub(exit_fee)?;
        self.gross = self.gross.checked_add(gross)?;
        self.net = self.net.checked_add(net)?;
        if net > Decimal::ZERO {
            self.wins += 1;
            self.profit = self.profit.checked_add(net)?;
        } else if net < Decimal::ZERO {
            self.losses += 1;
            self.loss = self.loss.checked_add(net.abs())?;
        } else {
            self.breakevens += 1;
        }

        let next = self.qty.checked_add(signed)?;
        self.entry_fees = self.entry_fees.checked_sub(opening_fee)?;
        if fill.quantity > closed {
            self.entry = fill.price;
            self.entry_fees = fill.fee.checked_sub(exit_fee)?;
        } else if next.is_zero() {
            self.entry = Decimal::ZERO;
        }
        self.qty = next;
        Some(Some(ClosingSlice {
            quantity: closed,
            entry_fee: opening_fee,
            exit_fee,
            gross,
            net,
        }))
    }

    fn finish(
        self,
        quote_currency: String,
        exit_attribution: Option<ExitAttribution>,
    ) -> Option<ClosingPerformance> {
        let closing_count = self.wins + self.losses + self.breakevens;
        let (win_rate, expectancy_per_close) = if closing_count == 0 {
            (None, None)
        } else {
            let count = Decimal::from(closing_count);
            (
                Some(Decimal::from(self.wins).checked_div(count)?),
                Some(self.net.checked_div(count)?),
            )
        };
        let profit_factor = if self.loss.is_zero() {
            None
        } else {
            Some(self.profit.checked_div(self.loss)?)
        };
        Some(ClosingPerformance {
            quote_currency,
            turnover: self.turnover,
            fees_paid: self.fees,
            gross_realized: self.gross,
            net_realized: self.net,
            closing_count,
            wins: self.wins,
            losses: self.losses,
            breakevens: self.breakevens,
            net_winning_pnl: self.profit,
            net_losing_pnl: self.loss,
            win_rate,
            expectancy_per_close,
            profit_factor,
            open_quantity: self.qty,
            unallocated_entry_fees: self.entry_fees,
            exit_attribution,
        })
    }
}

fn summarize(
    instrument: &Instrument,
    fills: &[(&Fill, Option<FillAttribution>)],
    attributed: bool,
) -> Result<ClosingPerformance, String> {
    let quote = instrument
        .quote_currency
        .as_ref()
        .filter(|q| !q.is_empty())
        .ok_or("missing quote currency")?;
    if instrument.multiplier != Decimal::ONE
        || !matches!(
            instrument.asset_class,
            AssetClass::Spot | AssetClass::Perpetual
        )
    {
        return Err("unsupported instrument economics".into());
    }
    let mut acc = Accumulator::default();
    let mut attribution = attributed.then(ExitAttribution::default);
    for &(fill, reason) in fills {
        if fill.venue != instrument.venue
            || fill.quantity <= Decimal::ZERO
            || fill.price <= Decimal::ZERO
            || (instrument.asset_class == AssetClass::Perpetual) != fill.leverage.is_some()
            || (!fill.fee.is_zero()
                && fill
                    .fee_currency
                    .as_ref()
                    .is_some_and(|asset| asset != quote))
        {
            return Err("unsupported fill identity, economics or fee currency".into());
        }
        let slice = acc
            .apply(fill)
            .ok_or("execution performance arithmetic overflow")?;
        if let (Some(attribution), Some(slice)) = (&mut attribution, slice) {
            attribution
                .record(fill, reason.ok_or("missing fill origin")?, slice)
                .ok_or("exit attribution arithmetic overflow")?;
        }
    }
    acc.finish(quote.clone(), attribution)
        .ok_or_else(|| "execution performance arithmetic overflow".into())
}

/// Only symbols with accepted fills are included. No cross-currency totals.
pub(crate) fn evaluate(
    instruments: &[Instrument],
    fills: &[Fill],
    origins: Option<&[FillAttribution]>,
) -> ExecutionPerformance {
    let mut by_symbol: BTreeMap<String, Vec<(&Fill, Option<FillAttribution>)>> = BTreeMap::new();
    let mut lookup: HashMap<&str, Option<&Instrument>> = HashMap::new();
    for instrument in instruments {
        lookup
            .entry(&instrument.symbol)
            .and_modify(|entry| *entry = None)
            .or_insert(Some(instrument));
    }
    for (index, fill) in fills.iter().enumerate() {
        by_symbol
            .entry(fill.symbol.clone())
            .or_default()
            .push((fill, origins.and_then(|o| o.get(index).copied())));
    }
    let per_symbol = by_symbol
        .into_iter()
        .map(|(symbol, fills)| {
            let result = lookup
                .get(symbol.as_str())
                .copied()
                .flatten()
                .ok_or_else(|| "missing or ambiguous instrument".to_string())
                .and_then(|instrument| summarize(instrument, &fills, origins.is_some()));
            let value = match result {
                Ok(summary) => SymbolExecutionPerformance::Available(Box::new(summary)),
                Err(reason) => SymbolExecutionPerformance::Unavailable { reason },
            };
            (symbol, value)
        })
        .collect();
    ExecutionPerformance { per_symbol }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exit_attribution::ExitReason;
    use apexes_core::{FillId, MarketType, OrderId, Venue};
    use rust_decimal_macros::dec;

    fn instrument(asset: AssetClass) -> Instrument {
        Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            asset,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap()
    }

    fn fill(side: Side, qty: Decimal, price: Decimal, fee: Decimal) -> Fill {
        Fill {
            id: FillId(uuid::Uuid::new_v4()),
            order_id: OrderId(uuid::Uuid::new_v4()),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            side,
            quantity: qty,
            price,
            fee,
            fee_currency: None,
            filled_at: chrono::DateTime::UNIX_EPOCH,
            leverage: None,
            margin_mode: None,
        }
    }

    fn report(fills: &[Fill]) -> ClosingPerformance {
        let result = evaluate(&[instrument(AssetClass::Spot)], fills, None);
        match &result.per_symbol["BTCUSDT"] {
            SymbolExecutionPerformance::Available(summary) => (**summary).clone(),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn average_entry_partial_closes_and_fee_allocation() {
        let fills = vec![
            fill(Side::Buy, dec!(1), dec!(100), dec!(1)),
            fill(Side::Buy, dec!(1), dec!(120), dec!(2)),
            fill(Side::Sell, dec!(1), dec!(130), dec!(1)),
            fill(Side::Sell, dec!(1), dec!(90), dec!(1)),
        ];
        let partial = report(&fills[..3]);
        assert_eq!(partial.gross_realized, dec!(20));
        assert_eq!(partial.net_realized, dec!(17.5));
        assert_eq!(partial.unallocated_entry_fees, dec!(1.5));
        assert_eq!(partial.open_quantity, dec!(1));
        assert_eq!(partial.profit_factor, None);
        let result = report(&fills);
        assert_eq!(result.turnover, dec!(440));
        assert_eq!(result.fees_paid, dec!(5));
        assert_eq!(result.gross_realized, Decimal::ZERO);
        assert_eq!(result.net_realized, dec!(-5));
        assert_eq!(result.closing_count, 2);
        assert_eq!((result.wins, result.losses, result.breakevens), (1, 1, 0));
        assert_eq!(result.net_winning_pnl, dec!(17.5));
        assert_eq!(result.net_losing_pnl, dec!(22.5));
        assert_eq!(result.win_rate, Some(dec!(0.5)));
        assert_eq!(result.expectancy_per_close, Some(dec!(-2.5)));
        assert_eq!(result.profit_factor, Some(dec!(17.5) / dec!(22.5)));
        assert_eq!(result.open_quantity, Decimal::ZERO);
        assert_eq!(result.unallocated_entry_fees, Decimal::ZERO);
    }

    #[test]
    fn flip_allocates_fees_to_close_and_new_short() {
        let mut fills = vec![
            fill(Side::Buy, dec!(1), dec!(100), dec!(1)),
            fill(Side::Sell, dec!(2), dec!(110), dec!(4)),
            fill(Side::Buy, dec!(1), dec!(105), dec!(1)),
        ];
        for f in &mut fills {
            f.leverage = Some(dec!(10));
        }
        let i = instrument(AssetClass::Perpetual);
        let partial = summarize(
            &i,
            &fills[..2].iter().map(|f| (f, None)).collect::<Vec<_>>(),
            false,
        )
        .unwrap();
        assert_eq!(partial.net_realized, dec!(7));
        assert_eq!(partial.open_quantity, dec!(-1));
        assert_eq!(partial.unallocated_entry_fees, dec!(2));
        let result = summarize(
            &i,
            &fills.iter().map(|f| (f, None)).collect::<Vec<_>>(),
            false,
        )
        .unwrap();
        assert_eq!(result.gross_realized, dec!(15));
        assert_eq!(result.net_realized, dec!(9));
        assert_eq!(result.fees_paid, dec!(6));
        assert_eq!(result.closing_count, 2);
        assert_eq!(result.wins, 2);
        assert_eq!(result.profit_factor, None);
        assert_eq!(result.expectancy_per_close, Some(dec!(4.5)));
        assert_eq!(result.unallocated_entry_fees, Decimal::ZERO);
    }

    #[test]
    fn opening_only_and_breakeven_do_not_invent_ratios() {
        let fills = [
            fill(Side::Buy, dec!(1), dec!(100), dec!(1)),
            fill(Side::Sell, dec!(1), dec!(102), dec!(1)),
        ];
        let open = report(&fills[..1]);
        assert_eq!(open.win_rate, None);
        assert_eq!(open.expectancy_per_close, None);
        assert_eq!(open.profit_factor, None);
        assert_eq!(open.unallocated_entry_fees, dec!(1));
        let closed = report(&fills);
        assert_eq!(closed.breakevens, 1);
        assert_eq!(closed.win_rate, Some(Decimal::ZERO));
        assert_eq!(closed.expectancy_per_close, Some(Decimal::ZERO));
    }

    #[test]
    fn unsupported_currency_and_overflow_are_not_reported_as_zero_cost() {
        let mut f = fill(Side::Buy, dec!(1), dec!(100), dec!(1));
        f.fee_currency = Some("BNB".into());
        let i = instrument(AssetClass::Spot);
        let result = evaluate(std::slice::from_ref(&i), &[f.clone()], None);
        assert!(matches!(
            result.per_symbol["BTCUSDT"],
            SymbolExecutionPerformance::Unavailable { .. }
        ));
        f.fee_currency = None;
        f.price = Decimal::MAX;
        f.quantity = dec!(2);
        let result = evaluate(&[i], &[f], None);
        assert!(matches!(
            result.per_symbol["BTCUSDT"],
            SymbolExecutionPerformance::Unavailable { .. }
        ));
    }
    #[test]
    fn explicit_motives_are_independent_of_origin_and_price_and_legacy_defaults_unknown() {
        use crate::exit_attribution::{ExitMotive, FillAttribution};
        let fills = [
            fill(Side::Buy, dec!(2), dec!(100), dec!(2)),
            fill(Side::Sell, dec!(3), dec!(110), dec!(6)),
            fill(Side::Buy, dec!(1), dec!(90), dec!(1)),
        ];
        let result = evaluate(
            &[instrument(AssetClass::Spot)],
            &fills,
            Some(&[
                FillAttribution {
                    origin: ExitReason::Strategy,
                    motive: ExitMotive::TakeProfit,
                },
                FillAttribution {
                    origin: ExitReason::Resting,
                    motive: ExitMotive::StopLoss,
                },
                FillAttribution {
                    origin: ExitReason::Ems,
                    motive: ExitMotive::Unknown,
                },
            ]),
        );
        let SymbolExecutionPerformance::Available(metrics) = &result.per_symbol["BTCUSDT"] else {
            panic!("missing metrics")
        };
        let exits = metrics.exit_attribution.as_ref().unwrap();
        assert_eq!(exits.closes.len(), 2);
        assert_eq!(exits.closes[0].reason, ExitReason::Resting);
        assert_eq!(exits.closes[0].motive, ExitMotive::StopLoss);
        assert_eq!(exits.closes[0].closed_quantity, dec!(2));
        assert_eq!(
            exits.by_motive[&ExitMotive::StopLoss].net_realized,
            dec!(14)
        );
        assert_eq!(exits.by_motive[&ExitMotive::Unknown].net_realized, dec!(17));
        assert!(!exits.by_motive.contains_key(&ExitMotive::TakeProfit));
        assert_eq!(
            exits
                .by_motive
                .values()
                .map(|t| t.net_realized)
                .sum::<Decimal>(),
            metrics.net_realized
        );
        let roundtrip: ExitAttribution =
            serde_json::from_value(serde_json::to_value(exits).unwrap()).unwrap();
        assert_eq!(&roundtrip, exits);
        let mut legacy = serde_json::to_value(exits).unwrap();
        legacy.as_object_mut().unwrap().remove("by_motive");
        for close in legacy["closes"].as_array_mut().unwrap() {
            close.as_object_mut().unwrap().remove("motive");
        }
        let old: ExitAttribution = serde_json::from_value(legacy).unwrap();
        assert!(old.by_motive.is_empty());
        assert!(old.closes.iter().all(|c| c.motive == ExitMotive::Unknown));
    }

    #[test]
    fn attributed_flip_counts_only_reducing_slice_and_allocates_fees() {
        let mut fills = vec![
            fill(Side::Buy, dec!(1), dec!(100), dec!(1)),
            fill(Side::Sell, dec!(2), dec!(110), dec!(4)),
            fill(Side::Buy, dec!(1), dec!(105), dec!(1)),
        ];
        for fill in &mut fills {
            fill.leverage = Some(dec!(10));
        }
        let result = evaluate(
            &[instrument(AssetClass::Perpetual)],
            &fills,
            Some(&[
                ExitReason::Strategy.into(),
                ExitReason::Ems.into(),
                ExitReason::Derisk.into(),
            ]),
        );
        let SymbolExecutionPerformance::Available(metrics) = &result.per_symbol["BTCUSDT"] else {
            panic!("missing metrics")
        };
        let attribution = metrics.exit_attribution.as_ref().unwrap();
        assert_eq!(attribution.closes.len(), 2);
        let flip = &attribution.closes[0];
        assert_eq!(flip.fill_id, fills[1].id);
        assert_eq!(flip.closed_quantity, dec!(1));
        assert_eq!(flip.allocated_entry_fee, dec!(1));
        assert_eq!(flip.allocated_exit_fee, dec!(2));
        assert_eq!(flip.net_realized, dec!(7));
        assert_eq!(
            attribution.by_reason[&ExitReason::Derisk].allocated_entry_fees,
            dec!(2)
        );
        assert_eq!(
            attribution.by_reason[&ExitReason::Derisk].net_realized,
            dec!(2)
        );
        assert_eq!(metrics.net_realized, dec!(9));
        assert_eq!(
            attribution.by_motive[&crate::exit_attribution::ExitMotive::Unknown].closing_count,
            2
        );
        assert!(
            attribution
                .closes
                .iter()
                .all(|close| close.motive == crate::exit_attribution::ExitMotive::Unknown)
        );
        let mut legacy = serde_json::to_value(&**metrics).unwrap();
        legacy.as_object_mut().unwrap().remove("exit_attribution");
        let legacy: ClosingPerformance = serde_json::from_value(legacy).unwrap();
        assert!(legacy.exit_attribution.is_none());
    }

    #[test]
    fn partial_close_and_flip_allocate_nonterminating_fraction_fees_without_premature_rounding() {
        let mut fills = [
            fill(Side::Buy, dec!(3), dec!(100), dec!(3)),
            // 1/3 partial close: (3 * 1) / 3 == 1 exactly.
            fill(Side::Sell, dec!(1), dec!(110), dec!(1)),
            // Flips remaining 2 long into 1 short (2/3 of 3 == 2 exact exit fee).
            fill(Side::Sell, dec!(3), dec!(110), dec!(3)),
            // Closes the 1 short (carried 1 entry fee).
            fill(Side::Buy, dec!(1), dec!(100), dec!(1)),
        ];
        for f in &mut fills {
            f.leverage = Some(dec!(10));
        }
        let result = evaluate(
            &[instrument(AssetClass::Perpetual)],
            &fills,
            Some(&[
                ExitReason::Strategy.into(),
                ExitReason::Strategy.into(),
                ExitReason::Ems.into(),
                ExitReason::Strategy.into(),
            ]),
        );
        let SymbolExecutionPerformance::Available(metrics) = &result.per_symbol["BTCUSDT"] else {
            panic!("missing metrics");
        };
        assert_eq!(metrics.gross_realized, dec!(40));
        assert_eq!(metrics.net_realized, dec!(32));
        let attribution = metrics.exit_attribution.as_ref().unwrap();
        assert_eq!(attribution.closes.len(), 3);
        assert_eq!(attribution.closes[0].allocated_entry_fee, dec!(1));
        assert_eq!(attribution.closes[0].net_realized, dec!(8));
        assert_eq!(attribution.closes[1].allocated_entry_fee, dec!(2));
        assert_eq!(attribution.closes[1].allocated_exit_fee, dec!(2));
        assert_eq!(attribution.closes[1].net_realized, dec!(16));
        assert_eq!(attribution.closes[2].allocated_entry_fee, dec!(1));
        assert_eq!(attribution.closes[2].net_realized, dec!(8));
    }
}
