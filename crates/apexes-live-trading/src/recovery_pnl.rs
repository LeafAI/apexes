//! Independent offline realized attribution for qualified Spot fills.
use crate::recovery_ledger::{LedgerContinuityError as E, exact_add, exact_mul};
use apexes_backtest::ledger_evidence::LedgerEvidence;
use apexes_core::{Fill, Instrument, Side};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use std::collections::{BTreeMap, HashMap};

#[derive(Default)]
struct Inventory {
    quantity: Decimal,
    entry: Decimal,
    realized: Option<Decimal>,
}
impl Inventory {
    fn buy(&mut self, received: Decimal, cost: Decimal) -> Result<(), E> {
        if received <= Decimal::ZERO {
            return Err(E::Execution);
        }
        let total = exact_add(exact_mul(self.quantity, self.entry)?, cost)?;
        self.quantity = exact_add(self.quantity, received)?;
        let average = total.checked_div(self.quantity).ok_or(E::Arithmetic)?;
        if exact_mul(average, self.quantity)? != total {
            return Err(E::Arithmetic);
        }
        self.entry = average;
        Ok(())
    }

    fn sell(&mut self, quantity: Decimal, price: Decimal, base_fee: Decimal) -> Result<(), E> {
        let spent = exact_add(quantity, base_fee)?;
        if spent > self.quantity {
            return Err(E::Execution);
        }
        let gain = exact_mul(exact_add(price, -self.entry)?, quantity)?;
        let loss = exact_mul(self.entry, base_fee)?;
        self.realized = Some(exact_add(
            self.realized.unwrap_or_default(),
            exact_add(gain, -loss)?,
        )?);
        self.quantity = exact_add(self.quantity, -spent)?;
        Ok(())
    }
}

#[derive(Default)]
struct SymbolState {
    owned: Inventory,
    gross: Inventory,
    last: Option<DateTime<Utc>>,
    historical_fee: Decimal,
    // The rounded reference starts only at the first base-fee acquisition.
    // Open prefixes qualify for inspection only; successor admission
    // independently requires flat inventory.
    rounded: Option<crate::recovery_rounding::RoundedInventory>,
    rounded_closed: bool,
}

impl SymbolState {
    fn record(&mut self, fill: &Fill, base_fee: Decimal, value: Decimal) -> Result<(), E> {
        if self.last.is_some_and(|last| last >= fill.filled_at) {
            return Err(E::Execution);
        }
        let first = self.last.is_none();
        self.last = Some(fill.filled_at);
        if self.rounded_closed {
            return Err(E::Arithmetic);
        }
        self.historical_fee = exact_add(self.historical_fee, value)?;
        match fill.side {
            Side::Buy => {
                let cost = exact_mul(fill.quantity, fill.price)?;
                let received = exact_add(fill.quantity, -base_fee)?;
                if received <= Decimal::ZERO {
                    return Err(E::Execution);
                }
                if let Some(rounded) = &mut self.rounded {
                    rounded.buy(received, cost)?;
                } else {
                    match self.owned.buy(received, cost) {
                        Ok(()) => {}
                        Err(E::Arithmetic) if first && base_fee > Decimal::ZERO => {
                            let mut rounded = crate::recovery_rounding::RoundedInventory::default();
                            rounded.buy(received, cost)?;
                            self.rounded = Some(rounded);
                        }
                        Err(error) => return Err(error),
                    }
                }
                self.gross.buy(fill.quantity, cost)?;
            }
            Side::Sell => {
                if let Some(rounded) = &mut self.rounded {
                    rounded.sell(fill.quantity, fill.price, base_fee)?;
                    if rounded.quantity.is_zero() {
                        rounded.qualify_flat()?;
                        self.rounded_closed = true;
                    }
                } else {
                    self.owned.sell(fill.quantity, fill.price, base_fee)?;
                }
                self.gross.sell(fill.quantity, fill.price, Decimal::ZERO)?;
                // Shadow attribution resets its entry on a complete close.
                if self.gross.quantity.is_zero() {
                    self.gross.entry = fill.price;
                }
            }
        }
        Ok(())
    }
}

/// Only called after exact fee-decision and independent wallet/journal
/// qualification. Check actual attribution order per symbol rather than
/// silently sorting it. No restored state is returned or applied.
pub(crate) fn compare_fee_bearing_pnl(
    captured: &LedgerEvidence,
    instruments: &[Instrument],
    fills: &[Fill],
) -> Result<(), E> {
    let fees = captured.fee_valuation.as_ref().ok_or(E::FeeMismatch)?;
    let decisions = fees.decisions.as_ref().ok_or(E::FeeMismatch)?;
    let by_id = fills.iter().map(|f| (f.id, f)).collect::<HashMap<_, _>>();
    let by_symbol = instruments
        .iter()
        .map(|i| (i.symbol.as_str(), i))
        .collect::<HashMap<_, _>>();
    if decisions.len() != fills.len() || by_id.len() != fills.len() {
        return Err(E::FeeMismatch);
    }
    let mut states = BTreeMap::<&str, SymbolState>::new();
    for d in decisions {
        let f = by_id.get(&d.fill_id).ok_or(E::FeeMismatch)?;
        let instrument = by_symbol.get(f.symbol.as_str()).ok_or(E::Execution)?;
        let base = instrument.base_currency.as_deref().ok_or(E::Execution)?;
        let base_fee = if f.fee_currency.as_deref() == Some(base) {
            f.fee
        } else {
            Decimal::ZERO
        };
        states
            .entry(&f.symbol)
            .or_default()
            .record(f, base_fee, d.value.ok_or(E::FeeMismatch)?)?;
    }
    if states.len() != fees.accounts.len() || states.len() != captured.positions.len() {
        return Err(E::RealizedPnlMismatch);
    }
    let mut realized = Vec::new();
    for (symbol, s) in states {
        if let Some(rounded) = &s.rounded {
            rounded.qualify_boundary()?;
        }
        let (quantity, entry, owned_realized) = s
            .rounded
            .as_ref()
            .map_or((s.owned.quantity, s.owned.entry, s.owned.realized), |r| {
                (r.quantity, r.entry, r.realized)
            });
        let a = fees
            .accounts
            .iter()
            .find(|a| a.symbol == symbol)
            .ok_or(E::RealizedPnlMismatch)?;
        let p = captured
            .positions
            .iter()
            .find(|p| p.symbol == symbol)
            .ok_or(E::RealizedPnlMismatch)?;
        if p.quantity != quantity
            || p.average_entry_price != entry
            || a.gross_quantity != s.gross.quantity
            || a.entry != s.gross.entry
            || a.gross_realized != s.gross.realized.unwrap_or_default()
            || a.historical_fee != s.historical_fee
        {
            return Err(E::RealizedPnlMismatch);
        }
        // Validate the derived net-realized value without using a mark rate.
        let expected_net = exact_add(s.gross.realized.unwrap_or_default(), -s.historical_fee)?;
        let retained_net = exact_add(a.gross_realized, -a.historical_fee)?;
        if expected_net != retained_net {
            return Err(E::RealizedPnlMismatch);
        }
        if let Some(pnl) = owned_realized {
            realized.push((symbol.to_string(), pnl));
        }
    }
    if captured.realized_pnl != realized {
        return Err(E::RealizedPnlMismatch);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_backtest::fee_evidence::{
        FeeAccountEvidence, FeeDecisionEvidence, FeeDecisionSource, FeeValuationEvidence,
    };
    use apexes_core::{AssetClass, FillId, MarketType, OrderId, Venue};
    use apexes_strategy::Position;
    use rust_decimal_macros::dec;
    use uuid::Uuid;

    fn fixture() -> (LedgerEvidence, Vec<Instrument>, Vec<Fill>) {
        let instrument = Instrument::new(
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
        let fill = |side, quantity, price, fee, asset: &str, t: i64| Fill {
            id: FillId(Uuid::new_v4()),
            order_id: OrderId(Uuid::new_v4()),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            side,
            quantity,
            price,
            fee,
            fee_currency: Some(asset.into()),
            filled_at: DateTime::from_timestamp(1_800_000_000 + t, 0).unwrap(),
            leverage: None,
            margin_mode: None,
        };
        // Owned buy cost 100 / .8 = 125; sell .4 and pay .1 BTC.
        // Basic realized: (.4 * 25) - (.1 * 125) = -2.5.
        // Gross shadow: .4 * 50 = 20; historical fees 20+15+1+3=39.
        // Quote and third-asset fees do not change owned position cost.
        let fills = vec![
            fill(Side::Buy, dec!(1), dec!(100), dec!(0.2), "BTC", 1),
            fill(Side::Sell, dec!(0.4), dec!(150), dec!(0.1), "BTC", 2),
            fill(Side::Buy, dec!(0.1), dec!(100), dec!(1), "USDT", 3),
            fill(Side::Buy, dec!(0.1), dec!(100), dec!(0.01), "BNB", 4),
        ];
        // Gross shadow average remains 100; owned average becomes 115.
        let sources = [
            FeeDecisionSource::Base,
            FeeDecisionSource::Base,
            FeeDecisionSource::Quote,
            FeeDecisionSource::Observed {
                observed_at: fills[2].filled_at,
                rate: dec!(300),
            },
        ];
        let decisions = fills
            .iter()
            .zip(sources)
            .zip([dec!(20), dec!(15), dec!(1), dec!(3)])
            .map(|((f, source), value)| FeeDecisionEvidence {
                fill_id: f.id,
                venue: f.venue,
                symbol: f.symbol.clone(),
                asset: f.fee_currency.clone().unwrap(),
                filled_at: f.filled_at,
                price: f.price,
                fee: f.fee,
                external_fee: false,
                value: Some(value),
                source,
            })
            .collect();
        let evidence = LedgerEvidence {
            version: 1,
            scope: vec![(Venue::Binance, "BTCUSDT".into())],
            balances: vec![],
            positions: vec![Position {
                symbol: "BTCUSDT".into(),
                quantity: dec!(0.5),
                average_entry_price: dec!(115),
                leverage: None,
                margin_mode: None,
                allocated_margin: Decimal::ZERO,
            }],
            realized_pnl: vec![("BTCUSDT".into(), dec!(-2.5))],
            fee_valuation: Some(FeeValuationEvidence {
                version: 1,
                accounts: vec![FeeAccountEvidence {
                    symbol: "BTCUSDT".into(),
                    venue: Venue::Binance,
                    base: "BTC".into(),
                    quote: "USDT".into(),
                    gross_quantity: dec!(0.8),
                    entry: dec!(100),
                    gross_realized: dec!(20),
                    fees: vec![
                        ("BNB".into(), dec!(0.01)),
                        ("BTC".into(), dec!(0.3)),
                        ("USDT".into(), dec!(1)),
                    ],
                    external_fees: vec![],
                    historical_fee: dec!(39),
                    missing_execution_valuations: 0,
                }],
                prices: vec![],
                decisions: Some(decisions),
            }),
        };
        (evidence, vec![instrument], fills)
    }

    #[test]
    fn mixed_fee_realized_pnl_matches_owned_and_shadow_cost_basis() {
        let (captured, instruments, fills) = fixture();
        compare_fee_bearing_pnl(&captured, &instruments, &fills).unwrap();
        let mut changed = captured.clone();
        changed.realized_pnl[0].1 = dec!(10);
        assert_eq!(
            compare_fee_bearing_pnl(&changed, &instruments, &fills),
            Err(E::RealizedPnlMismatch)
        );
        let mut changed = captured.clone();
        changed.fee_valuation.as_mut().unwrap().accounts[0].gross_realized = dec!(19);
        assert_eq!(
            compare_fee_bearing_pnl(&changed, &instruments, &fills),
            Err(E::RealizedPnlMismatch)
        );
        let mut changed = captured.clone();
        changed.positions[0].average_entry_price = dec!(100);
        assert_eq!(
            compare_fee_bearing_pnl(&changed, &instruments, &fills),
            Err(E::RealizedPnlMismatch)
        );
        let mut changed = captured.clone();
        changed
            .fee_valuation
            .as_mut()
            .unwrap()
            .decisions
            .as_mut()
            .unwrap()
            .swap(2, 3);
        assert_eq!(
            compare_fee_bearing_pnl(&changed, &instruments, &fills),
            Err(E::Execution)
        );
    }

    #[test]
    fn rounded_base_fee_path_rejects_stale_or_mutated_boundary() {
        let (mut evidence, instruments, mut fills) = fixture();
        fills.truncate(2);
        fills[0].fee = dec!(0.001);
        fills[1].quantity = dec!(0.999);
        fills[1].price = dec!(110);
        fills[1].fee = dec!(0.10989);
        fills[1].fee_currency = Some("USDT".into());
        let fees = evidence.fee_valuation.as_mut().unwrap();
        let decisions = fees.decisions.as_mut().unwrap();
        decisions.truncate(2);
        decisions[0].fee = dec!(0.001);
        decisions[0].value = Some(dec!(0.1));
        decisions[1].asset = "USDT".into();
        decisions[1].price = dec!(110);
        decisions[1].fee = dec!(0.10989);
        decisions[1].value = Some(dec!(0.10989));
        decisions[1].source = FeeDecisionSource::Quote;
        let account = &mut fees.accounts[0];
        account.gross_quantity = dec!(0.001);
        account.gross_realized = dec!(9.99);
        account.historical_fee = dec!(0.20989);
        account.fees = vec![("BTC".into(), dec!(0.001)), ("USDT".into(), dec!(0.10989))];
        evidence.positions[0].quantity = Decimal::ZERO;
        evidence.positions[0].average_entry_price = dec!(100.10010010010010010010010010);
        evidence.realized_pnl[0].1 = dec!(9.89);
        compare_fee_bearing_pnl(&evidence, &instruments, &fills).unwrap();

        let mut altered = evidence.clone();
        altered.positions[0].average_entry_price = dec!(100.10010010010010010010010011);
        assert_eq!(
            compare_fee_bearing_pnl(&altered, &instruments, &fills),
            Err(E::RealizedPnlMismatch)
        );
        let mut altered = evidence.clone();
        altered.realized_pnl[0].1 = dec!(9.890000000000000000000000001);
        assert_eq!(
            compare_fee_bearing_pnl(&altered, &instruments, &fills),
            Err(E::RealizedPnlMismatch)
        );

        let mut open = evidence.clone();
        open.fee_valuation
            .as_mut()
            .unwrap()
            .decisions
            .as_mut()
            .unwrap()
            .truncate(1);
        assert_eq!(
            compare_fee_bearing_pnl(&open, &instruments, &fills[..1]),
            Err(E::RealizedPnlMismatch)
        );

        let mut partial = fills.clone();
        partial[1].quantity = dec!(0.5);
        assert_eq!(
            compare_fee_bearing_pnl(&evidence, &instruments, &partial),
            Err(E::RealizedPnlMismatch)
        );
        let mut added_buy = fills.clone();
        added_buy[1].side = Side::Buy;
        assert_eq!(
            compare_fee_bearing_pnl(&evidence, &instruments, &added_buy),
            Err(E::Arithmetic)
        );
        let mut base_sell = fills.clone();
        base_sell[1].fee_currency = Some("BTC".into());
        assert_eq!(
            compare_fee_bearing_pnl(&evidence, &instruments, &base_sell),
            Err(E::Execution)
        );
    }

    #[test]
    fn accumulated_rounding_matches_actual_ledger_after_multiple_acquisitions_and_partial_sales() {
        use apexes_backtest::ledger::PortfolioLedger;
        let (_, instruments, templates) = fixture();
        let mut ledger = PortfolioLedger::new(
            instruments
                .iter()
                .map(|i| (i.symbol.clone(), i.clone()))
                .collect(),
            HashMap::from([("BTC".into(), dec!(0)), ("USDT".into(), dec!(1000))]),
        );
        let mut fills = Vec::new();
        // Two different acquisition prices; one partial profit and a final
        // loss. The gross shadow average remains exactly representable.
        for (i, (side, quantity, price, fee, asset)) in [
            (Side::Buy, dec!(1), dec!(100), dec!(0.001), "BTC"),
            (Side::Buy, dec!(1), dec!(102), dec!(0.001), "BTC"),
            (Side::Sell, dec!(0.5), dec!(110), dec!(0.055), "USDT"),
            (Side::Sell, dec!(1.498), dec!(90), dec!(0.13482), "USDT"),
        ]
        .into_iter()
        .enumerate()
        {
            let mut f = templates[0].clone();
            f.id = FillId(Uuid::new_v4());
            f.order_id = OrderId(Uuid::new_v4());
            f.filled_at = DateTime::from_timestamp(1_800_000_001 + i as i64, 0).unwrap();
            f.side = side;
            f.quantity = quantity;
            f.price = price;
            f.fee = fee;
            f.fee_currency = Some(asset.into());
            ledger.observe_spot_price(&f.symbol, f.filled_at, f.price);
            ledger.apply_fill(&f).unwrap();
            fills.push(f);
            if i < 3 {
                let open = ledger.inspect_evidence().unwrap();
                compare_fee_bearing_pnl(&open, &instruments, &fills).unwrap();
                let mut changed = open.clone();
                changed.positions[0].average_entry_price += dec!(0.00000000000000000000000001);
                assert_eq!(
                    compare_fee_bearing_pnl(&changed, &instruments, &fills),
                    Err(E::RealizedPnlMismatch)
                );
                let mut changed = open.clone();
                changed.positions[0].quantity += dec!(0.0001);
                assert_eq!(
                    compare_fee_bearing_pnl(&changed, &instruments, &fills),
                    Err(E::RealizedPnlMismatch)
                );
            }
        }
        let captured = ledger.inspect_evidence().unwrap();
        assert_eq!(captured.positions[0].quantity, dec!(0));
        assert_eq!(
            captured.balances,
            vec![("BTC".into(), dec!(0)), ("USDT".into(), dec!(987.63018))]
        );
        compare_fee_bearing_pnl(&captured, &instruments, &fills).unwrap();
        let mut altered = captured.clone();
        altered.realized_pnl[0].1 += dec!(0.000000000000000000000001);
        assert_eq!(
            compare_fee_bearing_pnl(&altered, &instruments, &fills),
            Err(E::RealizedPnlMismatch)
        );
        let mut altered = captured.clone();
        altered.positions[0].average_entry_price += dec!(0.000000000000000000000001);
        assert_eq!(
            compare_fee_bearing_pnl(&altered, &instruments, &fills),
            Err(E::RealizedPnlMismatch)
        );
    }

    #[test]
    fn rounded_base_sell_fees_match_actual_ledger_including_fee_consumed_flat_close() {
        use apexes_backtest::ledger::PortfolioLedger;
        let (_, instruments, templates) = fixture();
        let mut ledger = PortfolioLedger::new(
            instruments
                .iter()
                .map(|i| (i.symbol.clone(), i.clone()))
                .collect(),
            HashMap::from([("BTC".into(), dec!(0)), ("USDT".into(), dec!(1000))]),
        );
        let mut fills = Vec::new();
        let basis = dec!(100) / dec!(0.999);
        let mut expected_realized = Decimal::ZERO;
        for (i, (side, quantity, price, fee, owned, cash)) in [
            (
                Side::Buy,
                dec!(1),
                dec!(100),
                dec!(0.001),
                dec!(0.999),
                dec!(900),
            ),
            (
                Side::Sell,
                dec!(0.5),
                dec!(110),
                dec!(0.0005),
                dec!(0.4985),
                dec!(955),
            ),
            (
                Side::Sell,
                dec!(0.498),
                dec!(90),
                dec!(0.0005),
                dec!(0),
                dec!(999.82),
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let mut f = templates[0].clone();
            f.id = FillId(Uuid::new_v4());
            f.order_id = OrderId(Uuid::new_v4());
            f.filled_at = DateTime::from_timestamp(1_800_000_001 + i as i64, 0).unwrap();
            f.side = side;
            f.quantity = quantity;
            f.price = price;
            f.fee = fee;
            f.fee_currency = Some("BTC".into());
            ledger.observe_spot_price(&f.symbol, f.filled_at, price);
            ledger.apply_fill(&f).unwrap();
            fills.push(f);
            let retained = ledger.inspect_evidence().unwrap();
            assert_eq!(retained.positions[0].quantity, owned);
            assert_eq!(retained.positions[0].average_entry_price, basis);
            assert_eq!(
                retained.balances,
                vec![("BTC".into(), owned), ("USDT".into(), cash)]
            );
            if side == Side::Sell {
                expected_realized += (price - basis) * quantity;
                expected_realized -= basis * fee;
                assert_eq!(
                    retained.realized_pnl,
                    vec![("BTCUSDT".into(), expected_realized)]
                );
            }
            if i < 2 {
                compare_fee_bearing_pnl(&retained, &instruments, &fills).unwrap();
                if side == Side::Sell {
                    let mut changed = retained.clone();
                    changed.realized_pnl[0].1 += dec!(0.000000000000000000000001);
                    assert_eq!(
                        compare_fee_bearing_pnl(&changed, &instruments, &fills),
                        Err(E::RealizedPnlMismatch)
                    );
                } else {
                    let mut changed = retained.clone();
                    changed.realized_pnl.push(("BTCUSDT".into(), Decimal::ZERO));
                    assert_eq!(
                        compare_fee_bearing_pnl(&changed, &instruments, &fills),
                        Err(E::RealizedPnlMismatch)
                    );
                }
            }
        }
        let captured = ledger.inspect_evidence().unwrap();
        compare_fee_bearing_pnl(&captured, &instruments, &fills).unwrap();
        let fees = captured.fee_valuation.as_ref().unwrap();
        let account = &fees.accounts[0];
        assert_eq!(account.gross_quantity, dec!(0.002));
        assert_eq!(account.gross_realized, dec!(0.02));
        assert_eq!(account.historical_fee, dec!(0.2));
        assert_eq!(account.fees, vec![("BTC".into(), dec!(0.002))]);
        assert_eq!(
            account.gross_realized + account.gross_quantity * (dec!(90) - account.entry)
                - dec!(0.18),
            dec!(-0.18)
        );
        let decisions = fees.decisions.as_ref().unwrap();
        assert_eq!(decisions.len(), 3);
        for (decision, expected) in decisions.iter().zip([dec!(0.1), dec!(0.055), dec!(0.045)]) {
            assert_eq!(decision.source, FeeDecisionSource::Base);
            assert_eq!(decision.asset, "BTC");
            assert_eq!(decision.value, Some(expected));
            assert!(!decision.external_fee);
        }
        let mut altered = captured.clone();
        altered.realized_pnl[0].1 += basis * fills[2].fee;
        assert_eq!(
            compare_fee_bearing_pnl(&altered, &instruments, &fills),
            Err(E::RealizedPnlMismatch)
        );
        let mut altered = captured.clone();
        altered.positions[0].quantity = dec!(0.0005);
        assert_eq!(
            compare_fee_bearing_pnl(&altered, &instruments, &fills),
            Err(E::RealizedPnlMismatch)
        );
        let mut overdraw = fills.clone();
        overdraw[2].fee = dec!(0.0006);
        assert_eq!(
            compare_fee_bearing_pnl(&captured, &instruments, &overdraw),
            Err(E::Execution)
        );
    }

    #[test]
    fn refuses_inexact_cost_and_unowned_base_fee() {
        let mut inventory = Inventory::default();
        assert_eq!(inventory.buy(dec!(3), dec!(1)), Err(E::Arithmetic));
        let mut inventory = Inventory::default();
        inventory.buy(dec!(1), dec!(100)).unwrap();
        assert_eq!(
            inventory.sell(dec!(1), dec!(100), dec!(0.01)),
            Err(E::Execution)
        );
    }
}
