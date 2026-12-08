//! F03.02 — shared, conservative trade-volume accounting for resting orders.

use super::*;
use apexes_core::TradeEvent;

impl RestingOrder {
    fn eligible(&self, trade: &TradeEvent) -> bool {
        trade.timestamp >= self.order.created_at
            && self.order.price.is_some_and(|price| match self.order.side {
                Side::Buy => trade.price <= price,
                Side::Sell => trade.price >= price,
            })
    }

    fn maker_fill(
        &mut self,
        quantity: Decimal,
        now: DateTime<Utc>,
        cost: &CostModel,
        ids: &mut MatchingIds,
    ) -> Option<Fill> {
        let price = self.order.price?;
        if quantity <= Decimal::ZERO {
            return None;
        }
        self.remaining_quantity -= quantity;
        self.order.filled_quantity += quantity;
        self.order.updated_at = now;
        self.order.status = if self.remaining_quantity.is_zero() {
            OrderStatus::Filled
        } else {
            OrderStatus::PartiallyFilled
        };
        Some(Fill {
            id: ids.fill(),
            order_id: self.order_id,
            symbol: self.order.symbol.clone(),
            venue: self.order.venue,
            side: self.order.side,
            price,
            quantity,
            fee: cost.fee_for_fill(self.order.venue, FillLiquidity::Maker, price * quantity),
            fee_currency: None,
            filled_at: now,
            leverage: self.order.leverage,
            margin_mode: self.order.margin_mode,
        })
    }
}

fn maker_side(orders: &[RestingOrder], trade: &TradeEvent) -> Option<Side> {
    match trade.side {
        Some(Side::Buy) => Some(Side::Sell),
        Some(Side::Sell) => Some(Side::Buy),
        None => {
            let mut sides = orders
                .iter()
                .filter(|o| o.eligible(trade))
                .map(|o| o.order.side);
            let side = sides.next()?;
            sides.all(|candidate| candidate == side).then_some(side)
        }
    }
}

#[derive(Default)]
struct TradeBudget {
    remaining: Decimal,
    external_spent: HashMap<u64, Decimal>,
}

impl TradeBudget {
    fn allocate(&mut self, order: &mut RestingOrder) -> Decimal {
        // Cumulative at-or-better estimates from the same book revision
        // share external credit. Across revisions the retained observations
        // do not establish overlap. Conservatively charge distinct cohorts
        // from the one remaining print budget; never reuse an own fill.
        if !order.external_ahead_remaining.is_zero() {
            let prior = self
                .external_spent
                .get(&order.queue_revision)
                .copied()
                .unwrap_or_default();
            order.external_ahead_remaining -= order.external_ahead_remaining.min(prior);
            let external = order.external_ahead_remaining.min(self.remaining);
            order.external_ahead_remaining -= external;
            self.remaining -= external;
            if !external.is_zero() {
                *self.external_spent.entry(order.queue_revision).or_default() += external;
            }
        }
        let quantity = order.remaining_quantity.min(self.remaining);
        self.remaining -= quantity;
        quantity
    }
}

impl MatchingEngine {
    pub(super) fn fill_resting_orders(
        orders: &mut Vec<RestingOrder>,
        trade: &TradeEvent,
        now: DateTime<Utc>,
        cost_model: &CostModel,
        ids: &mut MatchingIds,
        check: &mut Option<&mut apexes_strategy::order_executor::SimulatedRestingCheck<'_>>,
    ) -> Vec<(OrderId, Vec<Fill>)> {
        if trade.quantity <= Decimal::ZERO || trade.price <= Decimal::ZERO || trade.timestamp > now
        {
            return Vec::new();
        }
        let Some(side) = maker_side(orders, trade) else {
            return Vec::new();
        };
        // Stable sort preserves FIFO admission order at equal prices.
        orders.sort_by(|a, b| match (a.order.side, b.order.side) {
            (Side::Buy, Side::Buy) => b.order.price.cmp(&a.order.price),
            (Side::Sell, Side::Sell) => a.order.price.cmp(&b.order.price),
            (Side::Buy, Side::Sell) => std::cmp::Ordering::Less,
            (Side::Sell, Side::Buy) => std::cmp::Ordering::Greater,
        });
        let mut budget = TradeBudget {
            remaining: trade.quantity,
            ..Default::default()
        };
        let mut results = Vec::new();
        for order in orders
            .iter_mut()
            .filter(|o| o.order.side == side && o.eligible(trade))
        {
            let quantity = budget.allocate(order);
            let mut candidate = order.clone();
            if let Some(fill) = candidate.maker_fill(quantity, now, cost_model, ids) {
                if let Some(check) = check.as_deref_mut()
                    && let Err(reason) = check(
                        order.order_id,
                        std::slice::from_ref(&fill),
                        candidate.remaining_quantity.is_zero(),
                    )
                {
                    // Cancel the unfundable order. Its rejected quantity
                    // remains available to later price-time orders.
                    budget.remaining += quantity;
                    order.remaining_quantity = Decimal::ZERO;
                    tracing::warn!(order_id = %order.order_id.0, %reason, "simulated resting fill rejected");
                    continue;
                }
                *order = candidate;
                results.push((order.order_id, vec![fill]));
            }
        }
        orders.retain(|o| !o.remaining_quantity.is_zero());
        results
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{AssetClass, PriceLevel};
    use apexes_strategy::OrderRouting;
    use chrono::TimeDelta;
    use rust_decimal_macros::dec;

    fn engine(factor: Decimal) -> MatchingEngine {
        MatchingEngine::new(
            CostModel {
                fee_schedule: Box::new(crate::cost_model::FlatFeeSchedule {
                    maker_bps: dec!(5),
                    taker_bps: dec!(20),
                }),
                funding_rate_bps: None,
            },
            factor,
        )
    }

    fn intent(side: Side, price: Decimal, quantity: Decimal) -> OrderIntent {
        OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side,
            order_type: OrderType::Limit,
            quantity,
            price: Some(price),
            stop_price: None,
            execution_algo: None,
            routing: OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        }
    }

    fn snapshot(engine: &mut MatchingEngine, at: DateTime<Utc>, quantity: Decimal, sequence: u64) {
        engine.on_depth_update(&DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bids: vec![PriceLevel {
                price: dec!(100),
                quantity,
            }],
            asks: vec![PriceLevel {
                price: dec!(110),
                quantity: dec!(10),
            }],
            sequence: Some(sequence),
            source_range: None,
            is_snapshot: true,
            timestamp: at,
        });
    }

    fn trade(
        at: DateTime<Utc>,
        price: Decimal,
        quantity: Decimal,
        side: Option<Side>,
    ) -> TradeEvent {
        TradeEvent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            price,
            quantity,
            side,
            trade_id: None,
            timestamp: at,
        }
    }

    #[test]
    fn rejected_direct_crossing_does_not_consume_depth() {
        let mut e = engine(dec!(0));
        let at = Utc::now();
        snapshot(&mut e, at, dec!(10), 1);
        let mut order = intent(Side::Sell, dec!(90), dec!(10));
        order.asset_class = AssetClass::Perpetual;
        order.leverage = Some(dec!(2));
        let mut guard = |_: &[Fill], _: Decimal| Err("unfunded margin".into());
        assert!(e.submit_direct_checked(&order, at, &mut guard).is_err());
        let mut accept = |fills: &[Fill], remaining: Decimal| {
            assert_eq!(remaining, Decimal::ZERO);
            assert_eq!(fills[0].quantity, dec!(10));
            Ok(())
        };
        let (order, fills) = e.submit_direct_checked(&order, at, &mut accept).unwrap();
        assert_eq!(order.status, OrderStatus::Filled);
        assert_eq!(fills[0].price, dec!(100));
    }

    #[test]
    fn rejected_maker_does_not_consume_other_orders_print_budget() {
        let mut e = engine(dec!(0));
        let at = Utc::now();
        let first = e
            .submit_limit_order(&intent(Side::Buy, dec!(100), dec!(1)), at)
            .unwrap();
        let second = e
            .submit_limit_order(&intent(Side::Buy, dec!(100), dec!(1)), at)
            .unwrap();
        let t = at + TimeDelta::seconds(1);
        let mut guard = |id: OrderId, _: &[Fill], _: bool| {
            if id == first.id {
                Err("unfundable".into())
            } else {
                Ok(())
            }
        };
        let fills = e.on_trade_event_checked(
            &trade(t, dec!(100), dec!(1), Some(Side::Sell)),
            t,
            Some(&mut guard),
        );
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].0, second.id);
        assert_eq!(fills[0].1[0].quantity, dec!(1));
        assert!(!e.is_working(first.id));
        assert!(!e.is_working(second.id));
    }

    #[test]
    fn rejected_crossing_stop_limit_leaves_depth_for_next_order() {
        let mut e = engine(dec!(0));
        let at = Utc::now();
        snapshot(&mut e, at, dec!(10), 1);
        let mut stop = intent(Side::Buy, dec!(110), dec!(10));
        stop.order_type = OrderType::StopLimit;
        stop.stop_price = Some(dec!(105));
        let first = e.submit_stop_order(&stop, at).unwrap();
        let second = e.submit_stop_order(&stop, at).unwrap();
        let t = at + TimeDelta::seconds(1);
        let mut guard = |id: OrderId, _: &[Fill], _: bool| {
            if id == first.id {
                Err("unfundable".into())
            } else {
                Ok(())
            }
        };
        let fills = e.on_trade_event_checked(
            &trade(t, dec!(105), dec!(1), Some(Side::Buy)),
            t,
            Some(&mut guard),
        );
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].0, second.id);
        assert_eq!(fills[0].1[0].quantity, dec!(10));
        assert!(!e.is_working(first.id));
        assert!(!e.is_working(second.id));
    }

    #[test]
    fn limit_budget_uses_larger_fee_and_price_bound() {
        let e = engine(dec!(0));
        assert_eq!(
            e.simulated_buy_budget(&intent(Side::Buy, dec!(100), dec!(2)), Utc::now())
                .unwrap(),
            dec!(200.4)
        );
    }

    #[test]
    fn external_queue_and_fills_share_one_print_budget() {
        let mut e = engine(dec!(1));
        let at = Utc::now();
        snapshot(&mut e, at, dec!(10), 1);
        let first = e
            .submit_limit_order(&intent(Side::Buy, dec!(100), dec!(1)), at)
            .unwrap();
        let later = at + TimeDelta::seconds(1);
        snapshot(&mut e, later, dec!(0), 2);
        let second = e
            .submit_limit_order(&intent(Side::Buy, dec!(100), dec!(10)), later)
            .unwrap();
        let t = later + TimeDelta::seconds(1);
        let fills = e.on_trade_event(&trade(t, dec!(100), dec!(11), Some(Side::Sell)), t);
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].0, first.id);
        assert_eq!(fills[0].1[0].quantity, dec!(1));
        let t = t + TimeDelta::seconds(1);
        let fills = e.on_trade_event(&trade(t, dec!(100), dec!(2), Some(Side::Sell)), t);
        assert_eq!(fills[0].0, second.id);
        assert_eq!(fills[0].1[0].quantity, dec!(2));
        assert_eq!(fills[0].1[0].fee, dec!(0.1));
    }

    #[test]
    fn shared_queue_depletion_is_not_charged_twice() {
        let mut e = engine(dec!(1));
        let at = Utc::now();
        snapshot(&mut e, at, dec!(10), 1);
        let first = e
            .submit_limit_order(&intent(Side::Buy, dec!(100), dec!(2)), at)
            .unwrap();
        let second = e
            .submit_limit_order(&intent(Side::Buy, dec!(100), dec!(3)), at)
            .unwrap();
        let t = at + TimeDelta::seconds(1);
        let fills = e.on_trade_event(&trade(t, dec!(100), dec!(13), Some(Side::Sell)), t);
        assert_eq!(fills.len(), 2);
        assert_eq!(fills[0].0, first.id);
        assert_eq!(fills[0].1[0].quantity, dec!(2));
        assert_eq!(fills[1].0, second.id);
        assert_eq!(fills[1].1[0].quantity, dec!(1));
        let t = t + TimeDelta::seconds(1);
        let fills = e.on_trade_event(&trade(t, dec!(100), dec!(2), Some(Side::Sell)), t);
        assert_eq!(fills[0].0, second.id);
        assert_eq!(fills[0].1[0].quantity, dec!(2));
        assert!(!e.is_working(second.id));
    }

    #[test]
    fn better_price_precedes_earlier_worse_price_on_both_sides() {
        for (side, aggressor, worse, better, price) in [
            (Side::Buy, Side::Sell, dec!(98), dec!(100), dec!(98)),
            (Side::Sell, Side::Buy, dec!(112), dec!(110), dec!(112)),
        ] {
            let mut e = engine(dec!(0));
            let at = Utc::now();
            let first = e
                .submit_limit_order(&intent(side, worse, dec!(1)), at)
                .unwrap();
            let second = e
                .submit_limit_order(&intent(side, better, dec!(1)), at)
                .unwrap();
            let t = at + TimeDelta::seconds(1);
            let fills = e.on_trade_event(&trade(t, price, dec!(1), Some(aggressor)), t);
            assert_eq!(fills.len(), 1);
            assert_eq!(fills[0].0, second.id);
            assert!(e.is_working(first.id));
        }
    }

    #[test]
    fn wrong_side_ambiguous_and_noncausal_prints_do_not_fill() {
        let mut e = engine(dec!(0));
        let at = Utc::now();
        let buy = e
            .submit_limit_order(&intent(Side::Buy, dec!(100), dec!(1)), at)
            .unwrap();
        let t = at + TimeDelta::seconds(1);
        for event in [
            trade(t, dec!(100), dec!(1), Some(Side::Buy)),
            trade(
                at - TimeDelta::seconds(1),
                dec!(100),
                dec!(1),
                Some(Side::Sell),
            ),
            trade(
                t + TimeDelta::seconds(1),
                dec!(100),
                dec!(1),
                Some(Side::Sell),
            ),
            trade(t, dec!(100), dec!(0), Some(Side::Sell)),
        ] {
            assert!(e.on_trade_event(&event, t).is_empty());
        }
        let sell = e
            .submit_limit_order(&intent(Side::Sell, dec!(100), dec!(1)), at)
            .unwrap();
        assert!(
            e.on_trade_event(&trade(t, dec!(100), dec!(1), None), t)
                .is_empty()
        );
        let fills = e.on_trade_event(&trade(t, dec!(100), dec!(1), Some(Side::Sell)), t);
        assert_eq!(fills[0].0, buy.id);
        assert!(e.is_working(sell.id));
    }

    fn revision_snapshot(
        engine: &mut MatchingEngine,
        at: DateTime<Utc>,
        sequence: u64,
        side: Side,
        quantity: Decimal,
        worse_quantity: Decimal,
    ) {
        let (best, worse, opposite) = match side {
            Side::Buy => (dec!(100), dec!(99), dec!(110)),
            Side::Sell => (dec!(110), dec!(111), dec!(100)),
        };
        let levels = vec![
            PriceLevel {
                price: best,
                quantity,
            },
            PriceLevel {
                price: worse,
                quantity: worse_quantity,
            },
        ];
        let opposite = vec![PriceLevel {
            price: opposite,
            quantity: dec!(20),
        }];
        let (bids, asks) = if side == Side::Buy {
            (levels, opposite)
        } else {
            (opposite, levels)
        };
        engine.on_depth_update(&DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bids,
            asks,
            sequence: Some(sequence),
            source_range: None,
            is_snapshot: true,
            timestamp: at,
        });
    }

    fn prices(side: Side) -> (Decimal, Decimal, Side) {
        match side {
            Side::Buy => (dec!(100), dec!(99), Side::Sell),
            Side::Sell => (dec!(110), dec!(111), Side::Buy),
        }
    }

    fn remaining(engine: &MatchingEngine, id: OrderId) -> (Decimal, Decimal, u64) {
        let order = engine
            .resting_orders
            .values()
            .flatten()
            .find(|order| order.order_id == id)
            .unwrap();
        (
            order.remaining_quantity,
            order.external_ahead_remaining,
            order.queue_revision,
        )
    }

    #[test]
    fn changed_snapshot_does_not_assume_cross_cohort_overlap() {
        for side in [Side::Buy, Side::Sell] {
            let (price, _, aggressor) = prices(side);
            let at = Utc::now();
            let mut e = engine(dec!(1));
            revision_snapshot(&mut e, at, 1, side, dec!(5), dec!(1));
            let a = e
                .submit_limit_order(&intent(side, price, dec!(1)), at)
                .unwrap();
            let t = at + TimeDelta::seconds(1);
            revision_snapshot(&mut e, t, 2, side, dec!(4), dec!(1));
            let b = e
                .submit_limit_order(&intent(side, price, dec!(2)), t)
                .unwrap();
            assert_ne!(remaining(&e, a.id).2, remaining(&e, b.id).2);
            let t = t + TimeDelta::seconds(1);
            // 5 external, 1 own, 2 external in the new cohort.
            let fills = e.on_trade_event(&trade(t, price, dec!(8), Some(aggressor)), t);
            assert_eq!(fills.len(), 1);
            assert_eq!(fills[0].0, a.id);
            assert_eq!(fills[0].1[0].quantity, dec!(1));
            assert_eq!(remaining(&e, b.id).0, dec!(2));
            assert_eq!(remaining(&e, b.id).1, dec!(2));
            let t = t + TimeDelta::seconds(1);
            assert!(
                e.on_trade_event(&trade(t, price, dec!(2), Some(aggressor)), t)
                    .is_empty()
            );
            let t = t + TimeDelta::seconds(1);
            let fills = e.on_trade_event(&trade(t, price, dec!(2), Some(aggressor)), t);
            assert_eq!(fills[0].0, b.id);
            assert_eq!(fills[0].1[0].quantity, dec!(2));
            assert!(!e.is_working(b.id));
        }
    }

    #[test]
    fn unchanged_snapshot_cohort_shares_at_or_better_queue_credit() {
        for side in [Side::Buy, Side::Sell] {
            let (better, worse, aggressor) = prices(side);
            let at = Utc::now();
            let mut e = engine(dec!(1));
            revision_snapshot(&mut e, at, 1, side, dec!(3), dec!(2));
            let a = e
                .submit_limit_order(&intent(side, worse, dec!(2)), at)
                .unwrap();
            let b = e
                .submit_limit_order(&intent(side, better, dec!(1)), at)
                .unwrap();
            assert_eq!(remaining(&e, a.id).2, remaining(&e, b.id).2);
            let t = at + TimeDelta::seconds(1);
            // 3 external at better, 1 own, 2 more external at worse, 1 own.
            let fills = e.on_trade_event(&trade(t, worse, dec!(7), Some(aggressor)), t);
            assert_eq!(fills.len(), 2);
            assert_eq!(fills[0].0, b.id);
            assert_eq!(fills[1].0, a.id);
            assert_eq!(fills[0].1[0].quantity, dec!(1));
            assert_eq!(fills[1].1[0].quantity, dec!(1));
            assert_eq!(remaining(&e, a.id).0, dec!(1));
            assert_eq!(remaining(&e, a.id).1, dec!(0));
        }
    }

    #[test]
    fn credit_survives_interleaved_cohorts_in_price_time_order() {
        for side in [Side::Buy, Side::Sell] {
            let (better, worse, aggressor) = prices(side);
            let at = Utc::now();
            let mut e = engine(dec!(1));
            revision_snapshot(&mut e, at, 1, side, dec!(3), dec!(2));
            let a = e
                .submit_limit_order(&intent(side, better, dec!(1)), at)
                .unwrap();
            let c = e
                .submit_limit_order(&intent(side, worse, dec!(1)), at)
                .unwrap();
            let t = at + TimeDelta::seconds(1);
            revision_snapshot(&mut e, t, 2, side, dec!(2), dec!(2));
            let b = e
                .submit_limit_order(&intent(side, better, dec!(1)), t)
                .unwrap();
            let t = t + TimeDelta::seconds(1);
            // Price-time A,B,C. Old cohort spends 3+2, new cohort 2.
            let fills = e.on_trade_event(&trade(t, worse, dec!(10), Some(aggressor)), t);
            assert_eq!(
                fills.iter().map(|f| f.0).collect::<Vec<_>>(),
                vec![a.id, b.id, c.id]
            );
            assert!(fills.iter().all(|f| f.1[0].quantity == dec!(1)));
            assert!(e.resting_orders.values().all(Vec::is_empty));
        }
    }

    #[test]
    fn rejected_own_fill_does_not_create_extra_external_credit() {
        let side = Side::Buy;
        let at = Utc::now();
        let mut e = engine(dec!(1));
        revision_snapshot(&mut e, at, 1, side, dec!(3), dec!(2));
        let a = e
            .submit_limit_order(&intent(side, dec!(100), dec!(1)), at)
            .unwrap();
        let c = e
            .submit_limit_order(&intent(side, dec!(99), dec!(1)), at)
            .unwrap();
        let t = at + TimeDelta::seconds(1);
        revision_snapshot(&mut e, t, 2, side, dec!(2), dec!(2));
        let b = e
            .submit_limit_order(&intent(side, dec!(100), dec!(1)), t)
            .unwrap();
        let t = t + TimeDelta::seconds(1);
        let mut guard = |id: OrderId, _: &[Fill], _: bool| {
            if id == a.id {
                Err("unfundable".into())
            } else {
                Ok(())
            }
        };
        let fills = e.on_trade_event_checked(
            &trade(t, dec!(99), dec!(8), Some(Side::Sell)),
            t,
            Some(&mut guard),
        );
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].0, b.id);
        assert_eq!(remaining(&e, c.id).1, dec!(0));
        assert_eq!(remaining(&e, c.id).0, dec!(1));
        assert!(!e.is_working(a.id));
        let t = t + TimeDelta::seconds(1);
        assert_eq!(
            e.on_trade_event(&trade(t, dec!(99), dec!(1), Some(Side::Sell)), t)[0].0,
            c.id
        );
    }

    #[test]
    fn opposite_side_delta_preserves_credit_and_same_side_delta_separates_it() {
        for side in [Side::Buy, Side::Sell] {
            let (price, _, aggressor) = prices(side);
            let at = Utc::now();
            let mut e = engine(dec!(1));
            revision_snapshot(&mut e, at, 1, side, dec!(3), dec!(1));
            let a = e
                .submit_limit_order(&intent(side, price, dec!(1)), at)
                .unwrap();
            let t = at + TimeDelta::seconds(1);
            let mut delta = DepthUpdate {
                source: None,
                asset_class: None,
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                bids: vec![],
                asks: vec![],
                sequence: Some(2),
                source_range: None,
                is_snapshot: false,
                timestamp: t,
            };
            let opposite = PriceLevel {
                price: if side == Side::Buy {
                    dec!(110)
                } else {
                    dec!(100)
                },
                quantity: dec!(19),
            };
            if side == Side::Buy {
                delta.asks.push(opposite);
            } else {
                delta.bids.push(opposite);
            }
            e.on_depth_update(&delta);
            let b = e
                .submit_limit_order(&intent(side, price, dec!(1)), t)
                .unwrap();
            assert_eq!(remaining(&e, a.id).2, remaining(&e, b.id).2);
            let t = t + TimeDelta::seconds(1);
            delta.sequence = Some(3);
            delta.timestamp = t;
            delta.bids.clear();
            delta.asks.clear();
            let updated = PriceLevel {
                price,
                quantity: dec!(2),
            };
            if side == Side::Buy {
                delta.bids.push(updated);
            } else {
                delta.asks.push(updated);
            }
            e.on_depth_update(&delta);
            let c = e
                .submit_limit_order(&intent(side, price, dec!(1)), t)
                .unwrap();
            assert_ne!(remaining(&e, b.id).2, remaining(&e, c.id).2);
            let t = t + TimeDelta::seconds(1);
            let fills = e.on_trade_event(&trade(t, price, dec!(5), Some(aggressor)), t);
            assert_eq!(
                fills.iter().map(|f| f.0).collect::<Vec<_>>(),
                vec![a.id, b.id]
            );
            assert_eq!(remaining(&e, c.id).1, dec!(2));
        }
    }

    #[test]
    fn same_side_taker_overlay_creates_new_cohort() {
        for side in [Side::Buy, Side::Sell] {
            let (price, _, aggressor) = prices(side);
            let at = Utc::now();
            let mut e = engine(dec!(1));
            revision_snapshot(&mut e, at, 1, side, dec!(5), dec!(1));
            let a = e
                .submit_limit_order(&intent(side, price, dec!(1)), at)
                .unwrap();
            let mut taker = intent(aggressor, price, dec!(2));
            taker.order_type = OrderType::Market;
            taker.price = None;
            let t = at + TimeDelta::seconds(1);
            e.submit_market_order(&taker, t).unwrap();
            let b = e
                .submit_limit_order(&intent(side, price, dec!(1)), t)
                .unwrap();
            assert_eq!(remaining(&e, a.id).1, dec!(5));
            assert_eq!(remaining(&e, b.id).1, dec!(3));
            assert_ne!(remaining(&e, a.id).2, remaining(&e, b.id).2);
            let t = t + TimeDelta::seconds(1);
            let fills = e.on_trade_event(&trade(t, price, dec!(7), Some(aggressor)), t);
            assert_eq!(fills.len(), 1);
            assert_eq!(fills[0].0, a.id);
            assert_eq!(remaining(&e, b.id).1, dec!(2));
        }
    }

    #[test]
    fn zero_queue_factor_preserves_fifo_across_revisions() {
        let at = Utc::now();
        let mut e = engine(dec!(0));
        revision_snapshot(&mut e, at, 1, Side::Buy, dec!(10), dec!(5));
        let a = e
            .submit_limit_order(&intent(Side::Buy, dec!(100), dec!(1)), at)
            .unwrap();
        let t = at + TimeDelta::seconds(1);
        revision_snapshot(&mut e, t, 2, Side::Buy, dec!(20), dec!(5));
        let b = e
            .submit_limit_order(&intent(Side::Buy, dec!(100), dec!(1)), t)
            .unwrap();
        let t = t + TimeDelta::seconds(1);
        let fills = e.on_trade_event(&trade(t, dec!(100), dec!(2), Some(Side::Sell)), t);
        assert_eq!(
            fills.iter().map(|f| f.0).collect::<Vec<_>>(),
            vec![a.id, b.id]
        );
    }
}
