//! F02.01: rebuild strategy-owned Spot inventory from durable executions.
//! Never infer a position or cost basis from the account's wallet alone.
use crate::recovery_ledger::{exact_add, exact_mul};
use apexes_core::{AssetClass, Fill, Instrument, Side};
use apexes_strategy::Position;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use std::collections::{HashMap, HashSet};

/// Account-level amounts; neither of these implies strategy ownership.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SpotWalletBalance {
    pub free: Decimal,
    pub locked: Decimal,
}

#[derive(Debug, thiserror::Error)]
pub enum SpotRecoveryError {
    #[error(
        "spot inventory recovery requires a quiescent account; reconcile/cancel working orders first"
    )]
    WorkingOrders,
    #[error("unsupported or ambiguous spot instrument configuration: {0}")]
    Instrument(String),
    #[error("invalid or unattributable persisted spot fill for {0}")]
    InvalidFill(String),
    #[error("persisted sells exceed strategy-owned inventory for {0}")]
    UnownedSale(String),
    #[error("account has less inventory than the strategy owns for {0}")]
    InventoryShortfall(String),
    #[error("relevant account asset {0} has locked balance; reconcile reservations before startup")]
    LockedBalance(String),
    #[error("invalid spot wallet amount for {0}")]
    InvalidBalance(String),
    #[error("missing explicit spot wallet row for {0}")]
    MissingBalance(String),
    #[error("unrepresentable spot inventory arithmetic for {0}")]
    Arithmetic(String),
    #[error("duplicate or unordered persisted spot fill for {0}")]
    FillSequence(String),
}

/// Return only positions attributable to this strategy's durable fills.
/// Account balances must be supplied independently and must not be
/// credited/debited again when these positions seed the live ledger.
pub fn recover_spot_positions(
    instruments: &[Instrument],
    fills: &[Fill],
    wallet: &HashMap<String, SpotWalletBalance>,
    has_working_orders: bool,
) -> Result<HashMap<String, Position>, SpotRecoveryError> {
    recover(instruments, fills, wallet, has_working_orders, false)
}

/// Strict promoted reconstruction. Every selected wallet row is explicit,
/// every positive fee has a named asset, and the supplied execution prefix
/// is unique and causally ordered. Equal timestamps retain durable source
/// ordering (exchange trade ID ordering is checked by the OMS source).
pub(crate) fn recover_promoted_positions(
    instruments: &[Instrument],
    fills: &[Fill],
    wallet: &HashMap<String, SpotWalletBalance>,
    observed_at: DateTime<Utc>,
) -> Result<HashMap<String, Position>, SpotRecoveryError> {
    if fills.iter().any(|f| f.filled_at > observed_at) {
        return Err(SpotRecoveryError::FillSequence("future execution".into()));
    }
    recover(instruments, fills, wallet, false, true)
}

fn recover(
    instruments: &[Instrument],
    fills: &[Fill],
    wallet: &HashMap<String, SpotWalletBalance>,
    has_working_orders: bool,
    strict: bool,
) -> Result<HashMap<String, Position>, SpotRecoveryError> {
    if has_working_orders {
        return Err(SpotRecoveryError::WorkingOrders);
    }
    let mut by_symbol = HashMap::new();
    let mut bases = HashSet::new();
    let mut quotes = HashSet::new();
    for i in instruments {
        let (Some(base), Some(quote)) = (&i.base_currency, &i.quote_currency) else {
            return Err(SpotRecoveryError::Instrument(i.symbol.clone()));
        };
        // One position per base and independent quote capital. Mixed
        // base/quote attribution needs the asset ledger in F02.03/F02.05.
        if i.asset_class != AssetClass::Spot
            || base == quote
            || i.multiplier != Decimal::ONE
            || (strict && apexes_core::spot_wallet::wallet_pair(i).is_none())
            || !bases.insert(base.as_str())
            || by_symbol.insert(i.symbol.as_str(), i).is_some()
        {
            return Err(SpotRecoveryError::Instrument(i.symbol.clone()));
        }
        quotes.insert(quote.as_str());
    }
    if let Some(asset) = bases.intersection(&quotes).next() {
        return Err(SpotRecoveryError::Instrument((*asset).to_string()));
    }

    for asset in bases.union(&quotes) {
        let balance = match wallet.get(*asset).copied() {
            Some(row) => row,
            None if strict => return Err(SpotRecoveryError::MissingBalance((*asset).to_string())),
            // Legacy nonpromoted callers historically accept sparse wallets.
            None => SpotWalletBalance::default(),
        };
        if balance.free < Decimal::ZERO || balance.locked < Decimal::ZERO {
            return Err(SpotRecoveryError::InvalidBalance((*asset).to_string()));
        }
        // Until F02.05 tracks reservations continuously, do not seed
        // spendable balances with exchange-locked funds.
        if !balance.locked.is_zero() {
            return Err(SpotRecoveryError::LockedBalance((*asset).to_string()));
        }
    }

    let mut positions: HashMap<String, Position> = HashMap::new();
    let mut seen = HashSet::new();
    let mut last = None;
    for fill in fills {
        if !seen.insert(fill.id) || (strict && last.is_some_and(|at| fill.filled_at < at)) {
            return Err(SpotRecoveryError::FillSequence(fill.symbol.clone()));
        }
        last = Some(fill.filled_at);
        let i = by_symbol
            .get(fill.symbol.as_str())
            .ok_or_else(|| SpotRecoveryError::InvalidFill(fill.symbol.clone()))?;
        let base = i
            .base_currency
            .as_deref()
            .ok_or_else(|| SpotRecoveryError::Instrument(i.symbol.clone()))?;
        if fill.venue != i.venue
            || fill.leverage.is_some()
            || fill.margin_mode.is_some()
            || fill.quantity <= Decimal::ZERO
            || fill.price <= Decimal::ZERO
            || fill.fee < Decimal::ZERO
            || (strict
                && !fill.fee.is_zero()
                && !fill.fee_currency.as_deref().is_some_and(valid_asset))
        {
            return Err(SpotRecoveryError::InvalidFill(fill.symbol.clone()));
        }
        // A fee charged in another strategy-owned base cannot be
        // attributed by the current per-symbol ledger. Fail closed.
        if !fill.fee.is_zero()
            && fill
                .fee_currency
                .as_deref()
                .is_some_and(|asset| asset != base && bases.contains(asset))
        {
            return Err(SpotRecoveryError::InvalidFill(fill.symbol.clone()));
        }
        let base_fee = if fill.fee_currency.as_deref() == Some(base) {
            fill.fee
        } else {
            Decimal::ZERO
        };
        let position = positions.entry(fill.symbol.clone()).or_insert(Position {
            symbol: fill.symbol.clone(),
            quantity: Decimal::ZERO,
            average_entry_price: Decimal::ZERO,
            leverage: None,
            margin_mode: None,
            allocated_margin: Decimal::ZERO,
        });
        apply_inventory_fill(position, fill, base_fee)?;
    }

    positions.retain(|_, p| !p.quantity.is_zero());
    for (symbol, position) in &positions {
        let base = by_symbol
            .get(symbol.as_str())
            .and_then(|i| i.base_currency.as_deref())
            .ok_or_else(|| SpotRecoveryError::Instrument(symbol.clone()))?;
        if wallet.get(base).copied().unwrap_or_default().free < position.quantity {
            return Err(SpotRecoveryError::InventoryShortfall(base.to_string()));
        }
    }
    Ok(positions)
}

fn valid_asset(asset: &str) -> bool {
    !asset.is_empty()
        && asset.len() <= 32
        && asset
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

/// Preserve exact quantities independently of the ledger's intentionally
/// rounded weighted-average entry price. The old Decimal operators could
/// panic on overflow or silently discard a base commission/quantity.
/// Cost-basis multiplication of an already rounded average and division
/// remain rounded like PortfolioLedger; reject overflow and zero/erased
/// positive cost components instead of silently creating a position.
fn apply_inventory_fill(
    position: &mut Position,
    fill: &Fill,
    base_fee: Decimal,
) -> Result<(), SpotRecoveryError> {
    let arithmetic = || SpotRecoveryError::Arithmetic(fill.symbol.clone());
    let add = |a, b| exact_add(a, b).map_err(|_| arithmetic());
    match fill.side {
        Side::Buy => {
            if base_fee >= fill.quantity {
                return Err(SpotRecoveryError::InvalidFill(fill.symbol.clone()));
            }
            let received = add(fill.quantity, -base_fee)?;
            let quantity = add(position.quantity, received)?;
            let new_cost = exact_mul(fill.quantity, fill.price).map_err(|_| arithmetic())?;
            let old_cost = position
                .quantity
                .checked_mul(position.average_entry_price)
                .ok_or_else(arithmetic)?;
            if new_cost <= Decimal::ZERO
                || (!position.quantity.is_zero() && old_cost <= Decimal::ZERO)
            {
                return Err(arithmetic());
            }
            let cost = old_cost.checked_add(new_cost).ok_or_else(arithmetic)?;
            if cost < new_cost || (!old_cost.is_zero() && (cost <= old_cost || cost <= new_cost)) {
                return Err(arithmetic());
            }
            let average = cost
                .checked_div(quantity)
                .filter(|p| *p > Decimal::ZERO)
                .ok_or_else(arithmetic)?;
            position.quantity = quantity;
            position.average_entry_price = average;
        }
        Side::Sell => {
            let spent = add(fill.quantity, base_fee)?;
            if spent > position.quantity {
                return Err(SpotRecoveryError::UnownedSale(fill.symbol.clone()));
            }
            position.quantity = add(position.quantity, -spent)?;
            if position.quantity.is_zero() {
                position.average_entry_price = Decimal::ZERO;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{FillId, MarketType, OrderId, Venue};
    use chrono::Utc;
    use rust_decimal_macros::dec;
    use uuid::Uuid;

    fn instrument() -> Instrument {
        Instrument::new(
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
        .unwrap()
    }

    fn fill(side: Side, quantity: Decimal, price: Decimal, fee: Decimal) -> Fill {
        Fill {
            id: FillId(Uuid::new_v4()),
            order_id: OrderId(Uuid::new_v4()),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            side,
            price,
            quantity,
            fee,
            fee_currency: Some("BTC".into()),
            filled_at: Utc::now(),
            leverage: None,
            margin_mode: None,
        }
    }

    fn wallet(base: Decimal) -> HashMap<String, SpotWalletBalance> {
        HashMap::from([
            (
                "BTC".into(),
                SpotWalletBalance {
                    free: base,
                    locked: Decimal::ZERO,
                },
            ),
            (
                "USDT".into(),
                SpotWalletBalance {
                    free: dec!(10000),
                    locked: Decimal::ZERO,
                },
            ),
        ])
    }

    #[test]
    fn wallet_holdings_are_not_strategy_positions() {
        assert!(
            recover_spot_positions(&[instrument()], &[], &wallet(dec!(20)), false)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn recovered_quantity_and_basis_match_live_ledger_without_double_crediting_wallet() {
        let fills = vec![
            fill(Side::Buy, dec!(2), dec!(100), dec!(0.1)),
            fill(Side::Buy, dec!(1), dec!(150), dec!(0)),
            fill(Side::Sell, dec!(1), dec!(180), dec!(0.1)),
        ];
        let instrument = instrument();
        let mut ledger = apexes_backtest::PortfolioLedger::new(
            HashMap::from([(instrument.symbol.clone(), instrument.clone())]),
            HashMap::from([("BTC".into(), dec!(10)), ("USDT".into(), dec!(10000))]),
        );
        for f in &fills {
            ledger.apply_fill(f).unwrap();
        }
        let recovered = recover_spot_positions(
            std::slice::from_ref(&instrument),
            &fills,
            &wallet(dec!(11.8)),
            false,
        )
        .unwrap();
        assert_eq!(recovered["BTCUSDT"].quantity, dec!(1.8));
        assert_eq!(
            recovered["BTCUSDT"].quantity,
            ledger.positions()["BTCUSDT"].quantity
        );
        assert_eq!(
            recovered["BTCUSDT"].average_entry_price,
            ledger.positions()["BTCUSDT"].average_entry_price
        );
        let seeded = apexes_backtest::PortfolioLedger::new(
            HashMap::from([(instrument.symbol.clone(), instrument)]),
            ledger.balances().clone(),
        )
        .with_positions(recovered);
        assert_eq!(seeded.balances(), ledger.balances());
    }

    #[test]
    fn unowned_sells_and_missing_inventory_fail_closed() {
        assert!(matches!(
            recover_spot_positions(
                &[instrument()],
                &[fill(Side::Sell, dec!(1), dec!(100), dec!(0))],
                &wallet(dec!(20)),
                false
            ),
            Err(SpotRecoveryError::UnownedSale(_))
        ));
        assert!(matches!(
            recover_spot_positions(
                &[instrument()],
                &[fill(Side::Buy, dec!(2), dec!(100), dec!(0))],
                &wallet(dec!(1)),
                false
            ),
            Err(SpotRecoveryError::InventoryShortfall(_))
        ));
    }

    #[test]
    fn working_orders_or_locked_funds_prevent_ambiguous_snapshot() {
        assert!(matches!(
            recover_spot_positions(&[instrument()], &[], &wallet(dec!(1)), true),
            Err(SpotRecoveryError::WorkingOrders)
        ));
        let mut balances = wallet(dec!(1));
        balances.get_mut("BTC").unwrap().locked = dec!(0.5);
        assert!(matches!(
            recover_spot_positions(&[instrument()], &[], &balances, false),
            Err(SpotRecoveryError::LockedBalance(_))
        ));
    }
}

#[cfg(test)]
#[path = "spot_recovery/strict_tests.rs"]
mod strict_tests;
