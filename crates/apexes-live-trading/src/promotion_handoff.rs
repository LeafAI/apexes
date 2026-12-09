//! Strict pre-dispatch handoff for a promoted Spot session. Never cancels
//! foreign orders, manufactures inventory, or authorizes trading.
use crate::{SpotRecoveryError, SpotWalletBalance, recover_spot_positions};
use apexes_core::{AssetClass, Fill, Instrument};
use apexes_oms::{KillSwitch, OmsError, OrderManager};
use apexes_strategy::Position;
use async_trait::async_trait;
use rust_decimal::Decimal;
use std::{
    collections::{HashMap, HashSet},
    future::Future,
    time::Duration,
};

const HANDOFF_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, thiserror::Error)]
pub enum PromotionHandoffError {
    #[error("promotion authority unavailable during inventory handoff")]
    Authority,
    #[error("promoted Spot handoff requires a nonempty instrument scope")]
    Scope,
    #[error("promoted Spot handoff order readback failed")]
    Orders(#[from] OmsError),
    #[error("promoted Spot handoff requires verified empty durable and venue orders")]
    WorkingOrders,
    #[error("promoted Spot handoff wallet observation unavailable")]
    Wallet,
    #[error("promoted Spot handoff wallet changed between observations")]
    WalletChanged,
    #[error("promoted Spot handoff durable execution baseline changed")]
    BaselineChanged,
    #[error("promoted Spot handoff inventory could not be recovered")]
    Inventory(#[from] SpotRecoveryError),
    #[error("promoted Spot handoff exceeded bounded recovery interval")]
    Timeout,
}

#[async_trait]
pub trait PromotionHandoffOrders: Send {
    async fn reconcile(&mut self) -> Result<(), OmsError>;
    async fn empty_orders(&mut self) -> Result<bool, OmsError>;
    async fn initialize_inventory_baseline(&mut self) -> Result<Vec<Fill>, OmsError>;
    async fn verify_inventory_baseline(&mut self, fills: &[Fill]) -> Result<bool, OmsError>;
}

#[async_trait]
impl PromotionHandoffOrders for OrderManager {
    async fn reconcile(&mut self) -> Result<(), OmsError> {
        OrderManager::reconcile(self).await.map(|_| ())
    }
    async fn empty_orders(&mut self) -> Result<bool, OmsError> {
        self.verify_shutdown_orders_empty(&[AssetClass::Spot]).await
    }
    async fn initialize_inventory_baseline(&mut self) -> Result<Vec<Fill>, OmsError> {
        self.spot_inventory_fills().await
    }
    async fn verify_inventory_baseline(&mut self, fills: &[Fill]) -> Result<bool, OmsError> {
        self.verify_recovered_inventory_baseline(fills).await
    }
}

/// Internal startup values only. Deliberately not serializable: balances
/// and owned inventory are not part of an operator's redacted evidence.
pub struct RecoveredPromotionInventory {
    pub balances: HashMap<String, Decimal>,
    pub positions: HashMap<String, Position>,
}

fn authority(gate: &KillSwitch) -> Result<(), PromotionHandoffError> {
    if gate.promotion_authority_required_and_valid() && !gate.is_engaged() {
        Ok(())
    } else {
        Err(PromotionHandoffError::Authority)
    }
}

fn selected_assets(instruments: &[Instrument]) -> Result<HashSet<&str>, PromotionHandoffError> {
    let mut assets = HashSet::new();
    if instruments.is_empty() {
        return Err(PromotionHandoffError::Scope);
    }
    for i in instruments {
        if i.asset_class != AssetClass::Spot {
            return Err(PromotionHandoffError::Scope);
        }
        for asset in [&i.base_currency, &i.quote_currency] {
            assets.insert(
                asset
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .ok_or(PromotionHandoffError::Scope)?,
            );
        }
    }
    Ok(assets)
}

fn same_selected_wallet(
    assets: &HashSet<&str>,
    first: &HashMap<String, SpotWalletBalance>,
    second: &HashMap<String, SpotWalletBalance>,
) -> bool {
    // Missing versus explicit zero remains distinguishable. Ignore assets
    // outside the strategy's configured pair scope, which may change
    // independently. Relevant locked funds are refused by inventory recovery.
    assets
        .iter()
        .all(|asset| first.get(*asset) == second.get(*asset))
}

async fn handoff<O, F, Fut>(
    orders: &mut O,
    instruments: &[Instrument],
    gate: &KillSwitch,
    mut wallet: F,
) -> Result<RecoveredPromotionInventory, PromotionHandoffError>
where
    O: PromotionHandoffOrders,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<HashMap<String, SpotWalletBalance>, String>>,
{
    let assets = selected_assets(instruments)?;
    authority(gate)?;
    orders.reconcile().await?;
    authority(gate)?;
    if !orders.empty_orders().await? {
        return Err(PromotionHandoffError::WorkingOrders);
    }
    authority(gate)?;
    let first = wallet().await.map_err(|_| PromotionHandoffError::Wallet)?;
    authority(gate)?;
    let fills = orders.initialize_inventory_baseline().await?;
    let positions = recover_spot_positions(instruments, &fills, &first, false)?;
    authority(gate)?;
    let second = wallet().await.map_err(|_| PromotionHandoffError::Wallet)?;
    if !same_selected_wallet(&assets, &first, &second) {
        return Err(PromotionHandoffError::WalletChanged);
    }
    authority(gate)?;
    if !orders.empty_orders().await? {
        return Err(PromotionHandoffError::WorkingOrders);
    }
    if !orders.verify_inventory_baseline(&fills).await? {
        return Err(PromotionHandoffError::BaselineChanged);
    }
    authority(gate)?;
    let balances = assets
        .into_iter()
        .filter_map(|asset| {
            second.get(asset).map(|balance| {
                // The position reconstruction already refused locked or
                // negative selected balances. Only selected free funds seed
                // the ledger; fills are not credited a second time.
                (asset.to_owned(), balance.free)
            })
        })
        .collect();
    Ok(RecoveredPromotionInventory {
        balances,
        positions,
    })
}

/// Fail closed on changing source observations, database prefix or lost
/// authority, under one bounded interval. This is a local handoff check,
/// not an atomic venue snapshot. An operator must independently stop the
/// predecessor and reconcile uncertain exchange activity before launch.
pub async fn recover_promoted_spot<O, F, Fut>(
    orders: &mut O,
    instruments: &[Instrument],
    gate: &KillSwitch,
    wallet: F,
) -> Result<RecoveredPromotionInventory, PromotionHandoffError>
where
    O: PromotionHandoffOrders,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<HashMap<String, SpotWalletBalance>, String>>,
{
    let result = tokio::time::timeout(HANDOFF_TIMEOUT, handoff(orders, instruments, gate, wallet))
        .await
        .unwrap_or(Err(PromotionHandoffError::Timeout));
    if result.is_err() {
        gate.fault("promoted Spot inventory handoff refused; reconcile before restart");
    }
    result
}

#[cfg(test)]
mod tests;
