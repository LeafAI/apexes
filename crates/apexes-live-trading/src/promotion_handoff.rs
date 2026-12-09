//! Strict pre-dispatch handoff for a promoted Spot session. Never cancels
//! foreign orders, manufactures inventory, or authorizes trading.
use crate::{SpotRecoveryError, SpotWalletBalance, spot_recovery::recover_promoted_positions};
use apexes_core::{Fill, Instrument, SpotWalletSnapshot, spot_wallet::wallet_pair};
use apexes_oms::{KillSwitch, OmsError, OrderManager};
use apexes_strategy::Position;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use std::{
    collections::{HashMap, HashSet},
    future::Future,
    time::{Duration, Instant},
};

const HANDOFF_TIMEOUT: Duration = Duration::from_secs(30);
const WALLET_STARTUP_AGE: Duration = Duration::from_secs(30);

#[derive(Debug, thiserror::Error)]
pub enum PromotionHandoffError {
    #[error("promotion authority unavailable during inventory handoff")]
    Authority,
    #[error("promoted Spot handoff requires a nonempty instrument scope")]
    Scope,
    #[error("promoted Spot handoff order readback failed")]
    Orders(#[from] OmsError),
    #[error(
        "promoted Spot handoff requires verified quiescent durable and venue orders and EMS journal"
    )]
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
        self.verify_promotion_orders_quiescent().await
    }
    async fn initialize_inventory_baseline(&mut self) -> Result<Vec<Fill>, OmsError> {
        self.promoted_inventory_fills().await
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

fn validate_scope(instruments: &[Instrument]) -> Result<(), PromotionHandoffError> {
    let mut symbols = HashSet::new();
    if instruments.is_empty()
        || instruments.len() > 128
        || instruments
            .iter()
            .any(|i| wallet_pair(i).is_none() || !symbols.insert(&i.symbol))
    {
        return Err(PromotionHandoffError::Scope);
    }
    Ok(())
}

/// Only explicit, exact selected asset rows from a fresh typed observation
/// are allowed. Unknown is not zero, even for an empty predecessor ledger.
struct SelectedWallet {
    requested_at: DateTime<Utc>,
    received_at: DateTime<Utc>,
    balances: HashMap<String, SpotWalletBalance>,
}

impl SelectedWallet {
    fn read(
        snapshot: &SpotWalletSnapshot,
        instruments: &[Instrument],
        started: DateTime<Utc>,
        completed: DateTime<Utc>,
    ) -> Result<Self, PromotionHandoffError> {
        let mut balances = HashMap::new();
        let mut interval = None;
        for instrument in instruments {
            let (base, quote) = wallet_pair(instrument).ok_or(PromotionHandoffError::Scope)?;
            let observation = snapshot
                .observation(instrument, completed)
                .filter(|o| {
                    o.matches_at(instrument, completed)
                        && o.requested_at() >= started
                        && o.received_at() <= completed
                })
                .ok_or(PromotionHandoffError::Wallet)?;
            let times = (observation.requested_at(), observation.received_at());
            if interval.is_some_and(|prior| prior != times) {
                return Err(PromotionHandoffError::Wallet);
            }
            interval = Some(times);
            for (asset, value) in [(base, observation.base()), (quote, observation.quote())] {
                let balance = SpotWalletBalance {
                    free: value.free,
                    locked: value.locked,
                };
                if balances
                    .insert(asset.to_owned(), balance)
                    .is_some_and(|old| old != balance)
                {
                    return Err(PromotionHandoffError::Wallet);
                }
            }
        }
        let (requested_at, received_at) = interval.ok_or(PromotionHandoffError::Scope)?;
        Ok(Self {
            requested_at,
            received_at,
            balances,
        })
    }

    fn fresh_at(&self, now: DateTime<Utc>) -> bool {
        self.requested_at <= self.received_at
            && self.received_at <= now
            && now - self.requested_at <= apexes_core::spot_wallet::SPOT_WALLET_MAX_AGE
    }

    fn agrees_with(&self, later: &Self) -> bool {
        // Equal values from a cached or overlapping response do not qualify
        // as two independent request intervals.
        later.requested_at >= self.received_at
            && later.received_at > self.received_at
            && self.balances == later.balances
    }
}

async fn observe_wallet<F, Fut>(
    instruments: &[Instrument],
    wallet: &mut F,
) -> Result<SelectedWallet, PromotionHandoffError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<SpotWalletSnapshot, String>>,
{
    let start = Utc::now();
    let snapshot = wallet().await.map_err(|_| PromotionHandoffError::Wallet)?;
    SelectedWallet::read(&snapshot, instruments, start, Utc::now())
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
    Fut: Future<Output = Result<SpotWalletSnapshot, String>>,
{
    validate_scope(instruments)?;
    authority(gate)?;
    orders.reconcile().await?;
    authority(gate)?;
    if !orders.empty_orders().await? {
        return Err(PromotionHandoffError::WorkingOrders);
    }
    authority(gate)?;
    let wallet_deadline = Instant::now() + WALLET_STARTUP_AGE;
    let first = observe_wallet(instruments, &mut wallet).await?;
    authority(gate)?;
    let fills = orders.initialize_inventory_baseline().await?;
    let positions =
        recover_promoted_positions(instruments, &fills, &first.balances, first.received_at)?;
    authority(gate)?;
    let second = observe_wallet(instruments, &mut wallet).await?;
    if !first.agrees_with(&second) {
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
    let now = Utc::now();
    if !first.fresh_at(now)
        || !second.fresh_at(now)
        || !gate.qualify_promotion_handoff(wallet_deadline)
    {
        return Err(PromotionHandoffError::Wallet);
    }
    let balances = second
        .balances
        .into_iter()
        .map(|(asset, balance)| (asset, balance.free))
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
    Fut: Future<Output = Result<SpotWalletSnapshot, String>>,
{
    if !gate.begin_promotion_handoff() {
        gate.fault("promoted Spot inventory handoff admission refused");
        return Err(PromotionHandoffError::Authority);
    }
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
