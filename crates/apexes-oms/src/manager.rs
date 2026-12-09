//! [`OrderManager`]: the business-logic layer -- risk checks, gateway
//! submission, status tracking, and reconnect reconciliation. Holds an
//! in-memory `HashMap<OrderId, Order>` snapshot of open orders (mirroring
//! `apexes_backtest::PortfolioLedger`'s in-memory-plus-persistence
//! pattern), rebuilt from `OrderStore::get_open_orders` on construction
//! so a process restart recovers its view of in-flight orders without
//! waiting for the next `reconcile()` call.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

fn periodic_parent_callbacks(
    ems: Option<&apexes_strategy::PeriodicEmsPrefix>,
) -> Result<Vec<apexes_strategy::ParentCallbackCheckpoint>, crate::CheckpointStoreError> {
    let Some(ems) = ems else {
        return Ok(Vec::new());
    };
    ems.parent_callbacks
        .iter()
        .map(|callback| {
            let phase = match callback.phase.as_str() {
                "completed" => apexes_strategy::ParentPhase::Completed,
                "cancelled" => apexes_strategy::ParentPhase::Cancelled,
                "failed" => apexes_strategy::ParentPhase::Failed,
                _ => return Err(crate::CheckpointStoreError::Boundary),
            };
            Ok(apexes_strategy::ParentCallbackCheckpoint {
                parent_id: apexes_strategy::ParentOrderId(callback.parent_id),
                intent_id: apexes_strategy::IntentId(callback.intent_ordinal),
                phase,
            })
        })
        .collect()
}

use apexes_core::registry::Registry;
use apexes_core::{
    AssetClass, Fill, FillId, Instrument, Order, OrderId, OrderStatus, Side, SpotFeeSchedule,
};
use apexes_risk::CompositeRiskChecker;
use apexes_strategy::{OrderIntent, Position};
use chrono::Utc;
use rust_decimal::{Decimal, RoundingStrategy};
use uuid::Uuid;

use crate::error::OmsError;
use crate::gateway::{ExecutionGateway, GatewayOutcome};
use crate::kill_switch::KillSwitch;
use crate::managed_refusal::{ManagedAdmissionFailure, ManagedRefusal};
use crate::store::OrderStore;

/// Outcome of [`OrderManager::cancel_all_open`].
#[derive(Debug, Default)]
pub struct CancelAllReport {
    /// Orders whose cancellation the exchange accepted.
    pub cancelled: Vec<OrderId>,
    /// Orders whose cancellation failed (rejected / query error); still
    /// believed open, worth retrying.
    pub failed: Vec<(OrderId, String)>,
    /// Orders with no known exchange id even after a reconcile attempt
    /// (submission outcome still unknown); cannot be cancelled yet.
    pub unresolved: Vec<OrderId>,
}

impl CancelAllReport {
    pub fn is_complete(&self) -> bool {
        self.failed.is_empty() && self.unresolved.is_empty()
    }
}

/// Statuses whose transition may have produced fills that must be
/// fetched: partial/full fills, and a cancel (which can follow partial
/// fills).
fn status_carries_fills(status: OrderStatus) -> bool {
    matches!(
        status,
        OrderStatus::PartiallyFilled | OrderStatus::Filled | OrderStatus::Cancelled
    )
}

/// Default for [`OrderManager::with_unsent_order_grace`].
const DEFAULT_UNSENT_ORDER_GRACE: std::time::Duration = std::time::Duration::from_secs(60);

/// Process-local progress over the durable fill journal. Recovery establishes
/// an inventory baseline, not proof of strategy callback delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FillDeliveryProgress {
    pub recovered_through: i64,
    pub ledger_acknowledged_through: i64,
    /// Contiguous notification returns after the recovery baseline only.
    /// None until this process has observed at least one such return.
    pub notifications_returned_through: Option<i64>,
    pub ledger_failed: bool,
    pub notification_failed: bool,
}

/// Process-local terminal progress. A recovered marker is not a receipt
/// for prior strategy execution, even when its associated fills are known.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TerminalDeliveryProgress {
    pub recovered_through: i64,
    pub notifications_returned_through: Option<i64>,
    pub staged_count: usize,
    pub failed: bool,
    /// An earlier fill delivery/notification failure blocks terminal delivery.
    pub blocked_by_fill_delivery: bool,
}

struct FillDelivery {
    promotion_witness: Option<[u8; 32]>,
    recovered_checkpoint: i64,
    checkpoint: i64,
    notification_checkpoint: i64,
    notification_pending: Option<(i64, Vec<FillId>)>,
    notification_failed: bool,
    recovered_terminal_checkpoint: i64,
    terminal_checkpoint: i64,
    terminal_pending: Option<Vec<crate::TerminalEvidence>>,
    terminal_failed: bool,
    pending: Option<(i64, Vec<FillId>)>,
    dirty: bool,
    failed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SpotReservation {
    pub(crate) spend_asset: String,
    pub(crate) receipt_asset: String,
    pub(crate) amount: Decimal,
    pub(crate) owned_quantity: Decimal,
    pub(crate) reference_price: Decimal,
    pub(crate) market_buy_cap: Option<Decimal>,
    pub(crate) commission: Option<crate::SpotCommission>,
    pub(crate) discount_fee_amount: Option<Decimal>,
    pub(crate) discount_fee_price: Option<Decimal>,
    pub(crate) discount_fee_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Default)]
enum ParentProjectionCache {
    #[default]
    Dirty,
    Ready(Box<crate::store::ParentHoldProjection>),
    Refused,
}

pub struct OrderManager {
    store: OrderStore,
    gateway: Arc<dyn ExecutionGateway>,
    risk_checker: Option<Arc<CompositeRiskChecker>>,
    open_orders: HashMap<OrderId, Order>,
    kill_switch: Option<Arc<KillSwitch>>,
    // Process-local acknowledgement watermark; startup rebuilds from all
    // durable history before establishing a new watermark.
    fill_delivery: Option<FillDelivery>,
    claimed_checkpoint: Option<apexes_strategy::checkpoint::CheckpointReceipt>,
    claimed_delivery_baseline: Option<(i64, i64)>,
    terminal_wakeup: Arc<tokio::sync::Notify>,
    spot_scope: Option<HashMap<String, (String, String)>>,
    // Retain the full spend reservation until authoritative terminal state.
    // Recovery remains quiescent; unknown recovered reservations refuse orders.
    spot_reservations: HashMap<OrderId, SpotReservation>,
    reservation_breached: bool,
    // An independently observed empty parent table is a cheap hot path.
    // Otherwise cache a bounded durable snapshot until a managed mutation.
    direct_capital_parent_free: bool,
    parent_capital_projection: ParentProjectionCache,
    /// Age threshold for an unresolved-submission warning, not an expiry.
    unsent_order_grace: std::time::Duration,
}

pub type UsdmPositionRiskRequest = Pin<
    Box<
        dyn Future<Output = Result<apexes_core::UsdmPositionRiskObservation, String>>
            + Send
            + 'static,
    >,
>;

pub type UsdmWalletRequest =
    Pin<Box<dyn Future<Output = Result<apexes_core::UsdmWalletSnapshot, String>> + Send + 'static>>;

pub type SpotWalletRequest =
    Pin<Box<dyn Future<Output = Result<apexes_core::SpotWalletSnapshot, String>> + Send + 'static>>;

// The future is not polled on an unavailable managed gate. Keep the
// response read-only and independently requalify its exact instrument/age.
async fn qualify_position_risk_request(
    gate: &KillSwitch,
    instrument: &Instrument,
    request: impl Future<Output = Result<apexes_core::UsdmPositionRiskObservation, String>>,
) -> Result<apexes_core::UsdmPositionRiskObservation, String> {
    if gate.phase() != Some(crate::SessionPhase::Running) || gate.is_engaged() {
        return Err("USD-M position risk request scope unavailable".into());
    }
    let result = request
        .await
        .map_err(|_| "USD-M position risk request failed".to_string())?;
    if gate.phase() != Some(crate::SessionPhase::Running)
        || gate.is_engaged()
        || !result.matches_at(instrument, chrono::Utc::now())
    {
        return Err("USD-M position risk result unavailable".into());
    }
    Ok(result)
}

/// Observe the actual polled method, not construction of an owned request.
async fn observe_account_request<T>(
    gate: Option<Arc<KillSwitch>>,
    kind: crate::open_order_query_health::QueryKind,
    asset: AssetClass,
    supported: bool,
    request: impl Future<Output = Result<T, String>>,
) -> Result<T, String> {
    let guard = gate.as_ref().and_then(|gate| {
        if supported {
            gate.begin_order_query(kind, asset)
        } else {
            gate.clear_order_query(kind, asset);
            None
        }
    });
    let result = request.await;
    if let Some(guard) = guard {
        guard.complete(result.is_ok());
    }
    result
}

impl OrderManager {
    /// Build an owned read-only fee observation request. The returned future
    /// owns the gateway handle, so callers can release the OMS lock before
    /// awaiting network I/O.
    pub fn spot_fee_schedule_request(
        &self,
        instrument: Instrument,
    ) -> Pin<Box<dyn Future<Output = Result<SpotFeeSchedule, String>> + Send + 'static>> {
        let gateway = Arc::clone(&self.gateway);
        let gate = self.kill_switch.clone();
        Box::pin(async move {
            observe_account_request(
                gate,
                crate::open_order_query_health::QueryKind::AccountCommission,
                AssetClass::Spot,
                instrument.asset_class == AssetClass::Spot
                    && gateway.supports_fee_schedule(&instrument),
                gateway.spot_fee_schedule(&instrument),
            )
            .await
        })
    }

    /// Owned fee request for read-only USD-M strategy context.
    pub fn futures_fee_schedule_request(
        &self,
        instrument: Instrument,
    ) -> Pin<
        Box<dyn Future<Output = Result<apexes_core::FuturesFeeSchedule, String>> + Send + 'static>,
    > {
        let gateway = Arc::clone(&self.gateway);
        let gate = self.kill_switch.clone();
        Box::pin(async move {
            observe_account_request(
                gate,
                crate::open_order_query_health::QueryKind::AccountCommission,
                AssetClass::Perpetual,
                instrument.asset_class == AssetClass::Perpetual
                    && gateway.supports_fee_schedule(&instrument),
                gateway.futures_fee_schedule(&instrument),
            )
            .await
        })
    }

    /// Owned, scoped position-risk read for a managed non-Spot session.
    /// No network await under the OMS lock; no mutation of the ledger or
    /// admission state. Gate state is checked before and after transport.
    pub fn usdm_position_risk_request(
        &self,
        instrument: Instrument,
    ) -> Option<UsdmPositionRiskRequest> {
        let gate = self.kill_switch.as_ref()?;
        if gate.phase() != Some(crate::SessionPhase::Running)
            || gate.is_engaged()
            || self.store.inventory_bound()
            || !apexes_core::UsdmPositionRiskObservation::supports(&instrument)
            || !self.gateway.supports_usdm_position_risk(&instrument)
        {
            return None;
        }
        let gateway = Arc::clone(&self.gateway);
        let gate = Arc::clone(gate);
        Some(Box::pin(async move {
            qualify_position_risk_request(
                &gate,
                &instrument,
                gateway.usdm_position_risk(&instrument),
            )
            .await
        }))
    }

    /// An owned read-only USD-M request for the managed live executor.
    /// No network await under the manager lock; no admission authority.
    pub fn usdm_wallet_request(&self, instruments: &[Instrument]) -> Option<UsdmWalletRequest> {
        let gate = self.kill_switch.as_ref()?;
        if gate.phase() != Some(crate::SessionPhase::Running)
            || gate.is_engaged()
            || instruments.is_empty()
            || instruments.len() > 32
            || self.store.inventory_bound()
        {
            return None;
        }
        let mut symbols = std::collections::HashSet::new();
        if !instruments.iter().all(|i| {
            apexes_core::FuturesFeeSchedule::supports(i)
                && i.tick_size > Decimal::ZERO
                && i.lot_size > Decimal::ZERO
                && symbols.insert(i.symbol.as_str())
        }) {
            return None;
        }
        let gateway = Arc::clone(&self.gateway);
        let gate = self.kill_switch.clone();
        Some(Box::pin(async move {
            observe_account_request(
                gate,
                crate::open_order_query_health::QueryKind::AccountWallet,
                AssetClass::Perpetual,
                gateway.supports_wallet_snapshot(AssetClass::Perpetual),
                gateway.usdm_wallet_snapshot(),
            )
            .await
        }))
    }

    /// The request is scoped to the exact inventory-bound Spot session.
    /// Own the gateway handle so the account query never holds the OMS lock.
    pub fn spot_wallet_request(&self, instruments: &[Instrument]) -> Option<SpotWalletRequest> {
        if instruments.len() > 32
            || !self.store.inventory_bound()
            || !self.matches_restored_spot_scope(instruments)
            || instruments
                .iter()
                .any(|i| apexes_core::spot_wallet::wallet_pair(i).is_none())
        {
            return None;
        }
        let gateway = Arc::clone(&self.gateway);
        let gate = self.kill_switch.clone();
        Some(Box::pin(async move {
            observe_account_request(
                gate,
                crate::open_order_query_health::QueryKind::AccountWallet,
                AssetClass::Spot,
                gateway.supports_wallet_snapshot(AssetClass::Spot),
                gateway.spot_wallet_snapshot(),
            )
            .await
        }))
    }

    /// Constructs a new manager, rebuilding `open_orders` from
    /// `store.get_open_orders()` -- the "recover in-flight order state
    /// after a process restart" half of reconnect reconciliation;
    /// `reconcile()` is the other half (comparing that recovered state
    /// against the exchange's current truth). `gateway` (exactly one
    /// `Arc<dyn ExecutionGateway>`) is looked up via `registry.one()` --
    /// a missing or ambiguous (2+) registration is a hard error, since
    /// an `OrderManager` cannot function without exactly one gateway.
    /// `risk_checker` (`Arc<CompositeRiskChecker>`) is looked up via
    /// `registry.try_one()` -- absent is valid and means "no risk
    /// checking configured", matching this method's previous `None`
    /// parameter semantics exactly.
    pub async fn new(store: OrderStore, registry: &Registry) -> Result<Self, OmsError> {
        let gateway = registry.one::<Arc<dyn ExecutionGateway>>()?;
        let risk_checker = registry.try_one::<Arc<CompositeRiskChecker>>()?;

        let open_orders_vec = store.get_open_orders().await?;
        let reservation_breached =
            store.inventory_bound() && store.has_reservation_breach().await?;
        let spot_reservations = if store.inventory_bound() {
            store.load_spot_reservations().await?
        } else {
            HashMap::new()
        };
        let open_orders = open_orders_vec
            .into_iter()
            .map(|order| (order.id, order))
            .collect();
        Ok(Self {
            store,
            gateway,
            risk_checker,
            open_orders,
            kill_switch: None,
            fill_delivery: None,
            claimed_checkpoint: None,
            claimed_delivery_baseline: None,
            terminal_wakeup: Arc::new(tokio::sync::Notify::new()),
            spot_scope: None,
            spot_reservations,
            reservation_breached,
            direct_capital_parent_free: false,
            parent_capital_projection: ParentProjectionCache::Dirty,
            unsent_order_grace: DEFAULT_UNSENT_ORDER_GRACE,
        })
    }

    /// Restrict managed order identity to the configured live instruments.
    pub fn with_spot_scope(mut self, instruments: &[apexes_core::Instrument]) -> Self {
        self.invalidate_parent_projection();
        self.spot_scope = Some(
            instruments
                .iter()
                .filter_map(|i| {
                    if i.asset_class != AssetClass::Spot || i.venue != apexes_core::Venue::Binance {
                        return None;
                    }
                    Some((
                        i.symbol.clone(),
                        (i.base_currency.clone()?, i.quote_currency.clone()?),
                    ))
                })
                .collect(),
        );
        self
    }

    /// Verify the exact nonempty Binance Spot execution scope before a
    /// restored runner consumes its one-time checkpoint claim. Reject
    /// duplicates and unsupported instruments rather than filtering them.
    pub fn matches_restored_spot_scope(&self, instruments: &[apexes_core::Instrument]) -> bool {
        let Some(scope) = &self.spot_scope else {
            return false;
        };
        if instruments.is_empty() || instruments.len() != scope.len() {
            return false;
        }
        let mut seen = std::collections::HashSet::new();
        instruments.iter().all(|i| {
            i.asset_class == AssetClass::Spot
                && i.venue == apexes_core::Venue::Binance
                && seen.insert(i.symbol.as_str())
                && scope.get(&i.symbol).is_some_and(|(base, quote)| {
                    !base.is_empty()
                        && !quote.is_empty()
                        && !i.symbol.is_empty()
                        && i.base_currency.as_ref() == Some(base)
                        && i.quote_currency.as_ref() == Some(quote)
                })
        })
    }

    /// The bound store's persisted spot fills after startup reconciliation.
    pub async fn spot_inventory_fills(&mut self) -> Result<Vec<Fill>, OmsError> {
        self.require_uninitialized_inventory()?;
        self.store.verify_inventory_lease().await?;
        let fills = self.store.spot_inventory_fills().await?;
        let checkpoint = self.store.latest_fill_sequence().await?;
        let terminal_checkpoint = self.store.latest_terminal_sequence().await?;
        let parent_free = tokio::time::timeout(
            std::time::Duration::from_millis(250),
            self.store.no_spot_parent_allocations(),
        )
        .await
        .is_ok_and(|result| matches!(result, Ok(true)));
        self.install_inventory_baseline(checkpoint, terminal_checkpoint, parent_free, None);
        Ok(fills)
    }

    fn require_uninitialized_inventory(&self) -> Result<(), OmsError> {
        if self.fill_delivery.is_some() {
            self.report_health_fault("live lifecycle recovery baseline already initialized");
            return Err(OmsError::InvalidRow {
                reason: "lifecycle recovery baseline already initialized; restart required".into(),
            });
        }
        Ok(())
    }

    fn install_inventory_baseline(
        &mut self,
        checkpoint: i64,
        terminal_checkpoint: i64,
        parent_free: bool,
        promotion_witness: Option<[u8; 32]>,
    ) {
        self.direct_capital_parent_free = parent_free;
        self.fill_delivery = Some(FillDelivery {
            promotion_witness,
            recovered_checkpoint: checkpoint,
            checkpoint,
            notification_checkpoint: checkpoint,
            notification_pending: None,
            notification_failed: false,
            recovered_terminal_checkpoint: terminal_checkpoint,
            terminal_checkpoint,
            terminal_pending: None,
            terminal_failed: false,
            pending: None,
            dirty: false,
            failed: false,
        });
    }

    /// Initialize the promoted delivery baseline using one locked journal
    /// observation on the original inventory lease, not separate pool reads.
    pub async fn promoted_inventory_fills(&mut self) -> Result<Vec<Fill>, OmsError> {
        self.require_uninitialized_inventory()?;
        let snapshot = self
            .store
            .promotion_journal_snapshot()
            .await
            .inspect_err(|_| {
                self.report_health_fault("promoted journal snapshot refused");
            })?;
        self.install_inventory_baseline(
            snapshot.fill_sequence,
            snapshot.terminal_sequence,
            snapshot.parent_free,
            Some(snapshot.witness),
        );
        Ok(snapshot.fills)
    }

    /// Re-observe the exact full promoted journal, including terminal and
    /// EMS rows that do not advance the delivery high-water marks.
    pub async fn verify_recovered_inventory_baseline(
        &mut self,
        expected: &[Fill],
    ) -> Result<bool, OmsError> {
        let Some(delivery) = self.fill_delivery.as_ref() else {
            return Ok(false);
        };
        let Some(witness) = delivery.promotion_witness else {
            return Ok(false);
        };
        if delivery.dirty
            || delivery.failed
            || delivery.notification_failed
            || delivery.terminal_failed
            || delivery.pending.is_some()
            || delivery.notification_pending.is_some()
            || delivery.terminal_pending.is_some()
            || delivery.checkpoint != delivery.recovered_checkpoint
            || delivery.notification_checkpoint != delivery.recovered_checkpoint
            || delivery.terminal_checkpoint != delivery.recovered_terminal_checkpoint
        {
            return Ok(false);
        }
        let snapshot = self
            .store
            .promotion_journal_snapshot()
            .await
            .inspect_err(|_| {
                self.report_health_fault("promoted journal snapshot refused");
            })?;
        Ok(snapshot.fills == expected
            && snapshot.witness == witness
            && snapshot.fill_sequence == delivery.recovered_checkpoint
            && snapshot.terminal_sequence == delivery.recovered_terminal_checkpoint
            && snapshot.parent_free == self.direct_capital_parent_free)
    }

    /// Legacy managed runners must not bypass an existing checkpoint or
    /// a previous startup claim. Unbound standalone callers are unchanged.
    pub async fn check_legacy_strategy_startup(
        &mut self,
    ) -> Result<(), crate::CheckpointStoreError> {
        let result = self.store.check_legacy_checkpoint_startup().await;
        if result.is_err() {
            self.report_health_fault("live strategy checkpoint startup refused");
        }
        result
    }

    /// Only a fresh reconciled managed session with no execution history
    /// may claim an explicitly selected checkpoint. The store checks the
    /// durable journal (including zero-fill orders and EMS parents).
    pub async fn verify_connected_database(
        &mut self,
        expected: &crate::ConnectedDatabaseIdentity,
    ) -> Result<(), OmsError> {
        let result = self.store.verify_connected_database(expected).await;
        if result.is_err() {
            self.report_health_fault("connected database identity refused");
        }
        result
    }

    pub async fn claim_strategy_startup(
        &mut self,
        expected: &apexes_strategy::checkpoint::CheckpointReceipt,
        owner_sha256: &str,
        ems_postgres_url: &str,
    ) -> Result<Vec<u8>, crate::CheckpointStoreError> {
        use crate::CheckpointStoreError;
        let ready = self.kill_switch.as_ref().is_some_and(|gate| {
            gate.phase() == Some(crate::SessionPhase::Reconciling) && !gate.is_engaged()
        }) && self.fill_delivery.as_ref().is_some_and(|d| {
            d.recovered_checkpoint == 0
                && d.checkpoint == 0
                && d.notification_checkpoint == 0
                && d.recovered_terminal_checkpoint == 0
                && d.terminal_checkpoint == 0
                && !d.failed
                && !d.notification_failed
                && !d.terminal_failed
                && d.pending.is_none()
                && d.notification_pending.is_none()
                && d.terminal_pending.is_none()
                && !d.dirty
        }) && self.open_orders.is_empty()
            && self.spot_reservations.is_empty()
            && !self.reservation_breached
            && self.spot_scope.is_some();
        let result = if ready {
            self.store
                .claim_strategy_checkpoint_startup(expected, owner_sha256, ems_postgres_url)
                .await
        } else {
            Err(CheckpointStoreError::StartupPhase)
        };
        if result.is_ok() {
            self.claimed_checkpoint = Some(expected.clone());
            self.claimed_delivery_baseline = Some((0, 0));
        } else {
            self.report_health_fault("live strategy checkpoint startup refused");
        }
        result
    }

    /// Read-only preflight of the exact coherent recovery snapshot. This uses
    /// the same reconciled delivery/OMS preconditions as the one-time claim but
    /// does not consume either durable startup claim or mutate manager state.
    pub async fn inspect_coherent_strategy_startup(
        &mut self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        expected: &crate::CoherentCheckpointReceipt,
        owner_sha256: &str,
        ems_postgres_url: &str,
    ) -> Result<crate::CoherentRecoverySnapshot, crate::CheckpointStoreError> {
        let delivery_matches_boundary = self.fill_delivery.as_ref().is_some_and(|delivery| {
            delivery.recovered_checkpoint == expected.fill_sequence
                && delivery.checkpoint == expected.fill_sequence
                && delivery.notification_checkpoint == expected.fill_sequence
                && delivery.recovered_terminal_checkpoint == expected.terminal_sequence
                && delivery.terminal_checkpoint == expected.terminal_sequence
                && !delivery.failed
                && !delivery.notification_failed
                && !delivery.terminal_failed
                && delivery.pending.is_none()
                && delivery.notification_pending.is_none()
                && delivery.terminal_pending.is_none()
                && !delivery.dirty
        });
        let ready = self.kill_switch.as_ref().is_some_and(|gate| {
            gate.phase() == Some(crate::SessionPhase::Reconciling) && !gate.is_engaged()
        }) && delivery_matches_boundary
            && self.open_orders.is_empty()
            && self.spot_reservations.is_empty()
            && !self.reservation_breached
            && self.spot_scope.is_some();
        if !ready {
            return Err(crate::CheckpointStoreError::StartupPhase);
        }
        self.store
            .inspect_coherent_recovery(previous, expected, owner_sha256, ems_postgres_url)
            .await
    }

    /// Claim an independently selected coherent checkpoint after exchange
    /// reconciliation and inventory-baseline reconstruction. Unlike opening
    /// startup, this admits historical execution only when the manager's
    /// recovered fill and terminal watermarks exactly equal the selected
    /// boundary. It does not replay callbacks or authorize submissions.
    pub async fn claim_coherent_strategy_startup(
        &mut self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        expected: &crate::CoherentCheckpointReceipt,
        owner_sha256: &str,
        ems_postgres_url: &str,
    ) -> Result<crate::CoherentRecoverySnapshot, crate::CheckpointStoreError> {
        use crate::CheckpointStoreError;
        let delivery_matches_boundary = self.fill_delivery.as_ref().is_some_and(|delivery| {
            delivery.recovered_checkpoint == expected.fill_sequence
                && delivery.checkpoint == expected.fill_sequence
                && delivery.notification_checkpoint == expected.fill_sequence
                && delivery.recovered_terminal_checkpoint == expected.terminal_sequence
                && delivery.terminal_checkpoint == expected.terminal_sequence
                && !delivery.failed
                && !delivery.notification_failed
                && !delivery.terminal_failed
                && delivery.pending.is_none()
                && delivery.notification_pending.is_none()
                && delivery.terminal_pending.is_none()
                && !delivery.dirty
        });
        let ready = self.kill_switch.as_ref().is_some_and(|gate| {
            gate.phase() == Some(crate::SessionPhase::Reconciling) && !gate.is_engaged()
        }) && delivery_matches_boundary
            && self.open_orders.is_empty()
            && self.spot_reservations.is_empty()
            && !self.reservation_breached
            && self.spot_scope.is_some();
        let result = if ready {
            self.store
                .claim_coherent_recovery_startup(previous, expected, owner_sha256, ems_postgres_url)
                .await
        } else {
            Err(CheckpointStoreError::StartupPhase)
        };
        if result.is_ok() {
            self.claimed_checkpoint = Some(expected.checkpoint.clone());
            self.claimed_delivery_baseline =
                Some((expected.fill_sequence, expected.terminal_sequence));
        } else {
            self.report_health_fault("live coherent strategy checkpoint startup refused");
        }
        result
    }

    /// Publish state captured by the unified loop at a completed, quiescent
    /// direct-only boundary. Never treat recovered baselines as callback
    /// returns. The durable transaction independently verifies the journal.
    pub async fn publish_coherent_strategy_checkpoint(
        &mut self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        cursor: apexes_strategy::checkpoint::StateCursor,
        run_scope: Uuid,
        last_intent: u64,
        envelope: &[u8],
    ) -> Result<crate::CoherentCheckpointReceipt, crate::CheckpointStoreError> {
        self.publish_coherent_strategy_checkpoint_with_capture(
            previous,
            cursor,
            run_scope,
            last_intent,
            envelope,
            None,
        )
        .await
    }

    /// Same direct-only stop contract as before, retaining optional inspection bytes
    /// atomically. The bytes are evidence, never a startup authorization.
    pub async fn publish_coherent_strategy_checkpoint_with_capture(
        &mut self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        cursor: apexes_strategy::checkpoint::StateCursor,
        run_scope: Uuid,
        last_intent: u64,
        envelope: &[u8],
        capture: Option<&[u8]>,
    ) -> Result<crate::CoherentCheckpointReceipt, crate::CheckpointStoreError> {
        self.publish_coherent_strategy_checkpoint_with_capture_and_parent_callbacks(
            previous,
            cursor,
            run_scope,
            last_intent,
            envelope,
            capture,
            &[],
        )
        .await
    }

    /// Publish a stop checkpoint whose complete current-run EMS parent
    /// callback prefix is supplied by the unified loop after callbacks return.
    pub async fn publish_coherent_strategy_checkpoint_with_parent_callbacks(
        &mut self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        cursor: apexes_strategy::checkpoint::StateCursor,
        run_scope: Uuid,
        last_intent: u64,
        envelope: &[u8],
        parents: &[apexes_strategy::ParentCallbackCheckpoint],
    ) -> Result<crate::CoherentCheckpointReceipt, crate::CheckpointStoreError> {
        self.publish_coherent_strategy_checkpoint_with_capture_and_parent_callbacks(
            previous,
            cursor,
            run_scope,
            last_intent,
            envelope,
            None,
            parents,
        )
        .await
    }

    /// Capture variant. Strategy state, its returned EMS parent callback
    /// prefix and the locked OMS/EMS journal are committed in one transaction.
    #[allow(clippy::too_many_arguments)]
    pub async fn publish_coherent_strategy_checkpoint_with_capture_and_parent_callbacks(
        &mut self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        cursor: apexes_strategy::checkpoint::StateCursor,
        run_scope: Uuid,
        last_intent: u64,
        envelope: &[u8],
        capture: Option<&[u8]>,
        parents: &[apexes_strategy::ParentCallbackCheckpoint],
    ) -> Result<crate::CoherentCheckpointReceipt, crate::CheckpointStoreError> {
        self.publish_coherent_strategy_checkpoint_inner(
            previous,
            None,
            cursor,
            run_scope,
            last_intent,
            envelope,
            capture,
            parents,
        )
        .await
    }

    /// Continue a previously claimed coherent recovery chain. The current
    /// boundary receipt is compared exactly before its singleton row is
    /// replaced by the new checkpoint boundary.
    #[allow(clippy::too_many_arguments)]
    pub async fn publish_coherent_strategy_checkpoint_after_restore(
        &mut self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        previous_boundary: &crate::CoherentCheckpointReceipt,
        cursor: apexes_strategy::checkpoint::StateCursor,
        run_scope: Uuid,
        last_intent: u64,
        envelope: &[u8],
        capture: Option<&[u8]>,
        parents: &[apexes_strategy::ParentCallbackCheckpoint],
    ) -> Result<crate::CoherentCheckpointReceipt, crate::CheckpointStoreError> {
        self.publish_coherent_strategy_checkpoint_inner(
            previous,
            Some(previous_boundary),
            cursor,
            run_scope,
            last_intent,
            envelope,
            capture,
            parents,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn publish_coherent_strategy_checkpoint_inner(
        &mut self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        previous_boundary: Option<&crate::CoherentCheckpointReceipt>,
        cursor: apexes_strategy::checkpoint::StateCursor,
        run_scope: Uuid,
        last_intent: u64,
        envelope: &[u8],
        capture: Option<&[u8]>,
        parents: &[apexes_strategy::ParentCallbackCheckpoint],
    ) -> Result<crate::CoherentCheckpointReceipt, crate::CheckpointStoreError> {
        use crate::{CheckpointStoreError, store::CompletedPrefix};
        let healthy = self.kill_switch.as_ref().is_some_and(|gate| {
            gate.phase() == Some(crate::SessionPhase::Running) && !gate.is_engaged()
        });
        self.spot_reservations
            .retain(|id, _| self.open_orders.contains_key(id));
        let mut parent_callbacks = parents
            .iter()
            .map(|parent| crate::EmsParentCallbackReceipt {
                parent_id: parent.parent_id.0,
                intent_ordinal: parent.intent_id.0,
                phase: parent.phase.as_str().to_owned(),
            })
            .collect::<Vec<_>>();
        parent_callbacks.sort_by_key(|parent| parent.parent_id);
        let prefix = self
            .fill_delivery
            .as_ref()
            .filter(|d| {
                healthy
                    && self.claimed_checkpoint.as_ref() == Some(previous)
                    && self.open_orders.is_empty()
                    && self.spot_reservations.is_empty()
                    && !self.reservation_breached
                    && self.spot_scope.is_some()
                    && self.claimed_delivery_baseline
                        == Some((d.recovered_checkpoint, d.recovered_terminal_checkpoint))
                    && d.checkpoint == d.notification_checkpoint
                    && !d.failed
                    && !d.notification_failed
                    && !d.terminal_failed
                    && !d.dirty
                    && d.pending.is_none()
                    && d.notification_pending.is_none()
                    && d.terminal_pending.is_none()
            })
            .map(|d| CompletedPrefix {
                run_scope,
                last_intent,
                fill_sequence: d.notification_checkpoint,
                terminal_sequence: d.terminal_checkpoint,
                parent_callbacks,
            });
        let result = match prefix {
            Some(prefix) => {
                if let Some(previous_boundary) = previous_boundary {
                    self.store
                        .publish_coherent_boundary_after_restore(
                            previous,
                            previous_boundary,
                            cursor,
                            envelope,
                            prefix,
                            capture,
                        )
                        .await
                } else {
                    self.store
                        .publish_coherent_boundary(previous, cursor, envelope, prefix, capture)
                        .await
                }
            }
            None => Err(CheckpointStoreError::Boundary),
        };
        self.claimed_checkpoint = None;
        self.claimed_delivery_baseline = None;
        if result.is_err() {
            self.report_health_fault("coherent strategy checkpoint publication refused");
        }
        result
    }

    /// Conservative read-only candidate inspection. Unlike stop publication
    /// this neither prunes reservations nor mutates/faults the claim or gate.
    pub async fn inspect_periodic_candidate_prefix(
        &mut self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        cursor: apexes_strategy::checkpoint::StateCursor,
        run_scope: Uuid,
        last_intent: u64,
        envelope: &[u8],
    ) -> Result<apexes_strategy::PeriodicExecutionPrefix, crate::CheckpointStoreError> {
        self.inspect_periodic_candidate_prefix_with_parent_callbacks(
            previous,
            cursor,
            run_scope,
            last_intent,
            envelope,
            &[],
        )
        .await
    }

    pub async fn inspect_periodic_candidate_prefix_with_parent_callbacks(
        &mut self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        cursor: apexes_strategy::checkpoint::StateCursor,
        run_scope: Uuid,
        last_intent: u64,
        envelope: &[u8],
        parents: &[apexes_strategy::ParentCallbackCheckpoint],
    ) -> Result<apexes_strategy::PeriodicExecutionPrefix, crate::CheckpointStoreError> {
        let prefix = self.completed_periodic_prefix(previous, run_scope, last_intent, parents)?;
        self.store
            .inspect_periodic_prefix(previous, cursor, envelope, prefix)
            .await
    }

    fn completed_periodic_prefix(
        &self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        run_scope: Uuid,
        last_intent: u64,
        parents: &[apexes_strategy::ParentCallbackCheckpoint],
    ) -> Result<crate::store::CompletedPrefix, crate::CheckpointStoreError> {
        let healthy = self
            .kill_switch
            .as_ref()
            .is_some_and(|g| g.phase() == Some(crate::SessionPhase::Running) && !g.is_engaged());
        let d = self
            .fill_delivery
            .as_ref()
            .filter(|d| {
                healthy
                    && self.claimed_checkpoint.as_ref() == Some(previous)
                    && self.open_orders.is_empty()
                    && self
                        .spot_reservations
                        .keys()
                        .all(|id| !self.open_orders.contains_key(id))
                    && !self.reservation_breached
                    && self.spot_scope.is_some()
                    && self.claimed_delivery_baseline
                        == Some((d.recovered_checkpoint, d.recovered_terminal_checkpoint))
                    && d.checkpoint == d.notification_checkpoint
                    && !d.failed
                    && !d.notification_failed
                    && !d.terminal_failed
                    && !d.dirty
                    && d.pending.is_none()
                    && d.notification_pending.is_none()
                    && d.terminal_pending.is_none()
            })
            .ok_or(crate::CheckpointStoreError::Boundary)?;
        Ok(crate::store::CompletedPrefix {
            run_scope,
            last_intent,
            fill_sequence: d.notification_checkpoint,
            terminal_sequence: d.terminal_checkpoint,
            parent_callbacks: {
                let mut callbacks = parents
                    .iter()
                    .map(|parent| crate::EmsParentCallbackReceipt {
                        parent_id: parent.parent_id.0,
                        intent_ordinal: parent.intent_id.0,
                        phase: parent.phase.as_str().to_owned(),
                    })
                    .collect::<Vec<_>>();
                callbacks.sort_by_key(|parent| parent.parent_id);
                callbacks
            },
        })
    }

    /// Controlled diagnostic of the real atomic stop attachment write.
    /// Requalifies the independently selected execution prefix under lock,
    /// always rolls back, and never consumes the process-local claim.
    pub async fn stage_coherent_attachment_rollback(
        &mut self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        cursor: apexes_strategy::checkpoint::StateCursor,
        envelope: &[u8],
        capture: &[u8],
        selected: &apexes_strategy::PeriodicExecutionPrefix,
    ) -> Result<(), crate::CheckpointStoreError> {
        let parents = periodic_parent_callbacks(selected.ems.as_ref())?;
        let prefix = self.completed_periodic_prefix(
            previous,
            selected.run_scope,
            selected.last_intent,
            &parents,
        )?;
        self.store
            .stage_coherent_boundary_rollback(previous, cursor, envelope, prefix, capture, selected)
            .await
    }

    /// Read-only exact candidate snapshot; no publication or claim mutation.
    pub async fn inspect_selected_coherent_candidate(
        &mut self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        cursor: apexes_strategy::checkpoint::StateCursor,
        envelope: &[u8],
        selected: &apexes_strategy::PeriodicExecutionPrefix,
    ) -> Result<crate::CoherentRecoverySnapshot, crate::CheckpointStoreError> {
        let parents = periodic_parent_callbacks(selected.ems.as_ref())?;
        let prefix = self.completed_periodic_prefix(
            previous,
            selected.run_scope,
            selected.last_intent,
            &parents,
        )?;
        self.store
            .inspect_selected_coherent_candidate(previous, cursor, envelope, prefix, selected)
            .await
    }

    /// Controlled stop-only publication; the caller must qualify attachment
    /// semantics and actual replay before invoking this low-level writer.
    /// Recheck the exact selected execution prefix under the write locks.
    /// A cancelled/failed attempt consumes the claim and faults the gate.
    pub async fn publish_selected_coherent_attachment(
        &mut self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        cursor: apexes_strategy::checkpoint::StateCursor,
        envelope: &[u8],
        capture: &[u8],
        selected: &apexes_strategy::PeriodicExecutionPrefix,
    ) -> Result<crate::CoherentCheckpointReceipt, crate::CheckpointStoreError> {
        let parents = periodic_parent_callbacks(selected.ems.as_ref())?;
        let prefix = self.completed_periodic_prefix(
            previous,
            selected.run_scope,
            selected.last_intent,
            &parents,
        );
        struct AttemptGuard {
            gate: Option<Arc<KillSwitch>>,
            acknowledged: bool,
        }
        impl Drop for AttemptGuard {
            fn drop(&mut self) {
                if !self.acknowledged
                    && let Some(gate) = &self.gate
                {
                    gate.fault("selected coherent attachment publication refused or uncertain");
                }
            }
        }
        let mut guard = AttemptGuard {
            gate: self.kill_switch.clone(),
            acknowledged: false,
        };
        self.claimed_checkpoint = None;
        self.claimed_delivery_baseline = None;
        let result = self
            .store
            .publish_selected_coherent_attachment(
                previous, cursor, envelope, prefix?, capture, selected,
            )
            .await;
        guard.acknowledged = result.is_ok();
        result
    }

    /// Explicit diagnostic only. Writes the actual checkpoint rows in a
    /// transaction that always rolls back. No running-loop integration.
    pub async fn stage_periodic_batch_rollback(
        &mut self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        members: &[crate::RollbackBatchMember<'_>],
        batch_sha256: &str,
    ) -> Result<(), crate::CheckpointStoreError> {
        let terminal = members
            .last()
            .ok_or(crate::CheckpointStoreError::Boundary)?;
        let parents = periodic_parent_callbacks(terminal.execution.ems.as_ref())?;
        let prefix = self.completed_periodic_prefix(
            previous,
            terminal.execution.run_scope,
            terminal.execution.last_intent,
            &parents,
        )?;
        self.store
            .stage_periodic_batch_rollback(previous, members, batch_sha256, prefix)
            .await
    }

    /// Explicit stop-only publication. Consume the process-local claim
    /// before awaiting a write so cancellation cannot enable a retry.
    pub async fn publish_periodic_batch(
        &mut self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        members: &[crate::RollbackBatchMember<'_>],
        batch_sha256: &str,
    ) -> Result<crate::CoherentCheckpointReceipt, crate::BatchPublicationError> {
        let prefix = members.last().and_then(|m| {
            let parents = periodic_parent_callbacks(m.execution.ems.as_ref()).ok()?;
            self.completed_periodic_prefix(
                previous,
                m.execution.run_scope,
                m.execution.last_intent,
                &parents,
            )
            .ok()
        });
        // Dropping the future (including cancellation during COMMIT)
        // is not a successful acknowledgement. Fail the gate on drop.
        struct AttemptGuard {
            gate: Option<Arc<KillSwitch>>,
            acknowledged: bool,
        }
        impl Drop for AttemptGuard {
            fn drop(&mut self) {
                if !self.acknowledged
                    && let Some(gate) = &self.gate
                {
                    gate.fault("atomic periodic batch publication refused or uncertain");
                }
            }
        }
        let mut guard = AttemptGuard {
            gate: self.kill_switch.clone(),
            acknowledged: false,
        };
        self.claimed_checkpoint = None;
        self.claimed_delivery_baseline = None;
        let result = match prefix {
            Some(prefix) => {
                self.store
                    .publish_periodic_batch(previous, members, batch_sha256, prefix)
                    .await
            }
            None => Err(crate::BatchPublicationError::NotAttempted),
        };
        guard.acknowledged = result.is_ok();
        result
    }

    /// Managed sessions deliver from the journal, not from return values of
    /// reconciliation/cancellation tasks. Legacy adapters use None.
    pub async fn durable_fill_batch(&mut self) -> Option<Vec<Fill>> {
        let delivery = self.fill_delivery.as_ref()?;
        if delivery.failed {
            return Some(Vec::new());
        }
        if delivery.pending.is_some() {
            self.fail_fill_delivery();
            return Some(Vec::new());
        }
        let checkpoint = delivery.checkpoint;
        match self.store.fills_after(checkpoint).await {
            Ok((high, fills)) => {
                if let Some(delivery) = &mut self.fill_delivery {
                    delivery.dirty = !fills.is_empty();
                    if !fills.is_empty() {
                        delivery.pending = Some((high, fills.iter().map(|f| f.id).collect()));
                    }
                }
                Some(fills)
            }
            Err(_) => {
                self.fail_fill_delivery();
                Some(Vec::new())
            }
        }
    }

    pub async fn acknowledge_fill_batch(&mut self, ids: &[FillId], applied: bool) {
        let Some(delivery) = &mut self.fill_delivery else {
            if !applied {
                self.report_health_fault("live ledger rejected exchange fill");
            }
            return;
        };
        let Some((high, pending)) = delivery.pending.take() else {
            self.fail_fill_delivery();
            return;
        };
        if !applied || pending != ids {
            self.fail_fill_delivery();
            return;
        }
        // Do not advance notification progress across a missing earlier
        // acknowledgement. Ledger progress remains independently authoritative.
        delivery.notification_pending = if !delivery.notification_failed
            && delivery.notification_checkpoint == delivery.checkpoint
        {
            Some((high, pending))
        } else {
            None
        };
        delivery.checkpoint = high;
        // Another task may have recorded fills while the loop applied
        // this batch. Keep the submission gate closed until they arrive.
        match self.store.latest_fill_sequence().await {
            Ok(latest) => delivery.dirty = latest > high,
            Err(_) => self.fail_fill_delivery(),
        }
    }

    /// Called only after synchronous strategy callbacks return for the exact
    /// newly applied batch. This is not a durable strategy-state checkpoint.
    pub fn acknowledge_fill_notifications(&mut self, ids: &[FillId], returned: bool) {
        let Some(delivery) = &mut self.fill_delivery else {
            return;
        };
        if delivery.failed || delivery.notification_failed {
            return;
        }
        match delivery.notification_pending.take() {
            Some((high, pending)) if returned && pending == ids => {
                delivery.notification_checkpoint = high;
                self.terminal_wakeup.notify_one();
            }
            _ => {
                // Notification receipt errors cannot invalidate a correctly
                // applied ledger. Keep ingesting and acknowledging executions.
                delivery.notification_failed = true;
                tracing::error!("live fill notification progress inconsistent");
                self.report_health_fault("live fill notification progress discrepancy");
            }
        }
    }

    pub fn fill_delivery_progress(&self) -> Option<FillDeliveryProgress> {
        self.fill_delivery
            .as_ref()
            .map(|delivery| FillDeliveryProgress {
                recovered_through: delivery.recovered_checkpoint,
                ledger_acknowledged_through: delivery.checkpoint,
                notifications_returned_through: (delivery.notification_checkpoint
                    > delivery.recovered_checkpoint)
                    .then_some(delivery.notification_checkpoint),
                ledger_failed: delivery.failed,
                notification_failed: delivery.notification_failed,
            })
    }

    pub fn terminal_delivery_progress(&self) -> Option<TerminalDeliveryProgress> {
        self.fill_delivery
            .as_ref()
            .map(|delivery| TerminalDeliveryProgress {
                recovered_through: delivery.recovered_terminal_checkpoint,
                notifications_returned_through: (delivery.terminal_checkpoint
                    > delivery.recovered_terminal_checkpoint)
                    .then_some(delivery.terminal_checkpoint),
                staged_count: delivery.terminal_pending.as_ref().map_or(0, Vec::len),
                failed: delivery.terminal_failed,
                blocked_by_fill_delivery: delivery.failed || delivery.notification_failed,
            })
    }

    /// Wake the supplemental source independently of market ticks.
    pub fn terminal_wakeup(&self) -> Arc<tokio::sync::Notify> {
        self.terminal_wakeup.clone()
    }

    pub async fn has_ready_terminal_batch(&mut self) -> bool {
        !self.read_ready_terminal_batch().await.is_empty()
    }

    async fn read_ready_terminal_batch(&mut self) -> Vec<crate::TerminalEvidence> {
        let Some(delivery) = &self.fill_delivery else {
            return Vec::new();
        };
        if delivery.failed || delivery.notification_failed || delivery.terminal_failed {
            return Vec::new();
        }
        match tokio::time::timeout(
            std::time::Duration::from_secs(2),
            self.store.terminals_after(
                delivery.terminal_checkpoint,
                delivery.notification_checkpoint,
            ),
        )
        .await
        {
            Ok(Ok(batch)) => batch,
            _ => {
                self.fail_terminal_delivery();
                Vec::new()
            }
        }
    }

    /// Stage an ordered terminal prefix only after all required fills have
    /// been represented in the ledger and their current-run callbacks returned.
    pub async fn ready_terminal_batch(&mut self) -> Vec<crate::TerminalEvidence> {
        if self
            .fill_delivery
            .as_ref()
            .is_some_and(|delivery| delivery.terminal_pending.is_some())
        {
            self.fail_terminal_delivery();
            return Vec::new();
        }
        let batch = self.read_ready_terminal_batch().await;
        if !batch.is_empty()
            && let Some(delivery) = &mut self.fill_delivery
        {
            delivery.terminal_pending = Some(batch.clone());
        }
        batch
    }

    /// Advance only after the exact ordered terminal callback batch returns.
    /// This receipt, like fill notification progress, is process-local.
    pub fn acknowledge_terminal_batch(&mut self, ids: &[OrderId]) {
        let Some(delivery) = &mut self.fill_delivery else {
            return;
        };
        if delivery.failed || delivery.notification_failed || delivery.terminal_failed {
            delivery.terminal_pending = None;
            return;
        }
        let Some(batch) = delivery.terminal_pending.take() else {
            self.fail_terminal_delivery();
            return;
        };
        if batch.iter().map(|e| e.order.id).ne(ids.iter().copied()) {
            self.fail_terminal_delivery();
            return;
        }
        if let Some(last) = batch.last() {
            delivery.terminal_checkpoint = last.sequence;
            self.terminal_wakeup.notify_one();
        }
    }

    fn fail_terminal_delivery(&mut self) {
        if let Some(delivery) = &mut self.fill_delivery {
            delivery.terminal_failed = true;
        }
        self.report_health_fault("live terminal delivery evidence discrepancy");
    }

    pub async fn terminal_evidence(
        &self,
        id: OrderId,
    ) -> Result<Option<crate::TerminalEvidence>, OmsError> {
        self.store.terminal_evidence(id).await
    }

    /// Local read-only execution attribution, including terminal orders.
    pub async fn fill_identity(&self, id: FillId) -> Result<Option<crate::FillIdentity>, OmsError> {
        self.store.fill_identity(id).await
    }

    pub async fn fill_identities(
        &self,
        ids: &[FillId],
    ) -> Result<Vec<Option<crate::FillIdentity>>, OmsError> {
        self.store.fill_identities(ids).await
    }

    fn fail_fill_delivery(&mut self) {
        if let Some(delivery) = &mut self.fill_delivery {
            delivery.failed = true;
            delivery.dirty = true;
        }
        tracing::error!("durable fill delivery inconsistent; restart and reconcile required");
        self.report_health_fault("live fill delivery or ledger discrepancy");
    }

    /// Sets the age threshold for warning about an unresolved submission.
    /// No age or negative lookup is proof of non-execution.
    pub fn with_unsent_order_grace(mut self, grace: std::time::Duration) -> Self {
        self.unsent_order_grace = grace;
        self
    }

    /// Attaches a [`KillSwitch`]: while engaged, `submit_order` fails
    /// with `OmsError::TradingHalted` (cancels remain allowed).
    pub fn with_kill_switch(mut self, kill_switch: Arc<KillSwitch>) -> Self {
        self.kill_switch = Some(kill_switch);
        self
    }

    /// Clone the exact submission gate before sharing the manager with
    /// async exchange tasks. Reading it never requires the manager lock.
    pub fn submission_gate(&self) -> Option<Arc<KillSwitch>> {
        self.kill_switch.clone()
    }

    /// Submits a new order:
    /// 1. Runs `risk_checker` (if configured) against `intent`; returns
    ///    `Err(OmsError::RiskCheckFailed)` without creating any order if
    ///    it fails. `positions`/`balances` are caller-supplied snapshots
    ///    passed straight through to `risk_checker.check(..)` --
    ///    `OrderManager` does not own position/balance tracking itself
    ///    (that is sub-project #11's scope).
    /// 2. Constructs an `Order` (status `New`, `exchange_order_id:
    ///    None`), persists it via `store.upsert_order` BEFORE calling
    ///    the gateway (a local record the gateway never accepted is
    ///    recoverable via reconciliation or manual review; a
    ///    gateway-accepted order with no local record is not).
    /// 3. Calls `gateway.submit_order`:
    ///    - `Accepted { exchange_order_id }`: updates the order's
    ///      `exchange_order_id` field, re-persists, inserts into
    ///      `open_orders`, returns `Ok(order_id)`.
    ///    - `Rejected { reason }`: transitions the order to `Rejected`,
    ///      re-persists, does NOT insert into `open_orders`, returns
    ///      `Err(OmsError::OrderRejected { reason })`.
    ///    - `Uncertain { reason }`: leaves the order's status as `New`
    ///      (already persisted), inserts into `open_orders` anyway (it
    ///      is genuinely uncertain whether it's live), logs a
    ///      `tracing::warn!`, and returns `Ok(order_id)` -- only
    ///      `reconcile()` will later resolve the true status.
    pub async fn submit_order(
        &mut self,
        intent: OrderIntent,
        positions: &HashMap<String, Position>,
        balances: &HashMap<String, Decimal>,
    ) -> Result<OrderId, OmsError> {
        self.submit_order_inner(intent, positions, balances, false, None, (None, None))
            .await
    }

    /// Persist the scoped strategy identity in the same transaction as
    /// the client order and any reservations before gateway submission.
    pub async fn submit_correlated_order(
        &mut self,
        intent: OrderIntent,
        positions: &HashMap<String, Position>,
        balances: &HashMap<String, Decimal>,
        link: crate::IntentLink,
    ) -> Result<OrderId, OmsError> {
        self.submit_order_inner(
            intent,
            positions,
            balances,
            false,
            None,
            (Some(link.validate()?), None),
        )
        .await
    }

    /// EMS already persisted its dispatch quantity. Refuse rather than
    /// silently changing the quantity recorded by the parent scheduler.
    pub async fn submit_child_order(&mut self, intent: OrderIntent) -> Result<OrderId, OmsError> {
        self.submit_order_inner(
            intent,
            &HashMap::new(),
            &HashMap::new(),
            true,
            None,
            (None, None),
        )
        .await
    }

    /// Reserve a complete parent budget before EMS persists/schedules it.
    /// Full quantity must conform at admission; each child revalidates.
    pub async fn reserve_ems_parent(
        &mut self,
        id: Uuid,
        mut intent: OrderIntent,
    ) -> Result<(), OmsError> {
        self.direct_capital_parent_free = false;
        self.invalidate_parent_projection();
        if !self.store.inventory_bound() {
            return Ok(());
        }
        if self
            .kill_switch
            .as_ref()
            .is_some_and(|k| k.blocks_submissions())
            || self
                .fill_delivery
                .as_ref()
                .is_none_or(|d| d.dirty || d.failed)
            || self.reservation_breached
        {
            return Err(self
                .retain_managed_refusal(
                    &intent,
                    ManagedRefusal::ParentHealthBlocked,
                    OmsError::TradingHalted {
                        reason: "managed parent admission requires reconciled healthy inventory"
                            .into(),
                    },
                )
                .await);
        }
        if let Err(error) = self.store.verify_inventory_lease().await {
            return Err(self
                .retain_managed_refusal(&intent, ManagedRefusal::LeaseUnavailable, error)
                .await);
        }
        if intent.routing != apexes_strategy::OrderRouting::Fixed {
            return Err(self
                .retain_managed_refusal(
                    &intent,
                    ManagedRefusal::ParentRouting,
                    OmsError::OrderRejected {
                        reason: "managed EMS requires fixed routing".into(),
                    },
                )
                .await);
        }
        let requested = intent.clone();
        let reservation = self
            .validate_managed_spot_order(&mut intent)
            .await?
            .ok_or_else(|| OmsError::InvalidRow {
                reason: "missing parent reservation".into(),
            })?;
        if requested.quantity != intent.quantity {
            return Err(self
                .retain_managed_refusal(
                    &requested,
                    ManagedRefusal::ParentConformance,
                    OmsError::OrderRejected {
                        reason: "parent quantity must conform to current trading rules".into(),
                    },
                )
                .await);
        }
        // A parent also locks its receipt asset, even against an existing
        // direct order spending it. Recheck every potentially affected asset.
        let assets = [
            Some(reservation.spend_asset.as_str()),
            Some(reservation.receipt_asset.as_str()),
            reservation
                .commission
                .as_ref()
                .and_then(|c| c.discount_asset.as_deref()),
        ];
        if self.spot_reservations.values().any(|r| {
            [
                Some(r.spend_asset.as_str()),
                Some(r.receipt_asset.as_str()),
                r.commission
                    .as_ref()
                    .and_then(|c| c.discount_asset.as_deref()),
            ]
            .into_iter()
            .flatten()
            .any(|a| assets.contains(&Some(a)))
        }) {
            return Err(self
                .retain_managed_refusal(
                    &intent,
                    ManagedRefusal::ParentAssetsConflict,
                    OmsError::OrderRejected {
                        reason: "working order conflicts with EMS parent assets".into(),
                    },
                )
                .await);
        }
        if let Err(error) = self
            .store
            .check_parent_capital(None, &intent, &reservation)
            .await
        {
            return Err(self
                .retain_managed_refusal(&intent, ManagedRefusal::ParentCapitalRefused, error)
                .await);
        }
        match self
            .store
            .reserve_parent_capital(id, &intent, &reservation)
            .await
        {
            Ok(()) => Ok(()),
            Err(error) => Err(self
                .retain_managed_refusal(&intent, ManagedRefusal::ParentCapitalRefused, error)
                .await),
        }
    }

    pub async fn verify_ems_parent(
        &mut self,
        id: Uuid,
        symbol: &str,
        side: Side,
        total: Decimal,
        submitted: Decimal,
    ) -> Result<(), OmsError> {
        if !self.store.inventory_bound() {
            return Ok(());
        }
        self.store.verify_inventory_lease().await?;
        self.store
            .verify_parent_capital(id, symbol, side, total, submitted)
            .await
    }

    /// A terminal scheduler may request release, but working child orders
    /// retain the lock; the fill-delivery gate protects final proceeds.
    pub async fn release_ems_parent(&mut self, id: Uuid) -> Result<(), OmsError> {
        self.direct_capital_parent_free = false;
        self.invalidate_parent_projection();
        if !self.store.inventory_bound() {
            return Ok(());
        }
        self.store.verify_inventory_lease().await?;
        self.store.release_parent_capital(id).await
    }

    pub async fn submit_allocated_child(
        &mut self,
        parent: Uuid,
        intent: OrderIntent,
    ) -> Result<OrderId, OmsError> {
        self.direct_capital_parent_free = false;
        self.invalidate_parent_projection();
        let parent = self.store.inventory_bound().then_some(parent);
        self.submit_order_inner(
            intent,
            &HashMap::new(),
            &HashMap::new(),
            true,
            parent,
            (None, None),
        )
        .await
    }

    /// Preserve dispatch ownership before the actual gateway call,
    /// even if managed capital allocation is disabled.
    pub async fn submit_dispatched_child(
        &mut self,
        link: crate::ChildLink,
        intent: OrderIntent,
    ) -> Result<OrderId, OmsError> {
        self.direct_capital_parent_free = false;
        self.invalidate_parent_projection();
        let link = link.validate()?;
        if let Some(existing) = self.store.client_order_for_dispatch(link).await? {
            return Ok(existing);
        }
        let allocation = self.store.inventory_bound().then_some(link.parent_id.0);
        match self
            .submit_order_inner(
                intent,
                &HashMap::new(),
                &HashMap::new(),
                true,
                allocation,
                (None, Some(link)),
            )
            .await
        {
            Ok(order_id) => Ok(order_id),
            Err(error) => {
                // A concurrent repair may have persisted the exact dispatch
                // while this attempt was in flight. Re-read the unique
                // identity before reporting failure; never issue a second
                // exchange submission for the same dispatch ID.
                match self.store.client_order_for_dispatch(link).await? {
                    Some(existing) => Ok(existing),
                    None => Err(error),
                }
            }
        }
    }

    async fn submit_order_inner(
        &mut self,
        mut intent: OrderIntent,
        positions: &HashMap<String, Position>,
        balances: &HashMap<String, Decimal>,
        exact_quantity: bool,
        parent: Option<Uuid>,
        correlation: (Option<crate::IntentLink>, Option<crate::ChildLink>),
    ) -> Result<OrderId, OmsError> {
        self.invalidate_parent_projection();
        apexes_telemetry::trace::observe(apexes_telemetry::trace::Operation::OmsSubmit, async {
            let (link, child) = correlation;
            if let Some(kill_switch) = &self.kill_switch
                && kill_switch.blocks_submissions()
            {
                apexes_telemetry::metrics()
                    .orders_submitted
                    .with_label_values(&[apexes_telemetry::order_result::HALTED])
                    .inc();
                return Err(self
                    .retain_managed_refusal(
                        &intent,
                        ManagedRefusal::HealthBlocked,
                        OmsError::TradingHalted {
                            reason: kill_switch
                                .reason()
                                .or_else(|| kill_switch.health_reason())
                                .unwrap_or_default(),
                        },
                    )
                    .await);
            }
            if intent.reduce_only
                && (!self.gateway.supports_reduce_only()
                    || self.store.inventory_bound()
                    || parent.is_some()
                    || child.is_some()
                    || !positions
                        .get(&intent.symbol)
                        .is_some_and(|p| intent.reduces_position(p))
                    || self.open_orders.values().any(|o| {
                        o.symbol == intent.symbol
                            && o.venue == intent.venue
                            && o.asset_class == intent.asset_class
                    }))
            {
                return Err(OmsError::OrderRejected {
                    reason:
                        "reduce-only intent lacks qualified direct closing scope or owned quantity"
                            .into(),
                });
            }
            if let Some(delivery) = &self.fill_delivery {
                let reason = if delivery.terminal_failed {
                    Some("live terminal notification progress requires recovery")
                } else if delivery.notification_failed {
                    Some("live fill notification progress requires recovery")
                } else if delivery.dirty || delivery.failed {
                    Some("durable executions await ledger acknowledgement")
                } else {
                    None
                };
                if let Some(reason) = reason {
                    return Err(self
                        .retain_managed_refusal(
                            &intent,
                            ManagedRefusal::FillDeliveryBlocked,
                            OmsError::TradingHalted {
                                reason: reason.into(),
                            },
                        )
                        .await);
                }
            }
            if self.reservation_breached {
                self.report_health_fault(
                    "managed spot reservation exceeded; audited reconciliation required",
                );
                return Err(self
                    .retain_managed_refusal(
                        &intent,
                        ManagedRefusal::ReservationBreached,
                        OmsError::TradingHalted {
                            reason: "persisted reservation breach requires reconciliation".into(),
                        },
                    )
                    .await);
            }
            let requested = intent.clone();
            let reservation = match self.validate_managed_spot_order(&mut intent).await {
                Ok(reservation) => reservation,
                Err(error) => {
                    if matches!(error, OmsError::QueryFailed { .. }) {
                        self.report_health_fault("managed spot inventory persistence unavailable");
                    }
                    return Err(error);
                }
            };
            if exact_quantity && requested.quantity != intent.quantity {
                return Err(self
                    .retain_managed_refusal(
                        &requested,
                        ManagedRefusal::ChildConformance,
                        OmsError::OrderRejected {
                            reason:
                                "EMS child quantity must already conform to current exchange rules"
                                    .into(),
                        },
                    )
                    .await);
            }
            if let Some(r) = &reservation
                && let Err(error) = self.store.check_parent_capital(parent, &intent, r).await
            {
                return Err(self
                    .retain_managed_refusal(&intent, ManagedRefusal::ParentCapitalRefused, error)
                    .await);
            }
            let mut risk_intent = intent.clone();
            let mut risk_positions = positions.clone();
            if let Some(evidence) = &reservation {
                if risk_intent.price.is_none() {
                    risk_intent.price = Some(evidence.reference_price);
                }
                // The position cap must not depend on a caller supplying a
                // snapshot (EMS children supply none). This quantity-only
                // risk input is never published as a recovered cost basis.
                if intent.side == Side::Buy {
                    let position =
                        risk_positions
                            .entry(intent.symbol.clone())
                            .or_insert(Position {
                                symbol: intent.symbol.clone(),
                                quantity: Decimal::ZERO,
                                average_entry_price: Decimal::ZERO,
                                leverage: None,
                                margin_mode: None,
                                allocated_margin: Decimal::ZERO,
                            });
                    position.quantity = evidence.owned_quantity;
                }
            }
            let risk_evaluated_at = Utc::now();
            if let Some(checker) = &self.risk_checker
                && let Err(violations) = checker.check(
                    &risk_intent,
                    &risk_positions,
                    balances,
                    &self.open_orders,
                    risk_evaluated_at,
                )
            {
                // Persist the exact checked intent and stable violation
                // classifications before returning; no gateway call occurs.
                self.store
                    .record_pre_trade_risk_refusal(&risk_intent, &violations, risk_evaluated_at)
                    .await?;
                apexes_telemetry::metrics()
                    .orders_submitted
                    .with_label_values(&[apexes_telemetry::order_result::RISK_REJECTED])
                    .inc();
                return Err(OmsError::RiskCheckFailed { violations });
            }

            let result = self
                .place_order(intent, false, reservation, parent, link, child)
                .await;
            if matches!(
                &result,
                Err(OmsError::QueryFailed { .. } | OmsError::SubmissionUnresolved { .. })
            ) {
                self.report_health_fault("OMS submission persistence or reconciliation failed");
            }
            result
        })
        .await
    }

    pub fn report_health_fault(&self, reason: &'static str) {
        if let Some(ks) = &self.kill_switch {
            ks.fault(reason);
        }
    }

    /// Submits a position-closing order for the kill switch's flatten
    /// step. Deliberately bypasses the kill switch (it is engaged by
    /// definition) AND the pre-trade risk checks (they exist to stop risk
    /// being added; a closing order must not be blocked by, say, a position
    /// limit). Callers must only pass orders that reduce exposure.
    pub async fn submit_flatten_order(&mut self, intent: OrderIntent) -> Result<OrderId, OmsError> {
        tracing::warn!(symbol = %intent.symbol, side = ?intent.side, quantity = %intent.quantity, "submitting flatten order (bypasses halt and pre-trade risk)");
        self.place_order(intent, true, None, None, None, None).await
    }

    /// Validate fresh rule/availability evidence and reserve the spend
    /// asset exclusively while a working order could still consume it.
    /// Do not credit pending receipts, or infer safety from exchange
    /// free balance alone when an earlier request may still be in flight.
    /// Record the original requested intent before exchange-rule
    /// conformance; the journal cannot grant execution authority.
    async fn validate_managed_spot_order(
        &mut self,
        intent: &mut OrderIntent,
    ) -> Result<Option<SpotReservation>, OmsError> {
        let requested = intent.clone();
        match self.validate_managed_spot_order_inner(intent).await {
            Ok(value) => Ok(value),
            Err(failure) => Err(self
                .retain_managed_refusal(&requested, failure.code, failure.error)
                .await),
        }
    }

    async fn retain_managed_refusal(
        &self,
        intent: &OrderIntent,
        code: ManagedRefusal,
        original: OmsError,
    ) -> OmsError {
        if self.store.inventory_bound()
            && let Err(error) = self
                .store
                .record_managed_refusal(intent, code, Utc::now())
                .await
        {
            self.report_health_fault("managed admission refusal evidence unavailable");
            return error;
        }
        original
    }

    async fn validate_managed_spot_order_inner(
        &mut self,
        intent: &mut OrderIntent,
    ) -> Result<Option<SpotReservation>, ManagedAdmissionFailure> {
        if !self.store.inventory_bound() {
            return Ok(None);
        }
        if intent.asset_class != AssetClass::Spot
            || intent.venue != apexes_core::Venue::Binance
            || intent.quantity <= Decimal::ZERO
            || intent.leverage.is_some()
            || intent.margin_mode.is_some()
        {
            return Err(ManagedRefusal::InvalidIntent.rejection());
        }
        if self
            .spot_scope
            .as_ref()
            .is_some_and(|scope| !scope.contains_key(&intent.symbol))
        {
            return Err(ManagedRefusal::OutsideScope.rejection());
        }
        self.spot_reservations
            .retain(|id, _| self.open_orders.contains_key(id));
        if self.open_orders.keys().any(|id| {
            self.spot_reservations
                .get(id)
                .is_none_or(|r| r.commission.is_none())
        }) {
            return Err(ManagedRefusal::UnverifiedWorkingReservation.rejection());
        }
        if self
            .open_orders
            .values()
            .any(|o| o.exchange_order_id.is_none())
        {
            return Err(ManagedRefusal::UnresolvedSubmission.rejection());
        }
        let evidence = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            self.gateway.spot_preflight(intent),
        )
        .await
        .map_err(|_| ManagedRefusal::PreflightTimeout.rejection())?
        .map_err(|reason| {
            ManagedRefusal::PreflightUnavailable.with_error(OmsError::OrderRejected { reason })
        })?;
        if evidence.reference_price <= Decimal::ZERO
            || evidence.free_base < Decimal::ZERO
            || evidence.free_quote < Decimal::ZERO
            || evidence.base.is_empty()
            || evidence.quote.is_empty()
            || evidence.base == evidence.quote
            || self.spot_scope.as_ref().is_some_and(|scope| {
                scope.get(&intent.symbol) != Some(&(evidence.base.clone(), evidence.quote.clone()))
            })
        {
            return Err(ManagedRefusal::InvalidPreflight.rejection());
        }
        if evidence.quantity <= Decimal::ZERO
            || evidence.quantity > intent.quantity
            || !match (intent.order_type, intent.side, intent.price, evidence.price) {
                (apexes_core::OrderType::Market, _, None, None) => true,
                (apexes_core::OrderType::LimitMaker, _, Some(old), Some(new)) => {
                    new > Decimal::ZERO && new <= old
                }
                (_, Side::Buy, Some(old), Some(new)) => new > Decimal::ZERO && new <= old,
                (_, Side::Sell, Some(old), Some(new)) => new > Decimal::ZERO && new >= old,
                _ => false,
            }
        {
            return Err(ManagedRefusal::NonpassiveConformance.rejection());
        }
        let requires_cap =
            intent.side == Side::Buy && intent.order_type == apexes_core::OrderType::Market;
        if requires_cap != evidence.market_buy_cap.is_some()
            || evidence
                .market_buy_cap
                .is_some_and(|cap| cap <= Decimal::ZERO || cap != evidence.reference_price)
        {
            return Err(ManagedRefusal::MarketBuyCap.rejection());
        }
        let commission = evidence.commission;
        let age = Utc::now() - commission.observed_at;
        if !commission.valid()
            || age < chrono::TimeDelta::zero()
            || age > chrono::TimeDelta::seconds(5)
        {
            return Err(ManagedRefusal::CommissionEvidence.rejection());
        }
        // Fees paid in another managed base asset cannot be attributed
        // to this symbol's inventory. Require discount disabled there.
        if let Some(fee_asset) = &commission.discount_asset
            && self.spot_scope.as_ref().is_some_and(|scope| {
                scope
                    .iter()
                    .any(|(symbol, (base, _))| symbol != &intent.symbol && base == fee_asset)
            })
        {
            return Err(ManagedRefusal::DiscountAssetScope.rejection());
        }
        let discount_fee = match commission.discount_asset.as_deref() {
            Some(asset) if asset != evidence.base && asset != evidence.quote => {
                if intent.side == Side::Sell
                    && (intent.order_type != apexes_core::OrderType::LimitMaker
                        || evidence.price != Some(evidence.reference_price))
                {
                    return Err(ManagedRefusal::SellPriceBound.rejection());
                }
                let balance = evidence
                    .discount_balance
                    .ok_or_else(|| ManagedRefusal::DiscountBalanceMissing.rejection())?;
                let age = Utc::now() - balance.observed_at;
                if !balance.valid()
                    || age < chrono::TimeDelta::zero()
                    || age > chrono::TimeDelta::seconds(5)
                {
                    return Err(ManagedRefusal::DiscountBalanceInvalid.rejection());
                }
                let fee_quote = evidence
                    .quantity
                    .checked_mul(evidence.reference_price)
                    .and_then(|notional| notional.checked_mul(commission.discounted_rate))
                    .ok_or_else(|| ManagedRefusal::FeeNotionalOverflow.rejection())?;
                let amount = fee_quote
                    .checked_div(balance.quote_price)
                    .ok_or_else(|| ManagedRefusal::FeeConversionOverflow.rejection())?
                    .round_dp_with_strategy(8, RoundingStrategy::AwayFromZero);
                if amount > balance.free {
                    return Err(ManagedRefusal::DiscountBalanceInsufficient.rejection());
                }
                Some((amount, balance.quote_price, balance.observed_at))
            }
            _ => {
                if evidence.discount_balance.is_some() {
                    return Err(ManagedRefusal::UnexpectedDiscountEvidence.rejection());
                }
                None
            }
        };
        intent.quantity = evidence.quantity;
        intent.price = evidence.price;
        let owned = self
            .store
            .owned_spot_quantity(&intent.symbol, intent.venue, &evidence.base)
            .await?;
        if owned < Decimal::ZERO {
            self.report_health_fault("negative durable strategy spot inventory");
            return Err(ManagedRefusal::NegativeInventory.rejection());
        }
        let (asset, receipt_asset, required, free) = match intent.side {
            Side::Sell => {
                if self.open_orders.values().any(|o| o.symbol == intent.symbol) {
                    return Err(ManagedRefusal::WorkingReduction.rejection());
                }
                if owned > evidence.free_base {
                    self.report_health_fault(
                        "strategy spot inventory exceeds free exchange inventory",
                    );
                    return Err(ManagedRefusal::InventoryDiscrepancy.rejection());
                }
                // Normal Spot sale fees come from quote receipts, not
                // base principal. If the discount asset is the base,
                // reserve the undiscounted base-equivalent amount too.
                let required =
                    if commission.discount_asset.as_deref() == Some(evidence.base.as_str()) {
                        intent
                            .quantity
                            .checked_mul(Decimal::ONE + commission.rate)
                            .ok_or_else(|| ManagedRefusal::FeeReservationOverflow.rejection())?
                    } else {
                        intent.quantity
                    };
                if required > owned {
                    return Err(ManagedRefusal::OwnedInventoryInsufficient.rejection());
                }
                (evidence.base, evidence.quote, required, evidence.free_base)
            }
            Side::Buy => {
                // Keep the full quote-fee fallback reserved as well as the
                // third token: Binance may charge the quote asset if its
                // discount balance is unavailable at execution time.
                let cost = intent
                    .quantity
                    .checked_mul(evidence.reference_price)
                    .and_then(|v| v.checked_mul(Decimal::ONE + commission.rate))
                    .ok_or_else(|| ManagedRefusal::ReservationOverflow.rejection())?;
                (evidence.quote, evidence.base, cost, evidence.free_quote)
            }
        };
        if self.spot_reservations.values().any(|reserved| {
            let existing_fee = reserved
                .commission
                .as_ref()
                .and_then(|c| c.discount_asset.as_deref());
            let new_fee = commission.discount_asset.as_deref();
            reserved.spend_asset == asset
                || reserved.receipt_asset == asset
                || existing_fee.is_some_and(|fee| fee == asset || fee == receipt_asset)
                || new_fee.is_some_and(|fee| {
                    fee == reserved.spend_asset
                        || fee == reserved.receipt_asset
                        || Some(fee) == existing_fee
                })
        }) {
            return Err(ManagedRefusal::WorkingAssetConflict.rejection());
        }
        if required > free {
            return Err(ManagedRefusal::FreeBalanceInsufficient.rejection());
        }
        Ok(Some(SpotReservation {
            spend_asset: asset,
            receipt_asset,
            amount: required,
            owned_quantity: owned,
            reference_price: evidence.reference_price,
            market_buy_cap: evidence.market_buy_cap,
            commission: Some(commission),
            discount_fee_amount: discount_fee.map(|(amount, _, _)| amount),
            discount_fee_price: discount_fee.map(|(_, price, _)| price),
            discount_fee_at: discount_fee.map(|(_, _, observed_at)| observed_at),
        }))
    }

    /// Persists, then sends, one order. Shared tail of `submit_order` and
    /// `submit_flatten_order`; both paths enforce unresolved-submission safety.
    async fn place_order(
        &mut self,
        intent: OrderIntent,
        flatten: bool,
        reservation: Option<SpotReservation>,
        parent: Option<Uuid>,
        link: Option<crate::IntentLink>,
        child: Option<crate::ChildLink>,
    ) -> Result<OrderId, OmsError> {
        if self
            .kill_switch
            .as_ref()
            .is_some_and(|gate| !gate.promotion_dispatch_authority_valid())
        {
            return Err(OmsError::TradingHalted {
                reason: "runtime promotion lease or startup handoff unavailable".into(),
            });
        }
        if flatten
            && self
                .kill_switch
                .as_ref()
                .is_some_and(|gate| gate.shutdown_cancel_requested())
        {
            return Err(OmsError::TradingHalted {
                reason: "cancel-and-stop does not permit flatten orders".into(),
            });
        }
        if (intent.reduce_only
            && (!intent.valid_reduce_only_scope()
                || !self.gateway.supports_reduce_only()
                || self.store.inventory_bound()
                || parent.is_some()
                || child.is_some()
                || self.open_orders.values().any(|o| {
                    o.symbol == intent.symbol
                        && o.venue == intent.venue
                        && o.asset_class == intent.asset_class
                })))
            || (flatten && intent.asset_class == AssetClass::Perpetual && !intent.reduce_only)
        {
            return Err(OmsError::OrderRejected {
                reason: "unqualified reduce-only or perpetual flatten order".into(),
            });
        }
        // Do not rely on strategies checking has_open_order: the OMS is
        // the final guard, including when a caller attempts a flatten.
        if let Some(pending) = self.open_orders.values().find(|o| {
            o.exchange_order_id.is_none()
                && o.symbol == intent.symbol
                && o.venue == intent.venue
                && o.asset_class == intent.asset_class
        }) {
            return Err(OmsError::SubmissionUnresolved {
                order_id: pending.id,
            });
        }
        if let Err(error) = self.store.verify_inventory_lease().await {
            self.report_health_fault("live inventory lease lost");
            return Err(error);
        }
        if flatten && self.store.inventory_bound() {
            return Err(OmsError::OrderRejected {
                reason: "managed Spot cannot bypass health through flatten".into(),
            });
        }
        let now = Utc::now();
        let mut order = Order {
            reduce_only: intent.reduce_only,
            id: OrderId(Uuid::new_v4()),
            exchange_order_id: None,
            symbol: intent.symbol,
            venue: intent.venue,
            asset_class: intent.asset_class,
            side: intent.side,
            order_type: intent.order_type,
            quantity: intent.quantity,
            price: intent.price,
            stop_price: intent.stop_price,
            leverage: intent.leverage,
            margin_mode: intent.margin_mode,
            filled_quantity: Decimal::ZERO,
            status: OrderStatus::New,
            created_at: now,
            updated_at: now,
        };
        self.store
            .begin_submission(&order, reservation.as_ref(), parent, link, child)
            .await?;
        let order_id = order.id;
        // Retain the guard before awaiting network I/O. Cancellation or a
        // failed acknowledgement write must not erase an in-flight order.
        self.open_orders.insert(order_id, order.clone());
        let market_buy_cap = reservation.as_ref().and_then(|r| r.market_buy_cap);
        if let Some(reservation) = reservation {
            tracing::debug!(asset = %reservation.spend_asset, amount = %reservation.amount, "managed spot spend reserved");
            self.spot_reservations.insert(order_id, reservation);
        }
        if let Some(ks) = &self.kill_switch
            && (!ks.promotion_dispatch_authority_valid() || (!flatten && ks.blocks_submissions()))
        {
            // No gateway call occurred: persist a definite local refusal.
            order.status = OrderStatus::Rejected;
            order.updated_at = Utc::now();
            if let Err(error) = self
                .store
                .record_definite_submission_refusal(&order, None)
                .await
            {
                self.report_health_fault("definite local submission refusal persistence failed");
                return Err(error);
            }
            self.store.settle_parent_capital(order_id.0).await?;
            self.open_orders.remove(&order_id);
            self.spot_reservations.remove(&order_id);
            return Err(OmsError::TradingHalted {
                reason: ks
                    .reason()
                    .or_else(|| ks.health_reason())
                    .unwrap_or_default(),
            });
        }

        let submit_started = std::time::Instant::now();
        let outcome = apexes_telemetry::trace::observe(
            apexes_telemetry::trace::Operation::ExchangeSubmit,
            async {
                match market_buy_cap {
                    Some(cap) => self.gateway.submit_bounded_spot_buy(&order, cap).await,
                    None => self.gateway.submit_order(&order).await,
                }
            },
        )
        .await;
        let telemetry = apexes_telemetry::metrics();
        telemetry.observe_submit_latency(submit_started.elapsed());
        telemetry
            .orders_submitted
            .with_label_values(&[match &outcome {
                GatewayOutcome::Accepted { .. } => apexes_telemetry::order_result::ACCEPTED,
                GatewayOutcome::Rejected { .. } => apexes_telemetry::order_result::REJECTED,
                GatewayOutcome::Uncertain { .. } => apexes_telemetry::order_result::UNCERTAIN,
            }])
            .inc();
        let result = match outcome {
            GatewayOutcome::Accepted { exchange_order_id } => {
                order.exchange_order_id = Some(exchange_order_id);
                order.updated_at = Utc::now();
                self.store.upsert_order(&order).await?;
                let order_id = order.id;
                self.open_orders.insert(order_id, order);
                Ok(order_id)
            }
            GatewayOutcome::Rejected { reason } => {
                order.status = OrderStatus::Rejected;
                order.updated_at = Utc::now();
                if let Err(error) = self
                    .store
                    .record_definite_submission_refusal(&order, Some(&reason))
                    .await
                {
                    self.report_health_fault(
                        "definite gateway submission refusal persistence failed",
                    );
                    return Err(error);
                }
                self.store.settle_parent_capital(order_id.0).await?;
                self.open_orders.remove(&order_id);
                self.spot_reservations.remove(&order_id);
                Err(OmsError::OrderRejected { reason })
            }
            GatewayOutcome::Uncertain { .. } => {
                self.report_health_fault("OMS order submission outcome uncertain");
                tracing::warn!(
                    order_id = ?order.id,
                    "order submission outcome uncertain; deferring to reconcile()"
                );
                order.updated_at = Utc::now();
                // If this write fails, the durable Submitting marker and
                // the in-memory unknown-ID guard remain in place.
                self.store.upsert_order(&order).await?;
                self.open_orders.insert(order_id, order);
                Ok(order_id)
            }
        };
        telemetry.open_orders.set(self.open_orders.len() as i64);
        result
    }

    /// Amends an open resting limit order's quantity and/or price on the
    /// exchange and persists the updated parameters on `Accepted`.
    pub async fn amend_order(
        &mut self,
        order_id: OrderId,
        amend: crate::gateway::OrderAmend,
    ) -> Result<(), OmsError> {
        self.invalidate_parent_projection();
        if self
            .kill_switch
            .as_ref()
            .is_some_and(|gate| !gate.promotion_dispatch_authority_valid())
        {
            return Err(OmsError::TradingHalted {
                reason: "runtime promotion lease or startup handoff unavailable".into(),
            });
        }
        if self
            .kill_switch
            .as_ref()
            .is_some_and(|gate| gate.shutdown_cancel_requested())
        {
            return Err(OmsError::TradingHalted {
                reason: "cancel-and-stop does not permit order amendments".into(),
            });
        }
        let order = self
            .open_orders
            .get(&order_id)
            .ok_or(OmsError::OrderNotFound { order_id })?;

        if !matches!(
            order.status,
            OrderStatus::New | OrderStatus::PartiallyFilled
        ) {
            return Err(OmsError::OrderNotAmendable {
                order_id,
                reason: format!("status {:?} is not open", order.status),
            });
        }
        if order.order_type != apexes_core::OrderType::Limit || order.price.is_none() {
            return Err(OmsError::OrderNotAmendable {
                order_id,
                reason: "only limit orders with an existing price can be amended".into(),
            });
        }
        if order.exchange_order_id.is_none() {
            return Err(OmsError::ExchangeOrderIdUnknown { order_id });
        }
        if amend.new_quantity.is_none() && amend.new_price.is_none() {
            return Err(OmsError::OrderNotAmendable {
                order_id,
                reason: "amend requires at least one of new_quantity or new_price".into(),
            });
        }
        if let Some(qty) = amend.new_quantity
            && (qty <= Decimal::ZERO || qty <= order.filled_quantity)
        {
            return Err(OmsError::OrderNotAmendable {
                order_id,
                reason: "new_quantity must exceed zero and already filled_quantity".into(),
            });
        }
        if let Some(price) = amend.new_price
            && price <= Decimal::ZERO
        {
            return Err(OmsError::OrderNotAmendable {
                order_id,
                reason: "new_price must be positive".into(),
            });
        }
        if self.spot_reservations.contains_key(&order_id) {
            let increases_qty = amend.new_quantity.is_some_and(|qty| qty > order.quantity);
            let increases_price = amend
                .new_price
                .zip(order.price)
                .is_some_and(|(new_p, old_p)| new_p > old_p);
            if increases_qty || increases_price {
                return Err(OmsError::OrderNotAmendable {
                    order_id,
                    reason: "cannot increase reserved Spot order quantity or price".into(),
                });
            }
        }

        let order_snapshot = order.clone();
        if self
            .kill_switch
            .as_ref()
            .is_some_and(|gate| !gate.promotion_dispatch_authority_valid())
        {
            return Err(OmsError::TradingHalted {
                reason: "runtime promotion lease or startup handoff unavailable".into(),
            });
        }
        match self.gateway.amend_order(&order_snapshot, &amend).await {
            GatewayOutcome::Accepted { exchange_order_id } => {
                let mut updated = order_snapshot;
                if let Some(qty) = amend.new_quantity {
                    updated.quantity = qty;
                }
                if let Some(price) = amend.new_price {
                    updated.price = Some(price);
                }
                updated.exchange_order_id = Some(exchange_order_id);
                updated.updated_at = Utc::now();
                self.store.update_amended_order(&updated).await?;
                self.open_orders.insert(order_id, updated);
                Ok(())
            }
            GatewayOutcome::Rejected { reason } => Err(OmsError::OrderRejected { reason }),
            GatewayOutcome::Uncertain { reason } => {
                tracing::warn!(
                    order_id = ?order_id,
                    reason,
                    "order amend outcome uncertain; deferring to reconcile()"
                );
                Ok(())
            }
        }
    }

    /// Cancels an existing order:
    /// 1. Looks up `order_id` in `open_orders`; returns
    ///    `Err(OmsError::OrderNotFound)` if absent, or
    ///    `Err(OmsError::OrderNotCancellable { current_status })` if its
    ///    status isn't `New`/`PartiallyFilled`.
    /// 2. Checks `order.exchange_order_id`: if `None` (this order's
    ///    original `submit_order` call returned `Uncertain` and has not
    ///    yet been resolved by `reconcile()`), returns
    ///    `Err(OmsError::ExchangeOrderIdUnknown)` rather than calling
    ///    the gateway.
    /// 3. Otherwise calls `gateway.cancel_order`. Same three-way
    ///    `GatewayOutcome` handling as `submit_order`: `Accepted` ->
    ///    mark `Cancelled`, remove from `open_orders`; `Rejected` ->
    ///    return `Err` with the reason, order status unchanged;
    ///    `Uncertain` -> log and leave status unchanged, defer to
    ///    `reconcile()`.
    pub async fn cancel_order(&mut self, order_id: OrderId) -> Result<(), OmsError> {
        let order = self
            .open_orders
            .get(&order_id)
            .ok_or(OmsError::OrderNotFound { order_id })?;

        if !matches!(
            order.status,
            OrderStatus::New | OrderStatus::PartiallyFilled
        ) {
            return Err(OmsError::OrderNotCancellable {
                order_id,
                current_status: order.status,
            });
        }

        if order.exchange_order_id.is_none() {
            return Err(OmsError::ExchangeOrderIdUnknown { order_id });
        }
        let order_snapshot = order.clone();

        match self.gateway.cancel_order(&order_snapshot).await {
            GatewayOutcome::Accepted { .. } => {
                // Cancellation may race with executions; do not retire
                // the order before reconciling its trades.
                self.apply_exchange_update(
                    order_id,
                    order_snapshot.exchange_order_id,
                    OrderStatus::Cancelled,
                )
                .await?;
                Ok(())
            }
            GatewayOutcome::Rejected { reason } => Err(OmsError::OrderRejected { reason }),
            GatewayOutcome::Uncertain { reason } => {
                tracing::warn!(
                    order_id = ?order_id,
                    reason,
                    "order cancellation outcome uncertain; deferring to reconcile()"
                );
                Ok(())
            }
        }
    }

    /// Reconcile authoritative executions, not merely status transitions.
    /// Repeated PartiallyFilled updates can contain new executions.
    pub async fn apply_exchange_update(
        &mut self,
        client_order_id: OrderId,
        exchange_order_id: Option<String>,
        status: OrderStatus,
    ) -> Result<Vec<Fill>, OmsError> {
        self.invalidate_parent_projection();
        let result = self
            .apply_exchange_update_inner(client_order_id, exchange_order_id, status)
            .await;
        match &result {
            Ok(fills) if !fills.is_empty() => {
                if let Some(delivery) = &mut self.fill_delivery {
                    delivery.dirty = true;
                }
            }
            Err(_) => self.report_health_fault("OMS execution reconciliation failed"),
            _ => {}
        }
        result
    }

    fn begin_individual_query(
        &self,
        kind: crate::open_order_query_health::QueryKind,
        order: &Order,
    ) -> Option<crate::kill_switch::OpenOrderQueryGuard> {
        use crate::{IndividualOrderQuery, open_order_query_health::QueryKind};
        let route = match kind {
            QueryKind::ExchangeId => IndividualOrderQuery::ExchangeId,
            QueryKind::ClientId | QueryKind::ProtectiveIdentity => IndividualOrderQuery::ClientId,
            QueryKind::ExecutionSnapshot => IndividualOrderQuery::ExecutionSnapshot,
            QueryKind::FillHistory => IndividualOrderQuery::FillHistory,
            _ => return None,
        };
        self.kill_switch.as_ref().and_then(|gate| {
            if self.gateway.supports_individual_order_query(route, order) {
                gate.begin_order_query(kind, order.asset_class)
            } else {
                // A fallback or disabled route invalidates older evidence
                // in this slot, including any superseded pending guard.
                gate.clear_order_query(kind, order.asset_class);
                None
            }
        })
    }

    async fn query_client_identity(
        &self,
        order: &Order,
    ) -> Result<Option<(String, OrderStatus)>, String> {
        let attempt =
            self.begin_individual_query(crate::open_order_query_health::QueryKind::ClientId, order);
        let result = self.gateway.query_order_by_client_id(order).await;
        if let Some(attempt) = attempt {
            attempt.complete_lookup(&result);
        }
        result
    }

    async fn query_exchange_status(&self, order: &Order) -> Result<Option<OrderStatus>, String> {
        let attempt = self
            .begin_individual_query(crate::open_order_query_health::QueryKind::ExchangeId, order);
        let result = self.gateway.query_order_status(order).await;
        if let Some(attempt) = attempt {
            attempt.complete_lookup(&result);
        }
        result
    }

    async fn query_protective_identity(
        &self,
        order: &Order,
    ) -> Result<Option<(String, OrderStatus)>, String> {
        let attempt = self.begin_individual_query(
            crate::open_order_query_health::QueryKind::ProtectiveIdentity,
            order,
        );
        let result = self.gateway.query_order_by_client_id(order).await;
        if let Some(attempt) = attempt {
            attempt.complete_lookup(&result);
        }
        result
    }

    async fn query_execution_snapshot(
        &self,
        order: &Order,
    ) -> Result<crate::OrderExecutionSnapshot, String> {
        let attempt = self.begin_individual_query(
            crate::open_order_query_health::QueryKind::ExecutionSnapshot,
            order,
        );
        let result = self.gateway.query_order_execution(order).await;
        if let Some(attempt) = attempt {
            attempt.complete(result.is_ok());
        }
        result
    }

    async fn query_fill_history(&self, order: &Order) -> Result<Vec<crate::ExchangeFill>, String> {
        let attempt = self.begin_individual_query(
            crate::open_order_query_health::QueryKind::FillHistory,
            order,
        );
        let result = self.gateway.query_fills_for_order(order).await;
        if let Some(attempt) = attempt {
            attempt.complete(result.is_ok());
        }
        result
    }

    async fn apply_exchange_update_inner(
        &mut self,
        client_order_id: OrderId,
        exchange_order_id: Option<String>,
        status: OrderStatus,
    ) -> Result<Vec<Fill>, OmsError> {
        let managed = self.store.inventory_bound();
        let mut candidate = if let Some(order) = self.open_orders.get(&client_order_id) {
            order.clone()
        } else if let Some(order) = self.store.get_order(client_order_id).await? {
            if !managed || !status_carries_fills(status) {
                return Ok(Vec::new());
            }
            order
        } else {
            self.report_health_fault("OMS untracked exchange update");
            return Ok(Vec::new());
        };
        // Bulk open-order reports and push messages lack the protective
        // flag. Resolve a reducing order by the durable client identity
        // before accepting any update, even in the unmanaged path.
        let (exchange_order_id, status) = if candidate.reduce_only {
            let (verified_id, verified_status) = self
                .query_protective_identity(&candidate)
                .await
                .map_err(|_| OmsError::QueryFailed {
                    reason: "reduce-only identity lookup failed".into(),
                })?
                .ok_or_else(|| OmsError::QueryFailed {
                    reason: "reduce-only identity not confirmed".into(),
                })?;
            if candidate
                .exchange_order_id
                .as_ref()
                .is_some_and(|id| id != &verified_id)
                || exchange_order_id
                    .as_ref()
                    .is_some_and(|id| id != &verified_id)
            {
                return Err(OmsError::InvalidRow {
                    reason: "reduce-only exchange identity mismatch".into(),
                });
            }
            (Some(verified_id), verified_status)
        } else {
            (exchange_order_id, status)
        };
        let previous_status = candidate.status;
        let previous_filled_quantity = candidate.filled_quantity;
        let was_terminal = matches!(
            previous_status,
            OrderStatus::Filled | OrderStatus::Cancelled | OrderStatus::Rejected
        );
        let id_changed =
            exchange_order_id.is_some() && candidate.exchange_order_id != exchange_order_id;
        if managed && id_changed && candidate.exchange_order_id.is_some() {
            return Err(OmsError::InvalidRow {
                reason: "exchange order identity changed".into(),
            });
        }
        if id_changed {
            candidate.exchange_order_id = exchange_order_id;
        }
        if previous_status == status && !id_changed && !status_carries_fills(status) {
            return Ok(Vec::new());
        }

        // A push is a wake-up, not proof of current cumulative execution.
        let expected = if managed {
            let snapshot = self
                .query_execution_snapshot(&candidate)
                .await
                .map_err(|_| OmsError::QueryFailed {
                    reason: "authoritative execution snapshot unavailable".into(),
                })?;
            candidate.status = snapshot.status;
            if was_terminal && candidate.status != previous_status {
                return Err(OmsError::InvalidRow {
                    reason: "terminal order status contradicted by exchange".into(),
                });
            }
            Some(snapshot.executed_quantity)
        } else {
            if previous_status == OrderStatus::PartiallyFilled && status == OrderStatus::New {
                return Ok(Vec::new());
            }
            candidate.status = status;
            None
        };

        let executions = if status_carries_fills(candidate.status) {
            if candidate.exchange_order_id.is_none() {
                self.report_health_fault("OMS fill has no exchange order ID");
                return Ok(Vec::new());
            }
            match self.query_fill_history(&candidate).await {
                Ok(executions) => executions,
                Err(_) => {
                    self.report_health_fault("OMS fill query failed");
                    if id_changed {
                        candidate.status = previous_status;
                        self.store.upsert_order(&candidate).await?;
                        self.open_orders.insert(client_order_id, candidate);
                    }
                    return Ok(Vec::new());
                }
            }
        } else {
            Vec::new()
        };
        candidate.updated_at = Utc::now();
        let (fills, breached) = self
            .store
            .commit_exchange_update(&mut candidate, executions, expected)
            .await?;
        if managed && was_terminal && candidate.filled_quantity != previous_filled_quantity {
            // A later authoritative execution must reach the ledger, even
            // when it contradicts an earlier terminal quantity. Never emit
            // a second terminal as though the first callback had not run.
            self.report_health_fault("exchange revised terminal execution quantity");
            self.terminal_wakeup.notify_one();
        }
        if managed && breached {
            self.reservation_breached = true;
            tracing::error!(order_id = %client_order_id.0, "actual execution spend exceeded durable reservation");
            self.report_health_fault(
                "managed spot reservation exceeded; audited reconciliation required",
            );
        }
        if matches!(
            candidate.status,
            OrderStatus::Filled | OrderStatus::Cancelled | OrderStatus::Rejected
        ) {
            self.open_orders.remove(&client_order_id);
            self.spot_reservations.remove(&client_order_id);
            if managed && !was_terminal {
                self.terminal_wakeup.notify_one();
            }
        } else {
            self.open_orders.insert(client_order_id, candidate);
        }
        let telemetry = apexes_telemetry::metrics();
        telemetry.fills.inc_by(fills.len() as u64);
        telemetry.open_orders.set(self.open_orders.len() as i64);
        Ok(fills)
    }

    /// Reconnect reconciliation, in two passes, both delegating the
    /// actual per-order state application to `apply_exchange_update`
    /// (above):
    ///
    /// **Pass 1** -- for each distinct `asset_class` among locally-open
    /// orders, calls `gateway.query_all_open_orders(asset_class)` (real
    /// exchange APIs scope "list open orders" to one API family, e.g.
    /// Binance's spot vs. futures open-orders endpoints are entirely
    /// separate -- this is why the call happens once per asset class
    /// rather than once for the whole account). For every
    /// `(client_order_id, exchange_order_id, exchange_status)` triple
    /// returned, applies it via `apply_exchange_update`.
    ///
    /// **Pass 2** -- `query_all_open_orders` is documented to report
    /// ONLY non-terminal orders, so it can never surface a `Filled`/
    /// `Cancelled`/`Rejected` transition on its own. For every local
    /// order still `New`/`PartiallyFilled` that pass 1 did NOT report
    /// (and that has a known `exchange_order_id`), this pass calls
    /// `gateway.query_order_status` individually (which DOES report
    /// terminal statuses) and applies the result the same way. A local
    /// order with no `exchange_order_id` yet, not reported by pass 1
    /// either, cannot be resolved via the current `ExecutionGateway`
    /// interface -- logged via `tracing::warn!`, left unchanged.
    ///
    /// Returns one `(OrderId, Vec<Fill>)` entry for every order whose
    /// status actually changed OR that produced new fills, so a caller
    /// (e.g. `apexes-live-trading`'s event loop) can both log/alert on
    /// what changed and apply any new `Fill`s to its own portfolio
    /// tracking.
    pub async fn reconcile(&mut self) -> Result<Vec<(OrderId, Vec<Fill>)>, OmsError> {
        self.invalidate_parent_projection();
        let telemetry = apexes_telemetry::metrics();
        if self.store.verify_inventory_lease().await.is_err() {
            // Still reconcile/cancel existing orders; losing the ownership
            // lease is not permission to leave them unattended.
            self.report_health_fault("live inventory lease lost");
        }
        let result = self.reconcile_inner().await;
        match &result {
            Ok(changes) => {
                telemetry.reconcile_runs.with_label_values(&["ok"]).inc();
                telemetry.reconcile_changes.inc_by(changes.len() as u64);
            }
            Err(_) => {
                telemetry.reconcile_runs.with_label_values(&["error"]).inc();
                self.report_health_fault("OMS reconciliation failed");
            }
        }
        if self
            .open_orders
            .values()
            .any(|o| o.exchange_order_id.is_none())
        {
            self.report_health_fault("OMS unresolved submission");
        }
        telemetry.open_orders.set(self.open_orders.len() as i64);
        result
    }

    async fn reconcile_inner(&mut self) -> Result<Vec<(OrderId, Vec<Fill>)>, OmsError> {
        let asset_classes: HashSet<AssetClass> = self
            .open_orders
            .values()
            .map(|order| order.asset_class)
            .collect();

        let mut all_exchange_orders: Vec<(OrderId, Option<String>, OrderStatus)> = Vec::new();
        for asset_class in &asset_classes {
            let result = self.query_open_orders(*asset_class).await;
            let exchange_orders = result.map_err(|reason| OmsError::QueryFailed { reason })?;
            all_exchange_orders.extend(exchange_orders);
        }

        let reported_client_ids: HashSet<OrderId> =
            all_exchange_orders.iter().map(|(id, _, _)| *id).collect();

        let mut results: Vec<(OrderId, Vec<Fill>)> = Vec::new();

        // Pass 1: orders the exchange still considers open (or has just
        // transitioned between non-terminal states).
        for (client_order_id, exchange_order_id, exchange_status) in all_exchange_orders {
            let Some(previous_status) = self
                .open_orders
                .get(&client_order_id)
                .map(|order| order.status)
            else {
                self.report_health_fault("OMS untracked exchange order");
                tracing::error!(
                    order_id = ?client_order_id,
                    "reconcile: exchange reports an open order we have no local record of"
                );
                continue;
            };

            let new_fills = self
                .apply_exchange_update(client_order_id, exchange_order_id, exchange_status)
                .await?;
            if previous_status != exchange_status || !new_fills.is_empty() {
                results.push((client_order_id, new_fills));
            }
        }

        // Pass 2: local orders still New/PartiallyFilled that the
        // exchange did NOT report as open in pass 1 -- the primary way
        // a Filled/Cancelled/Rejected transition is ever discovered.
        let still_locally_open: Vec<OrderId> = self
            .open_orders
            .iter()
            .filter(|(id, order)| {
                !reported_client_ids.contains(*id)
                    && matches!(
                        order.status,
                        OrderStatus::New | OrderStatus::PartiallyFilled
                    )
            })
            .map(|(id, _)| *id)
            .collect();

        for client_order_id in still_locally_open {
            let Some(order) = self.open_orders.get(&client_order_id) else {
                continue;
            };
            let previous_status = order.status;
            let Some(exchange_order_id) = order.exchange_order_id.clone() else {
                // No exchange id: submission outcome was Uncertain, or the
                // acknowledgement was lost in a crash. Resolve by OUR id.
                let order_snapshot = order.clone();
                let result = self.query_client_identity(&order_snapshot).await;
                match result {
                    Ok(Some((exchange_order_id, status))) => {
                        let new_fills = self
                            .apply_exchange_update(client_order_id, Some(exchange_order_id), status)
                            .await?;
                        results.push((client_order_id, new_fills));
                    }
                    Ok(None) => {
                        self.store.upsert_order(&order_snapshot).await?;
                        let age = Utc::now() - order_snapshot.created_at;
                        let grace = chrono::Duration::from_std(self.unsent_order_grace)
                            .unwrap_or(chrono::Duration::MAX);
                        if age >= grace {
                            tracing::warn!(
                                order_id = ?client_order_id,
                                ?age,
                                "reconcile: client ID not found; submission remains unresolved, manual review may be required"
                            );
                        }
                    }
                    Err(_) => {
                        tracing::warn!(
                            order_id = ?client_order_id,
                            "reconcile: cannot resolve order with no exchange_order_id (client-id lookup failed/unsupported); will retry"
                        );
                    }
                }
                continue;
            };
            let order_snapshot = order.clone();

            let result = self.query_exchange_status(&order_snapshot).await;
            match result {
                Ok(Some(status)) => {
                    let new_fills = self
                        .apply_exchange_update(client_order_id, Some(exchange_order_id), status)
                        .await?;
                    if previous_status != status || !new_fills.is_empty() {
                        results.push((client_order_id, new_fills));
                    }
                }
                Ok(None) => {
                    self.report_health_fault("OMS open order missing at exchange");
                    tracing::error!(
                        order_id = ?client_order_id,
                        exchange_order_id,
                        "reconcile: exchange has no record at all of an order we believe is open"
                    );
                }
                Err(reason) => {
                    self.report_health_fault("OMS order status query failed");
                    tracing::warn!(
                        order_id = ?client_order_id,
                        reason,
                        "reconcile: query_order_status failed for this order; will retry on next reconcile() call"
                    );
                }
            }
        }

        Ok(results)
    }

    /// Open orders on the exchange (across `asset_classes`) that this system
    /// did not place and therefore cannot track. See
    /// `ExecutionGateway::count_foreign_open_orders`.
    pub async fn foreign_open_order_count(
        &self,
        asset_classes: &[AssetClass],
    ) -> Result<usize, OmsError> {
        let mut total = 0;
        for &asset_class in asset_classes {
            total += self
                .query_foreign_open_orders(asset_class)
                .await
                .map_err(|reason| OmsError::QueryFailed { reason })?;
        }
        Ok(total)
    }

    async fn query_open_orders(
        &self,
        asset_class: AssetClass,
    ) -> Result<Vec<(OrderId, Option<String>, OrderStatus)>, String> {
        use crate::open_order_query_health::QueryKind;
        let attempt = self.kill_switch.as_ref().and_then(|gate| {
            if self.gateway.supports_open_order_query(asset_class) {
                gate.begin_open_order_query(asset_class)
            } else {
                gate.clear_order_query(QueryKind::OpenOrders, asset_class);
                None
            }
        });
        // Keep the legacy gateway result, including fallback lists, for
        // reconciliation. Capability only qualifies the health observation.
        let result = self.gateway.query_all_open_orders(asset_class).await;
        if let Some(attempt) = attempt {
            attempt.complete(result.is_ok());
        }
        result
    }

    async fn query_foreign_open_orders(&self, asset_class: AssetClass) -> Result<usize, String> {
        use crate::open_order_query_health::QueryKind;
        let attempt = self.kill_switch.as_ref().and_then(|gate| {
            if self.gateway.supports_foreign_open_order_query(asset_class) {
                gate.begin_order_query(QueryKind::ForeignOpenOrders, asset_class)
            } else {
                gate.clear_order_query(QueryKind::ForeignOpenOrders, asset_class);
                None
            }
        });
        // Always preserve the existing method call and result. Capability
        // controls only whether its outcome constitutes transport evidence.
        let result = self.gateway.count_foreign_open_orders(asset_class).await;
        if let Some(attempt) = attempt {
            attempt.complete(result.is_ok());
        }
        result
    }

    /// Best-effort cancel of every open order. Runs `reconcile()` first
    /// so orders whose submission outcome was `Uncertain` learn their
    /// exchange id (and orders that already filled/cancelled drop out).
    /// Never returns early on a per-order failure: every order is
    /// attempted and the report says what is left, so the caller (the
    /// kill-switch task) can retry until `is_complete()`.
    pub async fn cancel_all_open(&mut self) -> CancelAllReport {
        if let Err(error) = self.reconcile().await {
            tracing::warn!(
                ?error,
                "cancel_all_open: pre-cancel reconcile failed; continuing"
            );
        }
        let mut report = CancelAllReport::default();
        let ids: Vec<OrderId> = self.open_orders.keys().copied().collect();
        for id in ids {
            match self.cancel_order(id).await {
                Ok(()) => {
                    // `Uncertain` cancels return Ok but leave the order open.
                    if self.open_orders.contains_key(&id) {
                        report
                            .failed
                            .push((id, "cancel outcome uncertain".to_string()));
                    } else {
                        report.cancelled.push(id);
                    }
                }
                Err(OmsError::ExchangeOrderIdUnknown { .. }) => report.unresolved.push(id),
                Err(OmsError::OrderNotCancellable { .. }) => {}
                Err(error) => report.failed.push((id, error.to_string())),
            }
        }
        report
    }

    /// A distinct, fail-closed readback for cancel-and-stop. The ordinary
    /// halt sweep only reports local cancellation outcomes and may use
    /// legacy gateway fallbacks. This verifies configured product routes
    /// even when the local map is empty; foreign orders are never cancelled.
    pub async fn verify_shutdown_orders_empty(
        &mut self,
        products: &[AssetClass],
    ) -> Result<bool, OmsError> {
        self.store.verify_inventory_lease().await?;
        if products.is_empty()
            || !self.open_orders.is_empty()
            || !self.store.get_open_orders().await?.is_empty()
        {
            return Ok(false);
        }
        for &product in products {
            if !self.gateway.supports_open_order_query(product)
                || !self.gateway.supports_foreign_open_order_query(product)
            {
                return Ok(false);
            }
            let orders = self
                .query_open_orders(product)
                .await
                .map_err(|reason| OmsError::QueryFailed { reason })?;
            let foreign = self
                .query_foreign_open_orders(product)
                .await
                .map_err(|reason| OmsError::QueryFailed { reason })?;
            if !orders.is_empty() || foreign != 0 {
                return Ok(false);
            }
        }
        self.store.verify_inventory_lease().await?;
        Ok(self.store.get_open_orders().await?.is_empty())
    }

    /// Promoted startup additionally requires a settled durable parent and
    /// child journal, not just empty local and venue order maps. Recheck
    /// the journal on both sides of remote readback; neither result is an
    /// atomic exchange snapshot.
    pub async fn verify_promotion_orders_quiescent(&mut self) -> Result<bool, OmsError> {
        if !self.store.verify_promotion_journal_quiescent().await? {
            return Ok(false);
        }
        if !self
            .verify_shutdown_orders_empty(&[AssetClass::Spot])
            .await?
        {
            return Ok(false);
        }
        self.store.verify_promotion_journal_quiescent().await
    }

    /// Inspect a persisted client ID using this manager's bound gateway.
    /// Unknown local IDs never cause a gateway call. No mutation, release
    /// of reservations, or retry authorization follows from this observation.
    pub async fn inspect_client_identity(
        &self,
        id: OrderId,
    ) -> Result<Option<crate::IdentityEvidence>, OmsError> {
        let Some((order, state, link, child)) = self.store.identity_snapshot(id).await? else {
            return Ok(None);
        };
        Ok(Some(
            crate::identity_evidence::observe(self.gateway.as_ref(), order, state, link, child)
                .await,
        ))
    }

    /// Find a persisted client ID by its scoped intent identity.
    /// This does not query the exchange or grant permission to retry.
    pub async fn client_order_for_intent(
        &self,
        link: crate::IntentLink,
    ) -> Result<Option<OrderId>, OmsError> {
        self.store.client_order_for_intent(link).await
    }

    pub async fn client_order_for_dispatch(
        &self,
        link: crate::ChildLink,
    ) -> Result<Option<OrderId>, OmsError> {
        self.store.client_order_for_dispatch(link).await
    }

    /// Durable lookup for background EMS reconciliation, including terminal children.
    pub async fn persisted_order(&self, id: OrderId) -> Result<Option<Order>, OmsError> {
        self.store.get_order(id).await
    }

    pub fn gateway(&self) -> &Arc<dyn ExecutionGateway> {
        &self.gateway
    }

    fn invalidate_parent_projection(&mut self) {
        self.parent_capital_projection = ParentProjectionCache::Dirty;
    }

    fn local_capital_ready(&self, instruments: &[apexes_core::Instrument]) -> bool {
        self.store.inventory_bound()
            && !self.reservation_breached
            && self.matches_restored_spot_scope(instruments)
            && self.kill_switch.as_ref().is_some_and(|g| {
                g.phase() == Some(crate::SessionPhase::Running) && !g.blocks_submissions()
            })
            && self.fill_delivery.as_ref().is_some_and(|d| {
                !d.dirty
                    && !d.failed
                    && !d.notification_failed
                    && !d.terminal_failed
                    && d.pending.is_none()
                    && d.notification_pending.is_none()
                    && d.terminal_pending.is_none()
                    && d.checkpoint == d.notification_checkpoint
            })
    }

    /// A modeled local view, not venue free funds or a reconciliation
    /// certificate. The manager lock covers both orders and the cache.
    /// A parent mutation invalidates the cache before doing any work;
    /// the next eligible callback may make one bounded read-only refresh.
    pub async fn callback_local_capital(
        &mut self,
        instruments: &[apexes_core::Instrument],
        balances: &HashMap<String, Decimal>,
        parents: &HashMap<apexes_strategy::ParentOrderId, apexes_strategy::ParentOrderStatus>,
    ) -> Option<HashMap<String, apexes_strategy::CapitalObservation>> {
        if !self.local_capital_ready(instruments) {
            return None;
        }
        if self.direct_capital_parent_free {
            if !parents.is_empty() {
                return None;
            }
            return local_capital::project(
                instruments,
                balances,
                &self.open_orders,
                &self.spot_reservations,
            );
        }
        if matches!(self.parent_capital_projection, ParentProjectionCache::Dirty) {
            // Set Refused first, including if the awaiting callback is
            // cancelled. Retry only on a subsequent managed mutation.
            self.parent_capital_projection = ParentProjectionCache::Refused;
            let projection = tokio::time::timeout(std::time::Duration::from_millis(50), async {
                self.store.verify_inventory_lease().await?;
                self.store.read_parent_hold_projection(instruments).await
            })
            .await;
            if let Ok(Ok(projection)) = projection {
                self.parent_capital_projection = ParentProjectionCache::Ready(Box::new(projection));
            }
        }
        if !self.local_capital_ready(instruments) {
            return None;
        }
        let ParentProjectionCache::Ready(projection) = &self.parent_capital_projection else {
            return None;
        };
        if !projection.matches_parents(parents) {
            return None;
        }
        let additional = projection.additional_holds(&self.open_orders, &self.spot_reservations)?;
        local_capital::project_with_parents(
            instruments,
            balances,
            &self.open_orders,
            &self.spot_reservations,
            additional,
        )
    }

    pub fn open_orders(&self) -> &HashMap<OrderId, Order> {
        &self.open_orders
    }

    /// Queries the exchange's open orders for each of `asset_classes`
    /// and returns the client order IDs we have NO local record of
    /// (orphans: e.g. placed manually or by another process).
    /// `reconcile()` only logs these and only looks at asset classes
    /// with local open orders, so startup recovery calls this
    /// explicitly to refuse to start on an account it cannot account for.
    pub async fn unknown_exchange_orders(
        &self,
        asset_classes: &[AssetClass],
    ) -> Result<Vec<OrderId>, OmsError> {
        let mut unknown = Vec::new();
        for asset_class in asset_classes {
            let result = self.query_open_orders(*asset_class).await;
            let exchange_orders = result.map_err(|reason| OmsError::QueryFailed { reason })?;
            unknown.extend(
                exchange_orders
                    .into_iter()
                    .map(|(id, _, _)| id)
                    .filter(|id| !self.open_orders.contains_key(id)),
            );
        }
        Ok(unknown)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock_gateway::MockExecutionGateway;
    use apexes_core::{AssetClass, MarginMode, OrderType, Side, Venue};
    use apexes_risk::{PreTradeCheck, RiskViolation};
    use chrono::DateTime;
    use rust_decimal_macros::dec;
    use std::collections::HashMap;

    const POSTGRES_URL: &str = "postgres://apexes:apexes@localhost:5432/apexes";

    /// Production code uses the process-wide global `Registry`
    /// (`apexes_core::registry::global()`); this crate's tests each
    /// construct their OWN isolated `Registry::new()` instead. This is
    /// required, not just a style preference: each test needs its own
    /// fresh `MockExecutionGateway` registered so it can inspect that
    /// specific instance's exchange state afterward -- a shared global
    /// registry would mean only the first test to register ever "wins"
    /// (later `register_or_skip` calls silently no-op, so later tests
    /// would observe the FIRST test's stale gateway instead of their
    /// own), breaking test isolation regardless of `--test-threads`.
    fn registry_with_gateway(gateway: Arc<dyn ExecutionGateway>) -> Registry {
        let registry = Registry::new();
        registry
            .register::<Arc<dyn ExecutionGateway>, ()>((), gateway)
            .unwrap();
        registry
    }

    // A controllable mock transport used only by the isolated database test.
    struct HealthQueryGateway {
        exchange: MockExecutionGateway,
        mode: std::sync::atomic::AtomicU8,
        entered: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl ExecutionGateway for HealthQueryGateway {
        fn supports_individual_order_query(
            &self,
            query: crate::IndividualOrderQuery,
            order: &Order,
        ) -> bool {
            use crate::IndividualOrderQuery::*;
            let mode = self.mode.load(std::sync::atomic::Ordering::SeqCst);
            matches!(order.asset_class, AssetClass::Spot | AssetClass::Perpetual)
                && mode != 21
                && !(mode == 22 && order.asset_class == AssetClass::Perpetual)
                && !(mode == 23 && query == FillHistory)
                && !(mode == 24 && query == ClientId)
                && (query == ClientId || order.exchange_order_id.is_some())
        }

        async fn submit_order(&self, order: &Order) -> GatewayOutcome {
            self.exchange.submit_order(order).await
        }
        async fn cancel_order(&self, order: &Order) -> GatewayOutcome {
            self.exchange.cancel_order(order).await
        }
        async fn query_order_status(&self, order: &Order) -> Result<Option<OrderStatus>, String> {
            match self.mode.load(std::sync::atomic::Ordering::SeqCst) {
                4 => {
                    self.entered.notify_one();
                    std::future::pending().await
                }
                5 => Err("controlled status failure".into()),
                6 => Ok(None),
                _ => self.exchange.query_order_status(order).await,
            }
        }
        async fn query_order_by_client_id(
            &self,
            order: &Order,
        ) -> Result<Option<(String, OrderStatus)>, String> {
            match self.mode.load(std::sync::atomic::Ordering::SeqCst) {
                7 => {
                    self.entered.notify_one();
                    std::future::pending().await
                }
                8 => Err("controlled client lookup failure".into()),
                _ => self.exchange.query_order_by_client_id(order).await,
            }
        }
        fn supports_open_order_query(&self, asset: AssetClass) -> bool {
            use std::sync::atomic::Ordering;
            let mode = self.mode.load(Ordering::SeqCst);
            matches!(asset, AssetClass::Spot | AssetClass::Perpetual)
                && mode != 18
                && !(mode == 19 && asset == AssetClass::Perpetual)
        }

        async fn query_all_open_orders(
            &self,
            asset: AssetClass,
        ) -> Result<Vec<(OrderId, Option<String>, OrderStatus)>, String> {
            match self.mode.load(std::sync::atomic::Ordering::SeqCst) {
                1 => Err("controlled transport failure".into()),
                2 => {
                    self.entered.notify_one();
                    std::future::pending().await
                }
                3..=8 | 18..=19 => Ok(Vec::new()),
                20 => Err("controlled bulk failure".into()),
                _ => self.exchange.query_all_open_orders(asset).await,
            }
        }
        async fn query_order_execution(
            &self,
            order: &Order,
        ) -> Result<crate::OrderExecutionSnapshot, String> {
            match self.mode.load(std::sync::atomic::Ordering::SeqCst) {
                9 => {
                    self.entered.notify_one();
                    std::future::pending().await
                }
                10 => Err("controlled execution snapshot failure".into()),
                _ => self.exchange.query_order_execution(order).await,
            }
        }

        fn supports_foreign_open_order_query(&self, asset: AssetClass) -> bool {
            use std::sync::atomic::Ordering;
            matches!(asset, AssetClass::Spot | AssetClass::Perpetual)
                && matches!(self.mode.load(Ordering::SeqCst), 13..=17)
                && !(self.mode.load(Ordering::SeqCst) == 17 && asset == AssetClass::Perpetual)
        }

        async fn count_foreign_open_orders(&self, asset: AssetClass) -> Result<usize, String> {
            use std::sync::atomic::Ordering;
            match self.mode.load(Ordering::SeqCst) {
                14 => Err("controlled foreign count failure".into()),
                15 => {
                    self.entered.notify_one();
                    std::future::pending().await
                }
                16 => Ok(if asset == AssetClass::Spot { 2 } else { 3 }),
                17 if asset == AssetClass::Spot => Ok(2),
                _ => Ok(0),
            }
        }

        async fn query_fills_for_order(
            &self,
            order: &Order,
        ) -> Result<Vec<crate::ExchangeFill>, String> {
            match self.mode.load(std::sync::atomic::Ordering::SeqCst) {
                11 => {
                    self.entered.notify_one();
                    std::future::pending().await
                }
                12 => Err("controlled fill history failure".into()),
                _ => self.exchange.query_fills_for_order(order).await,
            }
        }
    }

    async fn health_query_manager(gateway: Arc<HealthQueryGateway>) -> OrderManager {
        if let Ok(url) = std::env::var("APEXES_QUERY_HEALTH_TEST_POSTGRES_URL") {
            let pool = sqlx::PgPool::connect(&url).await.unwrap();
            let private: bool = sqlx::query_scalar("SELECT pg_catalog.inet_server_addr() IS NULL AND pg_catalog.current_setting('listen_addresses') = '' AND current_user = 'qualification' AND pg_catalog.current_database() = 'postgres'")
                .fetch_one(&pool).await.unwrap();
            assert!(
                private,
                "requires a private socket-only qualification cluster"
            );
            let store = OrderStore::new(&url).await.unwrap();
            OrderManager::new(store, &registry_with_gateway(gateway.clone()))
                .await
                .unwrap()
        } else {
            fresh_manager(gateway.clone()).await
        }
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn managed_open_order_query_health_tracks_gateway_results_and_cancel() {
        use apexes_strategy::OpenOrderQueryOutcome::*;
        use std::sync::atomic::Ordering;
        let gateway = Arc::new(HealthQueryGateway {
            exchange: MockExecutionGateway::new(),
            mode: std::sync::atomic::AtomicU8::new(0),
            entered: tokio::sync::Notify::new(),
        });
        let mut manager = health_query_manager(gateway.clone()).await;
        let gate = Arc::new(KillSwitch::managed());
        manager = manager.with_kill_switch(gate.clone());
        gate.begin_reconciliation();
        gate.startup_ready();
        let observations = || gate.health_observation().open_order_queries.unwrap();
        assert!(observations().spot.is_none());
        assert!(manager.reconcile().await.unwrap().is_empty());
        assert!(
            observations().spot.is_none(),
            "empty reconciliation makes no gateway query"
        );
        assert!(
            manager
                .unknown_exchange_orders(&[AssetClass::Spot])
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(observations().spot.unwrap().outcome, Succeeded);
        assert!(observations().perpetual.is_none());

        gateway.mode.store(1, Ordering::SeqCst);
        assert!(
            manager
                .unknown_exchange_orders(&[AssetClass::Perpetual])
                .await
                .is_err()
        );
        assert_eq!(observations().perpetual.unwrap().outcome, Failed);
        assert_eq!(observations().spot.unwrap().outcome, Succeeded);

        gateway.mode.store(2, Ordering::SeqCst);
        {
            let query = manager.unknown_exchange_orders(&[AssetClass::Spot]);
            tokio::pin!(query);
            tokio::select! {
                _ = &mut query => panic!("controlled pending query unexpectedly completed"),
                _ = gateway.entered.notified() => {}
            }
            assert_eq!(observations().spot.unwrap().outcome, Pending);
        }
        assert_eq!(observations().spot.unwrap().outcome, Cancelled);
        assert_eq!(observations().perpetual.unwrap().outcome, Failed);
        assert_eq!(gate.health_observation().managed_gate_ready(), Some(true));

        // A tracked mock order activates the periodic reconciliation path.
        gateway.mode.store(0, Ordering::SeqCst);
        let id = manager
            .submit_order(sample_intent(), &HashMap::new(), &HashMap::new())
            .await
            .unwrap();
        assert!(manager.open_orders().contains_key(&id));
        manager.reconcile().await.unwrap();
        assert_eq!(observations().spot.unwrap().outcome, Succeeded);
        gateway.mode.store(1, Ordering::SeqCst);
        assert!(manager.reconcile().await.is_err());
        assert_eq!(observations().spot.unwrap().outcome, Failed);
        assert_eq!(gate.health_observation().managed_gate_ready(), Some(false));
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn managed_individual_exchange_query_health_tracks_real_reconcile_paths() {
        use apexes_strategy::OpenOrderQueryOutcome::*;
        use std::sync::atomic::Ordering;
        let gateway = Arc::new(HealthQueryGateway {
            exchange: MockExecutionGateway::new(),
            mode: std::sync::atomic::AtomicU8::new(0),
            entered: tokio::sync::Notify::new(),
        });
        let gate = Arc::new(KillSwitch::managed());
        let mut manager = health_query_manager(gateway.clone())
            .await
            .with_kill_switch(gate.clone());
        gate.begin_reconciliation();
        gate.startup_ready();
        let id = manager
            .submit_order(sample_intent(), &HashMap::new(), &HashMap::new())
            .await
            .unwrap();
        let status = || gate.health_observation().order_status_queries.unwrap();
        assert!(status().spot.is_none());
        manager.reconcile().await.unwrap();
        assert!(
            status().spot.is_none(),
            "bulk response did not require a status query"
        );
        gateway.mode.store(4, Ordering::SeqCst);
        {
            let future = manager.reconcile();
            tokio::pin!(future);
            tokio::select! {
                _ = &mut future => panic!("controlled pending lookup completed"),
                _ = gateway.entered.notified() => {}
            }
            assert_eq!(status().spot.unwrap().outcome, Pending);
        }
        assert_eq!(status().spot.unwrap().outcome, Cancelled);
        assert_eq!(
            gate.health_observation()
                .open_order_queries
                .unwrap()
                .spot
                .unwrap()
                .outcome,
            Succeeded
        );
        gateway.mode.store(3, Ordering::SeqCst);
        manager.reconcile().await.unwrap();
        assert_eq!(status().spot.unwrap().outcome, Succeeded);
        gateway.mode.store(5, Ordering::SeqCst);
        manager.reconcile().await.unwrap();
        assert_eq!(status().spot.unwrap().outcome, Failed);
        assert!(manager.open_orders().contains_key(&id));
        gateway.mode.store(6, Ordering::SeqCst);
        manager.reconcile().await.unwrap();
        assert_eq!(status().spot.unwrap().outcome, NotFound);
        assert!(manager.open_orders().contains_key(&id));
        assert_eq!(gate.health_observation().managed_gate_ready(), Some(false));
        assert!(status().perpetual.is_none());
        assert!(
            gate.health_observation()
                .client_id_queries
                .unwrap()
                .spot
                .is_none()
        );
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn managed_client_id_query_health_never_releases_unresolved_submission_on_negative() {
        use apexes_strategy::OpenOrderQueryOutcome::*;
        use std::sync::atomic::Ordering;
        let gateway = Arc::new(HealthQueryGateway {
            exchange: MockExecutionGateway::new(),
            mode: std::sync::atomic::AtomicU8::new(0),
            entered: tokio::sync::Notify::new(),
        });
        let gate = Arc::new(KillSwitch::managed());
        let mut manager = health_query_manager(gateway.clone())
            .await
            .with_kill_switch(gate.clone());
        gate.begin_reconciliation();
        gate.startup_ready();
        gateway
            .exchange
            .program_next_submit_outcome(GatewayOutcome::Uncertain {
                reason: "fixture timeout".into(),
            });
        let id = manager
            .submit_order(sample_intent(), &HashMap::new(), &HashMap::new())
            .await
            .unwrap();
        let view = || gate.health_observation().client_id_queries.unwrap();
        assert!(view().spot.is_none());
        assert!(
            manager
                .open_orders()
                .get(&id)
                .unwrap()
                .exchange_order_id
                .is_none()
        );
        gateway.mode.store(7, Ordering::SeqCst);
        {
            let future = manager.reconcile();
            tokio::pin!(future);
            tokio::select! {
                _ = &mut future => panic!("controlled pending client lookup completed"),
                _ = gateway.entered.notified() => {}
            }
            assert_eq!(view().spot.unwrap().outcome, Pending);
        }
        assert_eq!(view().spot.unwrap().outcome, Cancelled);
        gateway.mode.store(8, Ordering::SeqCst);
        manager.reconcile().await.unwrap();
        assert_eq!(view().spot.unwrap().outcome, Failed);
        gateway.mode.store(3, Ordering::SeqCst);
        manager.reconcile().await.unwrap();
        assert_eq!(view().spot.unwrap().outcome, NotFound);
        assert!(
            manager
                .open_orders()
                .get(&id)
                .unwrap()
                .exchange_order_id
                .is_none()
        );
        assert_eq!(gate.health_observation().managed_gate_ready(), Some(false));
        gateway.exchange.force_register_exchange_order(
            id,
            "fixture-exchange-id",
            OrderStatus::New,
            AssetClass::Spot,
        );
        manager.reconcile().await.unwrap();
        assert_eq!(view().spot.unwrap().outcome, Succeeded);
        assert_eq!(
            manager
                .open_orders()
                .get(&id)
                .unwrap()
                .exchange_order_id
                .as_deref(),
            Some("fixture-exchange-id")
        );
        assert!(
            gate.health_observation()
                .order_status_queries
                .unwrap()
                .spot
                .is_none()
        );
        assert!(view().perpetual.is_none());
        assert_eq!(gate.health_observation().managed_gate_ready(), Some(false));
    }

    /// These tests deliberately seed a recovered perpetual order in a fresh
    /// bound schema; no live submission or exchange credentials are used.
    async fn execution_health_fixture() -> (
        OrderManager,
        Arc<HealthQueryGateway>,
        Arc<KillSwitch>,
        Order,
        sqlx::PgPool,
        String,
    ) {
        let override_url = std::env::var("APEXES_QUERY_HEALTH_TEST_POSTGRES_URL").ok();
        let url = override_url.as_deref().unwrap_or(POSTGRES_URL);
        let pool = sqlx::PgPool::connect(url).await.unwrap();
        if override_url.is_some() {
            let private: bool = sqlx::query_scalar("SELECT pg_catalog.inet_server_addr() IS NULL AND pg_catalog.current_setting('listen_addresses') = '' AND current_user = 'qualification' AND pg_catalog.current_database() = 'postgres'")
                .fetch_one(&pool).await.unwrap();
            assert!(
                private,
                "explicit override requires private socket-only qualification cluster"
            );
        }
        // CI supplies its ordinary PostgreSQL service, not the local
        // qualification override. Always bind a new schema, never the
        // shared public inventory or another test's schema.
        let schema = format!("oms_execution_health_{}", uuid::Uuid::new_v4().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&pool)
            .await
            .unwrap();
        let separator = if url.contains('?') { '&' } else { '?' };
        let scoped = format!("{url}{separator}options=-csearch_path%3D{schema}");
        let gateway = Arc::new(HealthQueryGateway {
            exchange: MockExecutionGateway::new(),
            mode: std::sync::atomic::AtomicU8::new(0),
            entered: tokio::sync::Notify::new(),
        });
        let mut store = OrderStore::new(&scoped).await.unwrap();
        store.bind_spot_inventory("health-fixture").await.unwrap();
        let now = Utc::now();
        let order = Order {
            reduce_only: true,
            id: OrderId(uuid::Uuid::new_v4()),
            exchange_order_id: Some("fixture-protective".into()),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Perpetual,
            side: Side::Sell,
            order_type: OrderType::Market,
            quantity: dec!(1),
            price: None,
            stop_price: None,
            leverage: Some(dec!(1)),
            margin_mode: Some(MarginMode::Isolated),
            filled_quantity: dec!(0),
            status: OrderStatus::New,
            created_at: now,
            updated_at: now,
        };
        store.upsert_order(&order).await.unwrap();
        gateway.exchange.force_register_exchange_order(
            order.id,
            "fixture-protective",
            OrderStatus::Cancelled,
            AssetClass::Perpetual,
        );
        let gate = Arc::new(KillSwitch::managed());
        let manager = OrderManager::new(store, &registry_with_gateway(gateway.clone()))
            .await
            .unwrap()
            .with_kill_switch(gate.clone());
        gate.begin_reconciliation();
        gate.startup_ready();
        (manager, gateway, gate, order, pool, schema)
    }

    async fn clean_execution_health_fixture(
        manager: OrderManager,
        admin: sqlx::PgPool,
        schema: String,
    ) {
        drop(manager);
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&admin)
            .await
            .unwrap();
        admin.close().await;
    }

    mod bulk_query_capability_tests;
    mod individual_query_capability_tests;

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn foreign_order_query_health_distinguishes_synthetic_zero_and_real_outcomes() {
        use apexes_strategy::OpenOrderQueryOutcome::*;
        use std::sync::atomic::Ordering;
        let (manager, gateway, gate, order, admin, schema) = execution_health_fixture().await;
        let view = || {
            gate.health_observation()
                .foreign_open_order_queries
                .unwrap()
        };
        let initial = gate.health_observation().managed_gate_ready();
        assert_eq!(view(), apexes_strategy::OpenOrderQueryHealth::default());
        let products = [AssetClass::Spot, AssetClass::Perpetual];

        // A default zero on an unsupported gateway remains a legacy result,
        // not evidence of a completed remote query.
        assert_eq!(
            manager.foreign_open_order_count(&products).await.unwrap(),
            0
        );
        assert_eq!(view(), apexes_strategy::OpenOrderQueryHealth::default());

        gateway.mode.store(13, Ordering::SeqCst);
        assert_eq!(
            manager.foreign_open_order_count(&products).await.unwrap(),
            0
        );
        assert_eq!(view().spot.unwrap().outcome, Succeeded);
        assert_eq!(view().perpetual.unwrap().outcome, Succeeded);
        gateway.mode.store(16, Ordering::SeqCst);
        assert_eq!(
            manager.foreign_open_order_count(&products).await.unwrap(),
            5
        );
        assert_eq!(view().spot.unwrap().outcome, Succeeded);
        assert_eq!(view().perpetual.unwrap().outcome, Succeeded);

        gateway.mode.store(14, Ordering::SeqCst);
        assert!(matches!(
            manager.foreign_open_order_count(&[AssetClass::Spot]).await,
            Err(OmsError::QueryFailed { .. })
        ));
        assert_eq!(view().spot.unwrap().outcome, Failed);
        assert_eq!(view().perpetual.unwrap().outcome, Succeeded);

        gateway.mode.store(15, Ordering::SeqCst);
        {
            let future = manager.foreign_open_order_count(&[AssetClass::Perpetual]);
            tokio::pin!(future);
            tokio::select! {
                _ = &mut future => panic!("controlled pending foreign count completed"),
                _ = gateway.entered.notified() => {}
            }
            assert_eq!(view().perpetual.unwrap().outcome, Pending);
            assert_eq!(view().spot.unwrap().outcome, Failed);
        }
        assert_eq!(view().perpetual.unwrap().outcome, Cancelled);

        gateway.mode.store(17, Ordering::SeqCst);
        assert_eq!(
            manager.foreign_open_order_count(&products).await.unwrap(),
            2
        );
        assert_eq!(view().spot.unwrap().outcome, Succeeded);
        assert!(view().perpetual.is_none());
        gateway.mode.store(0, Ordering::SeqCst);
        assert_eq!(
            manager
                .foreign_open_order_count(&[AssetClass::Spot])
                .await
                .unwrap(),
            0
        );
        assert_eq!(view(), apexes_strategy::OpenOrderQueryHealth::default());
        assert_eq!(gate.health_observation().managed_gate_ready(), initial);
        assert!(manager.open_orders().contains_key(&order.id));
        assert!(
            gate.health_observation()
                .open_order_queries
                .unwrap()
                .spot
                .is_none()
        );
        assert!(
            gate.health_observation()
                .open_order_queries
                .unwrap()
                .perpetual
                .is_none()
        );
        clean_execution_health_fixture(manager, admin, schema).await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn foreign_order_query_health_does_not_relabel_empty_or_unsupported_scope() {
        use apexes_strategy::OpenOrderQueryOutcome::Succeeded;
        use std::sync::atomic::Ordering;
        let (manager, gateway, gate, _, admin, schema) = execution_health_fixture().await;
        gateway.mode.store(16, Ordering::SeqCst);
        let view = || {
            gate.health_observation()
                .foreign_open_order_queries
                .unwrap()
        };
        assert_eq!(manager.foreign_open_order_count(&[]).await.unwrap(), 0);
        assert_eq!(view(), apexes_strategy::OpenOrderQueryHealth::default());
        assert_eq!(
            manager
                .foreign_open_order_count(&[AssetClass::Spot])
                .await
                .unwrap(),
            2
        );
        let before = view();
        assert_eq!(before.spot.unwrap().outcome, Succeeded);
        assert!(before.perpetual.is_none());
        assert_eq!(manager.foreign_open_order_count(&[]).await.unwrap(), 0);
        assert_eq!(
            view().spot.unwrap().started_at,
            before.spot.unwrap().started_at
        );
        assert!(view().perpetual.is_none());
        clean_execution_health_fixture(manager, admin, schema).await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn managed_execution_query_health_tracks_actual_update_and_independent_cancellation() {
        use apexes_strategy::OpenOrderQueryOutcome::*;
        use std::sync::atomic::Ordering;
        let (mut manager, gateway, gate, order, admin, schema) = execution_health_fixture().await;
        let initial = gate.health_observation();
        assert!(
            initial
                .protective_identity_queries
                .unwrap()
                .perpetual
                .is_none()
        );
        assert!(
            initial
                .execution_snapshot_queries
                .unwrap()
                .perpetual
                .is_none()
        );
        assert!(initial.fill_history_queries.unwrap().perpetual.is_none());
        gateway.mode.store(9, Ordering::SeqCst);
        {
            let future = manager.apply_exchange_update(
                order.id,
                order.exchange_order_id.clone(),
                OrderStatus::Cancelled,
            );
            tokio::pin!(future);
            tokio::select! {
                _ = &mut future => panic!("controlled execution snapshot completed"),
                _ = gateway.entered.notified() => {}
            }
            let observed = gate.health_observation();
            assert_eq!(
                observed
                    .protective_identity_queries
                    .unwrap()
                    .perpetual
                    .unwrap()
                    .outcome,
                Succeeded
            );
            assert_eq!(
                observed
                    .execution_snapshot_queries
                    .unwrap()
                    .perpetual
                    .unwrap()
                    .outcome,
                Pending
            );
            assert!(observed.fill_history_queries.unwrap().perpetual.is_none());
            assert!(observed.client_id_queries.unwrap().perpetual.is_none());
        }
        assert_eq!(
            gate.health_observation()
                .execution_snapshot_queries
                .unwrap()
                .perpetual
                .unwrap()
                .outcome,
            Cancelled
        );
        assert!(manager.open_orders().contains_key(&order.id));
        gateway.mode.store(11, Ordering::SeqCst);
        {
            let future = manager.apply_exchange_update(
                order.id,
                order.exchange_order_id.clone(),
                OrderStatus::Cancelled,
            );
            tokio::pin!(future);
            tokio::select! {
                _ = &mut future => panic!("controlled fill history completed"),
                _ = gateway.entered.notified() => {}
            }
            let observed = gate.health_observation();
            assert_eq!(
                observed
                    .execution_snapshot_queries
                    .unwrap()
                    .perpetual
                    .unwrap()
                    .outcome,
                Succeeded
            );
            assert_eq!(
                observed
                    .fill_history_queries
                    .unwrap()
                    .perpetual
                    .unwrap()
                    .outcome,
                Pending
            );
        }
        assert_eq!(
            gate.health_observation()
                .fill_history_queries
                .unwrap()
                .perpetual
                .unwrap()
                .outcome,
            Cancelled
        );
        assert!(manager.open_orders().contains_key(&order.id));
        gateway.mode.store(0, Ordering::SeqCst);
        assert!(
            manager
                .apply_exchange_update(
                    order.id,
                    order.exchange_order_id.clone(),
                    OrderStatus::Cancelled
                )
                .await
                .unwrap()
                .is_empty()
        );
        let observed = gate.health_observation();
        assert_eq!(
            observed
                .fill_history_queries
                .unwrap()
                .perpetual
                .unwrap()
                .outcome,
            Succeeded
        );
        assert_eq!(
            observed
                .execution_snapshot_queries
                .unwrap()
                .perpetual
                .unwrap()
                .outcome,
            Succeeded
        );
        assert!(observed.fill_history_queries.unwrap().spot.is_none());
        assert!(observed.order_status_queries.unwrap().perpetual.is_none());
        assert!(!manager.open_orders().contains_key(&order.id));
        assert_eq!(
            manager
                .persisted_order(order.id)
                .await
                .unwrap()
                .unwrap()
                .status,
            OrderStatus::Cancelled
        );
        clean_execution_health_fixture(manager, admin, schema).await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn managed_execution_query_health_failures_do_not_claim_committed_execution() {
        use apexes_strategy::OpenOrderQueryOutcome::*;
        use std::sync::atomic::Ordering;
        let (mut manager, gateway, gate, order, admin, schema) = execution_health_fixture().await;
        gateway.mode.store(8, Ordering::SeqCst);
        assert!(
            manager
                .apply_exchange_update(
                    order.id,
                    order.exchange_order_id.clone(),
                    OrderStatus::Cancelled
                )
                .await
                .is_err()
        );
        let observed = gate.health_observation();
        assert_eq!(
            observed
                .protective_identity_queries
                .unwrap()
                .perpetual
                .unwrap()
                .outcome,
            Failed
        );
        assert!(
            observed
                .execution_snapshot_queries
                .unwrap()
                .perpetual
                .is_none()
        );
        assert!(observed.fill_history_queries.unwrap().perpetual.is_none());
        assert!(observed.client_id_queries.unwrap().perpetual.is_none());
        gateway.mode.store(10, Ordering::SeqCst);
        assert!(
            manager
                .apply_exchange_update(
                    order.id,
                    order.exchange_order_id.clone(),
                    OrderStatus::Cancelled
                )
                .await
                .is_err()
        );
        let observed = gate.health_observation();
        assert_eq!(
            observed
                .protective_identity_queries
                .unwrap()
                .perpetual
                .unwrap()
                .outcome,
            Succeeded
        );
        assert_eq!(
            observed
                .execution_snapshot_queries
                .unwrap()
                .perpetual
                .unwrap()
                .outcome,
            Failed
        );
        assert!(observed.fill_history_queries.unwrap().perpetual.is_none());
        gateway.mode.store(12, Ordering::SeqCst);
        assert!(
            manager
                .apply_exchange_update(
                    order.id,
                    order.exchange_order_id.clone(),
                    OrderStatus::Cancelled
                )
                .await
                .unwrap()
                .is_empty()
        );
        let observed = gate.health_observation();
        assert_eq!(
            observed
                .execution_snapshot_queries
                .unwrap()
                .perpetual
                .unwrap()
                .outcome,
            Succeeded
        );
        assert_eq!(
            observed
                .fill_history_queries
                .unwrap()
                .perpetual
                .unwrap()
                .outcome,
            Failed
        );
        assert_eq!(observed.managed_gate_ready(), Some(false));
        assert_eq!(
            manager
                .persisted_order(order.id)
                .await
                .unwrap()
                .unwrap()
                .status,
            OrderStatus::New
        );
        assert!(manager.open_orders().contains_key(&order.id));
        clean_execution_health_fixture(manager, admin, schema).await;
    }

    /// Wraps a `PreTradeCheck` that always rejects, for testing
    /// `submit_order`'s risk-check-failure path without depending on
    /// `apexes-risk`'s concrete checkers.
    struct AlwaysRejectCheck;

    impl PreTradeCheck for AlwaysRejectCheck {
        fn check(
            &self,
            intent: &OrderIntent,
            _positions: &HashMap<String, Position>,
            _balances: &HashMap<String, Decimal>,
            _open_orders: &HashMap<OrderId, Order>,
            _now: DateTime<Utc>,
        ) -> Result<(), Vec<RiskViolation>> {
            Err(vec![RiskViolation::SymbolBlacklisted {
                symbol: intent.symbol.clone(),
            }])
        }
    }

    fn sample_intent() -> OrderIntent {
        OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Market,
            quantity: dec!(1),
            price: None,
            stop_price: None,
            execution_algo: None,
            routing: apexes_strategy::OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        }
    }

    /// Deletes all rows from both tables before a test runs, so tests
    /// sharing one live PostgreSQL database don't see leftover state
    /// from earlier tests (e.g. `OrderManager::new`'s
    /// `get_open_orders()` recovery would otherwise pick up unrelated
    /// New-status orders from a previous test run).
    async fn clean_db(store: &OrderStore) {
        // OrderStore has no public "delete everything" method (by
        // design -- production code should never truncate order
        // history). Test-only cleanup goes directly through sqlx.
        // OrderStore does not expose its pool, so this helper
        // reconnects independently for the sole purpose of clearing
        // state; production code never does this.
        let pool = sqlx::PgPool::connect(POSTGRES_URL).await.unwrap();
        sqlx::query("TRUNCATE fills, orders")
            .execute(&pool)
            .await
            .unwrap();
        let _ = store; // parameter kept for call-site symmetry/clarity
    }

    async fn fresh_manager(gateway: Arc<dyn ExecutionGateway>) -> OrderManager {
        let store = OrderStore::new(POSTGRES_URL).await.unwrap();
        clean_db(&store).await;
        let registry = registry_with_gateway(gateway);
        OrderManager::new(store, &registry).await.unwrap()
    }

    fn closing_fixture() -> (OrderIntent, Position) {
        let mut intent = sample_intent();
        intent.reduce_only = true;
        intent.asset_class = AssetClass::Perpetual;
        intent.side = Side::Sell;
        intent.leverage = Some(dec!(2));
        intent.margin_mode = Some(apexes_core::MarginMode::Isolated);
        let position = Position {
            symbol: intent.symbol.clone(),
            quantity: dec!(2),
            average_entry_price: dec!(100),
            leverage: intent.leverage,
            margin_mode: intent.margin_mode,
            allocated_margin: dec!(100),
        };
        (intent, position)
    }

    #[test]
    fn reduce_only_owned_scope_requires_opposite_side_exact_terms_and_quantity() {
        let (mut intent, mut position) = closing_fixture();
        assert!(intent.reduces_position(&position));
        intent.quantity = dec!(3);
        assert!(!intent.reduces_position(&position));
        intent.quantity = dec!(1);
        position.quantity = dec!(-2);
        assert!(!intent.reduces_position(&position));
        intent.side = Side::Buy;
        assert!(intent.reduces_position(&position));
        intent.margin_mode = Some(apexes_core::MarginMode::Cross);
        assert!(!intent.reduces_position(&position));
        intent.margin_mode = position.margin_mode;
        intent.routing = apexes_strategy::OrderRouting::RouteToBest;
        assert!(!intent.reduces_position(&position));
    }

    #[tokio::test]
    #[ignore]
    async fn reduce_only_submission_persists_flag_and_refuses_competing_close() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let mut manager = fresh_manager(gateway).await;
        let (intent, position) = closing_fixture();
        let positions = HashMap::from([(position.symbol.clone(), position)]);
        assert!(
            manager
                .submit_order(intent.clone(), &HashMap::new(), &HashMap::new())
                .await
                .is_err()
        );
        let id = manager
            .submit_order(intent.clone(), &positions, &HashMap::new())
            .await
            .unwrap();
        assert!(manager.open_orders()[&id].reduce_only);
        assert!(
            manager
                .store
                .get_order(id)
                .await
                .unwrap()
                .unwrap()
                .reduce_only
        );
        assert!(
            manager
                .submit_order(intent, &positions, &HashMap::new())
                .await
                .is_err()
        );
        let mut changed = manager.store.get_order(id).await.unwrap().unwrap();
        changed.reduce_only = false;
        assert!(manager.store.upsert_order(&changed).await.is_err());
        assert!(
            manager
                .store
                .get_order(id)
                .await
                .unwrap()
                .unwrap()
                .reduce_only
        );
    }

    #[tokio::test]
    #[ignore]
    async fn ordinary_perpetual_flatten_cannot_bypass_protection() {
        let mut manager = fresh_manager(Arc::new(MockExecutionGateway::new())).await;
        let (mut intent, _) = closing_fixture();
        intent.reduce_only = false;
        assert!(manager.submit_flatten_order(intent).await.is_err());
        assert!(manager.open_orders().is_empty());
    }

    #[tokio::test]
    #[ignore]
    async fn lost_promotion_authority_blocks_new_flatten_and_amend_but_allows_cancel() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let gate = Arc::new(KillSwitch::managed());
        assert!(gate.require_promotion_authority(
            std::time::Instant::now() + std::time::Duration::from_secs(60)
        ));
        gate.begin_reconciliation();
        gate.startup_ready();
        let mut manager = fresh_manager(gateway.clone())
            .await
            .with_kill_switch(gate.clone());
        let mut resting = sample_intent();
        resting.order_type = OrderType::Limit;
        resting.price = Some(dec!(100));
        let id = manager
            .submit_order(resting, &HashMap::new(), &HashMap::new())
            .await
            .unwrap();
        gate.lose_promotion_authority();
        assert!(matches!(
            manager
                .submit_order(sample_intent(), &HashMap::new(), &HashMap::new())
                .await,
            Err(OmsError::TradingHalted { .. })
        ));
        assert!(matches!(
            manager.submit_flatten_order(closing_fixture().0).await,
            Err(OmsError::TradingHalted { .. })
        ));
        assert!(matches!(
            manager
                .amend_order(
                    id,
                    crate::gateway::OrderAmend {
                        new_quantity: Some(dec!(2)),
                        new_price: None,
                    }
                )
                .await,
            Err(OmsError::TradingHalted { .. })
        ));
        assert_eq!(manager.open_orders().len(), 1);
        assert_eq!(manager.open_orders().get(&id).unwrap().quantity, dec!(1));
        manager.cancel_order(id).await.unwrap();
        assert!(manager.open_orders().is_empty());
    }

    #[tokio::test]
    #[ignore]
    async fn engaged_kill_switch_blocks_submit_but_not_after_release() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let kill_switch = Arc::new(KillSwitch::new());
        let mut manager = fresh_manager(gateway)
            .await
            .with_kill_switch(Arc::clone(&kill_switch));

        let halted_before = apexes_telemetry::metrics()
            .orders_submitted
            .with_label_values(&[apexes_telemetry::order_result::HALTED])
            .get();
        kill_switch.engage("test halt");
        let err = manager
            .submit_order(sample_intent(), &HashMap::new(), &HashMap::new())
            .await
            .unwrap_err();
        assert!(matches!(err, OmsError::TradingHalted { ref reason } if reason == "test halt"));
        assert!(manager.open_orders().is_empty());
        assert!(
            apexes_telemetry::metrics()
                .orders_submitted
                .with_label_values(&[apexes_telemetry::order_result::HALTED])
                .get()
                > halted_before
        );

        kill_switch.release();
        manager
            .submit_order(sample_intent(), &HashMap::new(), &HashMap::new())
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore]
    async fn cancel_all_open_cancels_every_open_order() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let mut manager = fresh_manager(gateway).await;
        for _ in 0..3 {
            manager
                .submit_order(sample_intent(), &HashMap::new(), &HashMap::new())
                .await
                .unwrap();
        }
        assert_eq!(manager.open_orders().len(), 3);

        let report = manager.cancel_all_open().await;
        assert_eq!(report.cancelled.len(), 3);
        assert!(report.is_complete());
        assert!(manager.open_orders().is_empty());
    }

    #[tokio::test]
    #[ignore]
    async fn shutdown_readback_requires_supported_fresh_empty_products_and_durable_map() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let mut manager = fresh_manager(gateway.clone()).await;
        let scope = [AssetClass::Spot, AssetClass::Perpetual];
        assert!(!manager.verify_shutdown_orders_empty(&scope).await.unwrap());
        gateway.set_shutdown_query_fixture(vec![AssetClass::Spot], false, 0);
        assert!(!manager.verify_shutdown_orders_empty(&scope).await.unwrap());
        gateway.set_shutdown_query_fixture(scope.to_vec(), true, 0);
        assert!(manager.verify_shutdown_orders_empty(&scope).await.is_err());
        gateway.set_shutdown_query_fixture(scope.to_vec(), false, 1);
        assert!(!manager.verify_shutdown_orders_empty(&scope).await.unwrap());
        gateway.set_shutdown_query_fixture(scope.to_vec(), false, 0);
        assert!(manager.verify_shutdown_orders_empty(&scope).await.unwrap());
        assert!(!manager.verify_shutdown_orders_empty(&[]).await.unwrap());

        let order = manager
            .submit_order(sample_intent(), &HashMap::new(), &HashMap::new())
            .await
            .unwrap();
        assert!(!manager.verify_shutdown_orders_empty(&scope).await.unwrap());
        let retained = manager.open_orders.remove(&order).unwrap();
        assert!(
            !manager.verify_shutdown_orders_empty(&scope).await.unwrap(),
            "durable working orders must not be concealed by an empty map"
        );
        manager.open_orders.insert(order, retained);
        assert!(manager.cancel_all_open().await.is_complete());
        assert!(manager.verify_shutdown_orders_empty(&scope).await.unwrap());
        gateway.set_exchange_state(order, OrderStatus::New);
        assert!(
            !manager.verify_shutdown_orders_empty(&scope).await.unwrap(),
            "a venue order must not be concealed by empty local state"
        );
    }

    #[tokio::test]
    #[ignore]
    async fn submit_order_with_failing_risk_check_creates_no_order() {
        let store = OrderStore::new(POSTGRES_URL).await.unwrap();
        clean_db(&store).await;
        let gateway = Arc::new(MockExecutionGateway::new());
        let registry = registry_with_gateway(gateway);
        registry
            .register::<Arc<CompositeRiskChecker>, ()>(
                (),
                Arc::new(
                    CompositeRiskChecker::new().with_pre_trade_check(Box::new(AlwaysRejectCheck)),
                ),
            )
            .unwrap();
        let mut manager = OrderManager::new(store, &registry).await.unwrap();

        let result = manager
            .submit_order(sample_intent(), &HashMap::new(), &HashMap::new())
            .await;

        assert!(matches!(result, Err(OmsError::RiskCheckFailed { .. })));
        assert!(manager.open_orders().is_empty());
        let report = manager.store.post_trade_execution_report().await.unwrap();
        assert_eq!(report.pre_trade_risk_refusal_count, 1);
        assert_eq!(report.pre_trade_risk_refusals.len(), 1);
        let refusal = &report.pre_trade_risk_refusals[0];
        assert_eq!(refusal.symbol, "BTCUSDT");
        assert_eq!(refusal.quantity, dec!(1));
        assert_eq!(refusal.violations[0].code, "symbol_blacklisted");
        assert_eq!(
            refusal.violations[0].detail,
            "symbol BTCUSDT is blacklisted"
        );
    }

    #[tokio::test]
    #[ignore]
    async fn submit_order_accepted_by_gateway_appears_in_open_orders_with_exchange_id() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let mut manager = fresh_manager(gateway).await;

        let order_id = manager
            .submit_order(sample_intent(), &HashMap::new(), &HashMap::new())
            .await
            .unwrap();

        let order = manager.open_orders().get(&order_id).unwrap();
        assert!(order.exchange_order_id.is_some());
        assert_eq!(order.status, OrderStatus::New);
    }

    #[tokio::test]
    #[ignore]
    async fn submit_order_threads_leverage_and_margin_mode_onto_constructed_order() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let mut manager = fresh_manager(gateway).await;
        let mut intent = sample_intent();
        intent.leverage = Some(dec!(10));
        intent.margin_mode = Some(MarginMode::Isolated);

        let order_id = manager
            .submit_order(intent, &HashMap::new(), &HashMap::new())
            .await
            .unwrap();

        let order = manager.open_orders().get(&order_id).unwrap();
        assert_eq!(order.leverage, Some(dec!(10)));
        assert_eq!(order.margin_mode, Some(MarginMode::Isolated));
    }

    #[tokio::test]
    #[ignore]
    async fn submit_order_rejected_by_gateway_is_not_in_open_orders() {
        let gateway = Arc::new(MockExecutionGateway::new());
        gateway.program_next_submit_outcome(GatewayOutcome::Rejected {
            reason: "insufficient balance".to_string(),
        });
        let mut manager = fresh_manager(gateway).await;

        let result = manager
            .submit_order(sample_intent(), &HashMap::new(), &HashMap::new())
            .await;

        assert!(matches!(result, Err(OmsError::OrderRejected { .. })));
        assert!(manager.open_orders().is_empty());
    }

    #[tokio::test]
    #[ignore]
    async fn submit_order_uncertain_outcome_stays_open_with_no_exchange_id() {
        let gateway = Arc::new(MockExecutionGateway::new());
        gateway.program_next_submit_outcome(GatewayOutcome::Uncertain {
            reason: "connection reset".to_string(),
        });
        let mut manager = fresh_manager(gateway).await;

        let order_id = manager
            .submit_order(sample_intent(), &HashMap::new(), &HashMap::new())
            .await
            .unwrap();

        let order = manager.open_orders().get(&order_id).unwrap();
        assert_eq!(order.exchange_order_id, None);
        assert_eq!(order.status, OrderStatus::New);
    }

    #[tokio::test]
    #[ignore]
    async fn cancel_order_not_found_returns_error() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let mut manager = fresh_manager(gateway).await;

        let result = manager.cancel_order(OrderId(Uuid::new_v4())).await;
        assert!(matches!(result, Err(OmsError::OrderNotFound { .. })));
    }

    #[tokio::test]
    #[ignore]
    async fn cancel_order_with_unknown_exchange_id_is_rejected_without_calling_gateway() {
        let gateway = Arc::new(MockExecutionGateway::new());
        gateway.program_next_submit_outcome(GatewayOutcome::Uncertain {
            reason: "timeout".to_string(),
        });
        let mut manager = fresh_manager(gateway).await;
        let order_id = manager
            .submit_order(sample_intent(), &HashMap::new(), &HashMap::new())
            .await
            .unwrap();

        let result = manager.cancel_order(order_id).await;
        assert!(matches!(
            result,
            Err(OmsError::ExchangeOrderIdUnknown { .. })
        ));
    }

    #[tokio::test]
    #[ignore]
    async fn cancel_order_accepted_removes_it_from_open_orders() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let mut manager = fresh_manager(gateway).await;
        let order_id = manager
            .submit_order(sample_intent(), &HashMap::new(), &HashMap::new())
            .await
            .unwrap();

        manager.cancel_order(order_id).await.unwrap();

        assert!(manager.open_orders().get(&order_id).is_none());
    }

    #[tokio::test]
    #[ignore]
    async fn reconcile_pass_one_overwrites_local_status_for_a_reported_open_order() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let mut manager = fresh_manager(Arc::clone(&gateway) as Arc<dyn ExecutionGateway>).await;
        let order_id = manager
            .submit_order(sample_intent(), &HashMap::new(), &HashMap::new())
            .await
            .unwrap();
        assert_eq!(
            manager.open_orders().get(&order_id).unwrap().status,
            OrderStatus::New
        );

        // PartiallyFilled is NON-terminal, so it still appears in
        // query_all_open_orders -- this exercises pass 1.
        gateway.set_exchange_state(order_id, OrderStatus::PartiallyFilled);

        let changed = manager.reconcile().await.unwrap();

        assert_eq!(changed.len(), 1);
        assert_eq!(changed[0].0, order_id);
        assert!(changed[0].1.is_empty());
        assert_eq!(
            manager.open_orders().get(&order_id).unwrap().status,
            OrderStatus::PartiallyFilled
        );
    }

    #[tokio::test]
    #[ignore]
    async fn reconcile_pass_two_discovers_a_terminal_status_via_query_order_status() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let mut manager = fresh_manager(Arc::clone(&gateway) as Arc<dyn ExecutionGateway>).await;
        let order_id = manager
            .submit_order(sample_intent(), &HashMap::new(), &HashMap::new())
            .await
            .unwrap();

        // Filled is TERMINAL -- query_all_open_orders will no longer
        // report this order (by MockExecutionGateway's own filtering,
        // matching the real ExecutionGateway contract), so pass 1 alone
        // cannot see this. Only pass 2's query_order_status call can.
        gateway.set_exchange_state(order_id, OrderStatus::Filled);

        let changed = manager.reconcile().await.unwrap();

        assert_eq!(changed.len(), 1);
        assert_eq!(changed[0].0, order_id);
        assert!(manager.open_orders().get(&order_id).is_none());

        let persisted = manager.store.get_order(order_id).await.unwrap().unwrap();
        assert_eq!(persisted.status, OrderStatus::Filled);
    }

    #[tokio::test]
    #[ignore]
    async fn reconcile_resolves_a_previously_uncertain_order_via_pass_one() {
        let gateway = Arc::new(MockExecutionGateway::new());
        gateway.program_next_submit_outcome(GatewayOutcome::Uncertain {
            reason: "timeout".to_string(),
        });
        let mut manager = fresh_manager(Arc::clone(&gateway) as Arc<dyn ExecutionGateway>).await;
        let order_id = manager
            .submit_order(sample_intent(), &HashMap::new(), &HashMap::new())
            .await
            .unwrap();
        assert_eq!(
            manager
                .open_orders()
                .get(&order_id)
                .unwrap()
                .exchange_order_id,
            None
        );

        // The exchange actually accepted the order despite our local
        // Uncertain result, and it is still open (non-terminal) --
        // this is reported via query_all_open_orders (pass 1), which
        // is why force_register_exchange_order (not set_exchange_state,
        // which requires a prior submit_order through this mock) is
        // used here.
        gateway.force_register_exchange_order(
            order_id,
            "EX-999",
            OrderStatus::PartiallyFilled,
            AssetClass::Spot,
        );

        let changed = manager.reconcile().await.unwrap();

        assert_eq!(changed.len(), 1);
        assert_eq!(changed[0].0, order_id);
        let order = manager.open_orders().get(&order_id).unwrap();
        assert_eq!(order.status, OrderStatus::PartiallyFilled);
        assert_eq!(order.exchange_order_id, Some("EX-999".to_string()));
    }

    #[tokio::test]
    #[ignore]
    async fn reconcile_leaves_terminal_orders_unaffected_when_not_reported_by_exchange() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let mut manager = fresh_manager(Arc::clone(&gateway) as Arc<dyn ExecutionGateway>).await;
        let order_id = manager
            .submit_order(sample_intent(), &HashMap::new(), &HashMap::new())
            .await
            .unwrap();
        manager.cancel_order(order_id).await.unwrap();

        // Cancelled order is terminal and no longer in open_orders;
        // reconcile should not error or resurrect it.
        let changed = manager.reconcile().await.unwrap();
        assert!(!changed.iter().any(|(id, _)| *id == order_id));
    }

    #[tokio::test]
    #[ignore]
    async fn reconcile_pass_two_fetches_and_persists_fills_on_fill_transition() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let mut manager = fresh_manager(Arc::clone(&gateway) as Arc<dyn ExecutionGateway>).await;
        let order_id = manager
            .submit_order(sample_intent(), &HashMap::new(), &HashMap::new())
            .await
            .unwrap();

        gateway.set_exchange_state(order_id, OrderStatus::Filled);
        gateway.set_fills_for_order(
            order_id,
            vec![crate::gateway::ExchangeFill {
                exchange_trade_id: "T1".to_string(),
                price: dec!(65000),
                quantity: dec!(1),
                fee: dec!(1.5),
                fee_currency: Some("USDT".to_string()),
                filled_at: Utc::now(),
            }],
        );

        let changed = manager.reconcile().await.unwrap();

        assert_eq!(changed.len(), 1);
        assert_eq!(changed[0].0, order_id);
        assert_eq!(changed[0].1.len(), 1);
        assert_eq!(changed[0].1[0].quantity, dec!(1));

        let persisted_fills = manager.store.get_fills_for_order(order_id).await.unwrap();
        assert_eq!(persisted_fills.len(), 1);

        // Regression check for the final whole-branch review's Important
        // finding: filled_quantity must reflect the fill that just
        // transitioned this order to Filled, both in the persisted row
        // and in the in-memory snapshot (the order is removed from
        // open_orders once Filled, so check the persisted row).
        let persisted_order = manager.store.get_order(order_id).await.unwrap().unwrap();
        assert_eq!(persisted_order.filled_quantity, dec!(1));

        gateway.set_exchange_state(order_id, OrderStatus::Filled);
        let changed_again = manager.reconcile().await.unwrap();
        assert!(changed_again.is_empty());
        let persisted_fills_again = manager.store.get_fills_for_order(order_id).await.unwrap();
        assert_eq!(persisted_fills_again.len(), 1);
    }

    #[tokio::test]
    #[ignore]
    async fn reconcile_threads_leverage_and_margin_mode_from_order_onto_constructed_fills() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let mut manager = fresh_manager(Arc::clone(&gateway) as Arc<dyn ExecutionGateway>).await;
        let mut intent = sample_intent();
        intent.leverage = Some(dec!(10));
        intent.margin_mode = Some(MarginMode::Isolated);
        let order_id = manager
            .submit_order(intent, &HashMap::new(), &HashMap::new())
            .await
            .unwrap();

        gateway.set_exchange_state(order_id, OrderStatus::Filled);
        gateway.set_fills_for_order(
            order_id,
            vec![crate::gateway::ExchangeFill {
                exchange_trade_id: "T1".to_string(),
                price: dec!(65000),
                quantity: dec!(1),
                fee: dec!(1.5),
                fee_currency: Some("USDT".to_string()),
                filled_at: Utc::now(),
            }],
        );

        let changed = manager.reconcile().await.unwrap();

        assert_eq!(changed.len(), 1);
        assert_eq!(changed[0].1.len(), 1);
        assert_eq!(changed[0].1[0].leverage, Some(dec!(10)));
        assert_eq!(changed[0].1[0].margin_mode, Some(MarginMode::Isolated));
    }

    /// Simulates acceptance at the exchange followed by a lost acknowledgement
    /// and a cancelled caller future. No new exchange request is needed to recover.
    struct InterruptedGateway {
        exchange: MockExecutionGateway,
        dispatched: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl ExecutionGateway for InterruptedGateway {
        async fn submit_order(&self, order: &Order) -> GatewayOutcome {
            self.exchange.force_register_exchange_order(
                order.id,
                "EX-INTERRUPTED",
                OrderStatus::New,
                order.asset_class,
            );
            self.dispatched.notify_one();
            std::future::pending().await
        }

        async fn cancel_order(&self, order: &Order) -> GatewayOutcome {
            self.exchange.cancel_order(order).await
        }

        async fn query_order_status(&self, order: &Order) -> Result<Option<OrderStatus>, String> {
            self.exchange.query_order_status(order).await
        }

        async fn query_order_by_client_id(
            &self,
            order: &Order,
        ) -> Result<Option<(String, OrderStatus)>, String> {
            self.exchange.query_order_by_client_id(order).await
        }

        async fn query_all_open_orders(
            &self,
            asset_class: AssetClass,
        ) -> Result<Vec<(OrderId, Option<String>, OrderStatus)>, String> {
            self.exchange.query_all_open_orders(asset_class).await
        }

        async fn query_fills_for_order(
            &self,
            order: &Order,
        ) -> Result<Vec<crate::ExchangeFill>, String> {
            self.exchange.query_fills_for_order(order).await
        }
    }

    #[tokio::test]
    #[ignore]
    async fn interrupted_submission_retains_durable_client_id_and_in_memory_guard() {
        use crate::SubmissionState;
        let gateway = Arc::new(InterruptedGateway {
            exchange: MockExecutionGateway::new(),
            dispatched: tokio::sync::Notify::new(),
        });
        let url = std::env::var("APEXES_INTENT_TEST_PG_URL").ok();
        let mut manager = if let Some(url) = &url {
            let registry = registry_with_gateway(gateway.clone());
            OrderManager::new(OrderStore::new(url).await.unwrap(), &registry)
                .await
                .unwrap()
        } else {
            fresh_manager(gateway.clone()).await
        };
        let url = url.as_deref().unwrap_or(POSTGRES_URL);
        let positions = HashMap::new();
        let balances = HashMap::new();
        let link = crate::IntentLink {
            run_scope: Uuid::new_v4(),
            intent_id: apexes_strategy::IntentId(1),
        };
        {
            let submit =
                manager.submit_correlated_order(sample_intent(), &positions, &balances, link);
            tokio::pin!(submit);
            tokio::select! {
                _ = gateway.dispatched.notified() => {}
                result = &mut submit => panic!("unexpected completion: {result:?}"),
            }
        }
        let order_id = *manager.open_orders().keys().next().unwrap();
        let store = OrderStore::new(url).await.unwrap();
        assert_eq!(
            store.client_order_for_intent(link).await.unwrap(),
            Some(order_id)
        );
        assert_eq!(
            store.get_submission_state(order_id).await.unwrap(),
            Some(SubmissionState::Submitting)
        );
        assert!(matches!(
            manager.submit_order(sample_intent(), &positions, &balances).await,
            Err(OmsError::SubmissionUnresolved { order_id: blocked }) if blocked == order_id
        ));
        drop(manager);
        let registry = registry_with_gateway(gateway);
        let mut recovered = OrderManager::new(OrderStore::new(url).await.unwrap(), &registry)
            .await
            .unwrap();
        let evidence = recovered
            .inspect_client_identity(order_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(evidence.local.id, order_id);
        assert_eq!(evidence.intent_link, Some(link));
        assert_eq!(
            recovered.client_order_for_intent(link).await.unwrap(),
            Some(order_id)
        );
        assert_eq!(evidence.submission_state, SubmissionState::Submitting);
        assert_eq!(evidence.local.exchange_order_id, None);
        assert_eq!(
            evidence.remote,
            crate::RemoteIdentity::Found {
                exchange_order_id: "EX-INTERRUPTED".into(),
                status: OrderStatus::New
            }
        );
        assert_eq!(
            store.get_submission_state(order_id).await.unwrap(),
            Some(SubmissionState::Submitting)
        );
        assert!(
            recovered
                .inspect_client_identity(OrderId(Uuid::new_v4()))
                .await
                .unwrap()
                .is_none()
        );
        recovered.reconcile().await.unwrap();
        assert_eq!(
            store.get_submission_state(order_id).await.unwrap(),
            Some(SubmissionState::Accepted)
        );
        assert_eq!(
            recovered.open_orders()[&order_id]
                .exchange_order_id
                .as_deref(),
            Some("EX-INTERRUPTED")
        );
    }
    #[tokio::test]
    #[ignore]
    async fn correlated_submission_preserves_link_and_rejects_duplicate_across_restart() {
        let url = std::env::var("APEXES_INTENT_TEST_PG_URL").ok();
        let gateway = Arc::new(MockExecutionGateway::new());
        let registry = registry_with_gateway(gateway.clone());
        // Explicit URL is a dedicated disposable database. Default CI
        // shares its test database and must clear preceding test orders.
        let mut manager = if let Some(url) = &url {
            OrderManager::new(OrderStore::new(url).await.unwrap(), &registry)
                .await
                .unwrap()
        } else {
            fresh_manager(gateway.clone()).await
        };
        let url = url.as_deref().unwrap_or(POSTGRES_URL);
        let link = crate::IntentLink {
            run_scope: Uuid::new_v4(),
            intent_id: apexes_strategy::IntentId(u64::MAX),
        };
        let positions = HashMap::new();
        let balances = HashMap::new();
        let id = manager
            .submit_correlated_order(sample_intent(), &positions, &balances, link)
            .await
            .unwrap();
        let evidence = manager.inspect_client_identity(id).await.unwrap().unwrap();
        assert_eq!(evidence.intent_link, Some(link));
        assert_eq!(evidence.submission_state, crate::SubmissionState::Accepted);
        assert_eq!(
            manager.client_order_for_intent(link).await.unwrap(),
            Some(id)
        );
        let other = crate::IntentLink {
            run_scope: Uuid::new_v4(),
            ..link
        };
        let other_id = manager
            .submit_correlated_order(sample_intent(), &positions, &balances, other)
            .await
            .unwrap();
        assert_ne!(id, other_id);
        let legacy = manager
            .submit_order(sample_intent(), &positions, &balances)
            .await
            .unwrap();
        assert_eq!(
            manager
                .inspect_client_identity(legacy)
                .await
                .unwrap()
                .unwrap()
                .intent_link,
            None
        );
        let count = gateway
            .query_all_open_orders(AssetClass::Spot)
            .await
            .unwrap()
            .len();
        drop(manager);
        let mut recovered = OrderManager::new(OrderStore::new(url).await.unwrap(), &registry)
            .await
            .unwrap();
        assert_eq!(
            recovered.client_order_for_intent(link).await.unwrap(),
            Some(id)
        );
        assert!(
            recovered
                .submit_correlated_order(sample_intent(), &positions, &balances, link)
                .await
                .is_err()
        );
        assert_eq!(
            gateway
                .query_all_open_orders(AssetClass::Spot)
                .await
                .unwrap()
                .len(),
            count
        );
        assert_eq!(
            recovered.client_order_for_intent(link).await.unwrap(),
            Some(id)
        );
        assert_eq!(
            recovered
                .inspect_client_identity(id)
                .await
                .unwrap()
                .unwrap()
                .intent_link,
            Some(link)
        );
    }

    #[tokio::test]
    #[ignore]
    async fn managed_oms_blocks_startup_and_latches_uncertain_submission() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let ks = Arc::new(KillSwitch::managed());
        let mut manager = fresh_manager(gateway.clone())
            .await
            .with_kill_switch(ks.clone());
        let positions = HashMap::new();
        let balances = HashMap::new();
        assert!(matches!(
            manager
                .submit_order(sample_intent(), &positions, &balances)
                .await,
            Err(OmsError::TradingHalted { .. })
        ));
        assert!(manager.open_orders().is_empty());
        ks.begin_reconciliation();
        ks.startup_ready();
        gateway.program_next_submit_outcome(GatewayOutcome::Uncertain {
            reason: "lost ack".into(),
        });
        let id = manager
            .submit_order(sample_intent(), &positions, &balances)
            .await
            .unwrap();
        assert!(manager.open_orders().contains_key(&id));
        assert_eq!(ks.phase(), Some(crate::SessionPhase::Degraded));
        assert!(ks.try_release().is_err());
        let mut other = sample_intent();
        other.symbol = "ETHUSDT".into();
        assert!(matches!(
            manager.submit_order(other, &positions, &balances).await,
            Err(OmsError::TradingHalted { .. })
        ));
    }
    #[tokio::test]
    async fn amend_order_updates_open_order_and_store_on_accept() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let mut manager = fresh_manager(gateway.clone()).await;
        let positions = HashMap::new();
        let balances = HashMap::new();

        let mut intent = sample_intent();
        intent.order_type = apexes_core::OrderType::Limit;
        intent.price = Some(Decimal::new(50_000, 0));
        let id = manager
            .submit_order(intent.clone(), &positions, &balances)
            .await
            .unwrap();
        let orig_exch_id = manager
            .open_orders()
            .get(&id)
            .unwrap()
            .exchange_order_id
            .clone();

        gateway.set_next_amend_outcome(GatewayOutcome::Accepted {
            exchange_order_id: "mock-amended-1".into(),
        });
        manager
            .amend_order(
                id,
                crate::gateway::OrderAmend {
                    new_quantity: Some(Decimal::new(2, 0)),
                    new_price: Some(Decimal::new(51_000, 0)),
                },
            )
            .await
            .unwrap();

        let updated = manager.open_orders().get(&id).unwrap();
        assert_eq!(updated.quantity, Decimal::new(2, 0));
        assert_eq!(updated.price, Some(Decimal::new(51_000, 0)));
        assert_eq!(updated.exchange_order_id.as_deref(), Some("mock-amended-1"));
        assert_ne!(updated.exchange_order_id, orig_exch_id);

        let persisted = manager.store.get_order(id).await.unwrap().unwrap();
        assert_eq!(persisted.quantity, Decimal::new(2, 0));
        assert_eq!(persisted.price, Some(Decimal::new(51_000, 0)));
        assert_eq!(
            persisted.exchange_order_id.as_deref(),
            Some("mock-amended-1")
        );
    }

    #[tokio::test]
    async fn amend_order_handles_reject_uncertain_and_invalid_inputs() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let mut manager = fresh_manager(gateway.clone()).await;
        let positions = HashMap::new();
        let balances = HashMap::new();

        let mut intent = sample_intent();
        intent.order_type = apexes_core::OrderType::Limit;
        intent.price = Some(Decimal::new(50_000, 0));
        let id = manager
            .submit_order(intent.clone(), &positions, &balances)
            .await
            .unwrap();

        // Empty amend rejected before gateway call.
        assert!(matches!(
            manager
                .amend_order(
                    id,
                    crate::gateway::OrderAmend {
                        new_quantity: None,
                        new_price: None,
                    },
                )
                .await,
            Err(OmsError::OrderNotAmendable { .. })
        ));

        // Gateway rejection leaves order unchanged.
        gateway.set_next_amend_outcome(GatewayOutcome::Rejected {
            reason: "post only".into(),
        });
        assert!(matches!(
            manager
                .amend_order(
                    id,
                    crate::gateway::OrderAmend {
                        new_quantity: None,
                        new_price: Some(Decimal::new(49_500, 0)),
                    },
                )
                .await,
            Err(OmsError::OrderRejected { .. })
        ));
        assert_eq!(manager.open_orders().get(&id).unwrap().price, intent.price);

        // Gateway uncertain returns Ok(()) and defers to reconcile().
        gateway.set_next_amend_outcome(GatewayOutcome::Uncertain {
            reason: "timeout".into(),
        });
        manager
            .amend_order(
                id,
                crate::gateway::OrderAmend {
                    new_quantity: Some(Decimal::new(3, 0)),
                    new_price: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            manager.open_orders().get(&id).unwrap().quantity,
            intent.quantity
        );
    }
}

#[cfg(test)]
mod account_read_health_tests;

mod local_capital;
