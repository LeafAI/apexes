use super::*;
use apexes_strategy::OpenOrderQueryOutcome::*;
use std::sync::atomic::Ordering;

// Sampling updates the displayed clock even when the underlying attempt
// is unchanged. Compare the actual attempt identity and result.
fn identity(
    observation: Option<apexes_strategy::OpenOrderQueryObservation>,
) -> Option<(
    apexes_strategy::OpenOrderQueryOutcome,
    chrono::DateTime<chrono::Utc>,
    Option<chrono::DateTime<chrono::Utc>>,
)> {
    observation.map(|o| (o.outcome, o.started_at, o.completed_at))
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn bulk_query_capability_clears_only_unsupported_product_and_preserves_legacy_result() {
    let (manager, gateway, gate, order, admin, schema) = execution_health_fixture().await;
    let order = manager.open_orders()[&order.id].clone();
    let view = || gate.health_observation().open_order_queries.unwrap();
    let initial_ready = gate.health_observation().managed_gate_ready();
    let products = [AssetClass::Spot, AssetClass::Perpetual];
    assert_eq!(view(), apexes_strategy::OpenOrderQueryHealth::default());

    // Start with qualified successful empty Spot and perpetual lists.
    gateway.mode.store(3, Ordering::SeqCst);
    assert!(
        manager
            .unknown_exchange_orders(&products)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(view().spot.unwrap().outcome, Succeeded);
    assert_eq!(view().perpetual.unwrap().outcome, Succeeded);
    let perpetual_before = identity(view().perpetual);
    assert!(
        gate.health_observation()
            .foreign_open_order_queries
            .unwrap()
            .spot
            .is_none()
    );

    // A gateway whose capability has changed must no longer retain old
    // success for that exact product. Unqueried product remains independent.
    gateway.mode.store(18, Ordering::SeqCst);
    assert!(
        manager
            .unknown_exchange_orders(&[AssetClass::Spot])
            .await
            .unwrap()
            .is_empty()
    );
    assert!(view().spot.is_none());
    assert_eq!(identity(view().perpetual), perpetual_before);

    gateway.mode.store(19, Ordering::SeqCst);
    assert!(
        manager
            .unknown_exchange_orders(&products)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(view().spot.unwrap().outcome, Succeeded);
    assert!(view().perpetual.is_none());

    // Unknown asset classes must not populate either supported slot.
    let before = identity(view().spot);
    assert!(
        manager
            .unknown_exchange_orders(&[AssetClass::Equity, AssetClass::Future, AssetClass::Option])
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(identity(view().spot), before);
    assert!(view().perpetual.is_none());
    assert!(
        manager
            .unknown_exchange_orders(&[])
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(identity(view().spot), before);
    assert!(view().perpetual.is_none());

    // Observations do not mutate gate state or tracked order inventory.
    assert_eq!(
        gate.health_observation().managed_gate_ready(),
        initial_ready
    );
    assert_eq!(manager.open_orders().get(&order.id), Some(&order));
    clean_execution_health_fixture(manager, admin, schema).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn bulk_query_capability_pending_guard_cannot_revive_a_revoked_slot() {
    let (manager, gateway, gate, order, admin, schema) = execution_health_fixture().await;
    let order = manager.open_orders()[&order.id].clone();
    let view = || gate.health_observation().open_order_queries.unwrap();
    gateway.mode.store(2, Ordering::SeqCst);
    {
        let query = manager.unknown_exchange_orders(&[AssetClass::Perpetual]);
        tokio::pin!(query);
        tokio::select! {
            _=&mut query => panic!("pending bulk query completed"),
            _=gateway.entered.notified()=>{}
        }
        assert_eq!(view().perpetual.unwrap().outcome, Pending);
        assert!(view().spot.is_none());
        gateway.mode.store(19, Ordering::SeqCst);
        assert!(
            manager
                .unknown_exchange_orders(&[AssetClass::Perpetual])
                .await
                .unwrap()
                .is_empty()
        );
        assert!(view().perpetual.is_none());
        // Cancellation of the older request cannot overwrite the cleared slot.
    }
    assert!(view().perpetual.is_none());

    gateway.mode.store(2, Ordering::SeqCst);
    {
        let query = manager.unknown_exchange_orders(&[AssetClass::Spot]);
        tokio::pin!(query);
        tokio::select! {
            _=&mut query => panic!("pending bulk query completed"),
            _=gateway.entered.notified()=>{}
        }
        assert_eq!(view().spot.unwrap().outcome, Pending);
        assert!(view().perpetual.is_none());
    }
    assert_eq!(view().spot.unwrap().outcome, Cancelled);
    gateway.mode.store(20, Ordering::SeqCst);
    assert!(
        manager
            .unknown_exchange_orders(&[AssetClass::Perpetual])
            .await
            .is_err()
    );
    assert_eq!(view().perpetual.unwrap().outcome, Failed);
    assert_eq!(view().spot.unwrap().outcome, Cancelled);
    assert_eq!(manager.open_orders().get(&order.id), Some(&order));
    clean_execution_health_fixture(manager, admin, schema).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn bulk_query_capability_reconcile_does_not_claim_disabled_product_transport() {
    let (mut manager, gateway, gate, order, admin, schema) = execution_health_fixture().await;
    gateway.exchange.force_register_exchange_order(
        order.id,
        "fixture-protective",
        OrderStatus::New,
        AssetClass::Perpetual,
    );
    let view = || gate.health_observation().open_order_queries.unwrap();
    gateway.mode.store(0, Ordering::SeqCst);
    manager.reconcile().await.unwrap();
    assert_eq!(view().perpetual.unwrap().outcome, Succeeded);
    assert!(view().spot.is_none());

    // The existing reconcile path still follows up on the missing order
    // using its individual lookup. No extra poll or gate policy is added.
    gateway.mode.store(19, Ordering::SeqCst);
    manager.reconcile().await.unwrap();
    assert!(view().perpetual.is_none());
    assert!(view().spot.is_none());
    assert_eq!(
        gate.health_observation()
            .order_status_queries
            .unwrap()
            .perpetual
            .unwrap()
            .outcome,
        Succeeded
    );
    let retained = &manager.open_orders()[&order.id];
    assert_eq!(retained.exchange_order_id, order.exchange_order_id);
    assert_eq!(retained.status, order.status);
    assert_eq!(retained.filled_quantity, order.filled_quantity);

    gateway.mode.store(20, Ordering::SeqCst);
    assert!(manager.reconcile().await.is_err());
    assert_eq!(view().perpetual.unwrap().outcome, Failed);
    assert_eq!(gate.health_observation().managed_gate_ready(), Some(false));
    assert!(manager.open_orders().contains_key(&order.id));
    clean_execution_health_fixture(manager, admin, schema).await;
}
