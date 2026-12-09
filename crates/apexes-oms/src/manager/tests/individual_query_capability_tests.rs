use super::*;
use crate::open_order_query_health::QueryKind;
use apexes_strategy::{HealthObservation, OpenOrderQueryHealth, OpenOrderQueryOutcome::*};
use std::sync::atomic::Ordering;

fn groups(h: HealthObservation) -> [OpenOrderQueryHealth; 5] {
    [
        h.order_status_queries.unwrap(),
        h.client_id_queries.unwrap(),
        h.protective_identity_queries.unwrap(),
        h.execution_snapshot_queries.unwrap(),
        h.fill_history_queries.unwrap(),
    ]
}

async fn query_all(manager: &OrderManager, order: &Order) {
    assert_eq!(
        manager.query_exchange_status(order).await.unwrap(),
        Some(OrderStatus::Cancelled)
    );
    assert_eq!(
        manager.query_client_identity(order).await.unwrap(),
        Some(("fixture-protective".into(), OrderStatus::Cancelled))
    );
    assert_eq!(
        manager.query_protective_identity(order).await.unwrap(),
        Some(("fixture-protective".into(), OrderStatus::Cancelled))
    );
    assert_eq!(
        manager
            .query_execution_snapshot(order)
            .await
            .unwrap()
            .status,
        OrderStatus::Cancelled
    );
    assert!(manager.query_fill_history(order).await.unwrap().is_empty());
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn individual_query_capability_revokes_only_disabled_routes_without_changing_results() {
    let (manager, gateway, gate, order, admin, schema) = execution_health_fixture().await;
    let mut spot = order.clone();
    spot.asset_class = AssetClass::Spot;
    spot.reduce_only = false;
    // The mock looks up by identity regardless of product; these two
    // deliberately separate tracker slots are not real venue evidence.
    query_all(&manager, &spot).await;
    query_all(&manager, &order).await;
    for (i, group) in groups(gate.health_observation()).into_iter().enumerate() {
        assert_eq!(group.spot.unwrap().outcome, Succeeded, "{i}");
        assert_eq!(group.perpetual.unwrap().outcome, Succeeded, "{i}");
    }
    gateway.mode.store(22, Ordering::SeqCst);
    query_all(&manager, &order).await;
    for group in groups(gate.health_observation()) {
        assert_eq!(group.spot.unwrap().outcome, Succeeded);
        assert!(group.perpetual.is_none());
    }
    gateway.mode.store(0, Ordering::SeqCst);
    query_all(&manager, &order).await;
    gateway.mode.store(23, Ordering::SeqCst);
    assert!(manager.query_fill_history(&order).await.unwrap().is_empty());
    let snapshot = groups(gate.health_observation());
    assert!(snapshot[4].perpetual.is_none());
    for group in &snapshot[..4] {
        assert_eq!(group.perpetual.unwrap().outcome, Succeeded);
    }
    assert_eq!(snapshot[4].spot.unwrap().outcome, Succeeded);
    gateway.mode.store(24, Ordering::SeqCst);
    assert!(
        manager
            .query_client_identity(&order)
            .await
            .unwrap()
            .is_some()
    );
    let snapshot = groups(gate.health_observation());
    assert!(snapshot[1].perpetual.is_none());
    assert_eq!(snapshot[2].perpetual.unwrap().outcome, Succeeded);
    assert!(
        manager
            .query_protective_identity(&order)
            .await
            .unwrap()
            .is_some()
    );
    assert!(groups(gate.health_observation())[2].perpetual.is_none());
    gateway.mode.store(21, Ordering::SeqCst);
    query_all(&manager, &spot).await;
    query_all(&manager, &order).await;
    for group in groups(gate.health_observation()) {
        assert!(group.spot.is_none());
        assert!(group.perpetual.is_none());
    }
    clean_execution_health_fixture(manager, admin, schema).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn individual_query_capability_missing_id_and_pending_invalidation_are_independent() {
    let (manager, gateway, gate, order, admin, schema) = execution_health_fixture().await;
    query_all(&manager, &order).await;
    let mut unresolved = order.clone();
    unresolved.exchange_order_id = None;
    assert!(
        manager
            .query_exchange_status(&unresolved)
            .await
            .unwrap()
            .is_none()
    );
    assert!(manager.query_execution_snapshot(&unresolved).await.is_err());
    assert!(
        manager
            .query_fill_history(&unresolved)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        manager
            .query_client_identity(&unresolved)
            .await
            .unwrap()
            .is_some()
    );
    let snapshot = groups(gate.health_observation());
    for index in [0, 3, 4] {
        assert!(snapshot[index].perpetual.is_none());
    }
    for index in [1, 2] {
        assert_eq!(snapshot[index].perpetual.unwrap().outcome, Succeeded);
    }

    gateway.mode.store(11, Ordering::SeqCst);
    {
        let pending = manager.query_fill_history(&order);
        tokio::pin!(pending);
        tokio::select! {
            _ = &mut pending => panic!("controlled pending fill completed"),
            _ = gateway.entered.notified() => {}
        }
        assert_eq!(
            groups(gate.health_observation())[4]
                .perpetual
                .unwrap()
                .outcome,
            Pending
        );
        gateway.mode.store(23, Ordering::SeqCst);
        assert!(manager.query_fill_history(&order).await.unwrap().is_empty());
        assert!(groups(gate.health_observation())[4].perpetual.is_none());
        // Dropping superseded guard must not restore cancelled evidence.
    }
    assert!(groups(gate.health_observation())[4].perpetual.is_none());
    gateway.mode.store(12, Ordering::SeqCst);
    assert!(manager.query_fill_history(&order).await.is_err());
    assert_eq!(
        groups(gate.health_observation())[4]
            .perpetual
            .unwrap()
            .outcome,
        Failed
    );
    gateway.mode.store(0, Ordering::SeqCst);
    assert!(manager.query_fill_history(&order).await.unwrap().is_empty());
    assert_eq!(
        groups(gate.health_observation())[4]
            .perpetual
            .unwrap()
            .outcome,
        Succeeded
    );
    assert!(
        manager
            .begin_individual_query(QueryKind::OpenOrders, &order)
            .is_none()
    );
    assert!(
        manager
            .begin_individual_query(QueryKind::ForeignOpenOrders, &order)
            .is_none()
    );
    clean_execution_health_fixture(manager, admin, schema).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn individual_query_capability_reconcile_still_applies_legacy_terminal_status() {
    let (mut manager, gateway, gate, order, admin, schema) = execution_health_fixture().await;
    // The unsupported bulk method returns the original legacy inventory;
    // force an empty bulk response to exercise the second-pass status path.
    gateway.mode.store(21, Ordering::SeqCst);
    // The mock normally returns no open inventory for this cancelled order.
    assert!(manager.open_orders().contains_key(&order.id));
    let result = manager.reconcile().await.unwrap();
    assert!(!manager.open_orders().contains_key(&order.id));
    assert!(result.iter().any(|(id, _)| *id == order.id));
    for group in groups(gate.health_observation()) {
        assert!(group.perpetual.is_none());
    }
    clean_execution_health_fixture(manager, admin, schema).await;
}
