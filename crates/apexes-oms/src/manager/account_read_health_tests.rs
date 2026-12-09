use super::*;
use crate::open_order_query_health::QueryKind;
use apexes_strategy::{OpenOrderQueryHealth, OpenOrderQueryOutcome};
use std::sync::atomic::{AtomicUsize, Ordering};

fn health(gate: &KillSwitch, kind: QueryKind) -> Option<OpenOrderQueryHealth> {
    let observation = gate.health_observation();
    match kind {
        QueryKind::AccountWallet => observation.account_wallet_queries,
        QueryKind::AccountCommission => observation.account_commission_queries,
        _ => panic!("not an account read"),
    }
}

fn row(
    gate: &KillSwitch,
    kind: QueryKind,
    asset: AssetClass,
) -> Option<apexes_strategy::OpenOrderQueryObservation> {
    let value = health(gate, kind)?;
    match asset {
        AssetClass::Spot => value.spot,
        AssetClass::Perpetual => value.perpetual,
        _ => None,
    }
}

const KINDS: [QueryKind; 2] = [QueryKind::AccountWallet, QueryKind::AccountCommission];
const PRODUCTS: [AssetClass; 2] = [AssetClass::Spot, AssetClass::Perpetual];

#[tokio::test]
async fn actual_poll_not_construction_or_drop_starts_transport_evidence() {
    let gate = Arc::new(KillSwitch::managed());
    let calls = AtomicUsize::new(0);
    let result = observe_account_request(
        Some(gate.clone()),
        QueryKind::AccountWallet,
        AssetClass::Spot,
        true,
        async {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(17)
        },
    );
    assert!(row(&gate, QueryKind::AccountWallet, AssetClass::Spot).is_none());
    drop(result);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(row(&gate, QueryKind::AccountWallet, AssetClass::Spot).is_none());
    let value = observe_account_request(
        Some(gate.clone()),
        QueryKind::AccountWallet,
        AssetClass::Spot,
        true,
        async {
            calls.fetch_add(1, Ordering::SeqCst);
            let pending = row(&gate, QueryKind::AccountWallet, AssetClass::Spot).unwrap();
            assert_eq!(pending.outcome, OpenOrderQueryOutcome::Pending);
            assert!(pending.completed_at.is_none());
            Ok(17)
        },
    )
    .await
    .unwrap();
    assert_eq!(value, 17);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let done = row(&gate, QueryKind::AccountWallet, AssetClass::Spot).unwrap();
    assert_eq!(done.outcome, OpenOrderQueryOutcome::Succeeded);
    assert!(done.completed_at.is_some());
    assert!(gate.blocks_submissions());
}

#[tokio::test]
async fn all_four_account_slots_independently_retain_actual_outcome() {
    let gate = Arc::new(KillSwitch::managed());
    for kind in KINDS {
        for asset in PRODUCTS {
            let ok = kind == QueryKind::AccountWallet;
            let result = observe_account_request(Some(gate.clone()), kind, asset, true, async {
                if ok {
                    Ok(3)
                } else {
                    Err("private failure".into())
                }
            })
            .await;
            assert_eq!(result.is_ok(), ok);
        }
    }
    for kind in KINDS {
        for asset in PRODUCTS {
            let observation = row(&gate, kind, asset).unwrap();
            assert_eq!(
                observation.outcome,
                if kind == QueryKind::AccountWallet {
                    OpenOrderQueryOutcome::Succeeded
                } else {
                    OpenOrderQueryOutcome::Failed
                }
            );
            assert!(observation.completed_at.is_some());
        }
    }
    let observed = gate.health_observation();
    assert_eq!(
        observed.open_order_queries,
        Some(OpenOrderQueryHealth::default())
    );
    assert_eq!(
        observed.foreign_open_order_queries,
        Some(OpenOrderQueryHealth::default())
    );
    assert_eq!(
        observed.fill_history_queries,
        Some(OpenOrderQueryHealth::default())
    );
}

#[tokio::test]
async fn unsupported_legacy_call_keeps_result_but_clears_only_exact_slot() {
    let gate = Arc::new(KillSwitch::managed());
    for kind in KINDS {
        for asset in PRODUCTS {
            observe_account_request(Some(gate.clone()), kind, asset, true, async { Ok(()) })
                .await
                .unwrap();
        }
    }
    let calls = AtomicUsize::new(0);
    let result = observe_account_request(
        Some(gate.clone()),
        QueryKind::AccountCommission,
        AssetClass::Perpetual,
        false,
        async {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(42)
        },
    )
    .await
    .unwrap();
    assert_eq!(result, 42);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(row(&gate, QueryKind::AccountCommission, AssetClass::Perpetual).is_none());
    for kind in KINDS {
        for asset in PRODUCTS {
            if kind != QueryKind::AccountCommission || asset != AssetClass::Perpetual {
                assert_eq!(
                    row(&gate, kind, asset).unwrap().outcome,
                    OpenOrderQueryOutcome::Succeeded
                );
            }
        }
    }
}

#[tokio::test]
async fn cancelled_pending_request_is_not_success_or_admission() {
    let gate = Arc::new(KillSwitch::managed());
    for kind in KINDS {
        for asset in PRODUCTS {
            let result = tokio::time::timeout(
                std::time::Duration::from_millis(1),
                observe_account_request(
                    Some(gate.clone()),
                    kind,
                    asset,
                    true,
                    std::future::pending::<Result<(), String>>(),
                ),
            )
            .await;
            assert!(result.is_err());
            let view = row(&gate, kind, asset).unwrap();
            assert_eq!(view.outcome, OpenOrderQueryOutcome::Cancelled);
            assert!(view.completed_at.is_some());
        }
    }
    assert!(gate.blocks_submissions());
}

#[tokio::test]
async fn superseded_completion_cannot_overwrite_newer_attempt_or_unsupported_clear() {
    let gate = Arc::new(KillSwitch::managed());
    for kind in KINDS {
        let asset = AssetClass::Spot;
        for supported in [true, false] {
            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = tokio::sync::oneshot::channel();
            let old = tokio::spawn(observe_account_request(
                Some(gate.clone()),
                kind,
                asset,
                true,
                async {
                    entered_tx.send(()).unwrap();
                    release_rx.await.unwrap();
                    Ok(1)
                },
            ));
            entered_rx.await.unwrap();
            assert_eq!(
                row(&gate, kind, asset).unwrap().outcome,
                OpenOrderQueryOutcome::Pending
            );
            let new = observe_account_request(Some(gate.clone()), kind, asset, supported, async {
                Err::<(), _>("new failure".into())
            })
            .await;
            assert!(new.is_err());
            release_tx.send(()).unwrap();
            assert_eq!(old.await.unwrap().unwrap(), 1);
            assert_eq!(
                row(&gate, kind, asset).map(|r| r.outcome),
                supported.then_some(OpenOrderQueryOutcome::Failed)
            );
        }
    }
}

#[tokio::test]
async fn unmanaged_and_absent_gates_preserve_legacy_result_without_claims() {
    let gate = Arc::new(KillSwitch::new());
    for kind in KINDS {
        for asset in PRODUCTS {
            for supported in [true, false] {
                let actual =
                    observe_account_request(Some(gate.clone()), kind, asset, supported, async {
                        Err::<(), _>("original".into())
                    })
                    .await;
                assert_eq!(actual.unwrap_err(), "original");
                assert!(health(&gate, kind).is_none());
                assert_eq!(
                    observe_account_request(None, kind, asset, supported, async { Ok(5) })
                        .await
                        .unwrap(),
                    5
                );
            }
        }
    }
    assert!(!gate.blocks_submissions());
}

#[tokio::test]
async fn default_mock_routes_do_not_claim_transport_even_with_values() {
    let gateway = crate::MockExecutionGateway::new();
    for asset in PRODUCTS {
        assert!(!gateway.supports_wallet_snapshot(asset));
    }
    let instrument = Instrument::new(
        "BTCUSDT",
        apexes_core::MarketType::Crypto,
        apexes_core::Venue::Binance,
        AssetClass::Spot,
        Some("BTC".into()),
        Some("USDT".into()),
        Decimal::new(1, 2),
        Decimal::new(1, 3),
        Decimal::ONE,
    )
    .unwrap();
    assert!(!gateway.supports_fee_schedule(&instrument));
}
