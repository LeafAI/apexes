use super::*;
use apexes_core::{AssetClass, FillId, MarketType, Side, Venue};
use chrono::Utc;
use rust_decimal_macros::dec;
use std::{collections::VecDeque, sync::Mutex, time::Instant};
use uuid::Uuid;

fn instruments() -> Vec<Instrument> {
    vec![
        Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap(),
    ]
}

fn wallet() -> HashMap<String, SpotWalletBalance> {
    HashMap::from([
        (
            "BTC".into(),
            SpotWalletBalance {
                free: dec!(5.99),
                locked: Decimal::ZERO,
            },
        ),
        (
            "USDT".into(),
            SpotWalletBalance {
                free: dec!(99900),
                locked: Decimal::ZERO,
            },
        ),
    ])
}

fn snapshot(balances: HashMap<String, SpotWalletBalance>) -> SpotWalletSnapshot {
    let at = Utc::now();
    SpotWalletSnapshot::new(
        at,
        at,
        balances.into_iter().map(|(asset, value)| {
            (
                asset,
                apexes_core::SpotWalletBalance {
                    free: value.free,
                    locked: value.locked,
                },
            )
        }),
    )
    .unwrap()
}

fn fill() -> Fill {
    Fill {
        id: FillId(Uuid::new_v4()),
        order_id: apexes_core::OrderId(Uuid::new_v4()),
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        side: Side::Buy,
        price: dec!(100),
        quantity: dec!(1),
        fee: dec!(0.01),
        fee_currency: Some("BTC".into()),
        filled_at: Utc::now(),
        leverage: None,
        margin_mode: None,
    }
}

fn gate() -> KillSwitch {
    let gate = KillSwitch::managed();
    assert!(gate.require_promotion_authority(Instant::now() + Duration::from_secs(60)));
    gate.begin_reconciliation();
    gate
}

#[derive(Default)]
struct Orders {
    steps: Vec<&'static str>,
    empty: VecDeque<bool>,
    fills: Vec<Fill>,
    baseline: bool,
    fail_reconcile: bool,
}
#[async_trait]
impl PromotionHandoffOrders for Orders {
    async fn reconcile(&mut self) -> Result<(), OmsError> {
        self.steps.push("reconcile");
        if self.fail_reconcile {
            return Err(OmsError::QueryFailed {
                reason: "private error".into(),
            });
        }
        Ok(())
    }
    async fn empty_orders(&mut self) -> Result<bool, OmsError> {
        self.steps.push("orders");
        Ok(self.empty.pop_front().unwrap_or(false))
    }
    async fn initialize_inventory_baseline(&mut self) -> Result<Vec<Fill>, OmsError> {
        self.steps.push("initialize");
        Ok(self.fills.clone())
    }
    async fn verify_inventory_baseline(&mut self, fills: &[Fill]) -> Result<bool, OmsError> {
        self.steps.push("verify");
        Ok(self.baseline && fills == self.fills)
    }
}

fn clean() -> Orders {
    Orders {
        empty: VecDeque::from([true, true]),
        fills: vec![fill()],
        baseline: true,
        ..Default::default()
    }
}

#[tokio::test]
async fn exact_recovered_owned_position_and_wallet_are_not_double_credited() {
    let gate = gate();
    let mut orders = clean();
    let mut second = wallet();
    second.insert(
        "OUTSIDE".into(),
        SpotWalletBalance {
            free: dec!(999),
            locked: dec!(1),
        },
    );
    let observed = Mutex::new(VecDeque::from([wallet(), second]));
    let report = recover_promoted_spot(&mut orders, &instruments(), &gate, || {
        std::future::ready(Ok(snapshot(observed.lock().unwrap().pop_front().unwrap())))
    })
    .await
    .unwrap();
    assert_eq!(
        orders.steps,
        ["reconcile", "orders", "initialize", "orders", "verify"]
    );
    assert_eq!(report.balances["BTC"], dec!(5.99));
    assert_eq!(report.balances["USDT"], dec!(99900));
    assert!(!report.balances.contains_key("OUTSIDE"));
    assert_eq!(report.positions["BTCUSDT"].quantity, dec!(0.99));
    assert_eq!(
        report.positions["BTCUSDT"].average_entry_price,
        dec!(100) / dec!(0.99)
    );
    assert!(
        gate.blocks_submissions(),
        "handoff must not open startup gate"
    );
}

#[tokio::test]
async fn nonempty_or_unverified_readback_refuses_before_or_after_wallet() {
    for at_start in [true, false] {
        let gate = gate();
        let mut orders = clean();
        orders.empty = VecDeque::from([!at_start, false]);
        let calls = Mutex::new(0);
        let result = recover_promoted_spot(&mut orders, &instruments(), &gate, || {
            *calls.lock().unwrap() += 1;
            std::future::ready(Ok(snapshot(wallet())))
        })
        .await;
        assert!(matches!(result, Err(PromotionHandoffError::WorkingOrders)));
        assert_eq!(*calls.lock().unwrap(), if at_start { 0 } else { 2 });
        assert!(gate.is_engaged());
        assert!(!orders.steps.contains(&"verify"));
    }
}

#[tokio::test]
async fn changed_wallet_missing_asset_and_locked_funds_fail_closed() {
    for mode in ["changed", "missing", "locked", "shortfall"] {
        let gate = gate();
        let mut orders = clean();
        let mut first = wallet();
        let mut second = wallet();
        match mode {
            "changed" => second.get_mut("USDT").unwrap().free -= dec!(1),
            "missing" => {
                second.remove("USDT");
            }
            "locked" => first.get_mut("BTC").unwrap().locked = dec!(1),
            "shortfall" => first.get_mut("BTC").unwrap().free = dec!(0.1),
            _ => unreachable!(),
        }
        let source = Mutex::new(VecDeque::from([first, second]));
        let result = recover_promoted_spot(&mut orders, &instruments(), &gate, || {
            std::future::ready(Ok(snapshot(source.lock().unwrap().pop_front().unwrap())))
        })
        .await;
        assert!(result.is_err(), "{mode}");
        assert!(gate.is_engaged());
        assert!(!orders.steps.contains(&"verify"));
    }
}

#[tokio::test]
async fn changed_durable_prefix_refuses_without_reinitializing() {
    let gate = gate();
    let mut orders = clean();
    orders.baseline = false;
    let result = recover_promoted_spot(&mut orders, &instruments(), &gate, || {
        std::future::ready(Ok(snapshot(wallet())))
    })
    .await;
    assert!(matches!(
        result,
        Err(PromotionHandoffError::BaselineChanged)
    ));
    assert_eq!(
        orders.steps.iter().filter(|s| **s == "initialize").count(),
        1
    );
    assert!(gate.is_engaged());
}

#[tokio::test]
async fn absent_or_lost_authority_prevents_handoff_and_new_dispatch() {
    let unrestricted = KillSwitch::managed();
    let mut orders = clean();
    let result = recover_promoted_spot(&mut orders, &instruments(), &unrestricted, || {
        std::future::ready(Ok(snapshot(wallet())))
    })
    .await;
    assert!(matches!(result, Err(PromotionHandoffError::Authority)));
    assert!(orders.steps.is_empty());

    let gate = gate();
    let mut orders = clean();
    let result = recover_promoted_spot(&mut orders, &instruments(), &gate, || {
        gate.lose_promotion_authority();
        std::future::ready(Ok(snapshot(wallet())))
    })
    .await;
    assert!(matches!(result, Err(PromotionHandoffError::Authority)));
    assert_eq!(orders.steps, ["reconcile", "orders"]);
    assert!(gate.blocks_submissions());
}

#[tokio::test]
async fn reconcile_and_wallet_failures_are_redacted() {
    let g = gate();
    let mut orders = clean();
    orders.fail_reconcile = true;
    let result = recover_promoted_spot(&mut orders, &instruments(), &g, || {
        std::future::ready(Ok(snapshot(wallet())))
    })
    .await;
    assert!(matches!(result, Err(PromotionHandoffError::Orders(_))));
    assert!(g.is_engaged());
    let g = gate();
    let mut orders = clean();
    let result = recover_promoted_spot(&mut orders, &instruments(), &g, || {
        std::future::ready(Err("private wallet error".into()))
    })
    .await;
    assert!(matches!(result, Err(PromotionHandoffError::Wallet)));
    assert!(g.is_engaged());
}

fn snapshot_at(
    requested: DateTime<Utc>,
    received: DateTime<Utc>,
    balances: HashMap<String, SpotWalletBalance>,
) -> SpotWalletSnapshot {
    SpotWalletSnapshot::new(
        requested,
        received,
        balances.into_iter().map(|(asset, value)| {
            (
                asset,
                apexes_core::SpotWalletBalance {
                    free: value.free,
                    locked: value.locked,
                },
            )
        }),
    )
    .unwrap()
}

#[test]
fn selected_wallet_requires_the_actual_request_interval_and_fresh_exact_rows() {
    let start = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
    let completed = start + chrono::TimeDelta::seconds(2);
    let instruments = instruments();
    let exact = snapshot_at(start, completed, wallet());
    let observed = SelectedWallet::read(&exact, &instruments, start, completed).unwrap();
    assert!(observed.fresh_at(start + chrono::TimeDelta::seconds(30)));
    assert!(
        !observed
            .fresh_at(start + chrono::TimeDelta::seconds(30) + chrono::TimeDelta::nanoseconds(1))
    );
    assert!(!observed.fresh_at(start));
    for (requested, received) in [
        (start - chrono::TimeDelta::nanoseconds(1), completed),
        (start, completed + chrono::TimeDelta::nanoseconds(1)),
        (
            start + chrono::TimeDelta::seconds(3),
            start + chrono::TimeDelta::seconds(4),
        ),
    ] {
        let wrong = snapshot_at(requested, received, wallet());
        assert!(SelectedWallet::read(&wrong, &instruments, start, completed).is_err());
    }
}

#[test]
fn later_observation_must_be_distinct_nonoverlapping_and_equal() {
    let t = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
    let one = chrono::TimeDelta::seconds(1);
    let instruments = instruments();
    let read = |a, b, balances| {
        SelectedWallet::read(&snapshot_at(a, b, balances), &instruments, a, b).unwrap()
    };
    let first = read(t, t + one, wallet());
    assert!(!first.agrees_with(&read(t, t + one, wallet())));
    assert!(!first.agrees_with(&read(t, t + one * 2, wallet())));
    assert!(first.agrees_with(&read(t + one, t + one * 2, wallet())));
    let mut changed = wallet();
    changed.get_mut("USDT").unwrap().free -= dec!(0.001);
    assert!(!first.agrees_with(&read(t + one, t + one * 2, changed)));
}

#[test]
fn multilateral_scope_requires_every_selected_asset_and_ignores_unrelated_rows() {
    let mut instruments = instruments();
    instruments.push(
        Instrument::new(
            "ETHUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("ETH".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap(),
    );
    let at = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
    let mut balances = wallet();
    assert!(
        SelectedWallet::read(&snapshot_at(at, at, balances.clone()), &instruments, at, at).is_err()
    );
    balances.insert(
        "ETH".into(),
        SpotWalletBalance {
            free: Decimal::ZERO,
            locked: Decimal::ZERO,
        },
    );
    balances.insert(
        "EXTRA".into(),
        SpotWalletBalance {
            free: dec!(1),
            locked: dec!(1),
        },
    );
    let selected =
        SelectedWallet::read(&snapshot_at(at, at, balances), &instruments, at, at).unwrap();
    assert_eq!(selected.balances.len(), 3);
    assert_eq!(selected.balances["ETH"].free, Decimal::ZERO);
    assert!(!selected.balances.contains_key("EXTRA"));
    assert!(validate_scope(&instruments).is_ok());
    instruments.push(instruments[0].clone());
    assert!(validate_scope(&instruments).is_err());
    assert!(validate_scope(&[]).is_err());
}

#[tokio::test]
async fn missing_zero_balance_is_not_empty_predecessor_inventory() {
    let gate = gate();
    let mut orders = clean();
    orders.fills.clear();
    let mut missing = wallet();
    missing.remove("BTC");
    let result = recover_promoted_spot(&mut orders, &instruments(), &gate, || {
        std::future::ready(Ok(snapshot(missing.clone())))
    })
    .await;
    assert!(matches!(result, Err(PromotionHandoffError::Wallet)));
    assert_eq!(orders.steps, ["reconcile", "orders"]);
    assert!(gate.is_engaged());
    assert!(!gate.promotion_dispatch_authority_valid());
}

#[tokio::test]
async fn reused_wallet_snapshot_refuses_after_first_read_and_baseline() {
    let gate = gate();
    let mut orders = clean();
    let cached = Mutex::new(None::<SpotWalletSnapshot>);
    let result = recover_promoted_spot(&mut orders, &instruments(), &gate, || {
        let mut cached = cached.lock().unwrap();
        std::future::ready(Ok(cached.get_or_insert_with(|| snapshot(wallet())).clone()))
    })
    .await;
    assert!(matches!(
        result,
        Err(PromotionHandoffError::Wallet | PromotionHandoffError::WalletChanged)
    ));
    assert_eq!(orders.steps, ["reconcile", "orders", "initialize"]);
    assert!(gate.is_engaged());
}

#[tokio::test]
async fn successful_handoff_never_grants_dispatch_until_readiness_consumes_proof() {
    let gate = gate();
    let mut orders = clean();
    recover_promoted_spot(&mut orders, &instruments(), &gate, || {
        std::future::ready(Ok(snapshot(wallet())))
    })
    .await
    .unwrap();
    assert!(gate.blocks_submissions());
    assert!(!gate.promotion_dispatch_authority_valid());
    assert!(!gate.request_flatten());
    gate.startup_ready();
    assert!(!gate.blocks_submissions());
    assert!(gate.promotion_dispatch_authority_valid());
    assert!(gate.request_flatten());
    gate.lose_promotion_authority();
    assert!(!gate.promotion_dispatch_authority_valid());
    assert!(!gate.request_flatten());
}

#[tokio::test]
async fn repeated_handoff_never_reinitializes_existing_baseline() {
    let gate = gate();
    let mut orders = clean();
    recover_promoted_spot(&mut orders, &instruments(), &gate, || {
        std::future::ready(Ok(snapshot(wallet())))
    })
    .await
    .unwrap();
    let previous = orders.steps.clone();
    let result = recover_promoted_spot(&mut orders, &instruments(), &gate, || {
        std::future::ready(Ok(snapshot(wallet())))
    })
    .await;
    assert!(matches!(result, Err(PromotionHandoffError::Authority)));
    assert_eq!(orders.steps, previous);
    assert!(gate.is_engaged());
}

#[tokio::test]
async fn durable_quiescence_loss_at_second_readback_never_consumes_startup_proof() {
    let gate = gate();
    let mut orders = clean();
    orders.empty = VecDeque::from([true, false]);
    let calls = Mutex::new(0);
    let result = recover_promoted_spot(&mut orders, &instruments(), &gate, || {
        *calls.lock().unwrap() += 1;
        std::future::ready(Ok(snapshot(wallet())))
    })
    .await;
    assert!(matches!(result, Err(PromotionHandoffError::WorkingOrders)));
    assert_eq!(*calls.lock().unwrap(), 2);
    assert_eq!(
        orders.steps,
        ["reconcile", "orders", "initialize", "orders"]
    );
    assert!(gate.is_engaged());
    gate.startup_ready();
    assert!(gate.blocks_submissions());
    assert!(
        recover_promoted_spot(&mut orders, &instruments(), &gate, || {
            panic!("a failed handoff must never reread wallet in place");
            #[allow(unreachable_code)]
            std::future::ready(Ok(snapshot(wallet())))
        })
        .await
        .is_err()
    );
}

#[tokio::test]
async fn invalid_durable_inventory_refuses_handoff_before_second_wallet_and_latches_gate() {
    for case in [
        "duplicate",
        "future",
        "unordered",
        "unknown_fee",
        "overflow",
        "rounded_quantity",
    ] {
        let gate = gate();
        let mut orders = clean();
        let mut original = fill();
        match case {
            "duplicate" => orders.fills = vec![original.clone(), original],
            "future" => {
                original.filled_at = Utc::now() + chrono::TimeDelta::minutes(1);
                orders.fills = vec![original];
            }
            "unordered" => {
                let mut earlier = fill();
                earlier.filled_at = original.filled_at - chrono::TimeDelta::seconds(1);
                orders.fills = vec![original, earlier];
            }
            "unknown_fee" => {
                original.fee_currency = None;
                orders.fills = vec![original];
            }
            "overflow" => {
                original.quantity = Decimal::MAX;
                original.fee = Decimal::ZERO;
                orders.fills = vec![original];
            }
            "rounded_quantity" => {
                original.quantity = Decimal::MAX;
                original.price = Decimal::ONE;
                original.fee = dec!(0.0000000000000000000000000001);
                orders.fills = vec![original];
            }
            _ => unreachable!(),
        }
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let result = recover_promoted_spot(&mut orders, &instruments(), &gate, || {
            calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            std::future::ready(Ok(snapshot(wallet())))
        })
        .await;
        assert!(
            matches!(result, Err(PromotionHandoffError::Inventory(_))),
            "{case}"
        );
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1, "{case}");
        assert_eq!(
            orders.steps,
            ["reconcile", "orders", "initialize"],
            "{case}"
        );
        assert!(gate.blocks_submissions(), "{case}");
        assert!(gate.is_engaged(), "{case}");
    }
}
