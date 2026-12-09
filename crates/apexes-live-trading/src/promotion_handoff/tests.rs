use super::*;
use apexes_core::{FillId, MarketType, Side, Venue};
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
        std::future::ready(Ok(observed.lock().unwrap().pop_front().unwrap()))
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
            std::future::ready(Ok(wallet()))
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
            std::future::ready(Ok(source.lock().unwrap().pop_front().unwrap()))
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
        std::future::ready(Ok(wallet()))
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
        std::future::ready(Ok(wallet()))
    })
    .await;
    assert!(matches!(result, Err(PromotionHandoffError::Authority)));
    assert!(orders.steps.is_empty());

    let gate = gate();
    let mut orders = clean();
    let result = recover_promoted_spot(&mut orders, &instruments(), &gate, || {
        gate.lose_promotion_authority();
        std::future::ready(Ok(wallet()))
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
        std::future::ready(Ok(wallet()))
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
