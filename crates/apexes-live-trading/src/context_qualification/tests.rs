use super::*;
use apexes_core::{
    ApexesError, DepthSource, DepthSourceRange, DepthUpdate, FundingRateObservation,
    FuturesFeeSchedule, MarkPriceUpdate, MarketType, Order, OrderId, OrderStatus, PriceLevel,
    SpotFeeSchedule, SpotWalletBalance, SpotWalletSnapshot, Tick, UsdmPositionRiskObservation,
    UsdmWalletBalance, UsdmWalletSnapshot, Venue, registry::Registry,
};
use apexes_oms::{ExecutionGateway, GatewayOutcome, OrderStore};
use futures::stream::BoxStream;
use rust_decimal_macros::dec;
use sha2::{Digest, Sha256};

fn selection(product: AssetClass) -> ContextSelection {
    ContextSelection {
        instrument: Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            product,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.1),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap(),
        order_quantity: dec!(1),
        funding_boundary_quantity: (product == AssetClass::Perpetual).then_some(dec!(2)),
    }
}

#[test]
fn selection_requires_explicit_product_pair_increment_and_boundary() {
    assert!(selection(AssetClass::Spot).valid());
    assert!(selection(AssetClass::Perpetual).valid());
    let mut s = selection(AssetClass::Spot);
    s.funding_boundary_quantity = Some(dec!(1));
    assert!(!s.valid());
    let mut s = selection(AssetClass::Perpetual);
    s.funding_boundary_quantity = None;
    assert!(!s.valid());
    for bad in [dec!(0), dec!(-1)] {
        let mut s = selection(AssetClass::Perpetual);
        s.funding_boundary_quantity = Some(bad);
        assert!(!s.valid());
    }
    for bad in [dec!(0), dec!(-1), dec!(0.0001), dec!(1.0001)] {
        let mut s = selection(AssetClass::Spot);
        s.order_quantity = bad;
        assert!(!s.valid());
    }
    let mut s = selection(AssetClass::Perpetual);
    s.instrument.multiplier = dec!(0.1);
    assert!(!s.valid());
    let mut s = selection(AssetClass::Spot);
    s.instrument.base_currency = None;
    assert!(!s.valid());
    let mut s = selection(AssetClass::Perpetual);
    s.instrument.lot_size = Decimal::ZERO;
    assert!(!s.valid());
}

fn complete_evidence(product: AssetClass) -> CallbackEvidence {
    let now = Utc::now();
    let usdm = product == AssetClass::Perpetual;
    let transport = TransportInterval {
        outcome: "succeeded",
        started_at: now,
        completed_at: Some(now),
        sampled_at: now,
        age_ms: 0,
        elapsed_ms: 0,
    };
    let response = ResponseInterval {
        requested_at: now,
        received_at: now,
    };
    CallbackEvidence {
        decision_at: Some(now),
        wallet_transport: Some("succeeded"),
        commission_transport: Some("succeeded"),
        wallet_transport_interval: Some(transport),
        commission_transport_interval: Some(transport),
        wallet_response_interval: Some(response),
        position_risk_response_interval: usdm.then_some(response),
        isolated_managed_gate_running: true,
        wallet_context_available: true,
        capital_view: Some(CapitalViewEvidence {
            kind: if usdm {
                "usdm_margin_venue_only"
            } else {
                "spot_venue_only"
            },
            wallet_requested_at: now,
            wallet_received_at: now,
            local_ledger_available: false,
            local_reservations_available: false,
            local_allocations_qualified: false,
        }),
        position_risk_context_available: usdm.then_some(true),
        fee_observed_at: Some(now),
        depth_sequence: Some(1),
        depth_observed_at: Some(now),
        depth_integrity: Some("contiguous"),
        depth_source: Some("BinanceBarterSynchronizedL2".into()),
        buy_cost_available: true,
        sell_cost_available: true,
        funding_received_at: usdm.then_some(now),
        funding_payload_sha256: usdm.then(|| "a".repeat(64)),
        funding_boundary: usdm.then_some(now + chrono::TimeDelta::hours(1)),
        long_funding_scenario_available: usdm.then_some(true),
        short_funding_scenario_available: usdm.then_some(true),
    }
}

#[test]
fn health_evidence_cannot_substitute_for_usable_callback_sources() {
    for product in [AssetClass::Spot, AssetClass::Perpetual] {
        let e = complete_evidence(product);
        assert!(e.complete(product));
        let mut changed = e.clone();
        changed.capital_view = None;
        assert!(!changed.complete(product));
        let mut changed = e.clone();
        changed
            .capital_view
            .as_mut()
            .unwrap()
            .local_ledger_available = true;
        assert!(!changed.complete(product));
        let mut changed = e.clone();
        changed
            .capital_view
            .as_mut()
            .unwrap()
            .local_reservations_available = true;
        assert!(!changed.complete(product));
        let mut changed = e.clone();
        changed
            .capital_view
            .as_mut()
            .unwrap()
            .local_allocations_qualified = true;
        assert!(!changed.complete(product));
        let mut changed = e.clone();
        changed.depth_integrity = Some("snapshot_only");
        assert!(!changed.complete(product));
        let mut changed = e.clone();
        changed.wallet_context_available = false;
        assert!(!changed.complete(product));
        let mut changed = e.clone();
        changed.commission_transport = Some("failed");
        assert!(!changed.complete(product));
        let mut changed = e.clone();
        changed.wallet_transport = None;
        assert!(!changed.complete(product));
        let mut changed = e.clone();
        changed.sell_cost_available = false;
        assert!(!changed.complete(product));
        let mut changed = e.clone();
        changed.isolated_managed_gate_running = false;
        assert!(!changed.complete(product));
    }
}

#[test]
fn complete_callback_refuses_missing_future_and_stale_identity() {
    use chrono::TimeDelta;
    for product in [AssetClass::Spot, AssetClass::Perpetual] {
        let e = complete_evidence(product);
        let now = e.decision_at.unwrap();
        let mut changed = e.clone();
        changed.decision_at = None;
        assert!(!changed.complete(product));
        let mut changed = e.clone();
        changed.depth_sequence = Some(0);
        assert!(!changed.complete(product));
        let mut changed = e.clone();
        changed.depth_sequence = None;
        assert!(!changed.complete(product));
        let mut changed = e.clone();
        changed.depth_source = None;
        assert!(!changed.complete(product));
        let mut changed = e.clone();
        changed.depth_integrity = Some("verified_ranges");
        assert!(!changed.complete(product));
        changed.depth_source = Some("BinanceNativeRangeL2".into());
        assert_eq!(changed.complete(product), product == AssetClass::Spot);
        for value in [
            None,
            Some(now + TimeDelta::nanoseconds(1)),
            Some(now - TimeDelta::seconds(1) - TimeDelta::nanoseconds(1)),
        ] {
            let mut changed = e.clone();
            changed.depth_observed_at = value;
            assert!(!changed.complete(product));
        }
        for value in [
            None,
            Some(now + TimeDelta::nanoseconds(1)),
            Some(now - TimeDelta::seconds(300) - TimeDelta::nanoseconds(1)),
        ] {
            let mut changed = e.clone();
            changed.fee_observed_at = value;
            assert!(!changed.complete(product));
        }
        let mut changed = e.clone();
        changed.capital_view.as_mut().unwrap().wallet_requested_at =
            now + TimeDelta::nanoseconds(1);
        assert!(!changed.complete(product));
        let mut changed = e.clone();
        changed.capital_view.as_mut().unwrap().wallet_requested_at =
            now - TimeDelta::seconds(5) - TimeDelta::nanoseconds(1);
        assert!(!changed.complete(product));
        let mut changed = e.clone();
        let view = changed.capital_view.as_mut().unwrap();
        view.wallet_requested_at = now - TimeDelta::seconds(30) - TimeDelta::nanoseconds(1);
        view.wallet_received_at = view.wallet_requested_at;
        assert!(!changed.complete(product));
    }
}

#[test]
fn funding_identity_is_complete_causal_and_product_specific() {
    use chrono::TimeDelta;
    let e = complete_evidence(AssetClass::Perpetual);
    let now = e.decision_at.unwrap();
    for sha in [
        None,
        Some("A".repeat(64)),
        Some("a".repeat(63)),
        Some("z".repeat(64)),
    ] {
        let mut changed = e.clone();
        changed.funding_payload_sha256 = sha;
        assert!(!changed.complete(AssetClass::Perpetual));
    }
    for time in [
        None,
        Some(now + TimeDelta::nanoseconds(1)),
        Some(now - TimeDelta::seconds(5) - TimeDelta::nanoseconds(1)),
    ] {
        let mut changed = e.clone();
        changed.funding_received_at = time;
        assert!(!changed.complete(AssetClass::Perpetual));
    }
    for time in [None, Some(now), Some(now - TimeDelta::nanoseconds(1))] {
        let mut changed = e.clone();
        changed.funding_boundary = time;
        assert!(!changed.complete(AssetClass::Perpetual));
    }
    let mut changed = e.clone();
    changed.short_funding_scenario_available = Some(false);
    assert!(!changed.complete(AssetClass::Perpetual));
    let mut changed = e.clone();
    changed.position_risk_context_available = Some(false);
    assert!(!changed.complete(AssetClass::Perpetual));
    let mut spot = complete_evidence(AssetClass::Spot);
    spot.funding_boundary = e.funding_boundary;
    assert!(!spot.complete(AssetClass::Spot));
    let mut spot = complete_evidence(AssetClass::Spot);
    spot.funding_payload_sha256 = e.funding_payload_sha256;
    assert!(!spot.complete(AssetClass::Spot));
    let mut spot = complete_evidence(AssetClass::Spot);
    spot.funding_received_at = e.funding_received_at;
    assert!(!spot.complete(AssetClass::Spot));
}

struct Gateway {
    product: AssetClass,
    fail_wallet: bool,
    fail_fee: bool,
    fail_risk: bool,
}

#[async_trait::async_trait]
impl ExecutionGateway for Gateway {
    // The qualifier must not invoke ANY execution or recovery operation.
    async fn submit_order(&self, _: &Order) -> GatewayOutcome {
        panic!("submission forbidden")
    }
    async fn cancel_order(&self, _: &Order) -> GatewayOutcome {
        panic!("cancellation forbidden")
    }
    async fn query_order_status(&self, _: &Order) -> Result<Option<OrderStatus>, String> {
        panic!("recovery forbidden")
    }
    async fn query_all_open_orders(
        &self,
        _: AssetClass,
    ) -> Result<Vec<(OrderId, Option<String>, OrderStatus)>, String> {
        panic!("recovery forbidden")
    }
    async fn query_fills_for_order(
        &self,
        _: &Order,
    ) -> Result<Vec<apexes_oms::ExchangeFill>, String> {
        panic!("recovery forbidden")
    }
    fn supports_wallet_snapshot(&self, product: AssetClass) -> bool {
        product == self.product
    }
    fn supports_fee_schedule(&self, i: &Instrument) -> bool {
        i.asset_class == self.product
    }
    fn supports_usdm_position_risk(&self, i: &Instrument) -> bool {
        self.product == AssetClass::Perpetual && i.asset_class == self.product
    }
    async fn spot_wallet_snapshot(&self) -> Result<SpotWalletSnapshot, String> {
        assert_eq!(self.product, AssetClass::Spot);
        if self.fail_wallet {
            return Err("private marker wallet".into());
        }
        let now = Utc::now();
        SpotWalletSnapshot::new(
            now,
            now,
            [
                (
                    "BTC".into(),
                    SpotWalletBalance {
                        free: dec!(11),
                        locked: dec!(2),
                    },
                ),
                (
                    "USDT".into(),
                    SpotWalletBalance {
                        free: dec!(123456),
                        locked: dec!(3),
                    },
                ),
            ],
        )
        .ok_or_else(|| "fixture wallet".into())
    }
    async fn usdm_wallet_snapshot(&self) -> Result<UsdmWalletSnapshot, String> {
        assert_eq!(self.product, AssetClass::Perpetual);
        if self.fail_wallet {
            return Err("private marker wallet".into());
        }
        let now = Utc::now();
        UsdmWalletSnapshot::new(
            now,
            now,
            [(
                "USDT".into(),
                UsdmWalletBalance {
                    wallet: dec!(123456),
                    cross_wallet: dec!(90),
                    cross_unrealized_pnl: dec!(-5),
                    available: dec!(75),
                    max_withdraw: dec!(60),
                    margin_available: true,
                    updated_at: None,
                },
            )],
        )
        .ok_or_else(|| "fixture wallet".into())
    }
    async fn spot_fee_schedule(&self, i: &Instrument) -> Result<SpotFeeSchedule, String> {
        assert_eq!(self.product, AssetClass::Spot);
        if self.fail_fee {
            return Err("private marker fee".into());
        }
        Ok(SpotFeeSchedule {
            symbol: i.symbol.clone(),
            maker_rate: dec!(0.001),
            taker_rate: dec!(0.001),
            discounted_maker_rate: dec!(0.001),
            discounted_taker_rate: dec!(0.001),
            discount_asset: None,
            observed_at: Utc::now(),
        })
    }
    async fn futures_fee_schedule(&self, i: &Instrument) -> Result<FuturesFeeSchedule, String> {
        assert_eq!(self.product, AssetClass::Perpetual);
        if self.fail_fee {
            return Err("private marker fee".into());
        }
        Ok(FuturesFeeSchedule {
            symbol: i.symbol.clone(),
            maker_rate: dec!(0.001),
            taker_rate: dec!(0.001),
            observed_at: Utc::now(),
        })
    }
    async fn usdm_position_risk(
        &self,
        i: &Instrument,
    ) -> Result<UsdmPositionRiskObservation, String> {
        assert_eq!(self.product, AssetClass::Perpetual);
        if self.fail_risk {
            return Err("private marker position".into());
        }
        let now = Utc::now();
        Ok(crate::live_usdm_position_risk::tests::fixture(i, now, now))
    }
}

#[derive(Clone, Copy)]
enum StreamCase {
    Complete,
    SnapshotOnly,
    NoFunding,
    WrongProduct,
    InsufficientDepth,
    CorruptFunding,
}

struct Provider {
    product: AssetClass,
    case: StreamCase,
}

fn depth(
    i: &Instrument,
    now: DateTime<Utc>,
    seq: u64,
    snapshot: bool,
    size: Decimal,
) -> MarketEvent {
    let native = i.asset_class == AssetClass::Spot;
    MarketEvent::Depth(DepthUpdate {
        source: Some(if native {
            DepthSource::BinanceNativeSpotRange
        } else {
            DepthSource::BinanceBarterFullBook
        }),
        asset_class: Some(i.asset_class),
        symbol: i.symbol.clone(),
        venue: i.venue,
        bids: vec![PriceLevel {
            price: dec!(99),
            quantity: size,
        }],
        asks: vec![PriceLevel {
            price: dec!(101),
            quantity: size,
        }],
        sequence: Some(seq),
        source_range: (native && !snapshot).then_some(DepthSourceRange {
            first: seq,
            last: seq,
            previous_final: None,
        }),
        is_snapshot: snapshot,
        timestamp: now,
    })
}

fn mark(i: &Instrument, now: DateTime<Utc>, corrupt: bool) -> MarketEvent {
    // Wire event time is millisecond precision; local receipt retains
    // the actual observation time, just as the production provider does.
    let received_at = now;
    let now = DateTime::from_timestamp_millis(now.timestamp_millis()).unwrap();
    let boundary = DateTime::from_timestamp(now.timestamp() + 3600, 0).unwrap();
    let raw=serde_json::json!({"stream":"btcusdt@markPrice@1s","data":{
        "e":"markPriceUpdate","E":now.timestamp_millis(),"s":"BTCUSDT","p":"1000","r":"0.001","T":boundary.timestamp_millis()
    }}).to_string();
    let digest = if corrupt {
        "0".repeat(64)
    } else {
        format!("{:x}", Sha256::digest(raw.as_bytes()))
    };
    MarketEvent::MarkPrice(MarkPriceUpdate {
        symbol: i.symbol.clone(),
        venue: i.venue,
        mark_price: dec!(1000),
        timestamp: now,
        funding: Some(FundingRateObservation {
            rate: dec!(0.001),
            next_funding_time: boundary,
            source_id: apexes_core::funding_wire::BINANCE_USDM_MARK_SOURCE.into(),
            source_payload_sha256: digest,
            source_payload: raw,
            received_at,
        }),
    })
}

#[async_trait::async_trait]
impl MarketDataProvider for Provider {
    async fn subscribe(
        &self,
        instruments: &[Instrument],
    ) -> Result<BoxStream<'static, MarketEvent>, ApexesError> {
        assert_eq!(instruments.len(), 1);
        let i = &instruments[0];
        assert_eq!(i.asset_class, self.product);
        let now = Utc::now();
        let size = if matches!(self.case, StreamCase::InsufficientDepth) {
            dec!(0.5)
        } else {
            dec!(2)
        };
        let mut events = vec![
            depth(i, now, 10, true, size),
            MarketEvent::Tick(Tick {
                symbol: i.symbol.clone(),
                venue: i.venue,
                bid_price: dec!(99),
                bid_size: size,
                ask_price: dec!(101),
                ask_size: size,
                timestamp: now,
            }),
        ];
        if self.product == AssetClass::Perpetual && !matches!(self.case, StreamCase::NoFunding) {
            events.push(mark(
                i,
                now,
                matches!(self.case, StreamCase::CorruptFunding),
            ));
        }
        if !matches!(self.case, StreamCase::SnapshotOnly) {
            let mut update = depth(i, now, 11, false, size);
            if matches!(self.case, StreamCase::WrongProduct)
                && let MarketEvent::Depth(d) = &mut update
            {
                d.asset_class = Some(AssetClass::Spot);
                if self.product == AssetClass::Spot {
                    d.asset_class = Some(AssetClass::Perpetual);
                }
            }
            events.push(update);
        }
        Ok(Box::pin(futures::stream::iter(events)))
    }
}

async fn manager(url: &str, selected: &ContextSelection, gateway: Gateway) -> OrderManager {
    let mut store = OrderStore::new(url).await.unwrap();
    assert!(store.get_open_orders().await.unwrap().is_empty());
    if selected.instrument.asset_class == AssetClass::Spot {
        store
            .bind_spot_inventory("f0403-read-only-qualification-fixture")
            .await
            .unwrap();
    }
    let registry = Registry::new();
    registry
        .register::<Arc<dyn ExecutionGateway>, ()>((), Arc::new(gateway))
        .unwrap();
    let manager = OrderManager::new(store, &registry).await.unwrap();
    if selected.instrument.asset_class == AssetClass::Spot {
        manager.with_spot_scope(std::slice::from_ref(&selected.instrument))
    } else {
        manager
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn context_qualification_integrates_managed_gateway_and_market_callbacks() {
    let url = std::env::var("APEXES_CONTEXT_QUALIFICATION_POSTGRES_URL")
        .expect("private qualification database URL");
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let private:bool=sqlx::query_scalar("SELECT pg_catalog.inet_server_addr() IS NULL AND pg_catalog.current_setting('listen_addresses') = '' AND current_user = 'qualification' AND pg_catalog.current_database() = 'postgres'")
        .fetch_one(&pool).await.unwrap();
    assert!(
        private,
        "requires private socket-only qualification cluster"
    );
    for (product, case, fail_wallet, fail_fee, fail_risk, expected) in [
        (
            AssetClass::Spot,
            StreamCase::Complete,
            false,
            false,
            false,
            true,
        ),
        (
            AssetClass::Spot,
            StreamCase::SnapshotOnly,
            false,
            false,
            false,
            false,
        ),
        (
            AssetClass::Spot,
            StreamCase::Complete,
            true,
            false,
            false,
            false,
        ),
        (
            AssetClass::Spot,
            StreamCase::Complete,
            false,
            true,
            false,
            false,
        ),
        (
            AssetClass::Spot,
            StreamCase::WrongProduct,
            false,
            false,
            false,
            false,
        ),
        (
            AssetClass::Spot,
            StreamCase::InsufficientDepth,
            false,
            false,
            false,
            false,
        ),
        (
            AssetClass::Perpetual,
            StreamCase::Complete,
            false,
            false,
            false,
            true,
        ),
        (
            AssetClass::Perpetual,
            StreamCase::NoFunding,
            false,
            false,
            false,
            false,
        ),
        (
            AssetClass::Perpetual,
            StreamCase::CorruptFunding,
            false,
            false,
            false,
            false,
        ),
        (
            AssetClass::Perpetual,
            StreamCase::Complete,
            false,
            false,
            true,
            false,
        ),
    ] {
        // Each case has its own isolated schema and no shared live state.
        let schema = format!("context_{}", uuid::Uuid::new_v4().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&pool)
            .await
            .unwrap();
        let selected = selection(product);
        // URL already includes a socket host; add independently selected search_path.
        let scoped = format!("{url}&options[search_path]={schema}");
        let manager = manager(
            &scoped,
            &selected,
            Gateway {
                product,
                fail_wallet,
                fail_fee,
                fail_risk,
            },
        )
        .await;
        let report = qualify_read_only_context(manager, &Provider { product, case }, &selected)
            .await
            .unwrap();
        assert_eq!(
            report.complete_selected_source_observation,
            expected,
            "{}",
            serde_json::to_string(&report).unwrap()
        );
        assert_eq!(report.schema_version, 3);
        if expected {
            let callback = report.best_joint_callback.as_ref().unwrap();
            let capital = callback.capital_view.as_ref().unwrap();
            assert_eq!(
                capital.kind,
                if product == AssetClass::Spot {
                    "spot_venue_only"
                } else {
                    "usdm_margin_venue_only"
                }
            );
            assert!(capital.wallet_requested_at <= capital.wallet_received_at);
            assert!(capital.wallet_received_at <= callback.decision_at.unwrap());
            assert!(!capital.local_ledger_available);
            assert!(!capital.local_reservations_available);
            assert!(!capital.local_allocations_qualified);
        }
        if fail_wallet {
            assert!(
                report
                    .best_joint_callback
                    .as_ref()
                    .is_none_or(|c| c.capital_view.is_none())
            );
        }
        assert!(!report.actual_production_session_qualified);
        assert!(!report.local_ledger_reconciled_to_venue);
        assert!(!report.historical_archive_authenticated);
        assert!(!report.trading_authorization);
        assert_eq!(report.wallet_refresh, !fail_wallet);
        assert_eq!(report.fee_refresh, !fail_fee);
        assert_eq!(
            report.position_risk_refresh,
            (product == AssetClass::Perpetual).then_some(!fail_risk)
        );
        // Emit only synthetic fixture data for the separate offline reviewer.
        // The real mainnet executable never emits this fixture marker.
        let selected_json = serde_json::to_string(&selected).unwrap();
        let selection_pin = format!("{:x}", Sha256::digest(selected_json.as_bytes()));
        let envelope = serde_json::json!({
            "kind": "binance_mainnet_read_only_context_qualification",
            "network": "mainnet",
            "selection_sha256": selection_pin,
            "receipt": &report,
        });
        println!(
            "CONTEXT_REVIEW_FIXTURE {}",
            serde_json::json!({
                "selection_json": selected_json,
                "receipt": envelope,
                "expected": expected,
            })
        );
        let raw = serde_json::to_string(&report).unwrap();
        assert!(!raw.contains("123456"));
        assert!(!raw.contains("private marker"));
        if expected {
            let sample = report.best_joint_callback.unwrap();
            assert_eq!(sample.wallet_transport, Some("succeeded"));
            assert_eq!(sample.commission_transport, Some("succeeded"));
            assert_eq!(sample.depth_sequence, Some(11));
            assert!(report.valid_top_of_book_seen);
            assert!(sample.buy_cost_available && sample.sell_cost_available);
            if product == AssetClass::Perpetual {
                assert_eq!(sample.long_funding_scenario_available, Some(true));
                assert_eq!(sample.short_funding_scenario_available, Some(true));
            } else {
                assert_eq!(sample.depth_integrity, Some("verified_ranges"));
            }
        }
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&pool)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn strategy_capital_view_uses_exact_fresh_wallet_and_never_claims_local_ledger() {
    for product in [AssetClass::Spot, AssetClass::Perpetual] {
        let selected = selection(product);
        let i = &selected.instrument;
        let gateway = Gateway {
            product,
            fail_wallet: false,
            fail_fee: false,
            fail_risk: false,
        };
        let spot = if product == AssetClass::Spot {
            Some(gateway.spot_wallet_snapshot().await.unwrap())
        } else {
            None
        };
        let usdm = if product == AssetClass::Perpetual {
            Some(gateway.usdm_wallet_snapshot().await.unwrap())
        } else {
            None
        };
        let now = Utc::now();
        let spot = spot.as_ref().and_then(|s| s.observation(i, now));
        let usdm = usdm.as_ref().and_then(|s| s.observation(i, now));
        let event = depth(i, now, 1, true, dec!(100));
        let rules = HashMap::new();
        let market = InstrumentContext::for_event(&event, std::slice::from_ref(i), &rules)
            .unwrap()
            .with_spot_wallet(spot, now)
            .with_usdm_wallet(usdm.as_ref(), now);
        let positions = HashMap::new();
        let balances = HashMap::new();
        let orders = HashMap::new();
        let parents = HashMap::new();
        let margin = HashMap::new();
        let mut ctx = StrategyContext {
            positions: &positions,
            balances: &balances,
            open_orders: &orders,
            open_parent_orders: &parents,
            margin_status: &margin,
            now,
            market: Some(market),
            book: None,
            depth_book: None,
            costs: None,
            capital: None,
            health: None,
        };
        let evidence = capital_view(&selected, &event, &ctx).unwrap();
        let json = serde_json::to_string(&evidence).unwrap();
        assert!(!json.contains("123456"));
        assert!(!json.contains("position_count"));
        assert!(!json.contains("account_id"));
        assert!(!evidence.local_ledger_available);
        assert!(!evidence.local_reservations_available);
        assert!(!evidence.local_allocations_qualified);
        if product == AssetClass::Perpetual {
            let view = ctx.margin_capital(&event).unwrap();
            assert!(view.local_allocation().is_none());
            let original_market = ctx.market;
            ctx.market = original_market.map(|m| {
                m.with_margin_ledger_source(
                    apexes_strategy::MarginLedgerSource::UnifiedLedgerProjection,
                )
            });
            assert!(
                capital_view(&selected, &event, &ctx).is_none(),
                "a tagged empty local ledger must not qualify as venue-only"
            );
            ctx.market = original_market;
        }
        let (requested, received) = if let Some(wallet) = spot {
            (wallet.requested_at(), wallet.received_at())
        } else {
            let wallet = usdm.as_ref().unwrap();
            (wallet.requested_at(), wallet.received_at())
        };
        assert_eq!(evidence.wallet_requested_at, requested);
        assert_eq!(evidence.wallet_received_at, received);
        let mut changed = selected.clone();
        changed.instrument.tick_size = dec!(0.2);
        assert!(capital_view(&changed, &event, &ctx).is_none());
        let wrong = selection(if product == AssetClass::Spot {
            AssetClass::Perpetual
        } else {
            AssetClass::Spot
        });
        assert!(capital_view(&wrong, &event, &ctx).is_none());
        let wrong_event = depth(&wrong.instrument, now, 1, true, dec!(100));
        assert!(capital_view(&selected, &wrong_event, &ctx).is_none());

        // A zero local balance is still a local ledger claim. Never
        // turn an isolated observation into local qualification.
        let supplied = HashMap::from([("USDT".to_owned(), Decimal::ZERO)]);
        ctx.balances = &supplied;
        assert!(capital_view(&selected, &event, &ctx).is_none());
        ctx.balances = &balances;
        ctx.now = received - chrono::TimeDelta::nanoseconds(1);
        assert!(capital_view(&selected, &event, &ctx).is_none());
        ctx.now = requested + chrono::TimeDelta::seconds(30) + chrono::TimeDelta::nanoseconds(1);
        assert!(capital_view(&selected, &event, &ctx).is_none());
        ctx.now = now;
        ctx.market =
            Some(InstrumentContext::for_event(&event, std::slice::from_ref(i), &rules).unwrap());
        assert!(capital_view(&selected, &event, &ctx).is_none());
    }
}
