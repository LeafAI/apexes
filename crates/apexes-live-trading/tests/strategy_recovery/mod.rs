//! F04.05: exercise the actual live runner with a real PostgreSQL head
//! and independently persisted receipt. All exchange/market I/O is mocked.
use super::*;
use apexes_live_trading::{
    ExchangeSnapshot, RecoverySelection, StrategyStartup, recover_live_state,
    run_live_trading_with_startup,
};
use apexes_strategy::checkpoint::{
    CheckpointError, StateCursor, StateIdentity, ValidatedState, capture,
};

const OWNER: &str = "strategy-restore-owner";
const OWNER_SHA256: &str = "36683112f9f1a6b031c09636c206edda34a57d3c6ac8534ea7b018c0e33900fb";

struct Probe {
    value: u64,
    observed: Arc<std::sync::Mutex<Vec<u64>>>,
    observed_at: Arc<std::sync::Mutex<Vec<chrono::DateTime<Utc>>>>,
    fail_restore: bool,
    timer_capacity: Option<usize>,
    config_digest: Option<String>,
    source_digest: Option<String>,
}

impl Probe {
    fn new(value: u64) -> Self {
        Self {
            value,
            observed: Default::default(),
            observed_at: Default::default(),
            fail_restore: false,
            timer_capacity: None,
            config_digest: None,
            source_digest: None,
        }
    }
}

impl Strategy for Probe {
    fn timer_capacity(&self) -> Option<usize> {
        self.timer_capacity
    }

    fn on_market_event(&mut self, _: &MarketEvent, ctx: &StrategyContext) -> Vec<OrderIntent> {
        self.value += 1;
        self.observed_at.lock().unwrap().push(ctx.now);
        self.observed.lock().unwrap().push(self.value);
        vec![]
    }

    fn checkpoint_schema_version(&self) -> Option<u32> {
        Some(1)
    }

    fn checkpoint_config_sha256(&self) -> Option<&str> {
        self.config_digest.as_deref()
    }

    fn checkpoint_source_sha256(&self) -> Option<&str> {
        self.source_digest.as_deref()
    }

    fn checkpoint_payload(&self) -> Result<String, CheckpointError> {
        Ok(self.value.to_string())
    }

    fn restore_checkpoint(&mut self, state: &ValidatedState<'_>) -> Result<(), CheckpointError> {
        self.value = state
            .payload()
            .parse()
            .map_err(|_| CheckpointError::Payload)?;
        if self.fail_restore {
            return Err(CheckpointError::Payload);
        }
        Ok(())
    }
}

fn identity() -> StateIdentity {
    StateIdentity {
        strategy: "counter".into(),
        revision: "1".into(),
        config_sha256: "f".repeat(64),
        scope: "live:strategy-restore-owner:BTCUSDT".into(),
        payload_version: 1,
    }
}

fn cursor() -> StateCursor {
    StateCursor {
        ordinal: 10,
        observed_at: Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
    }
}

struct Fixture {
    admin: sqlx::PgPool,
    schema: String,
    url: String,
}

impl Fixture {
    async fn new() -> Self {
        let (admin, database) = super::recovery_test_database().await;
        let schema = format!("strategy_restore_test_{}", uuid::Uuid::new_v4().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let separator = if database.contains('?') { '&' } else { '?' };
        let url = format!("{database}{separator}options[search_path]={schema}");
        Self { admin, schema, url }
    }

    async fn store(&self) -> OrderStore {
        let mut store = OrderStore::new(&self.url).await.unwrap();
        store.bind_spot_inventory(OWNER).await.unwrap();
        store
    }

    async fn seed(&self) -> RecoverySelection {
        let mut store = self.store().await;
        let envelope = capture(&Probe::new(42), identity(), cursor()).unwrap();
        let receipt = store
            .publish_strategy_checkpoint(None, &identity(), cursor(), &envelope)
            .await
            .unwrap();
        RecoverySelection::new(OWNER_SHA256.into(), receipt, HashMap::new()).unwrap()
    }

    async fn manager(
        &self,
        registry: &Registry,
    ) -> (OrderManager, LiveTradingConfig, Arc<apexes_oms::KillSwitch>) {
        self.manager_with_instruments(registry, base_config().instruments)
            .await
    }

    async fn manager_with_instruments(
        &self,
        registry: &Registry,
        instruments: Vec<Instrument>,
    ) -> (OrderManager, LiveTradingConfig, Arc<apexes_oms::KillSwitch>) {
        let health = Arc::new(apexes_oms::KillSwitch::managed());
        let mut config = base_config();
        config.instruments = instruments;
        config.ems_postgres_url = self.url.clone();
        config.kill_switch = Some(health.clone());
        let mut manager = OrderManager::new(self.store().await, registry)
            .await
            .unwrap()
            .with_kill_switch(health.clone())
            .with_spot_scope(&config.instruments);
        health.begin_reconciliation();
        recover_live_state(&mut manager, &[AssetClass::Spot], async {
            Ok(ExchangeSnapshot::default())
        })
        .await
        .unwrap();
        assert!(manager.spot_inventory_fills().await.unwrap().is_empty());
        (manager, config, health)
    }

    async fn cleanup(self) {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP SCHEMA {} CASCADE",
            self.schema
        )))
        .execute(&self.admin)
        .await
        .unwrap();
    }

    async fn claim_count(&self) -> i64 {
        let pool = sqlx::PgPool::connect(&self.url).await.unwrap();
        let count = sqlx::query_scalar("SELECT count(*) FROM strategy_checkpoint_startup_claim")
            .fetch_one(&pool)
            .await
            .unwrap();
        pool.close().await;
        count
    }
}

fn registry() -> Registry {
    registry_with(
        Arc::new(MockExecutionGateway::new()),
        Arc::new(MockMarketDataProvider {
            events: sample_events(),
            keep_open: true,
        }),
    )
}

async fn run_startup(
    config: LiveTradingConfig,
    registry: &Registry,
    startup: StrategyStartup<Probe>,
    manager: OrderManager,
) -> Result<apexes_live_trading::LiveTradingReport, ApexesError> {
    let observed = match &startup {
        StrategyStartup::Legacy(probe) => probe.observed.clone(),
        StrategyStartup::Restore { candidate, .. }
        | StrategyStartup::RestoreWithWarmupReview { candidate, .. }
        | StrategyStartup::RestoreCoherent { candidate, .. }
        | StrategyStartup::RestoreCoherentWithWarmupReview { candidate, .. } => {
            candidate.observed.clone()
        }
    };
    let (stop, receiver) = oneshot::channel();
    // Stop only after the expected fresh callback is actually reached.
    // A fixed delay races restored startup on contended CI runners.
    // Refused startups return independently; the driver is then aborted.
    let driver = tokio::spawn(async move {
        loop {
            if !observed.lock().unwrap().is_empty() {
                let _ = stop.send(());
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    let result = tokio::time::timeout(
        Duration::from_secs(20),
        run_live_trading_with_startup(
            config,
            registry,
            startup,
            manager,
            futures::stream::empty(),
            receiver,
        ),
    )
    .await;
    driver.abort();
    result.expect("startup fixture must finish within its bounded deadline")
}

fn restore_startup(selection: RecoverySelection, candidate: Probe) -> StrategyStartup<Probe> {
    StrategyStartup::Restore {
        active: Probe::new(999),
        candidate,
        selection: Box::new(selection),
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn retained_source_pinned_capture_round_trips_acknowledged_publication() {
    use apexes_live_trading::{PreparedSourcePinnedCapture, StrategyRecoveryError};
    let fixture = Fixture::new().await;
    let mut probe = Probe::new(42);
    assert!(
        PreparedSourcePinnedCapture::prepare(
            &probe,
            identity(),
            cursor(),
            OWNER_SHA256.into(),
            HashMap::new()
        )
        .is_err()
    );
    probe.source_digest = Some("d".repeat(64));
    assert!(
        PreparedSourcePinnedCapture::prepare(
            &probe,
            identity(),
            cursor(),
            OWNER_SHA256.into(),
            HashMap::new()
        )
        .is_err()
    );
    probe.config_digest = Some("a".repeat(64));
    assert!(
        PreparedSourcePinnedCapture::prepare(
            &probe,
            identity(),
            cursor(),
            OWNER_SHA256.into(),
            HashMap::new()
        )
        .is_err()
    );
    probe.config_digest = Some(identity().config_sha256);
    let connected = OrderStore::inspect_connected_database(&fixture.url)
        .await
        .unwrap();
    let prepared = PreparedSourcePinnedCapture::prepare_database_pinned(
        &probe,
        identity(),
        cursor(),
        OWNER_SHA256.into(),
        HashMap::new(),
        "e".repeat(64),
        &connected,
    )
    .unwrap();
    let directory =
        std::env::temp_dir().join(format!("apexes-retained-capture-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&directory).unwrap();
    let path = directory.join("receipt.json");
    let mut wrong = prepared.expected_receipt().clone();
    wrong.envelope_sha256 = "a".repeat(64);
    assert!(matches!(
        prepared.retain_acknowledged(&wrong, &path),
        Err(StrategyRecoveryError::PublicationMismatch)
    ));
    assert!(!path.exists());
    let mut store = fixture.store().await;
    let ack = store
        .publish_strategy_checkpoint(None, &identity(), cursor(), prepared.envelope())
        .await
        .unwrap();
    drop(store);
    // File failure after publication cannot be confused with database rollback.
    assert!(
        prepared
            .retain_acknowledged(&ack, &directory.join("missing").join("receipt.json"))
            .is_err()
    );
    let mut store = fixture.store().await;
    assert_eq!(
        store
            .load_strategy_checkpoint(Some(&ack))
            .await
            .unwrap()
            .unwrap(),
        prepared.envelope()
    );
    drop(store);
    assert_eq!(fixture.claim_count().await, 0);
    prepared.retain_acknowledged(&ack, &path).unwrap();
    let retained = std::fs::read(&path).unwrap();
    assert!(prepared.retain_acknowledged(&ack, &path).is_err());
    assert_eq!(std::fs::read(&path).unwrap(), retained);
    let selection = RecoverySelection::read(&path).unwrap();
    assert_eq!(selection.receipt(), &ack);
    assert_eq!(selection.source_sha256(), Some("d".repeat(64).as_str()));
    selection.verify_launch_policy(&"e".repeat(64)).unwrap();
    assert_eq!(selection.connected_database_identity().unwrap(), connected);
    assert!(selection.verify_launch_policy(&"a".repeat(64)).is_err());
    // Both absent and conflicting independently supplied policy evidence
    // must refuse before claiming the acknowledged checkpoint.
    for evidence in [None, Some("a".repeat(64))] {
        let reg = registry();
        if let Some(digest) = evidence {
            reg.register::<apexes_live_trading::IndependentLaunchPolicy, ()>(
                (),
                apexes_live_trading::IndependentLaunchPolicy::new(digest).unwrap(),
            )
            .unwrap();
        }
        let (manager, config, health) = fixture.manager(&reg).await;
        let mut active = Probe::new(999);
        let mut candidate = Probe::new(0);
        for instance in [&mut active, &mut candidate] {
            instance.config_digest = Some(identity().config_sha256);
            instance.source_digest = Some("d".repeat(64));
        }
        let observed = candidate.observed.clone();
        let result = run_startup(
            config,
            &reg,
            StrategyStartup::Restore {
                active,
                candidate,
                selection: Box::new(selection.clone()),
            },
            manager,
        )
        .await;
        assert!(
            matches!(result, Err(ApexesError::InvalidBacktestConfig { reason }) if reason.contains("live recovery policy"))
        );
        assert!(observed.lock().unwrap().is_empty());
        assert!(health.is_engaged());
        health.startup_ready();
        assert!(health.blocks_submissions());
        assert_eq!(fixture.claim_count().await, 0);
        let mut store = fixture.store().await;
        assert_eq!(
            store
                .load_strategy_checkpoint(Some(&ack))
                .await
                .unwrap()
                .unwrap(),
            prepared.envelope()
        );
    }
    let reg = registry();
    reg.register::<apexes_live_trading::IndependentLaunchPolicy, ()>(
        (),
        apexes_live_trading::IndependentLaunchPolicy::new("e".repeat(64)).unwrap(),
    )
    .unwrap();
    // A separately observed different schema cannot authorize a claim on
    // this actual bound lease, even with matching policy and owner evidence.
    {
        let other = Fixture::new().await;
        let wrong_connected = OrderStore::inspect_connected_database(&other.url)
            .await
            .unwrap();
        assert_ne!(connected, wrong_connected);
        let wrong_selection = RecoverySelection::new_database_pinned(
            OWNER_SHA256.into(),
            ack.clone(),
            HashMap::new(),
            "d".repeat(64),
            "e".repeat(64),
            &wrong_connected,
        )
        .unwrap();
        let (manager, config, health) = fixture.manager(&reg).await;
        let mut active = Probe::new(999);
        let mut candidate = Probe::new(0);
        for instance in [&mut active, &mut candidate] {
            instance.config_digest = Some(identity().config_sha256);
            instance.source_digest = Some("d".repeat(64));
        }
        let observed = candidate.observed.clone();
        let result = run_startup(
            config,
            &reg,
            StrategyStartup::Restore {
                active,
                candidate,
                selection: Box::new(wrong_selection),
            },
            manager,
        )
        .await;
        assert!(
            matches!(result, Err(ApexesError::InvalidBacktestConfig { reason }) if reason.contains("connected database identity"))
        );
        assert!(observed.lock().unwrap().is_empty());
        assert!(health.is_engaged());
        health.startup_ready();
        assert!(health.blocks_submissions());
        assert_eq!(fixture.claim_count().await, 0);
        let mut store = fixture.store().await;
        assert_eq!(
            store
                .load_strategy_checkpoint(Some(&ack))
                .await
                .unwrap()
                .unwrap(),
            prepared.envelope()
        );
        drop(store);
        other.cleanup().await;
    }
    // Even matching policy evidence cannot redirect the EMS database away
    // from the manager's bound checkpoint store. The mismatched URL is
    // deliberately unusable; no attempt to connect to it is necessary.
    {
        let (manager, mut config, health) = fixture.manager(&reg).await;
        config.ems_postgres_url = "intentionally-invalid-database-scope".into();
        let mut active = Probe::new(999);
        let mut candidate = Probe::new(0);
        for instance in [&mut active, &mut candidate] {
            instance.config_digest = Some(identity().config_sha256);
            instance.source_digest = Some("d".repeat(64));
        }
        let observed = candidate.observed.clone();
        let result = run_startup(
            config,
            &reg,
            StrategyStartup::Restore {
                active,
                candidate,
                selection: Box::new(selection.clone()),
            },
            manager,
        )
        .await;
        assert!(
            matches!(result, Err(ApexesError::InvalidBacktestConfig { reason }) if reason.contains("database")),
            "unexpected database refusal"
        );
        assert!(observed.lock().unwrap().is_empty());
        assert!(health.is_engaged());
        health.startup_ready();
        assert!(health.blocks_submissions());
        assert_eq!(fixture.claim_count().await, 0);
        let mut store = fixture.store().await;
        assert_eq!(
            store
                .load_strategy_checkpoint(Some(&ack))
                .await
                .unwrap()
                .unwrap(),
            prepared.envelope()
        );
    }
    let (manager, config, health) = fixture.manager(&reg).await;
    let mut active = Probe::new(999);
    let mut candidate = Probe::new(0);
    for instance in [&mut active, &mut candidate] {
        instance.config_digest = Some(identity().config_sha256);
        instance.source_digest = Some("d".repeat(64));
    }
    let observed = candidate.observed.clone();
    assert!(
        run_startup(
            config,
            &reg,
            StrategyStartup::Restore {
                active,
                candidate,
                selection: Box::new(selection)
            },
            manager
        )
        .await
        .is_ok()
    );
    assert_eq!(observed.lock().unwrap().first(), Some(&43));
    assert!(!health.is_engaged());
    assert_eq!(fixture.claim_count().await, 1);
    let mut store = fixture.store().await;
    assert_eq!(
        store
            .load_strategy_checkpoint(Some(&ack))
            .await
            .unwrap()
            .unwrap(),
        prepared.envelope()
    );
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn restored_startup_checks_pinned_source_before_claim() {
    for wrong_active in [true, false] {
        let fixture = Fixture::new().await;
        let original = fixture.seed().await;
        let selection = RecoverySelection::new_source_pinned(
            OWNER_SHA256.into(),
            original.receipt().clone(),
            HashMap::new(),
            "d".repeat(64),
        )
        .unwrap();
        let reg = registry();
        let (manager, config, health) = fixture.manager(&reg).await;
        let mut active = Probe::new(999);
        let mut candidate = Probe::new(0);
        active.source_digest = Some(if wrong_active {
            "a".repeat(64)
        } else {
            "d".repeat(64)
        });
        candidate.source_digest = if wrong_active {
            Some("d".repeat(64))
        } else {
            None
        };
        let observed = candidate.observed.clone();
        assert!(
            run_startup(
                config,
                &reg,
                StrategyStartup::Restore {
                    active,
                    candidate,
                    selection: Box::new(selection.clone())
                },
                manager
            )
            .await
            .is_err()
        );
        assert!(health.is_engaged());
        assert!(observed.lock().unwrap().is_empty());
        assert_eq!(fixture.claim_count().await, 0);
        let mut store = fixture.store().await;
        assert_eq!(
            store
                .load_strategy_checkpoint(Some(selection.receipt()))
                .await
                .unwrap()
                .unwrap(),
            capture(&Probe::new(42), identity(), cursor()).unwrap()
        );
        drop(store);
        let (manager, config, health) = fixture.manager(&reg).await;
        let mut active = Probe::new(999);
        let mut candidate = Probe::new(0);
        active.source_digest = Some("d".repeat(64));
        candidate.source_digest = Some("d".repeat(64));
        assert!(
            run_startup(
                config,
                &reg,
                StrategyStartup::Restore {
                    active,
                    candidate,
                    selection: Box::new(selection)
                },
                manager
            )
            .await
            .is_ok()
        );
        assert!(!health.is_engaged());
        assert_eq!(fixture.claim_count().await, 1);
        fixture.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn restored_startup_checks_both_declared_fingerprints_before_claim() {
    for wrong_active in [true, false] {
        let fixture = Fixture::new().await;
        let selection = fixture.seed().await;
        let reg = registry();
        let (manager, config, health) = fixture.manager(&reg).await;
        let mut active = Probe::new(999);
        let mut candidate = Probe::new(0);
        let expected = &selection.receipt().identity.config_sha256;
        active.config_digest = Some(if wrong_active {
            "a".repeat(64)
        } else {
            expected.clone()
        });
        candidate.config_digest = Some(if wrong_active {
            expected.clone()
        } else {
            "a".repeat(64)
        });
        let observed = candidate.observed.clone();
        let startup = StrategyStartup::Restore {
            active,
            candidate,
            selection: Box::new(selection.clone()),
        };
        assert!(run_startup(config, &reg, startup, manager).await.is_err());
        assert!(observed.lock().unwrap().is_empty());
        assert!(health.is_engaged());
        assert_eq!(fixture.claim_count().await, 0);
        let mut store = fixture.store().await;
        assert_eq!(
            store
                .load_strategy_checkpoint(Some(selection.receipt()))
                .await
                .unwrap()
                .unwrap(),
            capture(&Probe::new(42), identity(), cursor()).unwrap()
        );
        drop(store);
        // A new explicitly qualified attempt may claim the unchanged head.
        let (manager, config, health) = fixture.manager(&reg).await;
        let mut active = Probe::new(999);
        let mut candidate = Probe::new(0);
        active.config_digest = Some(expected.clone());
        candidate.config_digest = Some(expected.clone());
        let observed = candidate.observed.clone();
        assert!(
            run_startup(
                config,
                &reg,
                StrategyStartup::Restore {
                    active,
                    candidate,
                    selection: Box::new(selection)
                },
                manager
            )
            .await
            .is_ok()
        );
        assert!(!observed.lock().unwrap().is_empty());
        assert!(!health.is_engaged());
        assert_eq!(fixture.claim_count().await, 1);
        fixture.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn restored_startup_refuses_mismatched_oms_scope_before_claim() {
    for case in [
        "symbol",
        "currency",
        "venue",
        "asset",
        "duplicate",
        "empty",
        "unbound-scope",
    ] {
        let fixture = Fixture::new().await;
        let selection = fixture.seed().await;
        let reg = registry();
        let (mut manager, mut config, health) = fixture.manager(&reg).await;
        match case {
            "symbol" => config.instruments[0].symbol = "ETHUSDT".into(),
            "currency" => config.instruments[0].base_currency = Some("ETH".into()),
            "venue" => config.instruments[0].venue = Venue::Okx,
            "asset" => config.instruments[0].asset_class = AssetClass::Perpetual,
            "duplicate" => config.instruments.push(config.instruments[0].clone()),
            "empty" => config.instruments.clear(),
            "unbound-scope" => manager = manager.with_spot_scope(&[]),
            _ => unreachable!(),
        }
        let probe = Probe::new(0);
        let observed = probe.observed.clone();
        let result = run_startup(
            config,
            &reg,
            restore_startup(selection.clone(), probe),
            manager,
        )
        .await;
        assert!(
            matches!(result, Err(ApexesError::InvalidBacktestConfig { reason }) if reason.contains("instrument scope")),
            "unexpected refusal for {case}"
        );
        assert!(observed.lock().unwrap().is_empty());
        assert!(health.is_engaged());
        health.startup_ready();
        assert!(health.blocks_submissions());
        assert_eq!(fixture.claim_count().await, 0);
        let mut store = fixture.store().await;
        assert_eq!(
            store
                .load_strategy_checkpoint(Some(selection.receipt()))
                .await
                .unwrap()
                .unwrap(),
            capture(&Probe::new(42), identity(), cursor()).unwrap()
        );
        drop(store);
        fixture.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn restored_timer_strategy_refused_before_durable_claim() {
    for active_timer in [false, true] {
        let fixture = Fixture::new().await;
        let selection = fixture.seed().await;
        let reg = registry();
        let (manager, config, health) = fixture.manager(&reg).await;
        let mut active = Probe::new(999);
        let mut candidate = Probe::new(0);
        let observed = candidate.observed.clone();
        if active_timer {
            active.timer_capacity = Some(4);
        } else {
            candidate.timer_capacity = Some(4);
        }
        let result = run_startup(
            config,
            &reg,
            StrategyStartup::Restore {
                active,
                candidate,
                selection: Box::new(selection.clone()),
            },
            manager,
        )
        .await;
        assert!(
            matches!(result, Err(ApexesError::InvalidBacktestConfig { reason }) if reason.contains("timer schedule"))
        );
        assert!(observed.lock().unwrap().is_empty());
        assert_eq!(fixture.claim_count().await, 0);
        assert!(health.is_engaged());
        let mut store = fixture.store().await;
        assert_eq!(
            store
                .load_strategy_checkpoint(Some(selection.receipt()))
                .await
                .unwrap()
                .unwrap(),
            capture(&Probe::new(42), identity(), cursor()).unwrap()
        );
        drop(store);
        fixture.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn managed_startup_preflight_refusal_faults_both_gates_without_claim() {
    for separate in [false, true] {
        let fixture = Fixture::new().await;
        let selection = fixture.seed().await;
        let reg = registry();
        let (manager, mut config, health) = fixture.manager(&reg).await;
        let config_health = if separate {
            let gate = Arc::new(apexes_oms::KillSwitch::managed());
            gate.begin_reconciliation();
            config.kill_switch = Some(gate.clone());
            gate
        } else {
            health.clone()
        };
        config.reconcile_interval = Duration::ZERO;
        let probe = Probe::new(0);
        let observed = probe.observed.clone();
        let result = run_startup(
            config,
            &reg,
            restore_startup(selection.clone(), probe),
            manager,
        )
        .await;
        assert!(
            matches!(result, Err(ApexesError::InvalidBacktestConfig { reason }) if reason.contains("reconcile_interval"))
        );
        assert!(observed.lock().unwrap().is_empty());
        for gate in [&health, &config_health] {
            assert!(
                gate.is_engaged(),
                "preflight refusal must latch managed health"
            );
            gate.startup_ready();
            assert!(gate.blocks_submissions());
        }
        assert_eq!(fixture.claim_count().await, 0);
        let mut store = fixture.store().await;
        assert_eq!(
            store
                .load_strategy_checkpoint(Some(selection.receipt()))
                .await
                .unwrap()
                .unwrap(),
            capture(&Probe::new(42), identity(), cursor()).unwrap()
        );
        drop(store);
        fixture.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn legacy_startup_refuses_unavailable_checkpoint_predicates() {
    for statement in [
        "LOCK TABLE strategy_checkpoint_startup_claim IN ROW EXCLUSIVE MODE NOWAIT",
        "LOCK TABLE strategy_checkpoint_boundary IN ROW EXCLUSIVE MODE NOWAIT",
        "LOCK TABLE strategy_checkpoint_head IN ROW EXCLUSIVE MODE NOWAIT",
        "LOCK TABLE strategy_checkpoint_batch IN ROW EXCLUSIVE MODE NOWAIT",
        "LOCK TABLE strategy_checkpoint_batch_members IN ROW EXCLUSIVE MODE NOWAIT",
    ] {
        let fixture = Fixture::new().await;
        let reg = registry();
        let (manager, config, health) = fixture.manager(&reg).await;
        let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
        let mut blocker = pool.begin().await.unwrap();
        sqlx::query(statement).execute(&mut *blocker).await.unwrap();
        let probe = Probe::new(0);
        let observed = probe.observed.clone();
        assert!(
            run_startup(config, &reg, StrategyStartup::Legacy(probe), manager)
                .await
                .is_err(),
            "legacy startup accepted {statement}"
        );
        assert!(observed.lock().unwrap().is_empty());
        assert!(health.is_engaged());
        blocker.rollback().await.unwrap();
        assert_eq!(fixture.claim_count().await, 0);
        let mut store = fixture.store().await;
        assert!(
            store
                .load_strategy_checkpoint(None)
                .await
                .unwrap()
                .is_none()
        );
        drop(store);
        let (manager, config, health) = fixture.manager(&reg).await;
        run_startup(
            config,
            &reg,
            StrategyStartup::Legacy(Probe::new(0)),
            manager,
        )
        .await
        .unwrap();
        assert!(!health.is_engaged());
        pool.close().await;
        fixture.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn runner_restores_independently_selected_state_before_first_fresh_event_only_once() {
    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let dir = std::env::temp_dir().join(format!("apexes-restore-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("receipt.json");
    selection.write_new(&path).unwrap();
    let selection = RecoverySelection::read(&path).unwrap();

    let reg = registry();
    let (manager, config, health) = fixture.manager(&reg).await;
    let candidate = Probe::new(0);
    let observed = candidate.observed.clone();
    let report = run_startup(
        config,
        &reg,
        restore_startup(selection.clone(), candidate),
        manager,
    )
    .await
    .unwrap();
    // Depth at the checkpoint timestamp is skipped; subsequent trade
    // sees the restored counter rather than either fresh strategy.
    assert_eq!(*observed.lock().unwrap(), vec![43]);
    assert!(report.trades.is_empty());
    assert!(!health.is_engaged());
    assert_eq!(fixture.claim_count().await, 1);

    // Even though no order was submitted, further observations may have
    // changed strategy state. Do not allow replaying the old checkpoint.
    let reg = registry();
    let (manager, config, health) = fixture.manager(&reg).await;
    let candidate = Probe::new(0);
    let observed = candidate.observed.clone();
    assert!(
        run_startup(config, &reg, restore_startup(selection, candidate), manager)
            .await
            .is_err()
    );
    assert!(observed.lock().unwrap().is_empty());
    assert!(health.is_engaged());
    // A legacy restart cannot bypass the durable claim even when the
    // checkpoint head has been removed by an inconsistent external write.
    let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
    sqlx::query("DELETE FROM strategy_checkpoint_head")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    let reg = registry();
    let (manager, config, health) = fixture.manager(&reg).await;
    assert!(
        run_startup(
            config,
            &reg,
            StrategyStartup::Legacy(Probe::new(0)),
            manager
        )
        .await
        .is_err()
    );
    assert!(health.is_engaged());
    std::fs::remove_dir_all(dir).unwrap();
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn runner_refuses_missing_stale_or_wrong_owner_receipt_before_callbacks() {
    let fixture = Fixture::new().await;
    let envelope = capture(&Probe::new(42), identity(), cursor()).unwrap();
    let receipt =
        apexes_strategy::checkpoint::verify_checkpoint(&envelope, &identity(), cursor()).unwrap();
    let expected = RecoverySelection::new(OWNER_SHA256.into(), receipt, HashMap::new()).unwrap();
    let reg = registry();
    let (manager, config, health) = fixture.manager(&reg).await;
    let candidate = Probe::new(0);
    let observed = candidate.observed.clone();
    assert!(
        run_startup(
            config,
            &reg,
            restore_startup(expected.clone(), candidate),
            manager
        )
        .await
        .is_err()
    );
    assert!(health.is_engaged());
    assert!(observed.lock().unwrap().is_empty());
    assert_eq!(fixture.claim_count().await, 0);

    let selected = fixture.seed().await;
    let reg = registry();
    let (manager, config, health) = fixture.manager(&reg).await;
    let legacy = Probe::new(0);
    let observed = legacy.observed.clone();
    assert!(
        run_startup(config, &reg, StrategyStartup::Legacy(legacy), manager)
            .await
            .is_err()
    );
    assert!(observed.lock().unwrap().is_empty());
    assert!(health.is_engaged());

    let mut stale = selected.receipt().clone();
    stale.envelope_sha256 = "0".repeat(64);
    let stale = RecoverySelection::new(OWNER_SHA256.into(), stale, HashMap::new()).unwrap();
    let wrong_owner =
        RecoverySelection::new("0".repeat(64), selected.receipt().clone(), HashMap::new()).unwrap();
    for selection in [stale, wrong_owner] {
        let reg = registry();
        let (manager, config, health) = fixture.manager(&reg).await;
        let candidate = Probe::new(0);
        let observed = candidate.observed.clone();
        assert!(
            run_startup(config, &reg, restore_startup(selection, candidate), manager)
                .await
                .is_err()
        );
        assert!(health.is_engaged());
        assert!(observed.lock().unwrap().is_empty());
        assert_eq!(fixture.claim_count().await, 0);
    }
    let reg = registry();
    let (manager, mut config, health) = fixture.manager(&reg).await;
    config.ems_postgres_url = "postgres://unused.invalid/apexes".into();
    assert!(
        run_startup(
            config,
            &reg,
            restore_startup(selected, Probe::new(0)),
            manager
        )
        .await
        .is_err()
    );
    assert!(health.is_engaged());
    assert_eq!(fixture.claim_count().await, 0);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn runner_refuses_zero_fill_execution_history_and_burns_failed_semantic_claim() {
    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let store = fixture.store().await;
    let now = cursor().observed_at;
    store
        .upsert_order(&Order {
            reduce_only: false,
            id: OrderId(uuid::Uuid::new_v4()),
            exchange_order_id: None,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Market,
            quantity: dec!(1),
            price: None,
            stop_price: None,
            leverage: None,
            margin_mode: None,
            filled_quantity: dec!(0),
            status: OrderStatus::Rejected,
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();
    drop(store);
    let reg = registry();
    let (manager, config, health) = fixture.manager(&reg).await;
    let candidate = Probe::new(0);
    let observed = candidate.observed.clone();
    assert!(
        run_startup(config, &reg, restore_startup(selection, candidate), manager)
            .await
            .is_err()
    );
    assert!(health.is_engaged());
    assert!(observed.lock().unwrap().is_empty());
    assert_eq!(fixture.claim_count().await, 0);
    fixture.cleanup().await;

    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let reg = registry();
    let (manager, config, health) = fixture.manager(&reg).await;
    let mut candidate = Probe::new(0);
    candidate.fail_restore = true;
    let observed = candidate.observed.clone();
    assert!(
        run_startup(
            config,
            &reg,
            restore_startup(selection.clone(), candidate),
            manager
        )
        .await
        .is_err()
    );
    assert!(health.is_engaged());
    assert!(observed.lock().unwrap().is_empty());
    assert_eq!(fixture.claim_count().await, 1);
    let reg = registry();
    let (manager, config, health) = fixture.manager(&reg).await;
    assert!(
        run_startup(
            config,
            &reg,
            restore_startup(selection, Probe::new(0)),
            manager
        )
        .await
        .is_err()
    );
    assert!(health.is_engaged());
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn runner_refuses_durable_parent_history_without_orders_or_fills() {
    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
    sqlx::query(
        "INSERT INTO spot_parent_allocations (id, symbol, side, total_quantity, budget,
          spend_asset, receipt_asset, commission_rate, commission_at, reference_price, release_requested)
         VALUES ($1, 'BTCUSDT', 'Buy', 1, 100, 'USDT', 'BTC', 0, NOW(), 100, TRUE)"
    ).bind(uuid::Uuid::new_v4()).execute(&pool).await.unwrap();
    pool.close().await;
    let reg = registry();
    let (manager, config, health) = fixture.manager(&reg).await;
    let candidate = Probe::new(0);
    let observed = candidate.observed.clone();
    assert!(
        run_startup(config, &reg, restore_startup(selection, candidate), manager)
            .await
            .is_err()
    );
    assert!(health.is_engaged());
    assert!(observed.lock().unwrap().is_empty());
    assert_eq!(fixture.claim_count().await, 0);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn reviewed_warmup_receipt_enforces_pre_claim_gates_and_one_time_claim() {
    use apexes_live_trading::{
        IndependentLaunchPolicy, PreparedSourcePinnedCapture, WarmupReviewReceipt,
        warmup_review::encode_instruments,
    };
    use sha2::{Digest, Sha256};

    let fixture = Fixture::new().await;
    let connected = OrderStore::inspect_connected_database(&fixture.url)
        .await
        .unwrap();
    let policy_sha256 = "e".repeat(64);
    let source_sha256 = "d".repeat(64);

    let mut probe = Probe::new(42);
    probe.config_digest = Some(identity().config_sha256);
    probe.source_digest = Some(source_sha256.clone());
    let prepared = PreparedSourcePinnedCapture::prepare_database_pinned(
        &probe,
        identity(),
        cursor(),
        OWNER_SHA256.into(),
        HashMap::new(),
        policy_sha256.clone(),
        &connected,
    )
    .unwrap();

    let mut store = fixture.store().await;
    let ack = store
        .publish_strategy_checkpoint(None, &identity(), cursor(), prepared.envelope())
        .await
        .unwrap();
    drop(store);

    let dir = std::env::temp_dir().join(format!("apexes-warmup-pg-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let selection_path = dir.join("selection.json");
    prepared.retain_acknowledged(&ack, &selection_path).unwrap();
    let selection = RecoverySelection::read(&selection_path).unwrap();
    let selection_sha256 = format!(
        "{:x}",
        Sha256::digest(std::fs::read(&selection_path).unwrap())
    );
    let instruments_sha256 = format!(
        "{:x}",
        Sha256::digest(encode_instruments(&base_config().instruments).unwrap())
    );
    let warmup_review = WarmupReviewReceipt {
        schema_version: 1,
        kind: "offline_source_pinned_warmup_review".into(),
        selection_sha256,
        opening_sha256: "1".repeat(64),
        instruments_sha256,
        observations_sha256: "2".repeat(64),
        source_sha256: source_sha256.clone(),
        checkpoint: ack.clone(),
        instrument_count: base_config().instruments.len(),
        replayed_observations: 1,
        checkpoint_matches: true,
        source_completeness_verified: false,
        source_authenticity_verified: false,
        actual_runtime_continuity_verified: false,
        database_replayed: false,
        startup_authorized: false,
        execution_authorized: false,
    };

    let build_pair = || {
        let mut active = Probe::new(999);
        let mut candidate = Probe::new(0);
        for instance in [&mut active, &mut candidate] {
            instance.config_digest = Some(identity().config_sha256);
            instance.source_digest = Some(source_sha256.clone());
        }
        (active, candidate)
    };

    // 1. Missing or mismatched policy refuses before claim.
    for policy in [None, Some("a".repeat(64))] {
        let reg = registry();
        if let Some(digest) = policy {
            reg.register::<IndependentLaunchPolicy, ()>(
                (),
                IndependentLaunchPolicy::new(digest).unwrap(),
            )
            .unwrap();
        }
        let (manager, config, health) = fixture.manager(&reg).await;
        let (active, candidate) = build_pair();
        let observed = candidate.observed.clone();
        let result = run_startup(
            config,
            &reg,
            StrategyStartup::RestoreWithWarmupReview {
                active,
                candidate,
                selection: Box::new(selection.clone()),
                warmup_review: Box::new(warmup_review.clone()),
            },
            manager,
        )
        .await;
        assert!(result.is_err());
        assert!(observed.lock().unwrap().is_empty());
        assert!(health.is_engaged());
        assert_eq!(fixture.claim_count().await, 0);
    }

    let reg = registry();
    reg.register::<IndependentLaunchPolicy, ()>(
        (),
        IndependentLaunchPolicy::new(policy_sha256).unwrap(),
    )
    .unwrap();

    // 2. Scope and provenance mismatches refuse before claim.
    let mut bad_scope = warmup_review.clone();
    bad_scope.instruments_sha256 = "0".repeat(64);
    let mut bad_prov = warmup_review.clone();
    bad_prov.selection_sha256 = "0".repeat(64);
    let mut bad_auth = warmup_review.clone();
    bad_auth.startup_authorized = true;
    for bad_review in [bad_scope, bad_prov, bad_auth] {
        let (manager, config, health) = fixture.manager(&reg).await;
        let (active, candidate) = build_pair();
        let observed = candidate.observed.clone();
        let result = run_startup(
            config,
            &reg,
            StrategyStartup::RestoreWithWarmupReview {
                active,
                candidate,
                selection: Box::new(selection.clone()),
                warmup_review: Box::new(bad_review),
            },
            manager,
        )
        .await;
        assert!(result.is_err());
        assert!(observed.lock().unwrap().is_empty());
        assert!(health.is_engaged());
        assert_eq!(fixture.claim_count().await, 0);
    }

    // 3. Matching reviewed warmup receipt claims once and restores warmed state.
    {
        let (manager, config, health) = fixture.manager(&reg).await;
        let (active, candidate) = build_pair();
        let observed = candidate.observed.clone();
        run_startup(
            config,
            &reg,
            StrategyStartup::RestoreWithWarmupReview {
                active,
                candidate,
                selection: Box::new(selection.clone()),
                warmup_review: Box::new(warmup_review.clone()),
            },
            manager,
        )
        .await
        .unwrap();
        assert_eq!(observed.lock().unwrap().first(), Some(&43));
        assert!(!health.is_engaged());
        assert_eq!(fixture.claim_count().await, 1);
    }

    // 4. Second startup with the same receipt is refused (one-time claim).
    {
        let (manager, config, health) = fixture.manager(&reg).await;
        let (active, candidate) = build_pair();
        let observed = candidate.observed.clone();
        let result = run_startup(
            config,
            &reg,
            StrategyStartup::RestoreWithWarmupReview {
                active,
                candidate,
                selection: Box::new(selection),
                warmup_review: Box::new(warmup_review),
            },
            manager,
        )
        .await;
        assert!(result.is_err());
        assert!(observed.lock().unwrap().is_empty());
        assert!(health.is_engaged());
        assert_eq!(fixture.claim_count().await, 1);
    }

    std::fs::remove_dir_all(dir).unwrap();
    fixture.cleanup().await;
}

mod coherent;

mod periodic_batch_model;

mod persistent_batch_fixture;

mod commit_transport;
