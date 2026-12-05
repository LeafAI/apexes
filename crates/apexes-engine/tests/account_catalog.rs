use apexes_core::binance_network::BinanceNetwork;
use apexes_engine::LiveRiskLimits;
use apexes_engine::account_catalog::{
    AccountCatalog, AccountConfig, AccountIdentity, CatalogError, CatalogHistoryEvidence,
    CatalogRuntimeSelection, CatalogSelection, ConfigReceipt,
};
use rust_decimal_macros::dec;
use sqlx::PgPool;
use uuid::Uuid;

const POSTGRES_URL: &str = "postgres://apexes:apexes@localhost:5432/apexes";

fn identity(network: BinanceNetwork) -> AccountIdentity {
    let account_id = Uuid::new_v4();
    AccountIdentity {
        account_id,
        network,
        credentials_ref: account_id.simple().to_string(),
    }
}

fn config(notional: rust_decimal::Decimal) -> AccountConfig {
    AccountConfig {
        symbols: vec!["BTCUSDT".into(), "ETHUSDT".into()],
        risk_limits: LiveRiskLimits {
            max_order_notional: notional,
            max_order_quantity: dec!(1),
            max_position_per_symbol: dec!(2),
            max_daily_trade_count: 10,
            min_account_equity: None,
            max_daily_volume: None,
        },
        stale_data_timeout_secs: Some(60),
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn catalog_reopens_and_preserves_exact_revision_selection() {
    let url = std::env::var("APEXES_CATALOG_HISTORY_TEST_POSTGRES_URL")
        .unwrap_or_else(|_| POSTGRES_URL.into());
    let pool = PgPool::connect(&url).await.unwrap();
    if std::env::var_os("APEXES_CATALOG_HISTORY_TEST_POSTGRES_URL").is_some() {
        let isolated:bool=sqlx::query_scalar("SELECT pg_catalog.inet_server_addr() IS NULL AND pg_catalog.current_setting('listen_addresses') = '' AND current_user = 'qualification' AND pg_catalog.current_database() = 'postgres'").fetch_one(&pool).await.unwrap();
        assert!(
            isolated,
            "override requires disposable socket-only qualification cluster"
        );
    }
    let (a, b) = tokio::join!(
        AccountCatalog::new(pool.clone()),
        AccountCatalog::new(pool.clone())
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    let identity = identity(BinanceNetwork::Testnet);
    let id = identity.account_id;
    a.register(&identity).await.unwrap();
    b.register(&identity).await.unwrap();
    let mut conflict = identity.clone();
    conflict.credentials_ref = "other-alias".into();
    assert!(matches!(
        a.register(&conflict).await,
        Err(CatalogError::Conflict)
    ));
    conflict = identity.clone();
    conflict.account_id = Uuid::new_v4();
    assert!(matches!(
        a.register(&conflict).await,
        Err(CatalogError::Conflict)
    ));
    conflict.network = BinanceNetwork::Mainnet;
    a.register(&conflict).await.unwrap();
    assert!(a.head(id).await.unwrap().is_none());
    assert!(
        a.verify_history(&identity, &[])
            .await
            .unwrap()
            .revisions
            .is_empty()
    );
    let original = config(dec!(100));
    let receipt = a.publish(id, None, &original).await.unwrap();
    assert_eq!(receipt.revision, 1);
    let alpha = config(dec!(90));
    let beta = config(dec!(80));
    let (x, y) = tokio::join!(
        a.publish(id, Some(&receipt), &alpha),
        b.publish(id, Some(&receipt), &beta)
    );
    let (new, selected) = match (x, y) {
        (Ok(r), Err(CatalogError::Conflict)) => (r, alpha),
        (Err(CatalogError::Conflict), Ok(r)) => (r, beta),
        outcomes => panic!("unexpected publication outcomes: {outcomes:?}"),
    };
    assert_eq!(new.revision, 2);
    drop(a);
    drop(b);
    let reopened = AccountCatalog::new(pool.clone()).await.unwrap();
    let head = reopened.head(id).await.unwrap().unwrap();
    assert_eq!(head.receipt, new);
    assert_eq!(head.config, selected);
    let historic = reopened.load(&receipt).await.unwrap();
    assert_eq!(historic.config, original);
    assert_eq!(historic.identity, identity);
    let expected = [receipt.clone(), new.clone()];
    let history = reopened.verify_history(&identity, &expected).await.unwrap();
    assert_eq!(history.revisions, vec![historic.clone(), head.clone()]);
    let selection = CatalogSelection {
        identity: identity.clone(),
        receipts: expected.to_vec(),
    };
    let bundle = reopened.export_history(&selection).await.unwrap();
    let runtime = reopened
        .export_runtime_selection(&selection, &receipt)
        .await
        .unwrap();
    let selected_runtime = runtime.resolve().unwrap();
    assert_eq!(selected_runtime.receipt, receipt);
    assert_eq!(selected_runtime.config, original);
    let runtime_wire = serde_json::to_vec(&runtime).unwrap();
    let runtime_round_trip: CatalogRuntimeSelection =
        serde_json::from_slice(&runtime_wire).unwrap();
    assert_eq!(runtime_round_trip.resolve().unwrap(), historic);
    assert!(matches!(
        reopened
            .export_runtime_selection(
                &selection,
                &ConfigReceipt {
                    account_id: Uuid::new_v4(),
                    revision: 1,
                    sha256: "0".repeat(64),
                }
            )
            .await,
        Err(CatalogError::Conflict)
    ));
    let wire = bundle.encode(&selection).unwrap();
    assert_eq!(
        CatalogHistoryEvidence::decode(wire.as_slice(), &selection)
            .unwrap()
            .verify(&selection)
            .unwrap(),
        history
    );
    let original_wire: serde_json::Value = serde_json::from_slice(&wire).unwrap();
    for mode in 0..5 {
        let mut tampered = original_wire.clone();
        match mode {
            0 => {
                tampered["rows"].as_array_mut().unwrap().pop();
            }
            1 => tampered["rows"].as_array_mut().unwrap().swap(0, 1),
            2 => {
                let payload = tampered["rows"][0][1].as_str().unwrap();
                tampered["rows"][0][1] = serde_json::json!(format!("{payload} "));
            }
            3 => tampered["identity"]["credentials_ref"] = serde_json::json!("wrong-alias"),
            _ => tampered["schema_version"] = serde_json::json!(2),
        }
        assert!(
            CatalogHistoryEvidence::decode(
                serde_json::to_vec(&tampered).unwrap().as_slice(),
                &selection
            )
            .is_err()
        );
    }
    let mut wrong_selection = selection.clone();
    wrong_selection.receipts[0].sha256 = "0".repeat(64);
    assert!(bundle.encode(&wrong_selection).is_err());

    assert!(
        reopened
            .verify_history(&identity, &expected[..1])
            .await
            .is_err()
    );
    assert!(
        reopened
            .verify_history(&identity, &[new.clone(), receipt.clone()])
            .await
            .is_err()
    );
    let mut wrong = identity.clone();
    wrong.network = BinanceNetwork::Mainnet;
    assert!(reopened.verify_history(&wrong, &expected).await.is_err());

    assert!(matches!(
        reopened.publish(id, Some(&receipt), &original).await,
        Err(CatalogError::Conflict)
    ));
    let mut incorrect = new.clone();
    incorrect.sha256 = "0".repeat(64);
    assert!(matches!(
        reopened.load(&incorrect).await,
        Err(CatalogError::Conflict)
    ));
    sqlx::query("UPDATE apexes_catalog_configs SET payload=$3 WHERE account_id=$1 AND revision=$2")
        .bind(id)
        .bind(new.revision)
        .bind(serde_json::to_string(&original).unwrap())
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        reopened.load(&new).await,
        Err(CatalogError::Invalid)
    ));
    assert!(reopened.head(id).await.is_err());
    assert!(reopened.verify_history(&identity, &expected).await.is_err());
    assert_eq!(bundle.verify(&selection).unwrap(), history);
    assert_eq!(reopened.load(&receipt).await.unwrap(), historic);
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn catalog_refuses_invalid_config_and_secret_like_reference() {
    let pool = PgPool::connect(POSTGRES_URL).await.unwrap();
    let catalog = AccountCatalog::new(pool).await.unwrap();
    let mut account = identity(BinanceNetwork::Testnet);
    let valid = account.clone();
    account.credentials_ref = "postgres://user:password@host/database".into();
    assert!(matches!(
        catalog.register(&account).await,
        Err(CatalogError::Invalid)
    ));
    catalog.register(&valid).await.unwrap();
    let mut bad = config(dec!(100));
    bad.symbols.push("ETHUSDT".into());
    assert!(matches!(
        catalog.publish(valid.account_id, None, &bad).await,
        Err(CatalogError::Invalid)
    ));
    let bad = config(dec!(0));
    assert!(matches!(
        catalog.publish(valid.account_id, None, &bad).await,
        Err(CatalogError::Invalid)
    ));
    assert!(catalog.head(valid.account_id).await.unwrap().is_none());
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn catalog_refuses_unknown_migration_and_changed_checksum() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(POSTGRES_URL)
        .await
        .unwrap();
    // The identifier consists solely of a fixed prefix and UUID hex digits.
    let schema = format!("catalog_test_{}", Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("SET search_path TO {schema}")))
        .execute(&pool)
        .await
        .unwrap();
    AccountCatalog::new(pool.clone()).await.unwrap();
    sqlx::query("UPDATE apexes_catalog_migration SET version=2")
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        AccountCatalog::new(pool.clone()).await,
        Err(CatalogError::Migration)
    ));
    sqlx::query("UPDATE apexes_catalog_migration SET version=1,sha256=repeat('0',64)")
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        AccountCatalog::new(pool.clone()).await,
        Err(CatalogError::Migration)
    ));
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&pool)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn catalog_runtime_constructor_refuses_migration_superuser() {
    let url = std::env::var("APEXES_CATALOG_HISTORY_TEST_POSTGRES_URL")
        .unwrap_or_else(|_| POSTGRES_URL.into());
    let _oms = apexes_oms::OrderStore::new(&url).await.unwrap();
    let pool = PgPool::connect(&url).await.unwrap();
    AccountCatalog::new(pool.clone()).await.unwrap();
    let before: (i64, String) =
        sqlx::query_as("SELECT version,sha256 FROM apexes_catalog_migration WHERE singleton")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(AccountCatalog::new_runtime(pool.clone()).await.is_err());
    let after: (i64, String) =
        sqlx::query_as("SELECT version,sha256 FROM apexes_catalog_migration WHERE singleton")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(before, after);
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires a separately provisioned restricted PostgreSQL runtime login"]
async fn restricted_runtime_role_accepts_catalog_reads_and_writes_without_ddl() {
    let Ok(url) = std::env::var("APEXES_CATALOG_RUNTIME_TEST_POSTGRES_URL") else {
        // The isolated qualification harness reruns this ignored test with a
        // dedicated restricted login; generic workspace test passes do not.
        return;
    };
    let pool = PgPool::connect(&url).await.unwrap();
    let catalog = AccountCatalog::new_runtime(pool.clone()).await.unwrap();
    let identity = identity(BinanceNetwork::Mainnet);
    catalog.register(&identity).await.unwrap();
    let config = config(dec!(75));
    let receipt = catalog
        .publish(identity.account_id, None, &config)
        .await
        .unwrap();
    assert_eq!(catalog.load(&receipt).await.unwrap().config, config);
    assert!(
        sqlx::query("CREATE TABLE apexes_catalog_runtime_ddl_probe(id integer)")
            .execute(&pool)
            .await
            .is_err()
    );
    pool.close().await;
}
