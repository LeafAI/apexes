//! Run the actual offline verifier on a database-exported historical audit.
use apexes_strategy_registry::promotion::{AuditReport, AuditSelection, PromotionStore};
use sqlx::PgPool;
use std::{fs, process::Command};
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn database_audit_cli_requires_independent_selection() {
    let pool = match std::env::var("APEXES_PROMOTION_AUDIT_TEST_POSTGRES_URL") {
        Ok(url) => {
            let pool = PgPool::connect(&url).await.unwrap();
            let isolated:bool=sqlx::query_scalar("SELECT pg_catalog.inet_server_addr() IS NULL AND pg_catalog.current_setting('listen_addresses') = '' AND current_user = 'qualification' AND pg_catalog.current_database() = 'postgres'").fetch_one(&pool).await.unwrap();
            assert!(
                isolated,
                "override requires disposable socket-only qualification cluster"
            );
            pool
        }
        Err(std::env::VarError::NotPresent) => {
            PgPool::connect("postgres://apexes:apexes@localhost:5432/apexes")
                .await
                .unwrap()
        }
        Err(e) => panic!("invalid database override: {e}"),
    };
    let store = PromotionStore::new(pool.clone()).await.unwrap();
    let strategy = format!("audit-cli-{}", Uuid::new_v4());
    // An absent stream is a valid empty historical prefix, not approval.
    let state = store.inspect(&strategy).await.unwrap();
    let (audit, selection) = store.export_audit(&strategy).await.unwrap();
    assert_eq!(selection.sequence, 0);
    let created: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM release_promotion_stream WHERE strategy=$1)",
    )
    .bind(&strategy)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(!created);
    let root = std::env::temp_dir().join(format!("apexes-promotion-cli-{}", Uuid::new_v4()));
    fs::create_dir(&root).unwrap();
    struct Cleanup(std::path::PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Cleanup(root.clone());
    let selected = root.join("selection.json");
    let bundle = root.join("audit.json");
    fs::write(&selected, serde_json::to_vec(&selection).unwrap()).unwrap();
    fs::write(&bundle, audit.encode(&selection).unwrap()).unwrap();
    let run = || {
        Command::new(env!("CARGO_BIN_EXE_verify-promotion-audit"))
            .args([&selected, &bundle])
            .output()
            .unwrap()
    };
    let output = run();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: AuditReport = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report.historical_snapshot, state);
    assert_eq!(report.applied, 0);
    assert_eq!(report.selection, selection);
    let wrong = AuditSelection {
        sha256: "0".repeat(64),
        ..selection
    };
    fs::write(&selected, serde_json::to_vec(&wrong).unwrap()).unwrap();
    let output = run();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    fs::write(&selected, vec![b' '; 4097]).unwrap();
    let output = run();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
}
