//! Positive restricted PostgreSQL runtime-role qualification.
use apexes_strategy_registry::promotion::PromotionStore;
use sqlx::PgPool;

#[tokio::test]
#[ignore = "requires a separately provisioned restricted PostgreSQL runtime login"]
async fn restricted_runtime_role_accepts_promotion_store_without_ddl() {
    let Ok(url) = std::env::var("APEXES_PROMOTION_RUNTIME_TEST_POSTGRES_URL") else {
        // The isolated qualification harness reruns this ignored test with a
        // dedicated restricted login; generic workspace test passes do not.
        return;
    };
    let pool = PgPool::connect(&url).await.unwrap();
    let _store = PromotionStore::new_runtime(pool.clone()).await.unwrap();
    assert!(
        sqlx::query("CREATE TABLE apexes_promotion_runtime_ddl_probe(id integer)")
            .execute(&pool)
            .await
            .is_err()
    );
    pool.close().await;
}
