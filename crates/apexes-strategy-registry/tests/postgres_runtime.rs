use apexes_strategy_registry::promotion::PromotionStore;
use sqlx::PgPool;

#[tokio::test]
#[ignore = "requires isolated PostgreSQL and a provisioned DML-only runtime login"]
async fn promotion_runtime_constructor_accepts_non_owner_login() {
    let url = std::env::var("APEXES_PROMOTION_RUNTIME_TEST_URL").unwrap();
    let pool = PgPool::connect(&url).await.unwrap();
    let (role, schema): (String, String) = sqlx::query_as("SELECT current_user,current_schema()")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(role, "apexes_runtime");
    assert_eq!(schema, "apexes");
    PromotionStore::new_runtime(pool.clone()).await.unwrap();
    pool.close().await;
}
