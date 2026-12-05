use std::error::Error;

use apexes_ems::postgres::PostgresEms;
use apexes_engine::account_catalog::AccountCatalog;
use apexes_oms::OrderStore;
use apexes_strategy_registry::promotion::PromotionStore;
use sqlx::PgPool;

#[tokio::main]
async fn main() {
    if let Err(error) = migrate().await {
        eprintln!("PostgreSQL migration refused: {error}");
        std::process::exit(1);
    }
}

async fn migrate() -> Result<(), Box<dyn Error>> {
    let url = std::env::var("APEXES_POSTGRES_MIGRATION_URL")?;
    let pool = PgPool::connect(&url).await?;
    let schema: String = sqlx::query_scalar("SELECT current_schema()")
        .fetch_one(&pool)
        .await?;
    let principal_ok: bool = sqlx::query_scalar(
        "SELECT current_schema() <> 'public'
            AND r.rolcanlogin AND session_user=current_user
            AND NOT r.rolsuper AND NOT r.rolcreatedb AND NOT r.rolcreaterole
            AND NOT r.rolreplication AND NOT r.rolbypassrls
            AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members m WHERE m.member=r.oid)
            AND NOT pg_catalog.has_database_privilege(current_user,current_database(),'CREATE')
            AND pg_catalog.has_schema_privilege(current_user,current_schema(),'CREATE')
            AND n.nspowner=r.oid
         FROM pg_catalog.pg_roles r
         JOIN pg_catalog.pg_namespace n ON n.nspname=current_schema()
         WHERE r.rolname=current_user",
    )
    .fetch_one(&pool)
    .await?;
    if !principal_ok {
        return Err("migration login must own a dedicated non-public schema and have no elevated role/database privileges".into());
    }

    let expected = OrderStore::inspect_connected_database(&url).await?;
    OrderStore::migrate_schema(&url).await?;
    ensure_identity(&url, &expected).await?;
    AccountCatalog::migrate_schema(&pool).await?;
    ensure_identity(&url, &expected).await?;
    PostgresEms::migrate_schema(&url).await?;
    ensure_identity(&url, &expected).await?;
    PromotionStore::migrate_schema(&pool).await?;
    ensure_identity(&url, &expected).await?;
    pool.close().await;
    println!(
        "PostgreSQL OMS, account catalog, EMS and promotion migrations verified in schema {schema}"
    );
    Ok(())
}

async fn ensure_identity(
    url: &str,
    expected: &apexes_oms::ConnectedDatabaseIdentity,
) -> Result<(), Box<dyn Error>> {
    let actual = OrderStore::inspect_connected_database(url).await?;
    if &actual != expected {
        return Err("connected PostgreSQL identity changed during migration".into());
    }
    Ok(())
}
