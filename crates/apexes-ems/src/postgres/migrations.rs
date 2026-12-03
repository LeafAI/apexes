//! Immutable, checksum-pinned PostgreSQL schema migrations for EMS.
use sha2::{Digest, Sha256};
use sqlx::{Postgres, Transaction};

use super::schema::{
    EMS_SCHEMA_MIGRATION_1_NAME, EMS_SCHEMA_MIGRATION_1_STATEMENTS, EMS_SCHEMA_MIGRATIONS_TABLE_DDL,
};
use crate::error::EmsError;

fn migration_1_checksum() -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(1_i32.to_be_bytes());
    digest.update(EMS_SCHEMA_MIGRATION_1_NAME.as_bytes());
    for statement in EMS_SCHEMA_MIGRATION_1_STATEMENTS {
        digest.update((statement.len() as u64).to_be_bytes());
        digest.update(statement.as_bytes());
    }
    digest.finalize().into()
}

async fn verify_schema(transaction: &mut Transaction<'_, Postgres>) -> Result<(), EmsError> {
    let valid: bool = sqlx::query_scalar(
        "SELECT
            (SELECT count(*) FROM information_schema.columns
             WHERE table_schema=current_schema() AND (
               (table_name='parent_orders' AND column_name IN
                 ('id','dispatch_pending','intent_scope','intent_ordinal','pending_dispatch_id')) OR
               (table_name='parent_order_children' AND column_name IN
                 ('parent_order_id','child_order_id','dispatch_id'))
             )) = 8
            AND (SELECT count(*) FROM pg_indexes
                 WHERE schemaname=current_schema()
                   AND indexname IN ('idx_parent_scoped_intent','idx_parent_children_dispatch')) = 2
            AND EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE contype='f'
                  AND conrelid='parent_order_children'::regclass
                  AND confrelid='parent_orders'::regclass
            )",
    )
    .fetch_one(&mut **transaction)
    .await?;
    if !valid {
        return Err(EmsError::QueryFailed {
            reason: "EMS schema does not match the applied migration ledger".into(),
        });
    }
    Ok(())
}

/// Apply the baseline migration or verify its immutable checksum. The caller
/// owns the schema-scoped advisory transaction lock and commits this
/// transaction only after the ledger entry and all DDL succeed.
pub(super) async fn apply(transaction: &mut Transaction<'_, Postgres>) -> Result<(), EmsError> {
    sqlx::query(EMS_SCHEMA_MIGRATIONS_TABLE_DDL)
        .execute(&mut **transaction)
        .await?;
    let rows: Vec<(i32, String, Vec<u8>)> = sqlx::query_as(
        "SELECT version, name, checksum FROM ems_schema_migrations ORDER BY version",
    )
    .fetch_all(&mut **transaction)
    .await?;
    if rows.iter().any(|(version, _, _)| *version != 1) || rows.len() > 1 {
        return Err(EmsError::QueryFailed {
            reason: "unknown or non-contiguous EMS schema migration version".into(),
        });
    }

    let expected = migration_1_checksum();
    if let Some((_, name, checksum)) = rows.first() {
        if name != EMS_SCHEMA_MIGRATION_1_NAME || checksum.as_slice() != expected {
            return Err(EmsError::QueryFailed {
                reason: "EMS schema migration checksum mismatch; refusing startup".into(),
            });
        }
        verify_schema(transaction).await?;
        return Ok(());
    }

    for statement in EMS_SCHEMA_MIGRATION_1_STATEMENTS {
        sqlx::query(*statement).execute(&mut **transaction).await?;
    }
    sqlx::query("INSERT INTO ems_schema_migrations(version, name, checksum) VALUES(1, $1, $2)")
        .bind(EMS_SCHEMA_MIGRATION_1_NAME)
        .bind(expected.as_slice())
        .execute(&mut **transaction)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::{PgPool, postgres::PgPoolOptions};
    use uuid::Uuid;

    async fn isolated_pool() -> (PgPool, PgPool, String) {
        let url = "postgres://apexes:apexes@localhost:5432/apexes";
        let admin = PgPool::connect(url).await.unwrap();
        let schema = format!("ems_migration_{}", Uuid::new_v4().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let scoped = format!(
            "postgres://apexes:apexes@localhost:5432/apexes?options=-csearch_path%3D{schema}"
        );
        let pool = PgPoolOptions::new()
            .max_connections(3)
            .connect(&scoped)
            .await
            .unwrap();
        (admin, pool, schema)
    }

    #[test]
    fn baseline_migration_checksum_is_a_pinned_contract() {
        let actual: String = migration_1_checksum()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(
            actual,
            "b8b3fa718d55e2273083eebb467ff43f7255c4b6da7076c9c43716e1bf2bc10a"
        );
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn baseline_migration_is_idempotent_and_checksum_pinned() {
        let (admin, pool, schema) = isolated_pool().await;
        let mut tx = pool.begin().await.unwrap();
        apply(&mut tx).await.unwrap();
        tx.commit().await.unwrap();

        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM ems_schema_migrations")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 1);
        let columns: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM information_schema.columns
             WHERE table_schema=current_schema()
               AND ((table_name='parent_orders' AND column_name='intent_scope')
                 OR (table_name='parent_order_children' AND column_name='dispatch_id'))",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(columns, 2);

        let mut tx = pool.begin().await.unwrap();
        apply(&mut tx).await.unwrap();
        tx.commit().await.unwrap();
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM ems_schema_migrations")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 1);

        sqlx::query("UPDATE ems_schema_migrations SET checksum=$1 WHERE version=1")
            .bind(vec![0_u8; 32])
            .execute(&pool)
            .await
            .unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert!(apply(&mut tx).await.is_err());
        tx.rollback().await.unwrap();

        sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&admin)
            .await
            .unwrap();
        pool.close().await;
        admin.close().await;
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn legacy_unversioned_schema_is_baselined_idempotently() {
        let (admin, pool, schema) = isolated_pool().await;
        for statement in EMS_SCHEMA_MIGRATION_1_STATEMENTS {
            sqlx::query(*statement).execute(&pool).await.unwrap();
        }
        let mut tx = pool.begin().await.unwrap();
        apply(&mut tx).await.unwrap();
        tx.commit().await.unwrap();
        let row: (i32, String, Vec<u8>) = sqlx::query_as(
            "SELECT version,name,checksum FROM ems_schema_migrations WHERE version=1",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(row.0, 1);
        assert_eq!(row.1, EMS_SCHEMA_MIGRATION_1_NAME);
        assert_eq!(row.2.as_slice(), migration_1_checksum());

        sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&admin)
            .await
            .unwrap();
        pool.close().await;
        admin.close().await;
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn baseline_migration_refuses_external_schema_drift() {
        let (admin, pool, schema) = isolated_pool().await;
        let mut tx = pool.begin().await.unwrap();
        apply(&mut tx).await.unwrap();
        tx.commit().await.unwrap();
        sqlx::query("ALTER TABLE parent_order_children DROP COLUMN dispatch_id")
            .execute(&pool)
            .await
            .unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert!(apply(&mut tx).await.is_err());
        tx.rollback().await.unwrap();

        sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&admin)
            .await
            .unwrap();
        pool.close().await;
        admin.close().await;
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn baseline_migration_refuses_unknown_future_versions() {
        let (admin, pool, schema) = isolated_pool().await;
        sqlx::query(EMS_SCHEMA_MIGRATIONS_TABLE_DDL)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO ems_schema_migrations(version,name,checksum) VALUES(2,'future',decode(repeat('00',32),'hex'))",
        )
        .execute(&pool)
        .await
        .unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert!(apply(&mut tx).await.is_err());
        tx.rollback().await.unwrap();

        sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&admin)
            .await
            .unwrap();
        pool.close().await;
        admin.close().await;
    }
}
