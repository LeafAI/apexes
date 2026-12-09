use super::*;
use sqlx::PgPool;
use uuid::Uuid;

struct Fixture {
    admin: PgPool,
    pool: PgPool,
    schema: String,
    store: OrderStore,
}

impl Fixture {
    async fn new() -> Self {
        let url = std::env::var("APEXES_STRATEGY_RECOVERY_TEST_POSTGRES_URL")
            .unwrap_or_else(|_| "postgres://apexes:apexes@localhost:5432/apexes".into());
        let admin = PgPool::connect(&url).await.unwrap();
        let schema = format!("promotion_witness_{}", Uuid::new_v4().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let separator = if url.contains('?') { '&' } else { '?' };
        let scoped = format!("{url}{separator}options[search_path]={schema}");
        let mut store = OrderStore::new(&scoped).await.unwrap();
        store
            .bind_spot_inventory("promotion-witness-test")
            .await
            .unwrap();
        let pool = PgPool::connect(&scoped).await.unwrap();
        Self {
            admin,
            pool,
            schema,
            store,
        }
    }

    async fn close(self) {
        drop(self.store);
        self.pool.close().await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP SCHEMA {} CASCADE",
            self.schema
        )))
        .execute(&self.admin)
        .await
        .unwrap();
        self.admin.close().await;
    }

    async fn execute(&self, sql: &'static str) {
        sqlx::query(sql).execute(&self.pool).await.unwrap();
    }

    async fn order(&self, sequence: i64, filled: bool) -> Uuid {
        let id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO orders(id,exchange_order_id,symbol,venue,asset_class,side,order_type,quantity,price,filled_quantity,
             status,created_at,updated_at,submission_state,terminal_delivery_seq)
             VALUES($1,$2,'BTCUSDT','Binance','Spot','Buy','Limit',1,100,$3,$4,NOW(),NOW(),'Accepted',$5)"
        ).bind(id).bind(id.to_string()).bind(if filled {1_i32} else {0_i32})
            .bind(if filled {"Filled"} else {"Cancelled"}).bind(sequence)
            .execute(&self.pool).await.unwrap();
        id
    }

    async fn fill(&self, id: Uuid, sequence: i64) -> Uuid {
        let fill = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO fills(id,order_id,exchange_trade_id,symbol,venue,side,price,quantity,fee,fee_currency,filled_at,delivery_seq)
             VALUES($1,$2,$3,'BTCUSDT','Binance','Buy',100,1,0,'BTC',NOW(),$4)"
        ).bind(fill).bind(id).bind(fill.to_string()).bind(sequence).execute(&self.pool).await.unwrap();
        fill
    }

    async fn ems(&self) {
        self.execute("CREATE TABLE parent_orders (
            id UUID PRIMARY KEY, symbol TEXT NOT NULL, venue TEXT NOT NULL, side TEXT NOT NULL,
            total_quantity NUMERIC NOT NULL, filled_quantity NUMERIC NOT NULL,status TEXT NOT NULL,
            dispatch_pending BOOLEAN NOT NULL DEFAULT FALSE,pending_dispatch_id UUID,pending_dispatch_quantity NUMERIC)"
        ).await;
        self.execute(
            "CREATE TABLE parent_order_children (
            parent_order_id UUID NOT NULL REFERENCES parent_orders(id),
            child_order_id UUID NOT NULL,dispatch_id UUID,sequence_number INT NOT NULL,
            PRIMARY KEY(parent_order_id,child_order_id))",
        )
        .await;
    }

    async fn snapshot(&mut self) -> PromotionJournalSnapshot {
        self.store.promotion_journal_snapshot().await.unwrap()
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn promotion_witness_commits_terminal_identity_and_exact_fill_metadata() {
    let mut f = Fixture::new().await;
    let empty = f.snapshot().await;
    assert!(empty.fills.is_empty() && empty.parent_free);
    assert_eq!((empty.fill_sequence, empty.terminal_sequence), (0, 0));
    assert_eq!(empty.witness, f.snapshot().await.witness);
    let first = f.order(2, true).await;
    let fill = f.fill(first, 4).await;
    let last = f.order(10, false).await;
    let initial = f.snapshot().await;
    assert_eq!((initial.fill_sequence, initial.terminal_sequence), (4, 10));
    assert_eq!(initial.fills.len(), 1);
    assert_eq!(initial.witness, f.snapshot().await.witness);

    // Changing an exchange trade ID does not change the public Fill or
    // either high-water mark; it still invalidates the full-row witness.
    sqlx::query("UPDATE fills SET exchange_trade_id='changed-trade' WHERE id=$1")
        .bind(fill)
        .execute(&f.pool)
        .await
        .unwrap();
    let changed = f.snapshot().await;
    assert_eq!(initial.fills, changed.fills);
    assert_eq!(initial.fill_sequence, changed.fill_sequence);
    assert_eq!(initial.terminal_sequence, changed.terminal_sequence);
    assert_ne!(initial.witness, changed.witness);

    // A terminal-only metadata change is likewise not a fill change.
    sqlx::query("UPDATE orders SET price=101 WHERE id=$1")
        .bind(last)
        .execute(&f.pool)
        .await
        .unwrap();
    let terminal = f.snapshot().await;
    assert_eq!(terminal.fills, changed.fills);
    assert_eq!(terminal.terminal_sequence, changed.terminal_sequence);
    assert_ne!(terminal.witness, changed.witness);

    // An older terminal marker can appear below the current maximum.
    let older = f.order(7, false).await;
    let inserted = f.snapshot().await;
    assert_eq!(inserted.terminal_sequence, terminal.terminal_sequence);
    assert_ne!(inserted.witness, terminal.witness);
    sqlx::query("DELETE FROM orders WHERE id=$1")
        .bind(older)
        .execute(&f.pool)
        .await
        .unwrap();
    assert_eq!(terminal.witness, f.snapshot().await.witness);
    // UTC rendering must not vary with the session's ambient timezone.
    sqlx::query("SET TIME ZONE 'Asia/Seoul'")
        .execute(f.store.inventory_lease.as_mut().unwrap())
        .await
        .unwrap();
    assert_eq!(terminal.witness, f.snapshot().await.witness);
    f.close().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn promotion_witness_refuses_inconsistent_fills_even_with_valid_terminal_maximum() {
    let mut f = Fixture::new().await;
    let order = f.order(10, true).await;
    let fill = f.fill(order, 15).await;
    let clean = f.snapshot().await;
    for (bad, restore) in [
        ("UPDATE fills SET fee=-1", "UPDATE fills SET fee=0"),
        ("UPDATE fills SET price=0", "UPDATE fills SET price=100"),
        ("UPDATE fills SET quantity=0", "UPDATE fills SET quantity=1"),
        (
            "UPDATE fills SET symbol='ETHUSDT'",
            "UPDATE fills SET symbol='BTCUSDT'",
        ),
        (
            "UPDATE fills SET side='Sell'",
            "UPDATE fills SET side='Buy'",
        ),
        (
            "UPDATE fills SET exchange_trade_id=''",
            "UPDATE fills SET exchange_trade_id='restored-trade'",
        ),
        (
            "UPDATE orders SET filled_quantity=0",
            "UPDATE orders SET filled_quantity=1",
        ),
        (
            "UPDATE orders SET status='Rejected'",
            "UPDATE orders SET status='Filled'",
        ),
        (
            "UPDATE orders SET submission_state='Uncertain'",
            "UPDATE orders SET submission_state='Accepted'",
        ),
        (
            "UPDATE orders SET leverage=2",
            "UPDATE orders SET leverage=NULL",
        ),
        (
            "UPDATE fills SET price=7922816251426433759.3543950336",
            "UPDATE fills SET price=100",
        ),
    ] {
        f.execute(bad).await;
        assert!(f.store.promotion_journal_snapshot().await.is_err(), "{bad}");
        f.execute(restore).await;
        assert_eq!(f.snapshot().await.fills.len(), 1, "{restore}");
    }
    sqlx::query("UPDATE fills SET exchange_trade_id=$2 WHERE id=$1")
        .bind(fill)
        .bind(fill.to_string())
        .execute(&f.pool)
        .await
        .unwrap();
    assert_eq!(clean.witness, f.snapshot().await.witness);
    f.close().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn promotion_witness_commits_optional_ems_schema_and_settled_parent_rows() {
    let mut f = Fixture::new().await;
    let no_ems = f.snapshot().await;
    f.ems().await;
    let ems = f.snapshot().await;
    assert_ne!(no_ems.witness, ems.witness);
    assert!(ems.parent_free);
    let parent = Uuid::new_v4();
    sqlx::query("INSERT INTO spot_parent_allocations(id,symbol,side,total_quantity,budget,spend_asset,receipt_asset,
        commission_rate,commission_at,reference_price,release_requested) VALUES($1,'BTCUSDT','Buy',2,201,'USDT','BTC',0.001,NOW(),100,TRUE)")
        .bind(parent).execute(&f.pool).await.unwrap();
    assert!(f.store.promotion_journal_snapshot().await.is_err());
    sqlx::query(
        "INSERT INTO parent_orders(id,symbol,venue,side,total_quantity,filled_quantity,status)
        VALUES($1,'BTCUSDT','Binance','Buy',2,0,'Cancelled')",
    )
    .bind(parent)
    .execute(&f.pool)
    .await
    .unwrap();
    let settled = f.snapshot().await;
    assert!(!settled.parent_free);
    assert!(settled.fills.is_empty());
    assert_ne!(settled.witness, ems.witness);
    f.execute("UPDATE parent_orders SET status='Failed'").await;
    let changed_parent = f.snapshot().await;
    assert_ne!(settled.witness, changed_parent.witness);
    f.execute("UPDATE spot_parent_allocations SET reference_price=99")
        .await;
    let changed_allocation = f.snapshot().await;
    assert_ne!(changed_parent.witness, changed_allocation.witness);
    f.execute("UPDATE parent_orders SET dispatch_pending=TRUE")
        .await;
    assert!(f.store.promotion_journal_snapshot().await.is_err());
    f.execute("UPDATE parent_orders SET dispatch_pending=FALSE")
        .await;
    assert_eq!(changed_allocation.witness, f.snapshot().await.witness);
    f.execute("DROP TABLE parent_order_children").await;
    assert!(f.store.promotion_journal_snapshot().await.is_err());
    f.close().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn promotion_witness_refuses_locked_writer_changed_owner_and_lost_lease() {
    let mut f = Fixture::new().await;
    let stable = f.snapshot().await.witness;
    for table in [
        "orders",
        "fills",
        "spot_parent_allocations",
        "spot_inventory_owner",
    ] {
        let mut tx = f.pool.begin().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE {table} IN ROW EXCLUSIVE MODE"
        )))
        .execute(&mut *tx)
        .await
        .unwrap();
        assert!(
            f.store.promotion_journal_snapshot().await.is_err(),
            "{table}"
        );
        tx.rollback().await.unwrap();
        assert_eq!(stable, f.snapshot().await.witness);
    }
    f.execute("UPDATE spot_inventory_owner SET owner='other'")
        .await;
    assert!(f.store.promotion_journal_snapshot().await.is_err());
    f.execute("UPDATE spot_inventory_owner SET owner='promotion-witness-test'")
        .await;
    assert_eq!(stable, f.snapshot().await.witness);
    sqlx::query("SELECT pg_advisory_unlock_all()")
        .execute(f.store.inventory_lease.as_mut().unwrap())
        .await
        .unwrap();
    assert!(f.store.promotion_journal_snapshot().await.is_err());
    f.close().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn promotion_witness_row_commitment_refuses_truncation_and_separates_domains() {
    let f = Fixture::new().await;
    f.order(1, false).await;
    f.order(2, false).await;
    let mut tx = f.pool.begin().await.unwrap();
    let query = "SELECT pg_catalog.sha256(pg_catalog.convert_to(to_jsonb(t)::text,'UTF8')) FROM orders t ORDER BY id LIMIT $1";
    let mut remaining = 1;
    let mut digest = Sha256::new();
    assert!(
        commit_rows(&mut tx, &mut digest, b"orders\0", query, &mut remaining)
            .await
            .is_err()
    );
    assert_eq!(remaining, 1);
    let mut remaining = 2;
    let mut digest_a = Sha256::new();
    assert_eq!(
        commit_rows(&mut tx, &mut digest_a, b"orders\0", query, &mut remaining)
            .await
            .unwrap(),
        2
    );
    assert_eq!(remaining, 0);
    let mut remaining = 2;
    let mut digest_b = Sha256::new();
    commit_rows(&mut tx, &mut digest_b, b"fills\0", query, &mut remaining)
        .await
        .unwrap();
    assert_ne!(digest_a.finalize(), digest_b.finalize());
    tx.rollback().await.unwrap();
    f.close().await;
}
