use sqlx::{PgPool, Postgres, Transaction};

use super::journal::{Command, Entry};
use super::{
    Approval, Decision, PromotionAction, PromotionError, PromotionSnapshot, VerifiedRelease,
    invalid, label,
};

/// Durable approval and activation journal. The active release is derived
/// only from replay under a PostgreSQL per-strategy row lock.
#[derive(Clone)]
pub struct PromotionStore {
    pool: PgPool,
}

impl PromotionStore {
    pub async fn new(pool: PgPool) -> Result<Self, PromotionError> {
        let mut tx = pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext(current_schema()), 2026120202)")
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS release_promotion_stream (
                strategy TEXT PRIMARY KEY
            )",
        )
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS release_promotion_journal (
                strategy TEXT NOT NULL REFERENCES release_promotion_stream(strategy),
                sequence BIGINT NOT NULL CHECK(sequence > 0),
                operation TEXT NOT NULL,
                entry TEXT NOT NULL,
                PRIMARY KEY(strategy,sequence),
                UNIQUE(strategy,operation)
            )",
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Self { pool })
    }

    async fn lock(
        tx: &mut Transaction<'_, Postgres>,
        strategy: &str,
    ) -> Result<(), PromotionError> {
        if !label(strategy) {
            return Err(invalid("invalid strategy identity"));
        }
        sqlx::query(
            "INSERT INTO release_promotion_stream(strategy) VALUES($1) ON CONFLICT DO NOTHING",
        )
        .bind(strategy)
        .execute(&mut **tx)
        .await?;
        sqlx::query("SELECT strategy FROM release_promotion_stream WHERE strategy=$1 FOR UPDATE")
            .bind(strategy)
            .fetch_one(&mut **tx)
            .await?;
        Ok(())
    }

    async fn replay(
        tx: &mut Transaction<'_, Postgres>,
        strategy: &str,
    ) -> Result<(PromotionSnapshot, i64), PromotionError> {
        let rows: Vec<(i64, String)> = sqlx::query_as(
            "SELECT sequence,entry FROM release_promotion_journal
             WHERE strategy=$1 ORDER BY sequence",
        )
        .bind(strategy)
        .fetch_all(&mut **tx)
        .await?;
        let mut snapshot = PromotionSnapshot::default();
        let mut sequence = 0_i64;
        for (ordinal, encoded) in rows {
            sequence = sequence
                .checked_add(1)
                .ok_or_else(|| invalid("journal overflow"))?;
            let entry: Entry = serde_json::from_str(&encoded)?;
            let binding = match &entry.command {
                Command::Approve { approval } => &approval.release,
                Command::Activate { release, .. } => release,
            };
            if sequence != ordinal
                || binding.strategy != strategy
                || snapshot.apply(&entry.command, entry.at_ms) != entry.decision
            {
                return Err(invalid("promotion journal replay mismatch"));
            }
        }
        Ok((snapshot, sequence))
    }

    async fn apply(
        &self,
        strategy: &str,
        operation: &str,
        command: Command,
    ) -> Result<Decision, PromotionError> {
        if !label(operation) {
            return Err(invalid("invalid operation identity"));
        }
        let mut tx = self.pool.begin().await?;
        Self::lock(&mut tx, strategy).await?;
        let (mut snapshot, sequence) = Self::replay(&mut tx, strategy).await?;
        let prior: Option<String> = sqlx::query_scalar(
            "SELECT entry FROM release_promotion_journal WHERE strategy=$1 AND operation=$2",
        )
        .bind(strategy)
        .bind(operation)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(prior) = prior {
            let entry: Entry = serde_json::from_str(&prior)?;
            if entry.command != command {
                return Err(invalid("operation identity reused with different evidence"));
            }
            tx.commit().await?;
            return Ok(entry.decision);
        }
        let at_ms: i64 = sqlx::query_scalar(
            "SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::BIGINT",
        )
        .fetch_one(&mut *tx)
        .await?;
        let decision = snapshot.apply(&command, at_ms);
        let entry = Entry {
            at_ms,
            command,
            decision,
        };
        let sequence = sequence
            .checked_add(1)
            .ok_or_else(|| invalid("journal overflow"))?;
        sqlx::query(
            "INSERT INTO release_promotion_journal(strategy,sequence,operation,entry)
             VALUES($1,$2,$3,$4)",
        )
        .bind(strategy)
        .bind(sequence)
        .bind(operation)
        .bind(serde_json::to_string(&entry)?)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(decision)
    }

    /// Trusted operator ingress must authenticate the approver. Evidence
    /// must be freshly verified before both approval and activation.
    pub async fn approve(
        &self,
        operation: &str,
        release: &VerifiedRelease,
        approval: Approval,
    ) -> Result<Decision, PromotionError> {
        if &approval.release != release.binding() {
            return Err(invalid("approval does not bind verified release"));
        }
        self.apply(
            &release.binding().strategy,
            operation,
            Command::Approve { approval },
        )
        .await
    }

    pub async fn activate(
        &self,
        operation: &str,
        approval_id: &str,
        actor: &str,
        action: PromotionAction,
        expected_generation: u64,
        release: &VerifiedRelease,
    ) -> Result<Decision, PromotionError> {
        self.apply(
            &release.binding().strategy,
            operation,
            Command::Activate {
                approval_id: approval_id.into(),
                actor: actor.into(),
                action,
                expected_generation,
                release: release.binding().clone(),
            },
        )
        .await
    }

    /// A historical successful activation is not current authorization.
    /// Deployment consumers must inspect the latest verified generation.
    pub async fn inspect(&self, strategy: &str) -> Result<PromotionSnapshot, PromotionError> {
        let mut tx = self.pool.begin().await?;
        Self::lock(&mut tx, strategy).await?;
        let (snapshot, _) = Self::replay(&mut tx, strategy).await?;
        tx.commit().await?;
        Ok(snapshot)
    }
}
