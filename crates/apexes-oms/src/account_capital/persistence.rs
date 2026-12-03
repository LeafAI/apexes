use apexes_risk::portfolio::PortfolioLimits;
use sqlx::PgPool;
use uuid::Uuid;

use crate::OmsError;

use super::evidence::{CapitalJournalEvidence, JournalSelection, MAX_JOURNAL_BYTES};
use super::report::ReportBuilder;
use super::{
    AccountCapitalState, Amounts, CapitalCommand, CapitalOutcome, MAX_REPORT_OPERATIONS,
    PostTradeReport, StrategyAllocations,
};

/// All cooperating clients for an account must use the same database,
/// schema and stable non-secret account identity. PostgreSQL serializes
/// admission, execution, cancellation and terminal transitions on one row.
#[derive(Clone)]
pub struct AccountCapitalStore {
    pool: PgPool,
}

pub(super) fn invalid(reason: impl Into<String>) -> OmsError {
    OmsError::InvalidRow {
        reason: reason.into(),
    }
}

fn encode<T: serde::Serialize>(value: &T) -> Result<String, OmsError> {
    serde_json::to_string(value).map_err(|e| invalid(e.to_string()))
}

fn decode<T: serde::de::DeserializeOwned>(value: &str) -> Result<T, OmsError> {
    serde_json::from_str(value).map_err(|e| invalid(e.to_string()))
}

pub(super) fn account_id(account: &str) -> Result<(), OmsError> {
    if account.is_empty() || account.len() > 256 || account.chars().any(char::is_control) {
        return Err(invalid("invalid account identity"));
    }
    Ok(())
}

impl AccountCapitalStore {
    pub async fn new(pool: PgPool) -> Result<Self, OmsError> {
        let mut tx = pool.begin().await?;
        // Serialize schema initialization across cooperating processes.
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext(current_schema()), 2026120201)")
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS account_capital_state (
                account_id TEXT PRIMARY KEY,
                genesis TEXT NOT NULL,
                state TEXT NOT NULL,
                sequence BIGINT NOT NULL DEFAULT 0 CHECK(sequence >= 0)
            )",
        )
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS account_capital_journal (
                account_id TEXT NOT NULL REFERENCES account_capital_state(account_id),
                sequence BIGINT NOT NULL CHECK(sequence > 0),
                operation UUID NOT NULL,
                command TEXT NOT NULL,
                outcome TEXT NOT NULL,
                PRIMARY KEY(account_id, sequence),
                UNIQUE(account_id, operation)
            )",
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Self { pool })
    }

    /// Bootstrap once from independently reconciled account-wide balances.
    /// Reopening with different initial funding is refused, never reset.
    pub async fn initialize(&self, account: &str, balances: Amounts) -> Result<(), OmsError> {
        let initial = AccountCapitalState::new(balances).map_err(invalid)?;
        self.initialize_state(account, initial).await
    }

    /// Bind immutable account-wide risk limits at genesis. Existing accounts
    /// cannot silently opt out or replace their policy.
    pub async fn initialize_with_limits(
        &self,
        account: &str,
        balances: Amounts,
        limits: PortfolioLimits,
    ) -> Result<(), OmsError> {
        let initial = AccountCapitalState::new_with_limits(balances, limits).map_err(invalid)?;
        self.initialize_state(account, initial).await
    }

    /// Initialize a risk-bound account with immutable strategy ownership.
    pub async fn initialize_orchestrated(
        &self,
        account: &str,
        balances: Amounts,
        limits: PortfolioLimits,
        allocations: StrategyAllocations,
        marks: Amounts,
    ) -> Result<(), OmsError> {
        let initial = AccountCapitalState::new_orchestrated(balances, limits, allocations, marks)
            .map_err(invalid)?;
        self.initialize_state(account, initial).await
    }

    async fn initialize_state(
        &self,
        account: &str,
        initial: AccountCapitalState,
    ) -> Result<(), OmsError> {
        account_id(account)?;
        let genesis = encode(&initial)?;
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO account_capital_state(account_id,genesis,state)
             VALUES($1,$2,$2) ON CONFLICT(account_id) DO NOTHING",
        )
        .bind(account)
        .bind(&genesis)
        .execute(&mut *tx)
        .await?;
        let existing: String = sqlx::query_scalar(
            "SELECT genesis FROM account_capital_state WHERE account_id=$1 FOR UPDATE",
        )
        .bind(account)
        .fetch_one(&mut *tx)
        .await?;
        if decode::<AccountCapitalState>(&existing)? != initial {
            return Err(invalid(
                "account already initialized with different funding",
            ));
        }
        tx.commit().await?;
        Ok(())
    }

    /// Stable operation IDs permit retries after uncertain database commits.
    /// The exact prior outcome is returned without repeating its effects.
    /// Reusing an operation ID for different evidence is refused.
    pub async fn apply(
        &self,
        account: &str,
        operation: Uuid,
        command: &CapitalCommand,
    ) -> Result<CapitalOutcome, OmsError> {
        account_id(account)?;
        if operation.is_nil() {
            return Err(invalid("operation identity must be nonnil"));
        }
        let mut tx = self.pool.begin().await?;
        let (encoded, sequence): (String, i64) = sqlx::query_as(
            "SELECT state,sequence FROM account_capital_state
             WHERE account_id=$1 FOR UPDATE",
        )
        .bind(account)
        .fetch_one(&mut *tx)
        .await?;
        let prior: Option<(String, String)> = sqlx::query_as(
            "SELECT command,outcome FROM account_capital_journal
             WHERE account_id=$1 AND operation=$2",
        )
        .bind(account)
        .bind(operation)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some((prior_command, outcome)) = prior {
            if decode::<CapitalCommand>(&prior_command)? != *command {
                return Err(invalid("operation identity reused with different command"));
            }
            let outcome = decode(&outcome)?;
            tx.commit().await?;
            return Ok(outcome);
        }
        let mut state: AccountCapitalState = decode(&encoded)?;
        let outcome = state.apply(command);
        let sequence = sequence
            .checked_add(1)
            .ok_or_else(|| invalid("capital journal sequence overflow"))?;
        sqlx::query(
            "INSERT INTO account_capital_journal(account_id,sequence,operation,command,outcome)
             VALUES($1,$2,$3,$4,$5)",
        )
        .bind(account)
        .bind(sequence)
        .bind(operation)
        .bind(encode(command)?)
        .bind(encode(&outcome)?)
        .execute(&mut *tx)
        .await?;
        sqlx::query("UPDATE account_capital_state SET state=$2,sequence=$3 WHERE account_id=$1")
            .bind(account)
            .bind(encode(&state)?)
            .bind(sequence)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(outcome)
    }

    /// Replay from genesis under the same account row lock and compare
    /// every outcome and the final state. No repair or inferred funding.
    pub async fn verify(&self, account: &str) -> Result<AccountCapitalState, OmsError> {
        self.replay(account, false).await.map(|(state, _, _)| state)
    }

    /// A complete, bounded genesis-to-head report over one account's
    /// cooperating journal writers. No exchange query or state mutation.
    pub async fn post_trade_report(&self, account: &str) -> Result<PostTradeReport, OmsError> {
        self.replay(account, true)
            .await?
            .1
            .ok_or_else(|| invalid("missing report"))
    }

    /// Export a verified bounded journal prefix from one locked snapshot.
    /// The selection must be retained independently of the transported bytes.
    pub async fn export_post_trade_evidence(
        &self,
        account: &str,
    ) -> Result<(CapitalJournalEvidence, JournalSelection), OmsError> {
        let (_, report, evidence) = self.replay(account, true).await?;
        let report = report.ok_or_else(|| invalid("missing report"))?;
        Ok((
            evidence.ok_or_else(|| invalid("missing journal evidence"))?,
            JournalSelection {
                account: report.account,
                sequence: report.sequence,
                journal_sha256: report.journal_sha256,
            },
        ))
    }

    async fn replay(
        &self,
        account: &str,
        report: bool,
    ) -> Result<
        (
            AccountCapitalState,
            Option<PostTradeReport>,
            Option<CapitalJournalEvidence>,
        ),
        OmsError,
    > {
        account_id(account)?;
        let mut tx = self.pool.begin().await?;
        let (genesis, stored, sequence): (String, String, i64) = sqlx::query_as(
            "SELECT genesis,state,sequence FROM account_capital_state
             WHERE account_id=$1 FOR UPDATE",
        )
        .bind(account)
        .fetch_one(&mut *tx)
        .await?;
        if report {
            if !(0..=MAX_REPORT_OPERATIONS).contains(&sequence) {
                return Err(invalid("capital report exceeds operation bound"));
            }
            const MAX_BYTES: usize = MAX_JOURNAL_BYTES;
            let state_bytes = genesis.len().saturating_add(stored.len());
            if state_bytes > MAX_BYTES {
                return Err(invalid("capital report exceeds byte bound"));
            }
            let within_bound: bool = sqlx::query_scalar(
                "SELECT COALESCE(SUM(bytes),0) <= $3 FROM (
                    SELECT octet_length(command)::bigint + octet_length(outcome)::bigint AS bytes
                    FROM account_capital_journal WHERE account_id=$1 ORDER BY sequence LIMIT $2
                 ) bounded",
            )
            .bind(account)
            .bind(MAX_REPORT_OPERATIONS + 1)
            .bind((MAX_BYTES - state_bytes) as i64)
            .fetch_one(&mut *tx)
            .await?;
            if !within_bound {
                return Err(invalid("capital report exceeds byte bound"));
            }
        }
        let journal: Vec<(i64, Uuid, String, String)> = sqlx::query_as(
            "SELECT sequence,operation,command,outcome FROM account_capital_journal
             WHERE account_id=$1 ORDER BY sequence LIMIT $2",
        )
        .bind(account)
        .bind(if report {
            MAX_REPORT_OPERATIONS + 1
        } else {
            i64::MAX
        })
        .fetch_all(&mut *tx)
        .await?;
        let (state, result) =
            replay_snapshot(account, &genesis, &stored, sequence, &journal, report)?;
        let evidence = report.then(|| CapitalJournalEvidence {
            schema_version: 1,
            account: account.to_owned(),
            sequence,
            genesis,
            stored,
            journal,
        });
        tx.commit().await?;
        Ok((state, result, evidence))
    }
}

/// Pure replay shared by database reporting and offline evidence verification.
pub(super) fn replay_snapshot(
    account: &str,
    genesis: &str,
    stored: &str,
    sequence: i64,
    journal: &[(i64, Uuid, String, String)],
    report: bool,
) -> Result<(AccountCapitalState, Option<PostTradeReport>), OmsError> {
    let initial: AccountCapitalState = decode(genesis)?;
    let mut replay = match (initial.limits(), initial.attribution_genesis()) {
        (Some(limits), Some((allocations, marks))) => AccountCapitalState::new_orchestrated(
            initial.balances().clone(),
            limits.clone(),
            allocations.clone(),
            marks.clone(),
        ),
        (Some(limits), None) => {
            AccountCapitalState::new_with_limits(initial.balances().clone(), limits.clone())
        }
        (None, None) => AccountCapitalState::new(initial.balances().clone()),
        (None, Some(_)) => return Err(invalid("strategy genesis lacks risk policy")),
    }
    .map_err(invalid)?;
    if initial != replay {
        return Err(invalid("invalid capital genesis"));
    }
    let mut builder = if report {
        Some(ReportBuilder::new(account, genesis, &initial).map_err(invalid)?)
    } else {
        None
    };
    if i64::try_from(journal.len()).ok() != Some(sequence) {
        return Err(invalid("capital journal length mismatch"));
    }
    let mut operations = std::collections::BTreeSet::new();
    for (index, row) in journal.iter().enumerate() {
        let command: CapitalCommand = decode(&row.2)?;
        let outcome: CapitalOutcome = decode(&row.3)?;
        if i64::try_from(index + 1).ok() != Some(row.0)
            || row.1.is_nil()
            || !operations.insert(row.1)
            || replay.apply(&command) != outcome
        {
            return Err(invalid("capital journal replay mismatch"));
        }
        if let Some(builder) = &mut builder {
            builder
                .record(row, &command, outcome, &replay)
                .map_err(invalid)?;
        }
    }
    if replay != decode::<AccountCapitalState>(stored)? {
        return Err(invalid("capital state differs from journal"));
    }
    let report = builder
        .map(|builder| builder.finish(&replay))
        .transpose()
        .map_err(invalid)?;
    Ok((replay, report))
}
