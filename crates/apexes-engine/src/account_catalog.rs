//! Opt-in non-secret account identities and immutable configuration revisions.
//! Catalog selection is not launch authorization or exchange ownership proof.

use apexes_core::binance_network::BinanceNetwork;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::LiveRiskLimits;

const BOOTSTRAP: &str = include_str!("../migrations/0000_catalog_bootstrap.sql");
const MIGRATION: &str = include_str!("../migrations/0001_account_catalog.sql");
const MAX_PAYLOAD: usize = 65536;
const MAX_HISTORY_ROWS: i64 = 1024;
const MAX_HISTORY_BYTES: i64 = 32 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    #[error("catalog database operation failed")]
    Database(#[from] sqlx::Error),
    #[error("invalid or inconsistent catalog evidence")]
    Invalid,
    #[error("catalog account or revision not found")]
    Missing,
    #[error("catalog account identity or revision conflict")]
    Conflict,
    #[error("unsupported or inconsistent catalog migration")]
    Migration,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountIdentity {
    pub account_id: Uuid,
    pub network: BinanceNetwork,
    /// An environment-variable alias, not a credential or URL.
    pub credentials_ref: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountConfig {
    /// Sorted unique Binance Spot symbols, matching launcher quote support.
    pub symbols: Vec<String>,
    pub risk_limits: LiveRiskLimits,
    pub stale_data_timeout_secs: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigReceipt {
    pub account_id: Uuid,
    pub revision: i64,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StoredConfig {
    pub identity: AccountIdentity,
    pub receipt: ConfigReceipt,
    pub config: AccountConfig,
}

/// One coherent historical inventory, checked against independently retained
/// receipts for every revision. Not current configuration authorization.
#[derive(Debug, Clone, PartialEq)]
pub struct CatalogHistory {
    pub identity: AccountIdentity,
    pub revisions: Vec<StoredConfig>,
}

#[derive(Clone)]
pub struct AccountCatalog {
    pool: PgPool,
}

fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn network_label(network: BinanceNetwork) -> &'static str {
    match network {
        BinanceNetwork::Mainnet => "mainnet",
        BinanceNetwork::Testnet => "testnet",
    }
}

impl AccountIdentity {
    fn validate(&self) -> Result<(), CatalogError> {
        if self.account_id.is_nil()
            || !(1..=40).contains(&self.credentials_ref.len())
            || !self
                .credentials_ref
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(CatalogError::Invalid);
        }
        Ok(())
    }
}

impl AccountConfig {
    fn validate(&self) -> Result<(), CatalogError> {
        if self.symbols.is_empty()
            || self.symbols.len() > 64
            || self.symbols.windows(2).any(|w| w[0] >= w[1])
            || self.symbols.iter().any(|s| {
                !(5..=20).contains(&s.len())
                    || !s
                        .bytes()
                        .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
                    || !["USDT", "USDC", "BUSD"]
                        .iter()
                        .any(|quote| s.strip_suffix(*quote).is_some_and(|base| !base.is_empty()))
            })
            || self.stale_data_timeout_secs == Some(0)
            || self.risk_limits.validate().is_err()
        {
            return Err(CatalogError::Invalid);
        }
        Ok(())
    }
}

fn revision_hash(identity: &AccountIdentity, revision: i64, payload: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(b"apexes-account-config-v1");
    digest.update(identity.account_id.as_bytes());
    digest.update(revision.to_be_bytes());
    for field in [
        network_label(identity.network),
        &identity.credentials_ref,
        payload,
    ] {
        digest.update((field.len() as u64).to_be_bytes());
        digest.update(field.as_bytes());
    }
    format!("{:x}", digest.finalize())
}

fn decode(
    identity: AccountIdentity,
    row: (i64, String, String),
) -> Result<StoredConfig, CatalogError> {
    let (revision, payload, digest) = row;
    if revision <= 0
        || payload.len() > MAX_PAYLOAD
        || revision_hash(&identity, revision, &payload) != digest
    {
        return Err(CatalogError::Invalid);
    }
    let config: AccountConfig =
        serde_json::from_str(&payload).map_err(|_| CatalogError::Invalid)?;
    config.validate()?;
    Ok(StoredConfig {
        receipt: ConfigReceipt {
            account_id: identity.account_id,
            revision,
            sha256: digest,
        },
        identity,
        config,
    })
}

impl AccountCatalog {
    /// Apply the immutable first migration once under a schema-specific lock.
    /// Unknown versions and changed migration bytes are refused.
    pub async fn new(pool: PgPool) -> Result<Self, CatalogError> {
        let mut tx = pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *tx)
            .await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext(current_schema()), 2026120202)")
            .execute(&mut *tx)
            .await?;
        sqlx::raw_sql(BOOTSTRAP).execute(&mut *tx).await?;
        let existing: Option<(i64, String)> =
            sqlx::query_as("SELECT version,sha256 FROM apexes_catalog_migration WHERE singleton")
                .fetch_optional(&mut *tx)
                .await?;
        let checksum = sha256(MIGRATION.as_bytes());
        match existing {
            Some((1, prior)) if prior == checksum => {}
            Some(_) => return Err(CatalogError::Migration),
            None => {
                sqlx::raw_sql(MIGRATION).execute(&mut *tx).await?;
                sqlx::query(
                    "INSERT INTO apexes_catalog_migration(singleton,version,sha256)
                     VALUES(true,1,$1)",
                )
                .bind(checksum)
                .execute(&mut *tx)
                .await?;
            }
        }
        tx.commit().await?;
        Ok(Self { pool })
    }

    /// Immutable local identity, idempotent on an exact repeat.
    /// Different network/alias or an already registered alias is a conflict.
    pub async fn register(&self, identity: &AccountIdentity) -> Result<(), CatalogError> {
        identity.validate()?;
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "INSERT INTO apexes_catalog_accounts(account_id,network,credentials_ref)
             VALUES($1,$2,$3) ON CONFLICT DO NOTHING",
        )
        .bind(identity.account_id)
        .bind(network_label(identity.network))
        .bind(&identity.credentials_ref)
        .execute(&mut *tx)
        .await?;
        match read_identity(&mut tx, identity.account_id).await {
            Ok(stored) if stored == *identity => {}
            Ok(_) | Err(CatalogError::Missing) => return Err(CatalogError::Conflict),
            Err(error) => return Err(error),
        }
        tx.commit().await?;
        Ok(())
    }

    /// Append a revision only if the exact independently selected prior
    /// receipt is still the head. None is allowed only for the first revision.
    /// An uncertain commit requires explicit inspection, never automatic retry.
    pub async fn publish(
        &self,
        account_id: Uuid,
        expected: Option<&ConfigReceipt>,
        config: &AccountConfig,
    ) -> Result<ConfigReceipt, CatalogError> {
        config.validate()?;
        let payload = serde_json::to_string(config).map_err(|_| CatalogError::Invalid)?;
        if payload.len() > MAX_PAYLOAD {
            return Err(CatalogError::Invalid);
        }
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *tx)
            .await?;
        // The immutable account row serializes cooperating writers even
        // before the first revision exists.
        let identity = read_identity(&mut tx, account_id).await?;
        let current = read_head(&mut tx, &identity).await?;
        if current.as_ref().map(|stored| &stored.receipt) != expected {
            return Err(CatalogError::Conflict);
        }
        let revision = current
            .as_ref()
            .map_or(0, |stored| stored.receipt.revision)
            .checked_add(1)
            .ok_or(CatalogError::Invalid)?;
        let digest = revision_hash(&identity, revision, &payload);
        sqlx::query(
            "INSERT INTO apexes_catalog_configs(account_id,revision,payload,sha256)
             VALUES($1,$2,$3,$4)",
        )
        .bind(account_id)
        .bind(revision)
        .bind(payload)
        .bind(&digest)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(ConfigReceipt {
            account_id,
            revision,
            sha256: digest,
        })
    }

    /// Inspect current configuration, not a launch approval.
    pub async fn head(&self, account_id: Uuid) -> Result<Option<StoredConfig>, CatalogError> {
        let mut tx = self.pool.begin().await?;
        let identity = read_identity(&mut tx, account_id).await?;
        let head = read_head(&mut tx, &identity).await?;
        tx.commit().await?;
        Ok(head)
    }

    /// Verify the entire retained revision sequence against independently
    /// retained receipts, in a bounded read-only repeatable-read transaction.
    /// The exact identity is required even for a registered empty catalog.
    pub async fn verify_history(
        &self,
        expected_identity: &AccountIdentity,
        expected: &[ConfigReceipt],
    ) -> Result<CatalogHistory, CatalogError> {
        expected_identity.validate()?;
        if expected.len() > MAX_HISTORY_ROWS as usize
            || expected.iter().enumerate().any(|(i, r)| {
                r.account_id != expected_identity.account_id
                    || r.revision != i as i64 + 1
                    || r.sha256.len() != 64
                    || !r
                        .sha256
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
        {
            return Err(CatalogError::Invalid);
        }
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let (network, alias): (String, String) = sqlx::query_as(
            "SELECT network,credentials_ref FROM apexes_catalog_accounts WHERE account_id=$1",
        )
        .bind(expected_identity.account_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(CatalogError::Missing)?;
        if network != network_label(expected_identity.network)
            || alias != expected_identity.credentials_ref
        {
            return Err(CatalogError::Conflict);
        }
        let (count, bytes): (i64,i64) = sqlx::query_as("SELECT count(*),COALESCE(sum(octet_length(payload)::bigint + octet_length(sha256)::bigint),0)::bigint FROM apexes_catalog_configs WHERE account_id=$1").bind(expected_identity.account_id).fetch_one(&mut *tx).await?;
        if count > MAX_HISTORY_ROWS || bytes > MAX_HISTORY_BYTES {
            return Err(CatalogError::Invalid);
        }
        if count != expected.len() as i64 {
            return Err(CatalogError::Conflict);
        }
        let rows: Vec<(i64,String,String)> = sqlx::query_as("SELECT revision,payload,sha256 FROM apexes_catalog_configs WHERE account_id=$1 ORDER BY revision").bind(expected_identity.account_id).fetch_all(&mut *tx).await?;
        let mut revisions = Vec::with_capacity(expected.len());
        for (row, receipt) in rows.into_iter().zip(expected) {
            let stored = decode(expected_identity.clone(), row)?;
            if stored.receipt != *receipt {
                return Err(CatalogError::Conflict);
            }
            revisions.push(stored);
        }
        if revisions.len() != expected.len() {
            return Err(CatalogError::Invalid);
        }
        tx.commit().await?;
        Ok(CatalogHistory {
            identity: expected_identity.clone(),
            revisions,
        })
    }

    /// Load an explicitly selected immutable historical revision, refusing
    /// changed data, missing rows or an independently mismatched receipt.
    pub async fn load(&self, expected: &ConfigReceipt) -> Result<StoredConfig, CatalogError> {
        let mut tx = self.pool.begin().await?;
        let identity = read_identity(&mut tx, expected.account_id).await?;
        let row = sqlx::query_as(
            "SELECT revision,payload,sha256 FROM apexes_catalog_configs
             WHERE account_id=$1 AND revision=$2",
        )
        .bind(expected.account_id)
        .bind(expected.revision)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(CatalogError::Missing)?;
        let stored = decode(identity, row)?;
        if stored.receipt != *expected {
            return Err(CatalogError::Conflict);
        }
        tx.commit().await?;
        Ok(stored)
    }
}

async fn read_identity(
    tx: &mut Transaction<'_, Postgres>,
    account_id: Uuid,
) -> Result<AccountIdentity, CatalogError> {
    let (network, credentials_ref): (String, String) = sqlx::query_as(
        "SELECT network,credentials_ref FROM apexes_catalog_accounts
         WHERE account_id=$1 FOR UPDATE",
    )
    .bind(account_id)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(CatalogError::Missing)?;
    let network = match network.as_str() {
        "mainnet" => BinanceNetwork::Mainnet,
        "testnet" => BinanceNetwork::Testnet,
        _ => return Err(CatalogError::Invalid),
    };
    let identity = AccountIdentity {
        account_id,
        network,
        credentials_ref,
    };
    identity.validate()?;
    Ok(identity)
}

async fn read_head(
    tx: &mut Transaction<'_, Postgres>,
    identity: &AccountIdentity,
) -> Result<Option<StoredConfig>, CatalogError> {
    let row = sqlx::query_as(
        "SELECT revision,payload,sha256 FROM apexes_catalog_configs
         WHERE account_id=$1 ORDER BY revision DESC LIMIT 1",
    )
    .bind(identity.account_id)
    .fetch_optional(&mut **tx)
    .await?;
    row.map(|row| decode(identity.clone(), row)).transpose()
}
