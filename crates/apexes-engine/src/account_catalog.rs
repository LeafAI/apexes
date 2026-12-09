//! Opt-in non-secret account identities and immutable configuration revisions.
//! Catalog selection is not launch authorization or exchange ownership proof.

use apexes_core::binance_network::BinanceNetwork;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Transaction};
use std::io::{Read, Write};
use uuid::Uuid;

use crate::LiveRiskLimits;

const BOOTSTRAP: &str = include_str!("../migrations/0000_catalog_bootstrap.sql");
const MIGRATION: &str = include_str!("../migrations/0001_account_catalog.sql");
const MAX_PAYLOAD: usize = 65536;
const MAX_HISTORY_ROWS: i64 = 1024;
const MAX_HISTORY_BYTES: i64 = 32 * 1024 * 1024;
pub const MAX_CATALOG_WIRE_BYTES: usize = 128 * 1024 * 1024;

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

/// Independently retained account identity and complete ordered receipts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogSelection {
    pub identity: AccountIdentity,
    pub receipts: Vec<ConfigReceipt>,
}

/// Exact retained database payloads, not reserialized typed configurations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogHistoryEvidence {
    schema_version: u32,
    identity: AccountIdentity,
    rows: Vec<(i64, String, String)>,
}

/// Offline, independently selected account/configuration evidence carried
/// with a live promotion. The complete ordered receipt chain is retained so
/// the engine can verify both account identity and the selected revision
/// without consulting the mutable catalog head during startup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogRuntimeSelection {
    pub selection: CatalogSelection,
    pub selected_receipt: ConfigReceipt,
    pub evidence: CatalogHistoryEvidence,
}

impl CatalogRuntimeSelection {
    /// Build a portable runtime selection from one verified catalog snapshot.
    /// `selected_receipt` must be present in the complete ordered receipt chain.
    pub fn new(
        selection: CatalogSelection,
        selected_receipt: ConfigReceipt,
        evidence: CatalogHistoryEvidence,
    ) -> Result<Self, CatalogError> {
        let runtime = Self {
            selection,
            selected_receipt,
            evidence,
        };
        runtime.validate_size()?;
        Ok(runtime)
    }

    /// Resolve only the explicitly selected revision after verifying the
    /// complete history against independently retained identity and receipts.
    pub fn resolve(&self) -> Result<StoredConfig, CatalogError> {
        let history = self.evidence.verify(&self.selection)?;
        if self.selected_receipt.account_id != self.selection.identity.account_id {
            return Err(CatalogError::Conflict);
        }
        history
            .revisions
            .into_iter()
            .find(|revision| revision.receipt == self.selected_receipt)
            .ok_or(CatalogError::Conflict)
    }

    /// Bound serialized evidence before it is embedded in a launch request.
    pub fn validate_size(&self) -> Result<(), CatalogError> {
        self.resolve()?;
        struct Bounded(Vec<u8>);
        impl Write for Bounded {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                if bytes.len() > MAX_CATALOG_WIRE_BYTES.saturating_sub(self.0.len()) {
                    return Err(std::io::Error::other(
                        "catalog selection exceeds wire limit",
                    ));
                }
                self.0.extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut bounded = Bounded(Vec::new());
        serde_json::to_writer(&mut bounded, self).map_err(|_| CatalogError::Invalid)?;
        Ok(())
    }
}

impl CatalogSelection {
    pub fn validate(&self) -> Result<(), CatalogError> {
        self.identity.validate()?;
        if self.receipts.len() > MAX_HISTORY_ROWS as usize
            || self.receipts.iter().enumerate().any(|(i, r)| {
                r.account_id != self.identity.account_id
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
        Ok(())
    }
}

impl CatalogHistoryEvidence {
    pub fn verify(&self, selection: &CatalogSelection) -> Result<CatalogHistory, CatalogError> {
        selection.validate()?;
        if self.schema_version != 1
            || self.rows.len() != selection.receipts.len()
            || self.identity != selection.identity
        {
            return Err(CatalogError::Conflict);
        }
        let mut bytes = 0usize;
        let mut revisions = Vec::with_capacity(self.rows.len());
        for (row, receipt) in self.rows.iter().zip(&selection.receipts) {
            bytes = bytes
                .saturating_add(row.1.len())
                .saturating_add(row.2.len());
            if bytes > MAX_HISTORY_BYTES as usize {
                return Err(CatalogError::Invalid);
            }
            let stored = decode(self.identity.clone(), row.clone())?;
            if &stored.receipt != receipt {
                return Err(CatalogError::Conflict);
            }
            revisions.push(stored);
        }
        Ok(CatalogHistory {
            identity: self.identity.clone(),
            revisions,
        })
    }

    pub fn encode(&self, selection: &CatalogSelection) -> Result<Vec<u8>, CatalogError> {
        self.verify(selection)?;
        struct Bounded(Vec<u8>);
        impl Write for Bounded {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                if bytes.len() > MAX_CATALOG_WIRE_BYTES.saturating_sub(self.0.len()) {
                    return Err(std::io::Error::other("catalog wire capacity exceeded"));
                }
                self.0.extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut out = Bounded(Vec::new());
        serde_json::to_writer(&mut out, self).map_err(|_| CatalogError::Invalid)?;
        Ok(out.0)
    }

    pub fn decode(reader: impl Read, selection: &CatalogSelection) -> Result<Self, CatalogError> {
        selection.validate()?;
        let mut bytes = Vec::new();
        reader
            .take(MAX_CATALOG_WIRE_BYTES as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| CatalogError::Invalid)?;
        if bytes.len() > MAX_CATALOG_WIRE_BYTES {
            return Err(CatalogError::Invalid);
        }
        let evidence: Self = serde_json::from_slice(&bytes).map_err(|_| CatalogError::Invalid)?;
        evidence.verify(selection)?;
        Ok(evidence)
    }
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
        Self::migrate_schema(&pool).await?;
        Ok(Self { pool })
    }

    /// Apply catalog DDL and its immutable checksum ledger without creating
    /// a runtime catalog handle.
    pub async fn migrate_schema(pool: &PgPool) -> Result<(), CatalogError> {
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
        Ok(())
    }

    /// Open a pre-migrated catalog using the OMS-verified least-privilege
    /// runtime principal. This path is read-only during initialization.
    pub async fn new_runtime(pool: PgPool) -> Result<Self, CatalogError> {
        apexes_oms::verify_postgres_runtime_role(
            &pool,
            &["apexes_catalog_accounts", "apexes_catalog_configs"],
            &[],
            &["apexes_catalog_migration"],
        )
        .await
        .map_err(|_| CatalogError::Migration)?;
        let mut tx = pool.begin().await?;
        let table_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM information_schema.tables
             WHERE table_schema=current_schema() AND table_name=ANY($1::text[])",
        )
        .bind([
            "apexes_catalog_migration",
            "apexes_catalog_accounts",
            "apexes_catalog_configs",
        ])
        .fetch_one(&mut *tx)
        .await?;
        let columns: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM information_schema.columns
             WHERE table_schema=current_schema() AND
               ((table_name='apexes_catalog_migration' AND column_name IN ('singleton','version','sha256')) OR
                (table_name='apexes_catalog_accounts' AND column_name IN ('account_id','network','credentials_ref')) OR
                (table_name='apexes_catalog_configs' AND column_name IN ('account_id','revision','payload','sha256')))",
        )
        .fetch_one(&mut *tx)
        .await?;
        let constraints: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_catalog.pg_constraint c
             JOIN pg_catalog.pg_class t ON t.oid=c.conrelid
             JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace
             WHERE n.nspname=current_schema() AND t.relname=ANY($1::text[])
               AND c.contype <> 'n'",
        )
        .bind([
            "apexes_catalog_migration",
            "apexes_catalog_accounts",
            "apexes_catalog_configs",
        ])
        .fetch_one(&mut *tx)
        .await?;
        let migration: Option<(i64, String)> =
            sqlx::query_as("SELECT version,sha256 FROM apexes_catalog_migration WHERE singleton")
                .fetch_optional(&mut *tx)
                .await?;
        if table_count != 3
            || columns != 10
            || constraints != 12
            || migration != Some((1, sha256(MIGRATION.as_bytes())))
        {
            return Err(CatalogError::Migration);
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
        let selection = CatalogSelection {
            identity: expected_identity.clone(),
            receipts: expected.to_vec(),
        };
        self.export_history(&selection).await?.verify(&selection)
    }

    /// Export exact retained bytes from one verified read-only snapshot.
    pub async fn export_history(
        &self,
        selection: &CatalogSelection,
    ) -> Result<CatalogHistoryEvidence, CatalogError> {
        selection.validate()?;
        let expected_identity = &selection.identity;
        let expected = &selection.receipts;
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
        let evidence = CatalogHistoryEvidence {
            schema_version: 1,
            identity: expected_identity.clone(),
            rows,
        };
        evidence.verify(selection)?;
        tx.commit().await?;
        Ok(evidence)
    }

    /// Export one self-contained runtime selection from a consistent snapshot.
    /// The selected revision is explicit and is never replaced by the catalog head.
    pub async fn export_runtime_selection(
        &self,
        selection: &CatalogSelection,
        selected_receipt: &ConfigReceipt,
    ) -> Result<CatalogRuntimeSelection, CatalogError> {
        if selected_receipt.account_id != selection.identity.account_id
            || !selection.receipts.contains(selected_receipt)
        {
            return Err(CatalogError::Conflict);
        }
        let evidence = self.export_history(selection).await?;
        CatalogRuntimeSelection::new(selection.clone(), selected_receipt.clone(), evidence)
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

#[cfg(test)]
pub(crate) mod runtime_selection_tests {
    use super::*;
    use rust_decimal_macros::dec;

    pub(crate) fn test_runtime_selection() -> CatalogRuntimeSelection {
        test_runtime_selection_for(42, "binance-main", false)
    }

    pub(crate) fn test_runtime_selection_for(
        account: u128,
        alias: &str,
        second_revision: bool,
    ) -> CatalogRuntimeSelection {
        let identity = AccountIdentity {
            account_id: Uuid::from_u128(account),
            network: BinanceNetwork::Mainnet,
            credentials_ref: alias.into(),
        };
        let config = AccountConfig {
            symbols: vec!["BTCUSDT".into()],
            risk_limits: LiveRiskLimits {
                max_order_notional: dec!(100),
                max_order_quantity: dec!(0.01),
                max_position_per_symbol: dec!(0.05),
                max_daily_trade_count: 50,
                min_account_equity: None,
                max_daily_volume: None,
            },
            stale_data_timeout_secs: Some(20),
        };
        let payload = serde_json::to_string(&config).unwrap();
        let digest = revision_hash(&identity, 1, &payload);
        let receipt = ConfigReceipt {
            account_id: identity.account_id,
            revision: 1,
            sha256: digest.clone(),
        };
        let mut selection = CatalogRuntimeSelection {
            selection: CatalogSelection {
                identity: identity.clone(),
                receipts: vec![receipt.clone()],
            },
            selected_receipt: receipt,
            evidence: CatalogHistoryEvidence {
                schema_version: 1,
                identity: identity.clone(),
                rows: vec![(1, payload.clone(), digest)],
            },
        };
        if second_revision {
            let sha256 = revision_hash(&identity, 2, &payload);
            let receipt = ConfigReceipt {
                account_id: identity.account_id,
                revision: 2,
                sha256: sha256.clone(),
            };
            selection.selection.receipts.push(receipt.clone());
            selection.evidence.rows.push((2, payload, sha256));
            selection.selected_receipt = receipt;
        }
        selection
    }

    #[test]
    fn runtime_selection_constructor_validates_before_returning_a_launchable_value() {
        let selected = test_runtime_selection();
        let accepted = CatalogRuntimeSelection::new(
            selected.selection.clone(),
            selected.selected_receipt.clone(),
            selected.evidence.clone(),
        );
        assert!(accepted.is_ok());
        let mut invalid = selected;
        invalid.selected_receipt.revision = 9;
        assert!(
            CatalogRuntimeSelection::new(
                invalid.selection,
                invalid.selected_receipt,
                invalid.evidence,
            )
            .is_err()
        );
    }

    #[test]
    fn runtime_selection_resolves_the_exact_independently_selected_revision() {
        let selected = test_runtime_selection();
        let stored = selected.resolve().unwrap();
        assert_eq!(stored.identity.network, BinanceNetwork::Mainnet);
        assert_eq!(stored.identity.credentials_ref, "binance-main");
        assert_eq!(stored.config.symbols, ["BTCUSDT"]);
        assert_eq!(stored.receipt, selected.selected_receipt);
        assert!(selected.validate_size().is_ok());
    }

    #[test]
    fn runtime_selection_refuses_an_unselected_or_different_receipt() {
        let mut selected = test_runtime_selection();
        selected.selected_receipt.revision = 2;
        assert!(matches!(selected.resolve(), Err(CatalogError::Conflict)));
    }

    #[test]
    fn runtime_selection_can_pin_a_historical_revision_without_following_the_head() {
        let mut selected = test_runtime_selection();
        let identity = selected.selection.identity.clone();
        let next_config = AccountConfig {
            symbols: vec!["BTCUSDT".into()],
            risk_limits: LiveRiskLimits {
                max_order_notional: dec!(200),
                max_order_quantity: dec!(0.02),
                max_position_per_symbol: dec!(0.05),
                max_daily_trade_count: 50,
                min_account_equity: None,
                max_daily_volume: None,
            },
            stale_data_timeout_secs: Some(20),
        };
        let payload = serde_json::to_string(&next_config).unwrap();
        let digest = revision_hash(&identity, 2, &payload);
        let second = ConfigReceipt {
            account_id: identity.account_id,
            revision: 2,
            sha256: digest.clone(),
        };
        selected.selection.receipts.push(second.clone());
        selected.evidence.rows.push((2, payload, digest));
        // Explicitly retain revision one even though revision two is the head.
        let first = selected.resolve().unwrap();
        assert_eq!(first.receipt.revision, 1);
        assert_eq!(first.config.risk_limits.max_order_notional, dec!(100));
        selected.selected_receipt = second;
        let head = selected.resolve().unwrap();
        assert_eq!(head.receipt.revision, 2);
        assert_eq!(head.config.risk_limits.max_order_notional, dec!(200));
    }

    #[test]
    fn runtime_selection_refuses_an_identity_changed_outside_the_receipt_chain() {
        let mut selected = test_runtime_selection();
        selected.selection.identity.credentials_ref = "attacker-alias".into();
        assert!(selected.resolve().is_err());
    }

    #[test]
    fn runtime_selection_refuses_a_receipt_from_another_account() {
        let mut selected = test_runtime_selection();
        selected.selected_receipt.account_id = Uuid::from_u128(99);
        assert!(matches!(selected.resolve(), Err(CatalogError::Conflict)));
    }

    #[test]
    fn runtime_selection_refuses_reordered_duplicate_and_missing_history_rows() {
        let mut selected = test_runtime_selection();
        selected
            .selection
            .receipts
            .push(selected.selection.receipts[0].clone());
        assert!(selected.resolve().is_err());
        let mut selected = test_runtime_selection();
        selected.evidence.rows.clear();
        assert!(selected.resolve().is_err());
        let mut selected = test_runtime_selection();
        selected.evidence.rows[0].0 = 2;
        assert!(selected.resolve().is_err());
    }

    #[test]
    fn runtime_selection_refuses_tampered_payload_and_incomplete_history() {
        let mut selected = test_runtime_selection();
        selected.evidence.rows[0].1.push(' ');
        assert!(selected.resolve().is_err());
        let mut selected = test_runtime_selection();
        selected.selection.receipts.clear();
        assert!(selected.resolve().is_err());
    }
}
