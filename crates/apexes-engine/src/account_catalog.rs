//! Opt-in non-secret account identities and immutable configuration revisions.
//! Catalog selection is not launch authorization or exchange ownership proof.

use apexes_core::binance_network::BinanceNetwork;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::LiveRiskLimits;

const MIGRATION: &str = include_str!("../migrations/0001_account_catalog.sql");
const MAX_PAYLOAD: usize = 65536;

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
                    || !s.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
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
    let config: AccountConfig = serde_json::from_str(&payload).map_err(|_| CatalogError::Invalid)?;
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
