use std::collections::BTreeMap;

use apexes_optimize::walk_forward::{ValidationReceipt, Verdict};
use apexes_research::{ArtifactKind, ResearchStore};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{PromotionError, invalid, label};
use crate::VersionRecord;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseBinding {
    pub strategy: String,
    pub version: u32,
    pub source_hash: String,
    pub parameters: BTreeMap<String, Decimal>,
    pub strategy_artifact: String,
    pub configuration_artifact: String,
    pub validation_plan: String,
    pub validation_receipt: String,
    pub frozen_selection: String,
    pub holdout_dataset: String,
    pub runtime: String,
}

/// Opaque proof of a successfully loaded, accepted research receipt and
/// exact matching release inputs. This is not independent operator approval.
#[derive(Debug, Clone)]
pub struct VerifiedRelease(
    pub(super) ReleaseBinding,
    pub(super) Option<ExchangeAccount>,
);

/// Only extracted from the exact accepted configuration artifact. Never
/// derived from a caller's unverified runtime account selection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ExchangeAccount {
    pin: String,
}

impl ExchangeAccount {
    #[cfg(test)]
    pub(super) fn fixture(pin: &str) -> Self {
        assert!(digest(pin));
        Self { pin: pin.into() }
    }

    pub(super) fn pin(&self) -> &str {
        &self.pin
    }

    /// Account locks use the two-int PostgreSQL advisory namespace,
    /// distinct from the strategy lease's bigint namespace. Do not salt
    /// by schema or strategy: a competing account in another schema of
    /// the same database must contend for the same lock.
    pub(super) fn lock_key(&self) -> (i32, i32) {
        let mut hash = Sha256::new();
        hash.update(b"apexes/promotion/exchange-account-lock/v1\n");
        hash.update(self.pin.as_bytes());
        let hash = hash.finalize();
        (
            i32::from_be_bytes(hash[..4].try_into().expect("four bytes")),
            i32::from_be_bytes(hash[4..8].try_into().expect("four bytes")),
        )
    }
}

fn digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// This envelope is emitted by the engine's canonical configuration
/// exporter. Other research configurations remain opaque and unbound.
/// A recognized envelope may not silently downgrade malformed evidence.
fn exchange_account(configuration: &[u8]) -> Result<Option<ExchangeAccount>, PromotionError> {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(configuration) else {
        return Ok(None);
    };
    if value.get("kind").and_then(|v| v.as_str()) != Some("account_bound_promotion_configuration") {
        return Ok(None);
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Envelope {
        schema_version: u32,
        kind: String,
        configuration: serde_json::Value,
        account_scope: Scope,
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Scope {
        schema_version: u32,
        account_id: uuid::Uuid,
        network: String,
        configuration_revision: i64,
        configuration_sha256: String,
        #[serde(default)]
        exchange_account_sha256: Option<String>,
    }
    // Deserialize the original bytes, not Value, so duplicate typed
    // fields cannot be silently overwritten by JSON map parsing.
    let envelope: Envelope = serde_json::from_slice(configuration)
        .map_err(|_| invalid("invalid account-bound configuration envelope"))?;
    let scope = envelope.account_scope;
    if envelope.schema_version != 2
        || envelope.kind != "account_bound_promotion_configuration"
        || !envelope.configuration.is_object()
        || scope.schema_version != 1
        || scope.account_id.is_nil()
        || !matches!(scope.network.as_str(), "mainnet" | "testnet")
        || scope.configuration_revision <= 0
        || !digest(&scope.configuration_sha256)
    {
        return Err(invalid("invalid account-bound configuration scope"));
    }
    match scope.exchange_account_sha256 {
        Some(pin) if digest(&pin) => Ok(Some(ExchangeAccount { pin })),
        Some(_) => Err(invalid("invalid exchange account commitment")),
        // Prior account-bound artifacts remain auditable; the engine
        // independently refuses mainnet admission without the pin.
        None => Ok(None),
    }
}

impl VerifiedRelease {
    pub fn binding(&self) -> &ReleaseBinding {
        &self.0
    }

    pub fn exchange_account_sha256(&self) -> Option<&str> {
        self.1.as_ref().map(ExchangeAccount::pin)
    }

    /// Compare actual intended source/parameters/configuration/runtime with
    /// retained evidence. The receipt loader validates every referenced
    /// dataset and case verdict, not merely a caller-provided pass flag.
    pub fn load(
        store: &ResearchStore,
        version: &VersionRecord,
        configuration: &[u8],
        runtime: &str,
        receipt_id: &str,
    ) -> Result<Self, PromotionError> {
        let (receipt, plan) = ValidationReceipt::load(store, receipt_id)?;
        let base = &plan.template.base;
        let source = store.get(base.strategy())?;
        let config = store.get(base.configuration())?;
        let source_hash = format!("{:x}", Sha256::digest(version.script_source.as_bytes()));
        let parameters: BTreeMap<_, _> = version
            .params
            .clone()
            .unwrap_or_default()
            .into_iter()
            .collect();
        if receipt.verdict != Verdict::Accepted
            || !label(&version.strategy_name)
            || version.version == 0
            || version.content_hash != source_hash
            || source.kind() != ArtifactKind::Strategy
            || source.name() != version.strategy_name
            || source.content() != version.script_source.as_bytes()
            || config.kind() != ArtifactKind::Configuration
            || config.content() != configuration
            || base.runtime() != runtime
            || receipt.final_selection.parameters.as_ref() != Some(&parameters)
        {
            return Err(invalid(
                "release does not match accepted validation evidence",
            ));
        }
        let exchange_account = exchange_account(config.content())?;
        Ok(Self(
            ReleaseBinding {
                strategy: version.strategy_name.clone(),
                version: version.version,
                source_hash,
                parameters,
                strategy_artifact: base.strategy().into(),
                configuration_artifact: base.configuration().into(),
                validation_plan: receipt.plan_id,
                validation_receipt: receipt_id.into(),
                frozen_selection: receipt.frozen_selection_id,
                holdout_dataset: plan.holdout.dataset,
                runtime: runtime.into(),
            },
            exchange_account,
        ))
    }
}

#[cfg(test)]
mod account_tests {
    use super::*;
    use serde_json::{Value, json};

    fn envelope(pin: Option<&str>) -> Value {
        let mut scope = json!({
            "schema_version": 1,
            "account_id": "88dbf1b7-1a6b-481d-88cb-f37a0def9c7b",
            "network": "mainnet",
            "configuration_revision": 3,
            "configuration_sha256": "c".repeat(64),
        });
        if let Some(pin) = pin {
            scope["exchange_account_sha256"] = json!(pin);
        }
        json!({
            "schema_version": 2,
            "kind": "account_bound_promotion_configuration",
            "configuration": { "mode": "live" },
            "account_scope": scope,
        })
    }

    fn extract(value: &Value) -> Result<Option<ExchangeAccount>, PromotionError> {
        exchange_account(&serde_json::to_vec(value).unwrap())
    }

    #[test]
    fn account_key_depends_on_pin_not_catalog_revision_or_strategy_configuration() {
        let pin = "a".repeat(64);
        let value = envelope(Some(&pin));
        let first = extract(&value).unwrap().unwrap();
        assert_eq!(first.pin(), pin);
        let mut other = value.clone();
        other["configuration"] = json!({"other_strategy": "different"});
        other["account_scope"]["account_id"] = json!("d094a092-28ca-4081-965b-4678724d27c8");
        other["account_scope"]["configuration_revision"] = json!(4);
        other["account_scope"]["configuration_sha256"] = json!("d".repeat(64));
        assert_eq!(
            extract(&other).unwrap().unwrap().lock_key(),
            first.lock_key()
        );
        other["account_scope"]["exchange_account_sha256"] = json!("b".repeat(64));
        assert_ne!(
            extract(&other).unwrap().unwrap().lock_key(),
            first.lock_key()
        );
    }

    #[test]
    fn prior_releases_and_generic_research_remain_unbound() {
        assert!(extract(&envelope(None)).unwrap().is_none());
        for raw in [
            b"opaque research".as_slice(),
            b"{}",
            b"null",
            b"[]",
            b"{\"mode\":\"backtest\"}",
        ] {
            assert!(exchange_account(raw).unwrap().is_none());
        }
    }

    #[test]
    fn recognized_envelope_refuses_invalid_scope_or_commitment() {
        let pin = "a".repeat(64);
        for (field, bad) in [
            ("schema_version", json!(2)),
            ("account_id", json!("00000000-0000-0000-0000-000000000000")),
            ("account_id", json!("not-a-uuid")),
            ("network", json!("unknown")),
            ("network", json!("Mainnet")),
            ("configuration_revision", json!(0)),
            ("configuration_sha256", json!("a")),
            ("exchange_account_sha256", json!("A".repeat(64))),
            ("exchange_account_sha256", json!("")),
            ("exchange_account_sha256", json!(123)),
            ("unexpected", json!(true)),
        ] {
            let mut value = envelope(Some(&pin));
            value["account_scope"][field] = bad;
            assert!(extract(&value).is_err(), "{field}");
        }
        for (field, bad) in [
            ("schema_version", json!(1)),
            ("configuration", json!(null)),
            ("account_scope", json!(null)),
            ("unexpected", json!(true)),
        ] {
            let mut value = envelope(Some(&pin));
            value[field] = bad;
            assert!(extract(&value).is_err(), "{field}");
        }
    }

    #[test]
    fn duplicate_typed_scope_fields_are_refused() {
        let raw = serde_json::to_string(&envelope(Some(&"a".repeat(64)))).unwrap();
        let duplicate = raw.replace(
            "\"network\":\"mainnet\"",
            "\"network\":\"testnet\",\"network\":\"mainnet\"",
        );
        assert_ne!(duplicate, raw);
        assert!(exchange_account(duplicate.as_bytes()).is_err());
        let duplicate = raw.replace(
            "\"schema_version\":2",
            "\"schema_version\":1,\"schema_version\":2",
        );
        assert_ne!(duplicate, raw);
        assert!(exchange_account(duplicate.as_bytes()).is_err());
    }
}
