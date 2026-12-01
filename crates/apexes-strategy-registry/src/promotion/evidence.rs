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
pub struct VerifiedRelease(pub(super) ReleaseBinding);

impl VerifiedRelease {
    pub fn binding(&self) -> &ReleaseBinding {
        &self.0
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
        Ok(Self(ReleaseBinding {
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
        }))
    }
}
