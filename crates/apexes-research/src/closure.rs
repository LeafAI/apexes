//! Portable, bounded result closure. Verification never invokes an executor.
use crate::{
    Artifact, ArtifactKind, Experiment, ExperimentReceipt, ResearchError, ResearchStore, invalid,
    validate_id,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::{self, Read, Write};

/// Aggregate wire limit, independent of the existing per-artifact limit.
pub const MAX_CLOSURE_BYTES: usize = 128 * 1024 * 1024;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResearchClosure {
    schema_version: u32,
    result: Artifact,
    strategy: Artifact,
    dataset: Artifact,
    hypothesis: Artifact,
    configuration: Artifact,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    runtime: Option<Artifact>,
}

/// Portable integrity evidence, not proof that execution was repeated.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ClosureInspection {
    pub schema_version: u32,
    pub result_id: String,
    pub experiment: Experiment,
    pub output_sha256: String,
    pub output_bytes: usize,
}

struct BoundedWriter {
    bytes: Vec<u8>,
    exceeded: bool,
}

impl Write for BoundedWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_CLOSURE_BYTES.saturating_sub(self.bytes.len()) {
            self.exceeded = true;
            return Err(io::Error::other("research closure exceeds capacity"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn verify_artifact(
    artifact: &Artifact,
    kind: ArtifactKind,
    expected: &str,
) -> Result<(), ResearchError> {
    if artifact.kind() != kind {
        return Err(ResearchError::WrongKind {
            expected: kind,
            actual: artifact.kind(),
        });
    }
    if artifact.id()? != expected {
        return Err(ResearchError::Integrity);
    }
    Ok(())
}

impl ResearchClosure {
    /// Load an entire verified closure from a local store without executing it.
    pub fn export(store: &ResearchStore, result_id: &str) -> Result<Self, ResearchError> {
        let (result, _, resolved) = store.load_result(result_id)?;
        let schema_version = if resolved.runtime_artifact.is_some() {
            2
        } else {
            1
        };
        Ok(Self {
            schema_version,
            result,
            strategy: resolved.strategy,
            dataset: resolved.dataset,
            hypothesis: resolved.hypothesis,
            configuration: resolved.configuration,
            runtime: resolved.runtime_artifact,
        })
    }

    /// Encode only a verified closure, bounding allocation during serialization.
    pub fn encode(&self, expected_result_id: &str) -> Result<Vec<u8>, ResearchError> {
        self.inspect(expected_result_id)?;
        let mut writer = BoundedWriter {
            bytes: Vec::new(),
            exceeded: false,
        };
        if let Err(error) = serde_json::to_writer(&mut writer, self) {
            return Err(if writer.exceeded {
                invalid("research closure exceeds capacity")
            } else {
                error.into()
            });
        }
        Ok(writer.bytes)
    }

    /// Read at most the aggregate capacity plus one byte, then verify the
    /// independently selected result identity and all exact typed inputs.
    pub fn decode(reader: impl Read, expected_result_id: &str) -> Result<Self, ResearchError> {
        validate_id(expected_result_id)?;
        let mut bytes = Vec::new();
        reader
            .take(MAX_CLOSURE_BYTES as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|source| ResearchError::Io {
                operation: "read research closure",
                source,
            })?;
        if bytes.len() > MAX_CLOSURE_BYTES {
            return Err(invalid("research closure exceeds capacity"));
        }
        let bundle: Self = serde_json::from_slice(&bytes)?;
        bundle.inspect(expected_result_id)?;
        Ok(bundle)
    }

    /// Validate the exact result and complete input closure. No storage writes.
    pub fn inspect(&self, expected_result_id: &str) -> Result<ClosureInspection, ResearchError> {
        validate_id(expected_result_id)?;
        if !matches!(self.schema_version, 1 | 2) {
            return Err(invalid("unsupported research closure schema"));
        }
        verify_artifact(&self.result, ArtifactKind::Result, expected_result_id)?;
        let receipt: ExperimentReceipt = serde_json::from_slice(self.result.content())?;
        if receipt.output().is_empty() {
            return Err(invalid("experiment output must not be empty"));
        }
        let experiment = receipt.experiment();
        experiment.validate()?;
        for (artifact, kind, id) in [
            (
                &self.strategy,
                ArtifactKind::Strategy,
                experiment.strategy(),
            ),
            (&self.dataset, ArtifactKind::Dataset, experiment.dataset()),
            (
                &self.hypothesis,
                ArtifactKind::Hypothesis,
                experiment.hypothesis(),
            ),
            (
                &self.configuration,
                ArtifactKind::Configuration,
                experiment.configuration(),
            ),
        ] {
            verify_artifact(artifact, kind, id)?;
        }
        match (
            self.schema_version,
            experiment.runtime_artifact_id(),
            &self.runtime,
        ) {
            (1, None, None) => {}
            (2, Some(id), Some(runtime)) => {
                verify_artifact(runtime, ArtifactKind::Runtime, id)?;
                crate::RuntimeManifest::from_artifact(runtime)?;
            }
            _ => return Err(invalid("research closure schema/runtime member mismatch")),
        }
        Ok(ClosureInspection {
            schema_version: self.schema_version,
            result_id: expected_result_id.to_owned(),
            experiment: experiment.clone(),
            output_sha256: format!("{:x}", Sha256::digest(receipt.output())),
            output_bytes: receipt.output().len(),
        })
    }

    /// Validate all members before writing any; publish inputs first and result
    /// last using the store's immutable no-replacement publication semantics.
    /// An I/O failure may leave reusable inputs, never a claimed successful import.
    pub fn import(
        &self,
        destination: &ResearchStore,
        expected_result_id: &str,
    ) -> Result<ClosureInspection, ResearchError> {
        let inspection = self.inspect(expected_result_id)?;
        for artifact in [
            &self.strategy,
            &self.dataset,
            &self.hypothesis,
            &self.configuration,
        ] {
            destination.put(artifact)?;
        }
        if let Some(runtime) = &self.runtime {
            destination.put(runtime)?;
        }
        destination.put(&self.result)?;
        destination.inspect_result(expected_result_id)?;
        Ok(inspection)
    }
}
