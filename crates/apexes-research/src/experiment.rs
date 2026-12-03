use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{
    Artifact, ArtifactKind, ResearchError, ResearchStore, RuntimeManifest, invalid, validate_id,
    validate_text,
};

/// All references are immutable content identities, never mutable file names or
/// registry "current" pointers. Runtime must pin the executor build/dependency
/// identity; configuration must include costs, latency and all execution options.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Experiment {
    schema_version: u32,
    strategy: String,
    dataset: String,
    hypothesis: String,
    configuration: String,
    runtime: String,
    seed: u64,
}

impl Experiment {
    pub fn new(
        strategy: String,
        dataset: String,
        hypothesis: String,
        configuration: String,
        runtime: &str,
        seed: u64,
    ) -> Result<Self, ResearchError> {
        let experiment = Self {
            schema_version: 1,
            strategy,
            dataset,
            hypothesis,
            configuration,
            runtime: runtime.to_owned(),
            seed,
        };
        experiment.validate()?;
        Ok(experiment)
    }

    /// Construct a version-2 experiment which pins a content-addressed runtime
    /// artifact. It cannot be run through the legacy closure API.
    pub fn new_with_runtime_artifact(
        strategy: String,
        dataset: String,
        hypothesis: String,
        configuration: String,
        runtime_artifact: String,
        seed: u64,
    ) -> Result<Self, ResearchError> {
        let experiment = Self {
            schema_version: 2,
            strategy,
            dataset,
            hypothesis,
            configuration,
            runtime: runtime_artifact,
            seed,
        };
        experiment.validate()?;
        Ok(experiment)
    }

    pub fn strategy(&self) -> &str {
        &self.strategy
    }
    pub fn dataset(&self) -> &str {
        &self.dataset
    }
    pub fn hypothesis(&self) -> &str {
        &self.hypothesis
    }
    pub fn configuration(&self) -> &str {
        &self.configuration
    }
    /// Version 1 stores a caller-defined label; version 2 stores a Runtime
    /// artifact ID which is independently checked against the executor.
    pub fn runtime(&self) -> &str {
        &self.runtime
    }

    pub fn runtime_artifact_id(&self) -> Option<&str> {
        (self.schema_version == 2).then_some(self.runtime.as_str())
    }

    pub fn uses_pinned_runtime(&self) -> bool {
        self.schema_version == 2
    }

    pub fn seed(&self) -> u64 {
        self.seed
    }

    pub(crate) fn validate(&self) -> Result<(), ResearchError> {
        if !matches!(self.schema_version, 1 | 2) {
            return Err(invalid("unsupported experiment schema version"));
        }
        for id in [
            &self.strategy,
            &self.dataset,
            &self.hypothesis,
            &self.configuration,
        ] {
            validate_id(id)?;
        }
        if self.schema_version == 2 {
            validate_id(&self.runtime)
        } else {
            validate_text(&self.runtime, 4096)
        }
    }
}

/// Fully verified retained inputs passed to the caller's executor.
#[derive(Debug)]
pub struct ResolvedExperiment {
    pub strategy: Artifact,
    pub dataset: Artifact,
    pub hypothesis: Artifact,
    pub configuration: Artifact,
    pub runtime: String,
    pub runtime_artifact: Option<Artifact>,
    pub runtime_manifest: Option<RuntimeManifest>,
    pub seed: u64,
}

/// Executor which reports the exact immutable build manifest it is running.
/// Version-2 run/replay refuses to invoke an executor with a different manifest.
pub trait ResearchExecutor {
    fn runtime_manifest(&self) -> &RuntimeManifest;
    fn execute(&self, experiment: &ResolvedExperiment) -> Result<Vec<u8>, String>;
}

/// Immutable experiment manifest and retained result bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExperimentReceipt {
    experiment: Experiment,
    output: Vec<u8>,
}

impl ExperimentReceipt {
    pub fn experiment(&self) -> &Experiment {
        &self.experiment
    }

    pub fn output(&self) -> &[u8] {
        &self.output
    }
}

impl ResearchStore {
    /// Executes only after verifying all four input identities and kinds. Failed
    /// executions do not produce a successful result receipt. Output must be
    /// deterministic bytes (exclude wall-clock timings and unordered maps).
    pub fn run<F>(&self, experiment: &Experiment, execute: F) -> Result<String, ResearchError>
    where
        F: FnOnce(&ResolvedExperiment) -> Result<Vec<u8>, String>,
    {
        let resolved = self.resolve(experiment)?;
        if resolved.runtime_manifest.is_some() {
            return Err(ResearchError::RuntimeIdentityRequired);
        }
        let output = execute(&resolved).map_err(ResearchError::Execution)?;
        if output.is_empty() {
            return Err(invalid("experiment output must not be empty"));
        }
        self.store_result(experiment, output)
    }

    /// Rehydrates the exact retained inputs, reruns the supplied executor and
    /// compares exact output bytes. A match is reproducibility evidence, not
    /// evidence of profitability or production suitability.
    pub fn verify<F>(&self, result_id: &str, execute: F) -> Result<(), ResearchError>
    where
        F: FnOnce(&ResolvedExperiment) -> Result<Vec<u8>, String>,
    {
        let (_, receipt, resolved) = self.load_result(result_id)?;
        if resolved.runtime_manifest.is_some() {
            return Err(ResearchError::RuntimeIdentityRequired);
        }
        let actual = execute(&resolved).map_err(ResearchError::Execution)?;
        if actual != receipt.output {
            return Err(ResearchError::ReplayMismatch);
        }
        Ok(())
    }

    /// Run a version-2 experiment only when the executor's reported manifest
    /// is byte-for-byte equal to the independently stored Runtime artifact.
    pub fn run_pinned<E: ResearchExecutor>(
        &self,
        experiment: &Experiment,
        executor: &E,
    ) -> Result<String, ResearchError> {
        let resolved = self.resolve(experiment)?;
        let expected = resolved
            .runtime_manifest
            .as_ref()
            .ok_or(ResearchError::RuntimeIdentityRequired)?;
        if executor.runtime_manifest() != expected {
            return Err(ResearchError::RuntimeIdentityMismatch);
        }
        let output = executor
            .execute(&resolved)
            .map_err(ResearchError::Execution)?;
        self.store_result(experiment, output)
    }

    /// Independent replay of a version-2 result. Runtime mismatch is refused
    /// before the executor callback is invoked.
    pub fn verify_pinned<E: ResearchExecutor>(
        &self,
        result_id: &str,
        executor: &E,
    ) -> Result<(), ResearchError> {
        let (_, receipt, resolved) = self.load_result(result_id)?;
        let expected = resolved
            .runtime_manifest
            .as_ref()
            .ok_or(ResearchError::RuntimeIdentityRequired)?;
        if executor.runtime_manifest() != expected {
            return Err(ResearchError::RuntimeIdentityMismatch);
        }
        let actual = executor
            .execute(&resolved)
            .map_err(ResearchError::Execution)?;
        if actual != receipt.output {
            return Err(ResearchError::ReplayMismatch);
        }
        Ok(())
    }

    fn store_result(
        &self,
        experiment: &Experiment,
        output: Vec<u8>,
    ) -> Result<String, ResearchError> {
        if output.is_empty() {
            return Err(invalid("experiment output must not be empty"));
        }
        let receipt = ExperimentReceipt {
            experiment: experiment.clone(),
            output,
        };
        self.put(&Artifact::new(
            ArtifactKind::Result,
            "experiment-result",
            "1",
            BTreeMap::new(),
            serde_json::to_vec(&receipt)?,
        )?)
    }

    /// Inspect a receipt only after validating its exact result identity and
    /// every typed input. Does not execute the experiment or assert reproducibility.
    pub fn inspect_result(&self, result_id: &str) -> Result<ExperimentReceipt, ResearchError> {
        let (_, receipt, _) = self.load_result(result_id)?;
        Ok(receipt)
    }

    /// Copy the complete verified result closure to another trusted local store.
    /// All source inputs are validated before writing; inputs are published first
    /// and the original result artifact last. Existing identical artifacts are
    /// reused, never overwritten. Failure may leave reusable input artifacts.
    pub fn copy_result_to(
        &self,
        result_id: &str,
        destination: &ResearchStore,
    ) -> Result<(), ResearchError> {
        let (result, _, resolved) = self.load_result(result_id)?;
        for artifact in [
            &resolved.strategy,
            &resolved.dataset,
            &resolved.hypothesis,
            &resolved.configuration,
        ] {
            destination.put(artifact)?;
        }
        if let Some(runtime) = &resolved.runtime_artifact {
            destination.put(runtime)?;
        }
        destination.put(&result)?;
        Ok(())
    }

    pub(crate) fn load_result(
        &self,
        result_id: &str,
    ) -> Result<(Artifact, ExperimentReceipt, ResolvedExperiment), ResearchError> {
        let artifact = self.get_kind(result_id, ArtifactKind::Result)?;
        let receipt: ExperimentReceipt = serde_json::from_slice(artifact.content())?;
        if receipt.output.is_empty() {
            return Err(invalid("experiment output must not be empty"));
        }
        let resolved = self.resolve(&receipt.experiment)?;
        Ok((artifact, receipt, resolved))
    }

    fn resolve(&self, experiment: &Experiment) -> Result<ResolvedExperiment, ResearchError> {
        experiment.validate()?;
        let runtime_artifact = experiment
            .runtime_artifact_id()
            .map(|id| self.get_kind(id, ArtifactKind::Runtime))
            .transpose()?;
        let runtime_manifest = runtime_artifact
            .as_ref()
            .map(RuntimeManifest::from_artifact)
            .transpose()?;
        Ok(ResolvedExperiment {
            strategy: self.get_kind(&experiment.strategy, ArtifactKind::Strategy)?,
            dataset: self.get_kind(&experiment.dataset, ArtifactKind::Dataset)?,
            hypothesis: self.get_kind(&experiment.hypothesis, ArtifactKind::Hypothesis)?,
            configuration: self.get_kind(&experiment.configuration, ArtifactKind::Configuration)?,
            runtime: experiment.runtime.clone(),
            runtime_artifact,
            runtime_manifest,
            seed: experiment.seed,
        })
    }

    fn get_kind(&self, id: &str, expected: ArtifactKind) -> Result<Artifact, ResearchError> {
        let artifact = self.get(id)?;
        if artifact.kind() != expected {
            return Err(ResearchError::WrongKind {
                expected,
                actual: artifact.kind(),
            });
        }
        Ok(artifact)
    }
}
