use std::{cell::RefCell, collections::BTreeMap};

use apexes_backtest::{
    BacktestReport, EventLatencyPolicy, SimulatedFeeReport, historical_dataset::OBSERVATION_SCHEMA,
};
use apexes_core::MarketEvent;
use apexes_research::{
    Artifact, ArtifactKind, Experiment, ResearchError, ResearchExecutor, ResearchStore,
    ResolvedExperiment, RuntimeManifest,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{Constraints, Metrics, ParameterGrid, Parameters, TrainingWindow, pareto_front};

/// The base experiment names only training data and fixed execution/risk
/// configuration. No holdout identity or bytes are passed to the evaluator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchPlan {
    pub base: Experiment,
    pub window: TrainingWindow,
    pub grid: ParameterGrid,
    pub constraints: Constraints,
    pub fees: SimulatedFeeReport,
    pub latency: EventLatencyPolicy,
}

/// A trusted offline adapter must build a fresh strategy, engine and risk
/// registry per invocation, using the retained fixed configuration verbatim.
pub struct TrialInput<'a> {
    pub strategy: &'a Artifact,
    pub events: &'a [MarketEvent],
    pub hypothesis: &'a Artifact,
    pub configuration: &'a Artifact,
    pub params: &'a Parameters,
    pub runtime: &'a str,
    /// Present for version-2 experiments whose runtime is an immutable
    /// content-addressed Runtime artifact; absent for legacy version 1.
    pub runtime_manifest: Option<&'a RuntimeManifest>,
    pub seed: u64,
    pub window: TrainingWindow,
}

/// Executor for version-2 search plans. Its manifest must describe the exact
/// executable and dependency lock used by `execute_trial`; the store compares
/// it with the immutable Runtime artifact before invoking any trial.
pub trait PinnedTrialExecutor {
    fn runtime_manifest(&self) -> &RuntimeManifest;
    fn execute_trial(&mut self, input: &TrialInput<'_>) -> Result<BacktestReport, String>;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub enum TrialOutcome {
    Evaluated {
        metrics: Metrics,
        report: Value,
    },
    Refused {
        reason: String,
        report: Option<Value>,
    },
}

impl TrialOutcome {
    fn metrics(&self) -> Option<Metrics> {
        match self {
            Self::Evaluated { metrics, .. } => Some(*metrics),
            Self::Refused { .. } => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrialRecord {
    pub parameters: Parameters,
    pub result_id: String,
    pub metrics: Option<Metrics>,
    pub feasible: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchReceipt {
    pub plan_id: String,
    pub trials: Vec<TrialRecord>,
    pub pareto: Vec<usize>,
}

/// Per-trial comparison of retained output bytes with a fresh execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TrialReplayCheck {
    pub index: usize,
    pub result_id: String,
    pub parameters: Parameters,
    pub matched: bool,
}

/// Read-only replay evidence for the independently selected search result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SearchReplayCheck {
    pub result_id: String,
    pub plan_id: String,
    pub trials: Vec<TrialReplayCheck>,
}

impl SearchReplayCheck {
    pub fn matched(&self) -> bool {
        !self.trials.is_empty() && self.trials.iter().all(|trial| trial.matched)
    }
}

struct ResolvedTraining {
    strategy: Artifact,
    events: Vec<MarketEvent>,
    hypothesis: Artifact,
    configuration: Artifact,
    runtime_manifest: Option<RuntimeManifest>,
}

impl ResolvedTraining {
    fn load(plan: &SearchPlan, store: &ResearchStore) -> Result<Self, ResearchError> {
        let dataset = get_kind(store, plan.base.dataset(), ArtifactKind::Dataset)?;
        let runtime_artifact = plan
            .base
            .runtime_artifact_id()
            .map(|id| get_kind(store, id, ArtifactKind::Runtime))
            .transpose()?;
        let runtime_manifest = runtime_artifact
            .as_ref()
            .map(RuntimeManifest::from_artifact)
            .transpose()?;
        Ok(Self {
            strategy: get_kind(store, plan.base.strategy(), ArtifactKind::Strategy)?,
            events: plan.window.decode(dataset.content()).map_err(invalid)?,
            hypothesis: get_kind(store, plan.base.hypothesis(), ArtifactKind::Hypothesis)?,
            configuration: get_kind(
                store,
                plan.base.configuration(),
                ArtifactKind::Configuration,
            )?,
            runtime_manifest,
        })
    }

    fn execute(
        &self,
        plan: &SearchPlan,
        parameters: &Parameters,
        execute: &mut impl FnMut(&TrialInput<'_>) -> Result<BacktestReport, String>,
    ) -> Result<Vec<u8>, ResearchError> {
        let input = TrialInput {
            strategy: &self.strategy,
            events: &self.events,
            hypothesis: &self.hypothesis,
            configuration: &self.configuration,
            params: parameters,
            runtime: plan.base.runtime(),
            runtime_manifest: self.runtime_manifest.as_ref(),
            seed: plan.base.seed(),
            window: plan.window,
        };
        let outcome = plan.evaluate(execute(&input), &self.events)?;
        Ok(serde_json::to_vec(&outcome)?)
    }
}

struct PinnedTrialAdapter<'a, E> {
    executor: RefCell<&'a mut E>,
    runtime_manifest: RuntimeManifest,
    plan: &'a SearchPlan,
    parameters: &'a Parameters,
    fixed_configuration: &'a Artifact,
    events: &'a [MarketEvent],
}

impl<E: PinnedTrialExecutor> ResearchExecutor for PinnedTrialAdapter<'_, E> {
    fn runtime_manifest(&self) -> &RuntimeManifest {
        &self.runtime_manifest
    }

    fn execute(&self, resolved: &ResolvedExperiment) -> Result<Vec<u8>, String> {
        let manifest = resolved
            .runtime_manifest
            .as_ref()
            .ok_or_else(|| "resolved experiment omitted pinned runtime".to_owned())?;
        if manifest != &self.runtime_manifest
            || self.executor.borrow().runtime_manifest() != &self.runtime_manifest
        {
            return Err(
                "resolved runtime differs from the executor identity admitted for this trial"
                    .into(),
            );
        }
        let input = TrialInput {
            strategy: &resolved.strategy,
            events: self.events,
            hypothesis: &resolved.hypothesis,
            // The trial's immutable Experiment configuration is a wrapper
            // binding plan ID + parameter values. Preserve the established
            // TrialInput contract: the offline adapter receives the exact
            // retained fixed execution configuration and tuned parameters
            // separately, never the wrapper in place of fixed config.
            configuration: self.fixed_configuration,
            params: self.parameters,
            runtime: &resolved.runtime,
            runtime_manifest: Some(manifest),
            seed: resolved.seed,
            window: self.plan.window,
        };
        let result = self.executor.borrow_mut().execute_trial(&input);
        let outcome = self
            .plan
            .evaluate(result, self.events)
            .map_err(|error| error.to_string())?;
        serde_json::to_vec(&outcome).map_err(|error| error.to_string())
    }
}

#[derive(Serialize)]
struct TrialConfiguration<'a> {
    search_plan: &'a str,
    fixed_configuration: &'a str,
    parameters: &'a Parameters,
}

fn invalid(message: impl Into<String>) -> ResearchError {
    ResearchError::Invalid(message.into())
}

fn get_kind(
    store: &ResearchStore,
    id: &str,
    kind: ArtifactKind,
) -> Result<Artifact, ResearchError> {
    let artifact = store.get(id)?;
    if artifact.kind() != kind {
        return Err(ResearchError::WrongKind {
            expected: kind,
            actual: artifact.kind(),
        });
    }
    Ok(artifact)
}

fn retain(
    store: &ResearchStore,
    kind: ArtifactKind,
    name: &str,
    bytes: Vec<u8>,
) -> Result<String, ResearchError> {
    store.put(&Artifact::new(kind, name, "1", BTreeMap::new(), bytes)?)
}

impl SearchPlan {
    pub fn run(
        &self,
        store: &ResearchStore,
        mut execute: impl FnMut(&TrialInput<'_>) -> Result<BacktestReport, String>,
    ) -> Result<String, ResearchError> {
        if self.base.uses_pinned_runtime() {
            return Err(ResearchError::RuntimeIdentityRequired);
        }
        let combinations = self.grid.combinations().map_err(invalid)?;
        self.validate_assumptions()?;
        let inputs = ResolvedTraining::load(self, store)?;
        let plan_id = retain(
            store,
            ArtifactKind::Configuration,
            "constrained-search-plan",
            serde_json::to_vec(self)?,
        )?;
        let mut trials = Vec::with_capacity(combinations.len());
        for parameters in combinations {
            let config_id = retain(
                store,
                ArtifactKind::Configuration,
                "constrained-trial-config",
                serde_json::to_vec(&TrialConfiguration {
                    search_plan: &plan_id,
                    fixed_configuration: self.base.configuration(),
                    parameters: &parameters,
                })?,
            )?;
            let experiment = Experiment::new(
                self.base.strategy().to_owned(),
                self.base.dataset().to_owned(),
                self.base.hypothesis().to_owned(),
                config_id,
                self.base.runtime(),
                self.base.seed(),
            )?;
            let result_id = store.run(&experiment, |_| {
                inputs
                    .execute(self, &parameters, &mut execute)
                    .map_err(|error| error.to_string())
            })?;
            let receipt = store.inspect_result(&result_id)?;
            let outcome: TrialOutcome = serde_json::from_slice(receipt.output())?;
            let metrics = outcome.metrics();
            trials.push(TrialRecord {
                parameters,
                result_id,
                metrics,
                feasible: metrics.is_some_and(|metrics| self.constraints.accepts(metrics)),
            });
        }
        let metrics: Vec<_> = trials.iter().map(|trial| trial.metrics).collect();
        let receipt = SearchReceipt {
            plan_id,
            trials,
            pareto: pareto_front(&metrics, self.constraints),
        };
        retain(
            store,
            ArtifactKind::Result,
            "constrained-search-result",
            serde_json::to_vec(&receipt)?,
        )
    }

    /// Execute a version-2 search only after matching the executor's runtime
    /// manifest to the retained Runtime artifact. Each trial result is stored
    /// as a version-2 experiment with the same immutable runtime dependency.
    pub fn run_pinned(
        &self,
        store: &ResearchStore,
        executor: &mut impl PinnedTrialExecutor,
    ) -> Result<String, ResearchError> {
        if !self.base.uses_pinned_runtime() {
            return Err(ResearchError::RuntimeIdentityRequired);
        }
        let combinations = self.grid.combinations().map_err(invalid)?;
        self.validate_assumptions()?;
        let inputs = ResolvedTraining::load(self, store)?;
        let expected_runtime = inputs
            .runtime_manifest
            .as_ref()
            .ok_or(ResearchError::RuntimeIdentityRequired)?;
        if executor.runtime_manifest() != expected_runtime {
            return Err(ResearchError::RuntimeIdentityMismatch);
        }
        let runtime_id = self
            .base
            .runtime_artifact_id()
            .ok_or(ResearchError::RuntimeIdentityRequired)?;
        let plan_id = retain(
            store,
            ArtifactKind::Configuration,
            "constrained-search-plan",
            serde_json::to_vec(self)?,
        )?;
        let mut trials = Vec::with_capacity(combinations.len());
        for parameters in combinations {
            let config_id = retain(
                store,
                ArtifactKind::Configuration,
                "constrained-trial-config",
                serde_json::to_vec(&TrialConfiguration {
                    search_plan: &plan_id,
                    fixed_configuration: self.base.configuration(),
                    parameters: &parameters,
                })?,
            )?;
            let experiment = Experiment::new_with_runtime_artifact(
                self.base.strategy().to_owned(),
                self.base.dataset().to_owned(),
                self.base.hypothesis().to_owned(),
                config_id,
                runtime_id.to_owned(),
                self.base.seed(),
            )?;
            let adapter = PinnedTrialAdapter {
                executor: RefCell::new(executor),
                runtime_manifest: expected_runtime.clone(),
                plan: self,
                parameters: &parameters,
                fixed_configuration: &inputs.configuration,
                events: &inputs.events,
            };
            let result_id = store.run_pinned(&experiment, &adapter)?;
            let result = store.inspect_result(&result_id)?;
            let outcome: TrialOutcome = serde_json::from_slice(result.output())?;
            let metrics = outcome.metrics();
            trials.push(TrialRecord {
                parameters,
                result_id,
                metrics,
                feasible: metrics.is_some_and(|metrics| self.constraints.accepts(metrics)),
            });
        }
        let metrics: Vec<_> = trials.iter().map(|trial| trial.metrics).collect();
        let receipt = SearchReceipt {
            plan_id,
            trials,
            pareto: pareto_front(&metrics, self.constraints),
        };
        retain(
            store,
            ArtifactKind::Result,
            "constrained-search-result",
            serde_json::to_vec(&receipt)?,
        )
    }

    fn validate_assumptions(&self) -> Result<(), ResearchError> {
        self.constraints.validate().map_err(invalid)?;
        self.latency.validate().map_err(invalid)?;
        if self.fees.rates_by_venue.is_empty()
            || self.fees.rates_by_venue.values().any(|rates| {
                [rates.maker_bps, rates.taker_bps].iter().any(|bps| {
                    *bps < rust_decimal::Decimal::ZERO
                        || *bps >= rust_decimal::Decimal::from(10_000)
                })
            })
        {
            return Err(invalid("invalid expected fee rates"));
        }
        Ok(())
    }

    fn evaluate(
        &self,
        result: Result<BacktestReport, String>,
        events: &[MarketEvent],
    ) -> Result<TrialOutcome, ResearchError> {
        let Ok(report) = result else {
            // Keep a deterministic failure receipt, not arbitrary logs that
            // might contain credentials, random IDs or wall-clock timestamps.
            return Ok(TrialOutcome::Refused {
                reason: "evaluation_failed".into(),
                report: None,
            });
        };
        let metrics = Metrics {
            net_pnl: report.overall.total_pnl,
            drawdown: report.overall.max_drawdown,
            turnover: report.overall.turnover,
            trade_count: report.overall.trade_count,
        };
        let valid = metrics.valid()
            && report.simulated_fees.as_ref() == Some(&self.fees)
            && report.event_latency.as_ref().is_some_and(|latency| {
                latency.policy == self.latency && latency.regressing_events == 0
            })
            && report.replay_identity.is_some()
            && report.historical_dataset.as_ref().is_some_and(|verified| {
                verified.manifest.schema_version == OBSERVATION_SCHEMA
                    && verified.manifest.verify(events).is_ok()
                    && verified.event_count == events.len() as u64
            })
            && !report.equity_curve.is_empty()
            && report
                .equity_curve
                .iter()
                .all(|(at, _)| self.window.contains(at.timestamp_millis()))
            && report
                .trades
                .iter()
                .all(|fill| self.window.contains(fill.filled_at.timestamp_millis()));
        let mut value = report.versioned_output_value()?;
        value.sort_all_objects();
        Ok(if valid {
            TrialOutcome::Evaluated {
                metrics,
                report: value,
            }
        } else {
            TrialOutcome::Refused {
                reason: "report_assumptions_or_window_mismatch".into(),
                report: Some(value),
            }
        })
    }
}

impl SearchReceipt {
    /// Resolve the complete retained search closure, including unsuccessful
    /// and infeasible trials, before replaying any of them.
    pub fn load(
        store: &ResearchStore,
        result_id: &str,
    ) -> Result<(Self, SearchPlan), ResearchError> {
        let artifact = get_kind(store, result_id, ArtifactKind::Result)?;
        if artifact.name() != "constrained-search-result" {
            return Err(invalid("not a constrained search result"));
        }
        let receipt: Self = serde_json::from_slice(artifact.content())?;
        let plan_artifact = get_kind(store, &receipt.plan_id, ArtifactKind::Configuration)?;
        if plan_artifact.name() != "constrained-search-plan" {
            return Err(invalid("not a constrained search plan"));
        }
        let plan: SearchPlan = serde_json::from_slice(plan_artifact.content())?;
        let combinations = plan.grid.combinations().map_err(invalid)?;
        plan.validate_assumptions()?;
        if receipt.trials.len() != combinations.len() {
            return Err(ResearchError::Integrity);
        }
        // The original fixed config is a transitive input. Recheck the
        // retained training boundary even during inspection without execution.
        get_kind(
            store,
            plan.base.configuration(),
            ArtifactKind::Configuration,
        )?;
        let dataset = get_kind(store, plan.base.dataset(), ArtifactKind::Dataset)?;
        let events = plan.window.decode(dataset.content()).map_err(invalid)?;
        for (trial, parameters) in receipt.trials.iter().zip(combinations) {
            let result = store.inspect_result(&trial.result_id)?;
            let experiment = result.experiment();
            let config = get_kind(
                store,
                experiment.configuration(),
                ArtifactKind::Configuration,
            )?;
            let expected = serde_json::to_vec(&TrialConfiguration {
                search_plan: &receipt.plan_id,
                fixed_configuration: plan.base.configuration(),
                parameters: &parameters,
            })?;
            let outcome: TrialOutcome = serde_json::from_slice(result.output())?;
            // A receipt is content-addressed, not inherently authoritative.
            // Derive its metrics/eligibility from the retained report again.
            let recomputed = match &outcome {
                TrialOutcome::Evaluated { report, .. }
                | TrialOutcome::Refused {
                    report: Some(report),
                    ..
                } => plan.evaluate(Ok(serde_json::from_value(report.clone())?), &events)?,
                TrialOutcome::Refused { report: None, .. } => {
                    plan.evaluate(Err(String::new()), &events)?
                }
            };
            if outcome != recomputed
                || trial.parameters != parameters
                || config.name() != "constrained-trial-config"
                || config.content() != expected
                || experiment.strategy() != plan.base.strategy()
                || experiment.dataset() != plan.base.dataset()
                || experiment.hypothesis() != plan.base.hypothesis()
                || experiment.runtime() != plan.base.runtime()
                || experiment.uses_pinned_runtime() != plan.base.uses_pinned_runtime()
                || experiment.seed() != plan.base.seed()
                || trial.metrics != outcome.metrics()
                || trial.feasible != trial.metrics.is_some_and(|m| plan.constraints.accepts(m))
            {
                return Err(ResearchError::Integrity);
            }
        }
        let metrics: Vec<_> = receipt.trials.iter().map(|trial| trial.metrics).collect();
        if receipt.pareto != pareto_front(&metrics, plan.constraints) {
            return Err(ResearchError::Integrity);
        }
        Ok((receipt, plan))
    }

    /// Re-execute each retained trial without publishing any new artifacts.
    /// The complete selected closure is validated before invoking the executor.
    /// All outcomes (including failed and infeasible trials) must match exact
    /// retained output bytes. No holdout data is provided to the callback.
    pub fn replay_check(
        store: &ResearchStore,
        result_id: &str,
        mut execute: impl FnMut(&TrialInput<'_>) -> Result<BacktestReport, String>,
    ) -> Result<SearchReplayCheck, ResearchError> {
        let (receipt, plan) = Self::load(store, result_id)?;
        if plan.base.uses_pinned_runtime() {
            return Err(ResearchError::RuntimeIdentityRequired);
        }
        let inputs = ResolvedTraining::load(&plan, store)?;
        let mut trials = Vec::with_capacity(receipt.trials.len());
        for (index, trial) in receipt.trials.into_iter().enumerate() {
            let retained = store.inspect_result(&trial.result_id)?;
            let actual = inputs.execute(&plan, &trial.parameters, &mut execute)?;
            trials.push(TrialReplayCheck {
                index,
                result_id: trial.result_id,
                parameters: trial.parameters,
                matched: actual == retained.output(),
            });
        }
        Ok(SearchReplayCheck {
            result_id: result_id.to_owned(),
            plan_id: receipt.plan_id,
            trials,
        })
    }

    /// Re-execute a version-2 search using the same pinned executable identity
    /// for every retained trial. A divergent trial is reported without allowing
    /// later trials to change the selected source/runtime identity.
    pub fn replay_check_pinned(
        store: &ResearchStore,
        result_id: &str,
        executor: &mut impl PinnedTrialExecutor,
    ) -> Result<SearchReplayCheck, ResearchError> {
        let (receipt, plan) = Self::load(store, result_id)?;
        if !plan.base.uses_pinned_runtime() {
            return Err(ResearchError::RuntimeIdentityRequired);
        }
        let inputs = ResolvedTraining::load(&plan, store)?;
        let expected_runtime = inputs
            .runtime_manifest
            .as_ref()
            .ok_or(ResearchError::RuntimeIdentityRequired)?;
        if executor.runtime_manifest() != expected_runtime {
            return Err(ResearchError::RuntimeIdentityMismatch);
        }
        let mut trials = Vec::with_capacity(receipt.trials.len());
        for (index, trial) in receipt.trials.into_iter().enumerate() {
            let adapter = PinnedTrialAdapter {
                executor: RefCell::new(executor),
                runtime_manifest: expected_runtime.clone(),
                plan: &plan,
                parameters: &trial.parameters,
                fixed_configuration: &inputs.configuration,
                events: &inputs.events,
            };
            let matched = match store.verify_pinned(&trial.result_id, &adapter) {
                Ok(()) => true,
                Err(ResearchError::ReplayMismatch) => false,
                Err(error) => return Err(error),
            };
            trials.push(TrialReplayCheck {
                index,
                result_id: trial.result_id,
                parameters: trial.parameters,
                matched,
            });
        }
        Ok(SearchReplayCheck {
            result_id: result_id.to_owned(),
            plan_id: receipt.plan_id,
            trials,
        })
    }

    /// Verify exact version-2 retained trial outputs without mutating storage.
    pub fn verify_pinned(
        store: &ResearchStore,
        result_id: &str,
        executor: &mut impl PinnedTrialExecutor,
    ) -> Result<(), ResearchError> {
        if !Self::replay_check_pinned(store, result_id, executor)?.matched() {
            return Err(ResearchError::ReplayMismatch);
        }
        Ok(())
    }

    /// Verify exact retained trial outputs without mutating the artifact store.
    pub fn verify(
        store: &ResearchStore,
        result_id: &str,
        execute: impl FnMut(&TrialInput<'_>) -> Result<BacktestReport, String>,
    ) -> Result<(), ResearchError> {
        if !Self::replay_check(store, result_id, execute)?.matched() {
            return Err(ResearchError::ReplayMismatch);
        }
        Ok(())
    }

    /// Transfer a fully validated search closure to another trusted store.
    /// The selected aggregate is published last; failed writes may leave inputs.
    pub fn copy_to(
        store: &ResearchStore,
        result_id: &str,
        destination: &ResearchStore,
    ) -> Result<(), ResearchError> {
        let (receipt, plan) = Self::load(store, result_id)?;
        let mut input_ids = vec![
            plan.base.strategy().to_owned(),
            plan.base.dataset().to_owned(),
            plan.base.hypothesis().to_owned(),
            plan.base.configuration().to_owned(),
            receipt.plan_id.clone(),
        ];
        if let Some(runtime_id) = plan.base.runtime_artifact_id() {
            input_ids.push(runtime_id.to_owned());
        }
        for id in input_ids {
            destination.put(&store.get(&id)?)?;
        }
        for trial in &receipt.trials {
            store.copy_result_to(&trial.result_id, destination)?;
        }
        destination.put(&store.get(result_id)?)?;
        Self::load(destination, result_id)?;
        Ok(())
    }
}
