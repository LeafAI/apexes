use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
};

use apexes_backtest::{BacktestReport, EventLatencyPolicy, SimulatedFeeReport};
use apexes_research::{
    Artifact, ArtifactKind, Experiment, ResearchError, ResearchStore, RuntimeManifest,
};
use serde::{Deserialize, Serialize};

use crate::constrained::{
    ParameterGrid, Parameters, PinnedTrialExecutor, SearchPlan, SearchReceipt, SearchReplayCheck,
    TrialInput,
};

use super::{Period, Scenario, ValidationPlan};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Selection {
    pub training_result: String,
    pub parameters: Option<Parameters>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    Accepted,
    Rejected,
    NotEvaluated,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CaseResult {
    pub name: String,
    pub result: Option<String>,
    pub verdict: Verdict,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FoldResult {
    pub selection: Selection,
    pub forward: CaseResult,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ValidationReceipt {
    pub plan_id: String,
    pub folds: Vec<FoldResult>,
    pub final_selection: Selection,
    pub frozen_selection_id: String,
    pub holdout: CaseResult,
    pub stress: Vec<CaseResult>,
    pub verdict: Verdict,
}

/// Execution order is part of the validation contract. Distinguish a skipped
/// evaluation (no feasible retained selection) from a case blocked by divergence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReproductionStatus {
    Matched,
    Diverged,
    NotEvaluated,
    Blocked,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum ValidationStage {
    FoldTraining { index: usize },
    FoldForward { index: usize },
    FinalTraining,
    Holdout,
    Stress { index: usize, name: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StageReplayCheck {
    pub stage: ValidationStage,
    pub result_id: Option<String>,
    pub status: ReproductionStatus,
    pub search: Option<SearchReplayCheck>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ValidationReplayCheck {
    pub result_id: String,
    pub plan_id: String,
    pub frozen_selection_id: String,
    /// Original economic verdict, independent of reproduction success.
    pub retained_verdict: Verdict,
    pub stages: Vec<StageReplayCheck>,
}

impl ValidationReplayCheck {
    pub fn matched(&self) -> bool {
        !self.stages.is_empty()
            && self.stages.iter().all(|stage| {
                matches!(
                    stage.status,
                    ReproductionStatus::Matched | ReproductionStatus::NotEvaluated
                )
            })
    }
}

fn retain(
    store: &ResearchStore,
    kind: ArtifactKind,
    name: &str,
    value: &impl Serialize,
) -> Result<String, ResearchError> {
    store.put(&Artifact::new(
        kind,
        name,
        "1",
        BTreeMap::new(),
        serde_json::to_vec(value)?,
    )?)
}

fn load<T: serde::de::DeserializeOwned>(
    store: &ResearchStore,
    id: &str,
    kind: ArtifactKind,
    name: &str,
) -> Result<T, ResearchError> {
    let artifact = store.get(id)?;
    if artifact.kind() != kind || artifact.name() != name || artifact.revision() != "1" {
        return Err(ResearchError::Integrity);
    }
    Ok(serde_json::from_slice(artifact.content())?)
}

fn rebind(
    template: &SearchPlan,
    period: &Period,
    configuration: &str,
) -> Result<SearchPlan, ResearchError> {
    let mut plan = template.clone();
    plan.base = if let Some(runtime_id) = template.base.runtime_artifact_id() {
        Experiment::new_with_runtime_artifact(
            template.base.strategy().to_owned(),
            period.dataset.clone(),
            template.base.hypothesis().to_owned(),
            configuration.to_owned(),
            runtime_id.to_owned(),
            template.base.seed(),
        )?
    } else {
        Experiment::new(
            template.base.strategy().to_owned(),
            period.dataset.clone(),
            template.base.hypothesis().to_owned(),
            configuration.to_owned(),
            template.base.runtime(),
            template.base.seed(),
        )?
    };
    plan.window = period.window;
    Ok(plan)
}

/// The fixed rule uses only training metrics: highest net P&L, then
/// lowest drawdown, turnover, and canonical grid index. No forward
/// report can enter this ranking.
fn select(receipt: &SearchReceipt, result: String) -> Selection {
    let parameters = receipt
        .pareto
        .iter()
        .filter_map(|&i| {
            let trial = receipt.trials.get(i)?;
            let m = trial.metrics?;
            Some(((Reverse(m.net_pnl), m.drawdown, m.turnover, i), trial))
        })
        .min_by_key(|(key, _)| *key)
        .map(|(_, trial)| trial.parameters.clone());
    Selection {
        training_result: result,
        parameters,
    }
}

struct CaseSpec<'a> {
    name: &'a str,
    period: &'a Period,
    configuration: &'a str,
    fees: &'a SimulatedFeeReport,
    latency: EventLatencyPolicy,
}

impl ValidationPlan {
    fn training_plan(&self, period: &Period) -> Result<SearchPlan, ResearchError> {
        rebind(&self.template, period, self.template.base.configuration())
    }

    fn case_plan(
        &self,
        spec: &CaseSpec<'_>,
        parameters: &Parameters,
    ) -> Result<SearchPlan, ResearchError> {
        let mut plan = rebind(&self.template, spec.period, spec.configuration)?;
        // A singleton grid is evaluation, not another opportunity to tune.
        plan.grid = ParameterGrid {
            axes: parameters
                .iter()
                .map(|(key, value)| (key.clone(), vec![*value]))
                .collect(),
            max_trials: 1,
        };
        plan.constraints = self.acceptance.constraints;
        plan.fees = spec.fees.clone();
        plan.latency = spec.latency;
        Ok(plan)
    }

    fn baseline_case<'a>(&'a self, name: &'a str, period: &'a Period) -> CaseSpec<'a> {
        CaseSpec {
            name,
            period,
            configuration: self.template.base.configuration(),
            fees: &self.template.fees,
            latency: self.template.latency,
        }
    }

    fn scenario_case<'a>(&'a self, scenario: &'a Scenario) -> CaseSpec<'a> {
        match scenario {
            Scenario::Cost {
                name,
                configuration,
                fees,
                latency,
            } => CaseSpec {
                name,
                period: &self.holdout,
                configuration,
                fees,
                latency: *latency,
            },
            Scenario::Regime { name, period } => self.baseline_case(name, period),
        }
    }

    fn run_selection(
        &self,
        store: &ResearchStore,
        period: &Period,
        execute: &mut impl FnMut(&TrialInput<'_>) -> Result<BacktestReport, String>,
    ) -> Result<Selection, ResearchError> {
        let result = self.training_plan(period)?.run(store, execute)?;
        let (receipt, _) = SearchReceipt::load(store, &result)?;
        Ok(select(&receipt, result))
    }

    fn run_selection_pinned(
        &self,
        store: &ResearchStore,
        period: &Period,
        executor: &mut impl PinnedTrialExecutor,
    ) -> Result<Selection, ResearchError> {
        let result = self.training_plan(period)?.run_pinned(store, executor)?;
        let (receipt, _) = SearchReceipt::load(store, &result)?;
        Ok(select(&receipt, result))
    }

    fn case_verdict(&self, receipt: &SearchReceipt) -> Verdict {
        if receipt.trials.len() == 1
            && receipt.trials[0]
                .metrics
                .is_some_and(|m| self.acceptance.accepts(m))
        {
            Verdict::Accepted
        } else {
            Verdict::Rejected
        }
    }

    fn run_case(
        &self,
        store: &ResearchStore,
        spec: CaseSpec<'_>,
        selection: &Selection,
        execute: &mut impl FnMut(&TrialInput<'_>) -> Result<BacktestReport, String>,
    ) -> Result<CaseResult, ResearchError> {
        let Some(parameters) = &selection.parameters else {
            return Ok(CaseResult {
                name: spec.name.into(),
                result: None,
                verdict: Verdict::NotEvaluated,
            });
        };
        let result = self.case_plan(&spec, parameters)?.run(store, execute)?;
        let (receipt, _) = SearchReceipt::load(store, &result)?;
        Ok(CaseResult {
            name: spec.name.into(),
            result: Some(result),
            verdict: self.case_verdict(&receipt),
        })
    }

    fn run_case_pinned(
        &self,
        store: &ResearchStore,
        spec: CaseSpec<'_>,
        selection: &Selection,
        executor: &mut impl PinnedTrialExecutor,
    ) -> Result<CaseResult, ResearchError> {
        let Some(parameters) = &selection.parameters else {
            return Ok(CaseResult {
                name: spec.name.into(),
                result: None,
                verdict: Verdict::NotEvaluated,
            });
        };
        let result = self
            .case_plan(&spec, parameters)?
            .run_pinned(store, executor)?;
        let (receipt, _) = SearchReceipt::load(store, &result)?;
        Ok(CaseResult {
            name: spec.name.into(),
            result: Some(result),
            verdict: self.case_verdict(&receipt),
        })
    }

    /// Freeze the plan before running any executor. The final selection
    /// is retained before holdout or stress runs, and forward/holdout
    /// verdicts never change the precommitted search rule or parameters.
    pub fn run(
        &self,
        store: &ResearchStore,
        mut execute: impl FnMut(&TrialInput<'_>) -> Result<BacktestReport, String>,
    ) -> Result<String, ResearchError> {
        if self.template.base.uses_pinned_runtime() {
            return Err(ResearchError::RuntimeIdentityRequired);
        }
        self.validate(store)?;
        let plan_id = retain(
            store,
            ArtifactKind::Configuration,
            "walk-forward-plan",
            self,
        )?;
        let mut folds = Vec::with_capacity(self.folds.len());
        for fold in &self.folds {
            let selection = self.run_selection(store, &fold.training, &mut execute)?;
            let forward = self.run_case(
                store,
                self.baseline_case("forward", &fold.forward),
                &selection,
                &mut execute,
            )?;
            folds.push(FoldResult { selection, forward });
        }
        let final_selection = self.run_selection(store, &self.final_training, &mut execute)?;
        let frozen_selection_id = retain(
            store,
            ArtifactKind::Result,
            "walk-forward-frozen-selection",
            &(&plan_id, &final_selection),
        )?;
        let holdout = self.run_case(
            store,
            self.baseline_case("holdout", &self.holdout),
            &final_selection,
            &mut execute,
        )?;
        let mut stress = Vec::with_capacity(self.scenarios.len());
        for scenario in &self.scenarios {
            stress.push(self.run_case(
                store,
                self.scenario_case(scenario),
                &final_selection,
                &mut execute,
            )?);
        }
        let verdict = aggregate_verdict(&folds, &holdout, &stress);
        retain(
            store,
            ArtifactKind::Result,
            "walk-forward-result",
            &ValidationReceipt {
                plan_id,
                folds,
                final_selection,
                frozen_selection_id,
                holdout,
                stress,
                verdict,
            },
        )
    }

    /// Execute every chronological training/forward/final/holdout/stress stage
    /// with the same content-addressed runtime identity. The runtime is checked
    /// before plan publication and by each nested search before every trial.
    pub fn run_pinned(
        &self,
        store: &ResearchStore,
        executor: &mut impl PinnedTrialExecutor,
    ) -> Result<String, ResearchError> {
        if !self.template.base.uses_pinned_runtime() {
            return Err(ResearchError::RuntimeIdentityRequired);
        }
        self.validate(store)?;
        let runtime_id = self
            .template
            .base
            .runtime_artifact_id()
            .ok_or(ResearchError::RuntimeIdentityRequired)?;
        let runtime_artifact = store.get(runtime_id)?;
        let expected_runtime = RuntimeManifest::from_artifact(&runtime_artifact)?;
        if executor.runtime_manifest() != &expected_runtime {
            return Err(ResearchError::RuntimeIdentityMismatch);
        }

        let plan_id = retain(
            store,
            ArtifactKind::Configuration,
            "walk-forward-plan",
            self,
        )?;
        let mut folds = Vec::with_capacity(self.folds.len());
        for fold in &self.folds {
            let selection = self.run_selection_pinned(store, &fold.training, executor)?;
            let forward = self.run_case_pinned(
                store,
                self.baseline_case("forward", &fold.forward),
                &selection,
                executor,
            )?;
            folds.push(FoldResult { selection, forward });
        }
        let final_selection = self.run_selection_pinned(store, &self.final_training, executor)?;
        let frozen_selection_id = retain(
            store,
            ArtifactKind::Result,
            "walk-forward-frozen-selection",
            &(&plan_id, &final_selection),
        )?;
        // No holdout or stress observation reaches the evaluator before the
        // final training selection is frozen and retained above.
        let holdout = self.run_case_pinned(
            store,
            self.baseline_case("holdout", &self.holdout),
            &final_selection,
            executor,
        )?;
        let mut stress = Vec::with_capacity(self.scenarios.len());
        for scenario in &self.scenarios {
            stress.push(self.run_case_pinned(
                store,
                self.scenario_case(scenario),
                &final_selection,
                executor,
            )?);
        }
        let verdict = aggregate_verdict(&folds, &holdout, &stress);
        retain(
            store,
            ArtifactKind::Result,
            "walk-forward-result",
            &ValidationReceipt {
                plan_id,
                folds,
                final_selection,
                frozen_selection_id,
                holdout,
                stress,
                verdict,
            },
        )
    }

    fn inspect_selection(
        &self,
        store: &ResearchStore,
        period: &Period,
        selection: &Selection,
    ) -> Result<(), ResearchError> {
        let (receipt, plan) = SearchReceipt::load(store, &selection.training_result)?;
        if plan != self.training_plan(period)?
            || select(&receipt, selection.training_result.clone()) != *selection
        {
            return Err(ResearchError::Integrity);
        }
        Ok(())
    }

    fn inspect_case(
        &self,
        store: &ResearchStore,
        spec: CaseSpec<'_>,
        selection: &Selection,
        case: &CaseResult,
    ) -> Result<(), ResearchError> {
        if case.name != spec.name {
            return Err(ResearchError::Integrity);
        }
        match (&selection.parameters, &case.result) {
            (None, None) if case.verdict == Verdict::NotEvaluated => Ok(()),
            (Some(parameters), Some(result)) => {
                let (receipt, plan) = SearchReceipt::load(store, result)?;
                if plan != self.case_plan(&spec, parameters)?
                    || self.case_verdict(&receipt) != case.verdict
                {
                    return Err(ResearchError::Integrity);
                }
                Ok(())
            }
            _ => Err(ResearchError::Integrity),
        }
    }
}

fn aggregate_verdict(folds: &[FoldResult], holdout: &CaseResult, stress: &[CaseResult]) -> Verdict {
    if folds
        .iter()
        .all(|fold| fold.forward.verdict == Verdict::Accepted)
        && holdout.verdict == Verdict::Accepted
        && stress.iter().all(|case| case.verdict == Verdict::Accepted)
    {
        Verdict::Accepted
    } else {
        Verdict::Rejected
    }
}

impl ValidationReceipt {
    /// Verify every nested search closure and recompute selection and verdicts.
    pub fn load(
        store: &ResearchStore,
        result_id: &str,
    ) -> Result<(Self, ValidationPlan), ResearchError> {
        let receipt: Self = load(
            store,
            result_id,
            ArtifactKind::Result,
            "walk-forward-result",
        )?;
        let plan: ValidationPlan = load(
            store,
            &receipt.plan_id,
            ArtifactKind::Configuration,
            "walk-forward-plan",
        )?;
        plan.validate(store)?;
        if receipt.folds.len() != plan.folds.len() || receipt.stress.len() != plan.scenarios.len() {
            return Err(ResearchError::Integrity);
        }
        for (fold, result) in plan.folds.iter().zip(&receipt.folds) {
            plan.inspect_selection(store, &fold.training, &result.selection)?;
            plan.inspect_case(
                store,
                plan.baseline_case("forward", &fold.forward),
                &result.selection,
                &result.forward,
            )?;
        }
        plan.inspect_selection(store, &plan.final_training, &receipt.final_selection)?;
        let frozen: (String, Selection) = load(
            store,
            &receipt.frozen_selection_id,
            ArtifactKind::Result,
            "walk-forward-frozen-selection",
        )?;
        if frozen != (receipt.plan_id.clone(), receipt.final_selection.clone()) {
            return Err(ResearchError::Integrity);
        }
        plan.inspect_case(
            store,
            plan.baseline_case("holdout", &plan.holdout),
            &receipt.final_selection,
            &receipt.holdout,
        )?;
        for (scenario, case) in plan.scenarios.iter().zip(&receipt.stress) {
            plan.inspect_case(
                store,
                plan.scenario_case(scenario),
                &receipt.final_selection,
                case,
            )?;
        }
        if receipt.verdict != aggregate_verdict(&receipt.folds, &receipt.holdout, &receipt.stress) {
            return Err(ResearchError::Integrity);
        }
        Ok((receipt, plan))
    }

    fn stages(&self) -> Vec<(ValidationStage, Option<&str>)> {
        let mut stages = Vec::new();
        for (index, fold) in self.folds.iter().enumerate() {
            stages.push((
                ValidationStage::FoldTraining { index },
                Some(fold.selection.training_result.as_str()),
            ));
            stages.push((
                ValidationStage::FoldForward { index },
                fold.forward.result.as_deref(),
            ));
        }
        stages.push((
            ValidationStage::FinalTraining,
            Some(self.final_selection.training_result.as_str()),
        ));
        stages.push((ValidationStage::Holdout, self.holdout.result.as_deref()));
        for (index, case) in self.stress.iter().enumerate() {
            stages.push((
                ValidationStage::Stress {
                    index,
                    name: case.name.clone(),
                },
                case.result.as_deref(),
            ));
        }
        stages
    }

    /// Verify the complete selected closure, then replay in chronological
    /// execution order. Never expose later evaluation data after divergence.
    /// The structured result records blocked and originally skipped cases.
    pub fn replay_check(
        store: &ResearchStore,
        result_id: &str,
        mut execute: impl FnMut(&TrialInput<'_>) -> Result<BacktestReport, String>,
    ) -> Result<ValidationReplayCheck, ResearchError> {
        let (receipt, plan) = Self::load(store, result_id)?;
        if plan.template.base.uses_pinned_runtime() {
            return Err(ResearchError::RuntimeIdentityRequired);
        }
        let mut blocked = false;
        let mut stages = Vec::new();
        for (stage, id) in receipt.stages() {
            let (status, search) = match (blocked, id) {
                (_, None) => (ReproductionStatus::NotEvaluated, None),
                (true, Some(_)) => (ReproductionStatus::Blocked, None),
                (false, Some(id)) => {
                    let result = SearchReceipt::replay_check(store, id, &mut execute)?;
                    blocked = !result.matched();
                    (
                        if blocked {
                            ReproductionStatus::Diverged
                        } else {
                            ReproductionStatus::Matched
                        },
                        Some(result),
                    )
                }
            };
            stages.push(StageReplayCheck {
                stage,
                result_id: id.map(str::to_owned),
                status,
                search,
            });
        }
        Ok(ValidationReplayCheck {
            result_id: result_id.to_owned(),
            plan_id: receipt.plan_id,
            frozen_selection_id: receipt.frozen_selection_id,
            retained_verdict: receipt.verdict,
            stages,
        })
    }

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

    /// Replay every nested stage using the same pinned runtime. A divergent
    /// stage blocks all later stages, preserving the existing holdout firewall.
    pub fn replay_check_pinned(
        store: &ResearchStore,
        result_id: &str,
        executor: &mut impl PinnedTrialExecutor,
    ) -> Result<ValidationReplayCheck, ResearchError> {
        let (receipt, plan) = Self::load(store, result_id)?;
        if !plan.template.base.uses_pinned_runtime() {
            return Err(ResearchError::RuntimeIdentityRequired);
        }
        let runtime_id = plan
            .template
            .base
            .runtime_artifact_id()
            .ok_or(ResearchError::RuntimeIdentityRequired)?;
        let runtime = RuntimeManifest::from_artifact(&store.get(runtime_id)?)?;
        if executor.runtime_manifest() != &runtime {
            return Err(ResearchError::RuntimeIdentityMismatch);
        }
        let mut blocked = false;
        let mut stages = Vec::new();
        for (stage, id) in receipt.stages() {
            let (status, search) = match (blocked, id) {
                (_, None) => (ReproductionStatus::NotEvaluated, None),
                (true, Some(_)) => (ReproductionStatus::Blocked, None),
                (false, Some(id)) => {
                    let result = SearchReceipt::replay_check_pinned(store, id, executor)?;
                    blocked = !result.matched();
                    (
                        if blocked {
                            ReproductionStatus::Diverged
                        } else {
                            ReproductionStatus::Matched
                        },
                        Some(result),
                    )
                }
            };
            stages.push(StageReplayCheck {
                stage,
                result_id: id.map(str::to_owned),
                status,
                search,
            });
        }
        Ok(ValidationReplayCheck {
            result_id: result_id.to_owned(),
            plan_id: receipt.plan_id,
            frozen_selection_id: receipt.frozen_selection_id,
            retained_verdict: receipt.verdict,
            stages,
        })
    }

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

    /// Copy all selected validation inputs and nested search closures, including
    /// periods and stress configurations that were not evaluated. Verify all
    /// source evidence before writes and publish the final aggregate last.
    /// Failure can leave reusable inputs, not an atomic rollback.
    pub fn copy_to(
        store: &ResearchStore,
        result_id: &str,
        destination: &ResearchStore,
    ) -> Result<(), ResearchError> {
        let (receipt, plan) = Self::load(store, result_id)?;
        let base = &plan.template.base;
        let mut inputs = BTreeSet::from([
            base.strategy(),
            base.dataset(),
            base.hypothesis(),
            base.configuration(),
            receipt.plan_id.as_str(),
            plan.final_training.dataset.as_str(),
            plan.holdout.dataset.as_str(),
        ]);
        if let Some(runtime_id) = base.runtime_artifact_id() {
            inputs.insert(runtime_id);
        }
        for fold in &plan.folds {
            inputs.insert(&fold.training.dataset);
            inputs.insert(&fold.forward.dataset);
        }
        for scenario in &plan.scenarios {
            match scenario {
                Scenario::Cost { configuration, .. } => {
                    inputs.insert(configuration);
                }
                Scenario::Regime { period, .. } => {
                    inputs.insert(&period.dataset);
                }
            }
        }
        for id in inputs {
            destination.put(&store.get(id)?)?;
        }
        let mut copied = BTreeSet::new();
        for (_, id) in receipt.stages() {
            if let Some(id) = id
                && copied.insert(id)
            {
                SearchReceipt::copy_to(store, id, destination)?;
            }
        }
        destination.put(&store.get(&receipt.frozen_selection_id)?)?;
        destination.put(&store.get(result_id)?)?;
        Self::load(destination, result_id)?;
        Ok(())
    }
}
