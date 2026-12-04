use std::collections::BTreeSet;

use apexes_backtest::{EventLatencyPolicy, SimulatedFeeReport};
use apexes_research::{ArtifactKind, ResearchError, ResearchStore};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::constrained::{Constraints, Metrics, SearchPlan, TrainingWindow};

/// Independently retained chronological observation window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Period {
    pub dataset: String,
    pub window: TrainingWindow,
}

impl Period {
    pub(super) fn validate(&self, store: &ResearchStore) -> Result<(), ResearchError> {
        let artifact = store.get(&self.dataset)?;
        if artifact.kind() != ArtifactKind::Dataset {
            return Err(ResearchError::Invalid("expected dataset artifact".into()));
        }
        self.window
            .decode(artifact.content())
            .map_err(ResearchError::Invalid)?;
        Ok(())
    }
}

/// Training may expand or roll, but each forward period is strictly unseen
/// relative to its own training window and previous forward periods.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Fold {
    pub training: Period,
    pub forward: Period,
}

/// All cases must meet the precommitted acceptance policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Acceptance {
    pub constraints: Constraints,
    pub min_net_pnl: Decimal,
}

impl Acceptance {
    pub(super) fn accepts(self, metrics: Metrics) -> bool {
        self.constraints.accepts(metrics) && metrics.net_pnl >= self.min_net_pnl
    }
}

/// Stress uses a separately retained period, or the exact final holdout
/// under increased cost/latency. No stress result participates in tuning.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Scenario {
    Cost {
        name: String,
        configuration: String,
        fees: SimulatedFeeReport,
        latency: EventLatencyPolicy,
    },
    Regime {
        name: String,
        period: Period,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ValidationPlan {
    pub template: SearchPlan,
    pub folds: Vec<Fold>,
    pub final_training: Period,
    pub holdout: Period,
    pub scenarios: Vec<Scenario>,
    pub acceptance: Acceptance,
    pub embargo_ms: i64,
    pub max_evaluations: usize,
}

fn separated(first: TrainingWindow, second: TrainingWindow, embargo: i64) -> bool {
    first
        .end_ms
        .checked_add(embargo)
        .is_some_and(|end| end <= second.start_ms)
}

fn invalid(reason: &str) -> ResearchError {
    ResearchError::Invalid(reason.into())
}

impl ValidationPlan {
    pub(super) fn validate(&self, store: &ResearchStore) -> Result<(), ResearchError> {
        // Walk-forward's version-1 stage executor has not yet gained a
        // runtime-attesting API. Do not downgrade a version-2 template while
        // rebinding per-period experiments; keep this boundary fail-closed.
        if self.template.base.uses_pinned_runtime() {
            return Err(ResearchError::RuntimeIdentityRequired);
        }
        let grid = self
            .template
            .grid
            .combinations()
            .map_err(ResearchError::Invalid)?;
        if self.folds.is_empty()
            || self.folds.len() > 32
            || self.scenarios.len() > 32
            || self.embargo_ms < 0
            || self.acceptance.constraints.max_drawdown < Decimal::ZERO
            || self.acceptance.constraints.max_turnover < Decimal::ZERO
            || !(1..=8192).contains(&self.max_evaluations)
            || (self.folds.len() + 1) * (grid.len() + 1) + self.scenarios.len()
                > self.max_evaluations
        {
            return Err(invalid("invalid validation bounds"));
        }
        if self.template.base.dataset() != self.final_training.dataset
            || self.template.window != self.final_training.window
        {
            return Err(invalid("template must bind final training"));
        }
        let mut prior: Option<&Fold> = None;
        for fold in &self.folds {
            fold.training.validate(store)?;
            fold.forward.validate(store)?;
            if !separated(fold.training.window, fold.forward.window, self.embargo_ms)
                || !separated(fold.forward.window, self.holdout.window, self.embargo_ms)
                || prior.is_some_and(|p| {
                    p.forward.window.end_ms > fold.forward.window.start_ms
                        || p.training.window.start_ms > fold.training.window.start_ms
                        || p.training.window.end_ms > fold.training.window.end_ms
                })
            {
                return Err(invalid("invalid chronological fold"));
            }
            prior = Some(fold);
        }
        self.final_training.validate(store)?;
        self.holdout.validate(store)?;
        if !separated(
            self.final_training.window,
            self.holdout.window,
            self.embargo_ms,
        ) || prior.is_some_and(|p| self.final_training.window.end_ms < p.forward.window.end_ms)
        {
            return Err(invalid("invalid final training/holdout boundary"));
        }
        let mut names = BTreeSet::new();
        let mut has_cost = false;
        let mut last_regime = self.holdout.window;
        for scenario in &self.scenarios {
            let name = match scenario {
                Scenario::Cost {
                    name,
                    configuration,
                    fees,
                    latency,
                } => {
                    has_cost = true;
                    let baseline = &self.template.fees.rates_by_venue;
                    let stress = &fees.rates_by_venue;
                    let config = store.get(configuration)?;
                    if config.kind() != ArtifactKind::Configuration
                        || configuration == self.template.base.configuration()
                        || baseline.keys().ne(stress.keys())
                        || latency.delay_ms < self.template.latency.delay_ms
                        || baseline.iter().any(|(venue, rate)| {
                            let candidate = &stress[venue];
                            candidate.maker_bps < rate.maker_bps
                                || candidate.taker_bps < rate.taker_bps
                                || candidate.maker_bps >= Decimal::from(10_000)
                                || candidate.taker_bps >= Decimal::from(10_000)
                        })
                        || (fees == &self.template.fees && latency == &self.template.latency)
                    {
                        return Err(invalid("cost stress must worsen pinned assumptions"));
                    }
                    name
                }
                Scenario::Regime { name, period } => {
                    period.validate(store)?;
                    // Regimes are separate unseen periods, never training or
                    // a renamed copy of the final holdout.
                    if !separated(last_regime, period.window, self.embargo_ms) {
                        return Err(invalid("regime overlaps or regresses"));
                    }
                    last_regime = period.window;
                    name
                }
            };
            if name.trim().is_empty() || name.len() > 128 || !names.insert(name) {
                return Err(invalid("invalid or duplicate scenario name"));
            }
        }
        if !has_cost || last_regime == self.holdout.window {
            return Err(invalid("cost and regime stress are both required"));
        }
        Ok(())
    }
}
