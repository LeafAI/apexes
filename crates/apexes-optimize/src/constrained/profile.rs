//! Descriptive feasibility profile of one explicitly selected training-grid axis.
use super::{Constraints, Metrics, ParameterGrid, SearchReceipt};
use apexes_research::{ResearchError, ResearchStore};
use rust_decimal::Decimal;
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct MetricRange<T> {
    pub min: T,
    pub max: T,
}

impl<T: Copy + Ord> MetricRange<T> {
    fn new(value: T) -> Self {
        Self {
            min: value,
            max: value,
        }
    }

    fn observe(&mut self, value: T) {
        self.min = self.min.min(value);
        self.max = self.max.max(value);
    }
}

/// Independent extrema, not a synthetic achievable objective vector.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct MetricRanges {
    pub net_pnl: MetricRange<Decimal>,
    pub drawdown: MetricRange<Decimal>,
    pub turnover: MetricRange<Decimal>,
    pub trade_count: MetricRange<u64>,
}

impl MetricRanges {
    fn observe(slot: &mut Option<Self>, m: Metrics) {
        if let Some(ranges) = slot {
            ranges.net_pnl.observe(m.net_pnl);
            ranges.drawdown.observe(m.drawdown);
            ranges.turnover.observe(m.turnover);
            ranges.trade_count.observe(m.trade_count);
        } else {
            *slot = Some(Self {
                net_pnl: MetricRange::new(m.net_pnl),
                drawdown: MetricRange::new(m.drawdown),
                turnover: MetricRange::new(m.turnover),
                trade_count: MetricRange::new(m.trade_count),
            });
        }
    }
}

/// Exclusive violation patterns. Refused trials never enter these counts.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Violations {
    pub drawdown_only: usize,
    pub turnover_only: usize,
    pub trades_only: usize,
    pub drawdown_and_turnover: usize,
    pub drawdown_and_trades: usize,
    pub turnover_and_trades: usize,
    pub all_three: usize,
}

impl Violations {
    pub fn total(self) -> usize {
        self.drawdown_only
            + self.turnover_only
            + self.trades_only
            + self.drawdown_and_turnover
            + self.drawdown_and_trades
            + self.turnover_and_trades
            + self.all_three
    }

    fn observe(&mut self, m: Metrics, constraints: Constraints) {
        match (
            m.drawdown > constraints.max_drawdown,
            m.turnover > constraints.max_turnover,
            m.trade_count < constraints.min_trades,
        ) {
            (true, false, false) => self.drawdown_only += 1,
            (false, true, false) => self.turnover_only += 1,
            (false, false, true) => self.trades_only += 1,
            (true, true, false) => self.drawdown_and_turnover += 1,
            (true, false, true) => self.drawdown_and_trades += 1,
            (false, true, true) => self.turnover_and_trades += 1,
            (true, true, true) => self.all_three += 1,
            (false, false, false) => {}
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct FeasibilitySummary {
    pub trials: usize,
    pub refused: usize,
    pub infeasible: usize,
    pub feasible: usize,
    /// Membership in the entire retained grid's Pareto front, not a
    /// newly computed conditional front within this group.
    pub on_global_pareto_front: usize,
    pub violations: Violations,
    pub evaluated_ranges: Option<MetricRanges>,
    pub feasible_ranges: Option<MetricRanges>,
}

impl FeasibilitySummary {
    fn observe(
        &mut self,
        metrics: Option<Metrics>,
        feasible: bool,
        on_front: bool,
        constraints: Constraints,
    ) {
        self.trials += 1;
        if on_front {
            self.on_global_pareto_front += 1;
        }
        if let Some(metrics) = metrics {
            MetricRanges::observe(&mut self.evaluated_ranges, metrics);
            if feasible {
                self.feasible += 1;
                MetricRanges::observe(&mut self.feasible_ranges, metrics);
            } else {
                self.infeasible += 1;
                self.violations.observe(metrics, constraints);
            }
        } else {
            self.refused += 1;
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AxisLevelProfile {
    pub value: Decimal,
    pub summary: FeasibilitySummary,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AxisProfile {
    pub schema_version: u32,
    pub kind: &'static str,
    pub search_result_id: String,
    pub plan_id: String,
    pub pinned_runtime: bool,
    pub axis: String,
    pub constraints: Constraints,
    pub trials_per_level: usize,
    pub overall: FeasibilitySummary,
    pub levels: Vec<AxisLevelProfile>,
    pub retained_training_closure_verified: bool,
    pub strategy_reexecuted: bool,
    pub holdout_evaluated: bool,
    pub optimum_certified: bool,
    pub promotion_authorized: bool,
    pub deployment_authorized: bool,
}

/// Resolve all retained trials and their actual report-derived metrics
/// before describing one caller-selected axis. No new search is executed.
pub fn profile_selected_axis(
    store: &ResearchStore,
    result_id: &str,
    axis: &str,
) -> Result<AxisProfile, ResearchError> {
    let (receipt, plan) = SearchReceipt::load(store, result_id)?;
    summarize(
        result_id,
        &receipt,
        &plan.grid,
        plan.constraints,
        plan.base.uses_pinned_runtime(),
        axis,
    )
}

fn summarize(
    result_id: &str,
    receipt: &SearchReceipt,
    grid: &ParameterGrid,
    constraints: Constraints,
    pinned_runtime: bool,
    axis: &str,
) -> Result<AxisProfile, ResearchError> {
    let values = grid.axes.get(axis).ok_or(ResearchError::Integrity)?;
    if values.is_empty()
        || !receipt.trials.len().is_multiple_of(values.len())
        || receipt.trials.is_empty()
    {
        return Err(ResearchError::Integrity);
    }
    let mut groups: BTreeMap<_, FeasibilitySummary> = values
        .iter()
        .map(|v| (v.normalize(), FeasibilitySummary::default()))
        .collect();
    if groups.len() != values.len() {
        return Err(ResearchError::Integrity);
    }
    let trials_per_level = receipt.trials.len() / values.len();
    let mut overall = FeasibilitySummary::default();
    for (index, trial) in receipt.trials.iter().enumerate() {
        let value = trial.parameters.get(axis).ok_or(ResearchError::Integrity)?;
        let group = groups.get_mut(value).ok_or(ResearchError::Integrity)?;
        let on_front = receipt.pareto.binary_search(&index).is_ok();
        if trial.metrics.is_some_and(|m| !m.valid())
            || trial.feasible != trial.metrics.is_some_and(|m| constraints.accepts(m))
            || (on_front && !trial.feasible)
        {
            return Err(ResearchError::Integrity);
        }
        for summary in [&mut overall, group] {
            summary.observe(trial.metrics, trial.feasible, on_front, constraints);
        }
    }
    if groups.values().any(|s| s.trials != trials_per_level)
        || overall.on_global_pareto_front != receipt.pareto.len()
    {
        return Err(ResearchError::Integrity);
    }
    Ok(AxisProfile {
        schema_version: 1,
        kind: "retained_training_axis_feasibility",
        search_result_id: result_id.into(),
        plan_id: receipt.plan_id.clone(),
        pinned_runtime,
        axis: axis.into(),
        constraints,
        trials_per_level,
        overall,
        levels: groups
            .into_iter()
            .map(|(value, summary)| AxisLevelProfile { value, summary })
            .collect(),
        retained_training_closure_verified: true,
        strategy_reexecuted: false,
        holdout_evaluated: false,
        optimum_certified: false,
        promotion_authorized: false,
        deployment_authorized: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constrained::{TrialRecord, pareto_front};
    use rust_decimal_macros::dec;

    const LIMITS: Constraints = Constraints {
        max_drawdown: dec!(2),
        max_turnover: dec!(10),
        min_trades: 3,
    };

    fn metric(mask: usize, pnl: Decimal) -> Metrics {
        Metrics {
            net_pnl: pnl,
            drawdown: if mask & 1 != 0 { dec!(3) } else { dec!(2) },
            turnover: if mask & 2 != 0 { dec!(11) } else { dec!(10) },
            trade_count: if mask & 4 != 0 { 2 } else { 3 },
        }
    }

    fn grid(a: Vec<Decimal>, b: Vec<Decimal>) -> ParameterGrid {
        ParameterGrid {
            axes: BTreeMap::from([("a".into(), a), ("b".into(), b)]),
            max_trials: 4096,
        }
    }

    fn receipt(grid: &ParameterGrid, metrics: Vec<Option<Metrics>>) -> SearchReceipt {
        let combinations = grid.combinations().unwrap();
        assert_eq!(combinations.len(), metrics.len());
        let pareto = pareto_front(&metrics, LIMITS);
        SearchReceipt {
            plan_id: "fixture-plan".into(),
            trials: combinations
                .into_iter()
                .zip(metrics)
                .enumerate()
                .map(|(index, (parameters, metrics))| TrialRecord {
                    parameters,
                    result_id: format!("trial-{index}"),
                    metrics,
                    feasible: metrics.is_some_and(|m| LIMITS.accepts(m)),
                })
                .collect(),
            pareto,
        }
    }

    fn summarize_axis(r: &SearchReceipt, g: &ParameterGrid, axis: &str) -> AxisProfile {
        summarize("fixture-result", r, g, LIMITS, false, axis).unwrap()
    }

    #[test]
    fn all_exclusive_constraint_patterns_and_refusal_reconcile() {
        let g = grid(vec![dec!(1)], (0..9).map(Decimal::from).collect());
        let mut values: Vec<_> = (0..8).map(|m| Some(metric(m, dec!(-1)))).collect();
        values.push(None);
        let r = receipt(&g, values);
        let p = summarize_axis(&r, &g, "a");
        assert_eq!(p.overall.trials, 9);
        assert_eq!(p.overall.refused, 1);
        assert_eq!(p.overall.feasible, 1);
        assert_eq!(p.overall.infeasible, 7);
        assert_eq!(p.overall.on_global_pareto_front, 1);
        assert_eq!(
            p.overall.violations,
            Violations {
                drawdown_only: 1,
                turnover_only: 1,
                trades_only: 1,
                drawdown_and_turnover: 1,
                drawdown_and_trades: 1,
                turnover_and_trades: 1,
                all_three: 1,
            }
        );
        assert_eq!(p.overall.violations.total(), p.overall.infeasible);
        assert_eq!(p.levels[0].summary, p.overall);
        assert_eq!(p.trials_per_level, 9);
    }

    #[test]
    fn conditional_levels_are_sorted_and_global_front_is_not_recomputed() {
        let g = grid(vec![dec!(3), dec!(1), dec!(2)], vec![dec!(20), dec!(10)]);
        let r = receipt(
            &g,
            vec![
                Some(metric(0, dec!(1))),
                Some(metric(0, dec!(2))),
                None,
                Some(metric(1, dec!(100))),
                Some(metric(0, dec!(9))),
                Some(metric(0, dec!(9))),
            ],
        );
        let p = summarize_axis(&r, &g, "a");
        assert_eq!(
            p.levels.iter().map(|l| l.value).collect::<Vec<_>>(),
            vec![dec!(1), dec!(2), dec!(3)]
        );
        assert_eq!(p.levels[0].summary.feasible, 2);
        assert_eq!(p.levels[0].summary.on_global_pareto_front, 0);
        assert_eq!(p.levels[1].summary.refused, 1);
        assert_eq!(p.levels[1].summary.infeasible, 1);
        assert_eq!(p.levels[2].summary.on_global_pareto_front, 2);
        let p = summarize_axis(&r, &g, "b");
        assert_eq!(p.trials_per_level, 3);
        assert_eq!(p.levels[0].summary.refused, 1);
        assert_eq!(p.levels[1].summary.infeasible, 1);
        assert_eq!(p.levels[0].summary.on_global_pareto_front, 1);
        assert_eq!(p.levels[1].summary.on_global_pareto_front, 1);
    }

    #[test]
    fn evaluated_and_feasible_extrema_remain_separate() {
        let g = grid(vec![dec!(1)], vec![dec!(0), dec!(1), dec!(2), dec!(3)]);
        let r = receipt(
            &g,
            vec![
                Some(metric(0, Decimal::MIN)),
                Some(metric(0, dec!(-5))),
                Some(metric(7, Decimal::MAX)),
                None,
            ],
        );
        let p = summarize_axis(&r, &g, "a");
        let evaluated = p.overall.evaluated_ranges.unwrap();
        let feasible = p.overall.feasible_ranges.unwrap();
        assert_eq!(
            evaluated.net_pnl,
            MetricRange {
                min: Decimal::MIN,
                max: Decimal::MAX
            }
        );
        assert_eq!(
            feasible.net_pnl,
            MetricRange {
                min: Decimal::MIN,
                max: dec!(-5)
            }
        );
        assert_eq!(evaluated.drawdown.max, dec!(3));
        assert_eq!(evaluated.turnover.max, dec!(11));
        assert_eq!(evaluated.trade_count.min, 2);
        assert_eq!(feasible.trade_count.min, 3);
    }

    #[test]
    fn unavailable_ranges_are_not_zero_filled() {
        let g = grid(vec![dec!(0), dec!(1)], vec![dec!(0)]);
        let r = receipt(&g, vec![None, Some(metric(7, dec!(0)))]);
        let p = summarize_axis(&r, &g, "a");
        assert_eq!(p.levels[0].summary.evaluated_ranges, None);
        assert_eq!(p.levels[0].summary.feasible_ranges, None);
        assert_eq!(p.levels[1].summary.feasible_ranges, None);
        assert_eq!(
            p.levels[1].summary.evaluated_ranges.unwrap().net_pnl.min,
            Decimal::ZERO
        );
        assert_eq!(p.overall.feasible_ranges, None);
        assert_eq!(p.overall.on_global_pareto_front, 0);
    }

    #[test]
    fn mismatched_axis_and_invalid_trial_states_are_refused() {
        let g = grid(vec![dec!(0), dec!(1)], vec![dec!(0)]);
        let r = receipt(&g, vec![None, Some(metric(0, dec!(1)))]);
        assert!(summarize("id", &r, &g, LIMITS, false, "missing").is_err());
        let mut bad = r.clone();
        bad.trials[0].feasible = true;
        assert!(summarize("id", &bad, &g, LIMITS, false, "a").is_err());
        let mut bad = r.clone();
        bad.pareto.insert(0, 0);
        assert!(summarize("id", &bad, &g, LIMITS, false, "a").is_err());
        let mut bad = r.clone();
        bad.trials[0].parameters.insert("a".into(), dec!(1));
        assert!(summarize("id", &bad, &g, LIMITS, false, "a").is_err());
        let mut bad = r.clone();
        bad.trials[1].parameters.remove("a");
        assert!(summarize("id", &bad, &g, LIMITS, false, "a").is_err());
    }

    #[test]
    fn maximum_grid_keeps_every_level_and_refusal() {
        let g = grid((0..4096).rev().map(Decimal::from).collect(), vec![dec!(0)]);
        let r = receipt(&g, vec![None; 4096]);
        let p = summarize_axis(&r, &g, "a");
        assert_eq!(p.levels.len(), 4096);
        assert_eq!(p.trials_per_level, 1);
        assert_eq!(p.overall.refused, 4096);
        assert_eq!(p.levels[4095].value, dec!(4095));
        assert!(p.levels.iter().all(|l| l.summary.refused == 1));
        assert_eq!(p, summarize_axis(&r, &g, "a"));
        assert!(!p.holdout_evaluated && !p.optimum_certified && !p.strategy_reexecuted);
        assert!(!p.promotion_authorized && !p.deployment_authorized);
    }
}
