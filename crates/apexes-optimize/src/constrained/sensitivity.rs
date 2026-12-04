//! Descriptive, training-only sensitivity of a selected retained grid point.
//! No strategy invocation, holdout inspection, automatic selection or promotion.
use super::{Constraints, Metrics, ParameterGrid, Parameters, SearchReceipt, TrialRecord};
use apexes_research::{ResearchError, ResearchStore};
use rust_decimal::Decimal;
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TrialStatus {
    Refused,
    Infeasible,
    Feasible,
}

impl TrialStatus {
    fn of(trial: &TrialRecord) -> Self {
        match trial.metrics {
            None => Self::Refused,
            Some(_) if trial.feasible => Self::Feasible,
            Some(_) => Self::Infeasible,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    Lower,
    Upper,
}

/// Objective relation is defined only between feasible evaluated trials.
/// Trade count is a feasibility constraint, not an additional objective.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectiveRelation {
    NeighborDominates,
    SelectedDominates,
    EqualObjectives,
    TradeOff,
}

impl ObjectiveRelation {
    fn compare(selected: Metrics, neighbor: Metrics) -> Self {
        let at_least_as_good = |a: Metrics, b: Metrics| {
            a.net_pnl >= b.net_pnl && a.drawdown <= b.drawdown && a.turnover <= b.turnover
        };
        match (
            at_least_as_good(neighbor, selected),
            at_least_as_good(selected, neighbor),
        ) {
            (true, true) => Self::EqualObjectives,
            (true, false) => Self::NeighborDominates,
            (false, true) => Self::SelectedDominates,
            (false, false) => Self::TradeOff,
        }
    }
}

/// Neighbor minus selected. Each overflowing Decimal subtraction remains
/// unavailable; it is never saturated or replaced by zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct MetricDeltas {
    pub net_pnl: Option<Decimal>,
    pub drawdown: Option<Decimal>,
    pub turnover: Option<Decimal>,
    /// A signed i128 exactly represents the difference of two u64 counts.
    pub trade_count: i128,
}

impl MetricDeltas {
    fn between(selected: Metrics, neighbor: Metrics) -> Self {
        Self {
            net_pnl: neighbor.net_pnl.checked_sub(selected.net_pnl),
            drawdown: neighbor.drawdown.checked_sub(selected.drawdown),
            turnover: neighbor.turnover.checked_sub(selected.turnover),
            trade_count: i128::from(neighbor.trade_count) - i128::from(selected.trade_count),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Neighbor {
    pub direction: Direction,
    pub trial_index: usize,
    pub result_id: String,
    pub axis_value: Decimal,
    pub axis_delta: Option<Decimal>,
    pub status: TrialStatus,
    pub on_pareto_front: bool,
    pub metrics: Option<Metrics>,
    pub deltas: Option<MetricDeltas>,
    pub objective_relation: Option<ObjectiveRelation>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AxisNeighborhood {
    pub axis: String,
    pub selected_value: Decimal,
    pub lower: Option<Neighbor>,
    pub upper: Option<Neighbor>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SensitivityReview {
    pub schema_version: u32,
    pub kind: &'static str,
    pub search_result_id: String,
    pub plan_id: String,
    pub selected_trial_index: usize,
    pub selected_trial: TrialRecord,
    pub selected_on_pareto_front: bool,
    pub constraints: Constraints,
    pub pinned_runtime: bool,
    pub axes: Vec<AxisNeighborhood>,
    pub neighbor_count: usize,
    pub feasible_neighbors: usize,
    pub infeasible_neighbors: usize,
    pub refused_neighbors: usize,
    pub dominating_neighbors: usize,
    pub dominated_neighbors: usize,
    pub equal_objective_neighbors: usize,
    pub trade_off_neighbors: usize,
    pub retained_training_closure_verified: bool,
    pub strategy_reexecuted: bool,
    pub holdout_evaluated: bool,
    pub optimum_certified: bool,
    pub promotion_authorized: bool,
    pub deployment_authorized: bool,
}

/// The result ID and trial index are explicit selections. Load the complete
/// retained training closure, including all refused and infeasible trials,
/// through the existing verifier before producing any review.
pub fn review_selected_trial(
    store: &ResearchStore,
    result_id: &str,
    trial_index: usize,
) -> Result<SensitivityReview, ResearchError> {
    let (receipt, plan) = SearchReceipt::load(store, result_id)?;
    summarize(
        result_id,
        &receipt,
        &plan.grid,
        plan.constraints,
        plan.base.uses_pinned_runtime(),
        trial_index,
    )
}

/// Canonical grid enumeration is mixed radix with the last sorted axis
/// varying fastest. Compute the immediate neighbor index by its stride;
/// never interpolate, search for the next feasible point or skip a refusal.
fn summarize(
    result_id: &str,
    receipt: &SearchReceipt,
    grid: &ParameterGrid,
    constraints: Constraints,
    pinned_runtime: bool,
    index: usize,
) -> Result<SensitivityReview, ResearchError> {
    let selected = receipt.trials.get(index).ok_or(ResearchError::Integrity)?;
    let count = receipt.trials.len();
    let mut stride = count;
    let mut axes = Vec::with_capacity(grid.axes.len());
    for (name, axis) in &grid.axes {
        let mut values = axis.clone();
        values.sort();
        if values.is_empty() || !stride.is_multiple_of(values.len()) {
            return Err(ResearchError::Integrity);
        }
        stride /= values.len();
        if stride == 0 {
            return Err(ResearchError::Integrity);
        }
        let position = (index / stride) % values.len();
        let value = *selected
            .parameters
            .get(name)
            .ok_or(ResearchError::Integrity)?;
        if value != values[position] {
            return Err(ResearchError::Integrity);
        }
        let neighbor = |direction: Direction,
                        neighbor_index: usize,
                        next_value: Decimal|
         -> Result<Neighbor, ResearchError> {
            let trial = receipt
                .trials
                .get(neighbor_index)
                .ok_or(ResearchError::Integrity)?;
            let mut expected: Parameters = selected.parameters.clone();
            expected.insert(name.clone(), next_value);
            if trial.parameters != expected {
                return Err(ResearchError::Integrity);
            }
            let deltas = selected
                .metrics
                .zip(trial.metrics)
                .map(|(a, b)| MetricDeltas::between(a, b));
            let relation = if selected.feasible && trial.feasible {
                Some(ObjectiveRelation::compare(
                    selected.metrics.ok_or(ResearchError::Integrity)?,
                    trial.metrics.ok_or(ResearchError::Integrity)?,
                ))
            } else {
                None
            };
            Ok(Neighbor {
                direction,
                trial_index: neighbor_index,
                result_id: trial.result_id.clone(),
                axis_value: next_value.normalize(),
                axis_delta: next_value.checked_sub(value),
                status: TrialStatus::of(trial),
                on_pareto_front: receipt.pareto.binary_search(&neighbor_index).is_ok(),
                metrics: trial.metrics,
                deltas,
                objective_relation: relation,
            })
        };
        let lower = if position == 0 {
            None
        } else {
            Some(neighbor(
                Direction::Lower,
                index - stride,
                values[position - 1],
            )?)
        };
        let upper = if position + 1 == values.len() {
            None
        } else {
            Some(neighbor(
                Direction::Upper,
                index + stride,
                values[position + 1],
            )?)
        };
        axes.push(AxisNeighborhood {
            axis: name.clone(),
            selected_value: value,
            lower,
            upper,
        });
    }
    if stride != 1 {
        return Err(ResearchError::Integrity);
    }
    let mut review = SensitivityReview {
        schema_version: 1,
        kind: "retained_training_grid_sensitivity",
        search_result_id: result_id.to_owned(),
        plan_id: receipt.plan_id.clone(),
        selected_trial_index: index,
        selected_trial: selected.clone(),
        selected_on_pareto_front: receipt.pareto.binary_search(&index).is_ok(),
        constraints,
        pinned_runtime,
        axes,
        neighbor_count: 0,
        feasible_neighbors: 0,
        infeasible_neighbors: 0,
        refused_neighbors: 0,
        dominating_neighbors: 0,
        dominated_neighbors: 0,
        equal_objective_neighbors: 0,
        trade_off_neighbors: 0,
        retained_training_closure_verified: true,
        strategy_reexecuted: false,
        holdout_evaluated: false,
        optimum_certified: false,
        promotion_authorized: false,
        deployment_authorized: false,
    };
    for neighbor in review
        .axes
        .iter()
        .flat_map(|axis| [&axis.lower, &axis.upper])
        .flatten()
    {
        review.neighbor_count += 1;
        match neighbor.status {
            TrialStatus::Feasible => review.feasible_neighbors += 1,
            TrialStatus::Infeasible => review.infeasible_neighbors += 1,
            TrialStatus::Refused => review.refused_neighbors += 1,
        }
        match neighbor.objective_relation {
            Some(ObjectiveRelation::NeighborDominates) => review.dominating_neighbors += 1,
            Some(ObjectiveRelation::SelectedDominates) => review.dominated_neighbors += 1,
            Some(ObjectiveRelation::EqualObjectives) => review.equal_objective_neighbors += 1,
            Some(ObjectiveRelation::TradeOff) => review.trade_off_neighbors += 1,
            None => {}
        }
    }
    Ok(review)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constrained::pareto_front;
    use rust_decimal_macros::dec;
    use std::collections::BTreeMap;

    fn constraints() -> Constraints {
        Constraints {
            max_drawdown: dec!(10),
            max_turnover: dec!(100),
            min_trades: 1,
        }
    }

    fn metrics(pnl: i64, drawdown: i64, turnover: i64, trade_count: u64) -> Option<Metrics> {
        Some(Metrics {
            net_pnl: Decimal::from(pnl),
            drawdown: Decimal::from(drawdown),
            turnover: Decimal::from(turnover),
            trade_count,
        })
    }

    fn receipt(
        grid: &ParameterGrid,
        values: Vec<Option<Metrics>>,
        limits: Constraints,
    ) -> SearchReceipt {
        let combinations = grid.combinations().unwrap();
        assert_eq!(combinations.len(), values.len());
        let pareto = pareto_front(&values, limits);
        let trials = combinations
            .into_iter()
            .zip(values)
            .enumerate()
            .map(|(i, (parameters, metrics))| TrialRecord {
                parameters,
                result_id: format!("trial-{i}"),
                metrics,
                feasible: metrics.is_some_and(|m| limits.accepts(m)),
            })
            .collect();
        SearchReceipt {
            plan_id: "fixture-plan".into(),
            trials,
            pareto,
        }
    }

    fn grid() -> ParameterGrid {
        ParameterGrid {
            axes: BTreeMap::from([
                ("a".into(), vec![dec!(90), dec!(-1), dec!(10)]),
                ("b".into(), vec![dec!(2), dec!(1), dec!(8)]),
                ("fixed".into(), vec![dec!(0)]),
            ]),
            max_trials: 9,
        }
    }

    fn fixture() -> SearchReceipt {
        receipt(
            &grid(),
            vec![
                metrics(0, 4, 40, 1),
                metrics(8, 2, 30, 2),
                metrics(0, 4, 40, 1),
                None,
                metrics(5, 3, 40, 1),
                metrics(5, 3, 40, 7),
                metrics(0, 4, 40, 1),
                metrics(9, 11, 40, 1),
                metrics(0, 4, 40, 1),
            ],
            constraints(),
        )
    }

    fn review(index: usize) -> SensitivityReview {
        summarize(
            "fixture-search",
            &fixture(),
            &grid(),
            constraints(),
            true,
            index,
        )
        .unwrap()
    }

    #[test]
    fn interior_neighbors_match_one_axis_only_and_keep_refusals() {
        let result = review(4);
        assert_eq!(result.selected_trial_index, 4);
        assert_eq!(
            result
                .axes
                .iter()
                .map(|a| a.axis.as_str())
                .collect::<Vec<_>>(),
            ["a", "b", "fixed"]
        );
        let a = &result.axes[0];
        let b = &result.axes[1];
        assert_eq!(a.selected_value, dec!(10));
        assert_eq!(a.lower.as_ref().unwrap().trial_index, 1);
        assert_eq!(a.upper.as_ref().unwrap().trial_index, 7);
        assert_eq!(b.lower.as_ref().unwrap().trial_index, 3);
        assert_eq!(b.upper.as_ref().unwrap().trial_index, 5);
        assert!(result.axes[2].lower.is_none() && result.axes[2].upper.is_none());
        assert_eq!(a.lower.as_ref().unwrap().axis_delta, Some(dec!(-11)));
        assert_eq!(a.upper.as_ref().unwrap().axis_delta, Some(dec!(80)));
        assert_eq!(result.neighbor_count, 4);
        assert_eq!(result.feasible_neighbors, 2);
        assert_eq!(result.infeasible_neighbors, 1);
        assert_eq!(result.refused_neighbors, 1);
        assert_eq!(result.dominating_neighbors, 1);
        assert_eq!(result.equal_objective_neighbors, 1);
        assert_eq!(result.dominated_neighbors, 0);
        assert_eq!(result.trade_off_neighbors, 0);
        let refused = b.lower.as_ref().unwrap();
        assert_eq!(refused.status, TrialStatus::Refused);
        assert!(refused.deltas.is_none() && refused.objective_relation.is_none());
        let infeasible = a.upper.as_ref().unwrap();
        assert_eq!(infeasible.status, TrialStatus::Infeasible);
        assert!(infeasible.deltas.is_some() && infeasible.objective_relation.is_none());
        assert_eq!(b.upper.as_ref().unwrap().deltas.unwrap().trade_count, 6);
        assert!(!result.selected_on_pareto_front);
        assert!(a.lower.as_ref().unwrap().on_pareto_front);
    }

    #[test]
    fn boundaries_do_not_wrap_or_select_next_feasible_point() {
        let first = review(0);
        assert!(first.axes.iter().all(|axis| axis.lower.is_none()));
        assert_eq!(first.axes[0].upper.as_ref().unwrap().trial_index, 3);
        assert_eq!(first.axes[1].upper.as_ref().unwrap().trial_index, 1);
        let last = review(8);
        assert!(last.axes.iter().all(|axis| axis.upper.is_none()));
        assert_eq!(last.axes[0].lower.as_ref().unwrap().trial_index, 5);
        assert_eq!(last.axes[1].lower.as_ref().unwrap().trial_index, 7);
    }

    #[test]
    fn refused_or_infeasible_anchor_has_no_feasible_objective_comparison() {
        for index in [3, 7] {
            let result = review(index);
            assert_eq!(
                result.feasible_neighbors + result.infeasible_neighbors + result.refused_neighbors,
                result.neighbor_count
            );
            for neighbor in result
                .axes
                .iter()
                .flat_map(|axis| [&axis.lower, &axis.upper])
                .flatten()
            {
                assert!(neighbor.objective_relation.is_none());
                assert_eq!(
                    neighbor.deltas.is_some(),
                    index == 7 && neighbor.metrics.is_some()
                );
            }
        }
    }

    #[test]
    fn objective_relations_ignore_trade_count_but_respect_constraints() {
        let selected = metrics(5, 3, 20, 2).unwrap();
        for (other, expected) in [
            (metrics(5, 3, 20, 100), ObjectiveRelation::EqualObjectives),
            (metrics(6, 3, 20, 1), ObjectiveRelation::NeighborDominates),
            (metrics(5, 4, 20, 1), ObjectiveRelation::SelectedDominates),
            (metrics(6, 4, 20, 1), ObjectiveRelation::TradeOff),
            (metrics(5, 3, 21, 1), ObjectiveRelation::SelectedDominates),
            (metrics(5, 3, 19, 1), ObjectiveRelation::NeighborDominates),
        ] {
            assert_eq!(
                ObjectiveRelation::compare(selected, other.unwrap()),
                expected
            );
        }
    }

    #[test]
    fn checked_delta_overflow_never_fabricates_numeric_values() {
        let grid = ParameterGrid {
            axes: BTreeMap::from([("a".into(), vec![Decimal::MIN, Decimal::MAX])]),
            max_trials: 2,
        };
        let metrics = vec![
            Some(Metrics {
                net_pnl: Decimal::MIN,
                drawdown: Decimal::ZERO,
                turnover: Decimal::ZERO,
                trade_count: 1,
            }),
            Some(Metrics {
                net_pnl: Decimal::MAX,
                drawdown: Decimal::ZERO,
                turnover: Decimal::ONE,
                trade_count: u64::MAX,
            }),
        ];
        let receipt = receipt(&grid, metrics, constraints());
        let result = summarize("fixture-search", &receipt, &grid, constraints(), false, 0).unwrap();
        let neighbor = result.axes[0].upper.as_ref().unwrap();
        assert_eq!(neighbor.axis_delta, None);
        let deltas = neighbor.deltas.unwrap();
        assert_eq!(deltas.net_pnl, None);
        assert_eq!(deltas.drawdown, Some(Decimal::ZERO));
        assert_eq!(deltas.turnover, Some(Decimal::ONE));
        assert_eq!(deltas.trade_count, i128::from(u64::MAX) - 1);
        assert_eq!(
            neighbor.objective_relation,
            Some(ObjectiveRelation::TradeOff)
        );
    }

    #[test]
    fn singleton_grid_has_no_neighbors_and_no_optimality_claim() {
        let grid = ParameterGrid {
            axes: BTreeMap::from([("a".into(), vec![dec!(1)])]),
            max_trials: 1,
        };
        let receipt = receipt(&grid, vec![metrics(1, 1, 1, 1)], constraints());
        let result = summarize("fixture-search", &receipt, &grid, constraints(), false, 0).unwrap();
        assert_eq!(result.neighbor_count, 0);
        assert!(result.selected_on_pareto_front);
        assert!(!result.optimum_certified);
        assert!(result.axes[0].lower.is_none() && result.axes[0].upper.is_none());
    }

    #[test]
    fn invalid_selected_index_and_wrong_grid_order_refused() {
        let grid = grid();
        let mut receipt = fixture();
        assert!(
            summarize(
                "fixture-search",
                &receipt,
                &grid,
                constraints(),
                false,
                usize::MAX
            )
            .is_err()
        );
        receipt.trials.swap(1, 2);
        assert!(summarize("fixture-search", &receipt, &grid, constraints(), false, 4).is_err());
    }

    #[test]
    fn maximum_grid_neighborhood_is_bounded_and_matches_independent_reference() {
        let grid = ParameterGrid {
            axes: (0..12)
                .map(|index| (format!("p{index:02}"), vec![dec!(0), dec!(1)]))
                .collect(),
            max_trials: 4096,
        };
        let receipt = receipt(&grid, vec![metrics(1, 1, 1, 1); 4096], constraints());
        for index in [0, 1, 1234, 4095] {
            let result = summarize(
                "fixture-search",
                &receipt,
                &grid,
                constraints(),
                false,
                index,
            )
            .unwrap();
            assert_eq!(result.neighbor_count, 12);
            assert_eq!(result.equal_objective_neighbors, 12);
            for axis in &result.axes {
                let neighbor = axis.lower.as_ref().or(axis.upper.as_ref()).unwrap();
                let mut expected = receipt.trials[index].parameters.clone();
                expected.insert(axis.axis.clone(), Decimal::ONE - axis.selected_value);
                assert_eq!(receipt.trials[neighbor.trial_index].parameters, expected);
                assert_eq!(
                    receipt
                        .trials
                        .iter()
                        .position(|trial| trial.parameters == expected),
                    Some(neighbor.trial_index)
                );
            }
        }
    }

    #[test]
    fn receipt_is_deterministic_and_carries_no_execution_or_promotion_claim() {
        let a = review(4);
        let b = review(4);
        assert_eq!(
            serde_json::to_vec(&a).unwrap(),
            serde_json::to_vec(&b).unwrap()
        );
        let value = serde_json::to_value(a).unwrap();
        assert_eq!(value["retained_training_closure_verified"], true);
        for key in [
            "strategy_reexecuted",
            "holdout_evaluated",
            "optimum_certified",
            "promotion_authorized",
            "deployment_authorized",
        ] {
            assert_eq!(value[key], false);
        }
    }
}
