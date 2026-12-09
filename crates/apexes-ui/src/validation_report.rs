//! Read-only, receipt-verified walk-forward validation report.
//! A retained verdict is not a promotion decision or proof of profitability.

use apexes_optimize::{
    constrained::{SearchReceipt, TrialRecord},
    walk_forward::{ValidationReceipt, Verdict},
};
use apexes_research::ResearchStore;
use std::collections::BTreeMap;

const SEARCH_PAGE_SIZE: usize = 100;

#[derive(Debug, Clone)]
pub struct ValidationReportModel {
    id: String,
    receipt: ValidationReceipt,
    searches: BTreeMap<String, SearchReceipt>,
}

impl ValidationReportModel {
    /// Loads the exact content-addressed result and verifies its complete
    /// plan, frozen selection, nested search receipts and recomputed verdict.
    pub fn load(store: &ResearchStore, id: &str) -> Result<Self, apexes_research::ResearchError> {
        let (receipt, _) = ValidationReceipt::load(store, id)?;
        let mut searches = BTreeMap::new();
        for search_id in search_ids(&receipt) {
            let (search, _) = SearchReceipt::load(store, &search_id)?;
            searches.insert(search_id, search);
        }
        Ok(Self {
            id: id.into(),
            receipt,
            searches,
        })
    }

    #[cfg(test)]
    fn from_verified(id: String, receipt: ValidationReceipt) -> Self {
        Self {
            id,
            receipt,
            searches: BTreeMap::new(),
        }
    }

    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn receipt(&self) -> &ValidationReceipt {
        &self.receipt
    }

    fn search(&self, id: &str) -> Option<&SearchReceipt> {
        self.searches.get(id)
    }

    fn search_page(&self, id: &str, page: usize) -> Option<&[TrialRecord]> {
        let trials = &self.search(id)?.trials;
        let start = page.checked_mul(SEARCH_PAGE_SIZE)?;
        if start >= trials.len() {
            return None;
        }
        Some(&trials[start..(start + SEARCH_PAGE_SIZE).min(trials.len())])
    }

    fn search_page_count(&self, id: &str) -> Option<usize> {
        let count = self.search(id)?.trials.len();
        Some(count.div_ceil(SEARCH_PAGE_SIZE).max(1))
    }
}

pub struct ValidationReportApp {
    model: ValidationReportModel,
    search_pages: BTreeMap<String, usize>,
}

impl ValidationReportApp {
    pub fn new(model: ValidationReportModel) -> Self {
        Self {
            model,
            search_pages: BTreeMap::new(),
        }
    }

    pub fn show(&mut self, ui: &mut egui::Ui) {
        let palette = crate::theme::palette_of(ui.ctx());
        let receipt = self.model.receipt();
        ui.heading("Retained walk-forward validation");
        ui.label("Exact immutable receipt closure verified; research-only evidence. No execution or promotion occurs.");
        ui.monospace(format!("Validation result: {}", self.model.id()));
        ui.monospace(format!("Plan: {}", receipt.plan_id));
        ui.monospace(format!(
            "Frozen final selection: {}",
            receipt.frozen_selection_id
        ));
        ui.horizontal(|ui| {
            ui.strong("Retained verdict:");
            ui.colored_label(
                verdict_color(&palette, receipt.verdict),
                verdict(receipt.verdict),
            );
        });
        ui.separator();
        ui.heading("Chronological folds");
        for (index, fold) in receipt.folds.iter().enumerate() {
            ui.collapsing(
                format!(
                    "Fold {} — forward {}",
                    index + 1,
                    verdict(fold.forward.verdict)
                ),
                |ui| {
                    ui.label(format!(
                        "Training search receipt: {}",
                        fold.selection.training_result
                    ));
                    show_search(
                        ui,
                        &self.model,
                        &mut self.search_pages,
                        &fold.selection.training_result,
                    );
                    match &fold.selection.parameters {
                        Some(parameters) => {
                            ui.monospace(format!("Frozen parameters: {parameters:?}"))
                        }
                        None => ui.label(
                            "No feasible training selection; forward stage was not evaluated.",
                        ),
                    };
                    ui.label(format!("Forward case: {}", fold.forward.name));
                    show_case(ui, &self.model, &mut self.search_pages, &fold.forward);
                },
            );
        }
        ui.separator();
        ui.heading("Final selection and holdout");
        ui.monospace(format!(
            "Final training search: {}",
            receipt.final_selection.training_result
        ));
        show_search(
            ui,
            &self.model,
            &mut self.search_pages,
            &receipt.final_selection.training_result,
        );
        match &receipt.final_selection.parameters {
            Some(parameters) => ui.monospace(format!("Frozen parameters: {parameters:?}")),
            None => ui.label("No feasible final training selection."),
        };
        show_case(ui, &self.model, &mut self.search_pages, &receipt.holdout);
        ui.separator();
        ui.heading("Stress and regime cases");
        for case in &receipt.stress {
            ui.collapsing(
                format!("{} — {}", case.name, verdict(case.verdict)),
                |ui| show_case(ui, &self.model, &mut self.search_pages, case),
            );
        }
        ui.separator();
        ui.label("Fold-forward, holdout and stress verdicts are reported separately. A rejected or not-evaluated stage is never presented as a pass; validation acceptance does not itself authorize strategy promotion.");
    }
}

fn search_ids(receipt: &ValidationReceipt) -> Vec<String> {
    let mut ids = Vec::new();
    for fold in &receipt.folds {
        ids.push(fold.selection.training_result.clone());
        if let Some(id) = &fold.forward.result {
            ids.push(id.clone());
        }
    }
    ids.push(receipt.final_selection.training_result.clone());
    if let Some(id) = &receipt.holdout.result {
        ids.push(id.clone());
    }
    ids.extend(receipt.stress.iter().filter_map(|case| case.result.clone()));
    ids.sort();
    ids.dedup();
    ids
}

fn show_search(
    ui: &mut egui::Ui,
    model: &ValidationReportModel,
    pages: &mut BTreeMap<String, usize>,
    id: &str,
) {
    let Some(search) = model.search(id) else {
        return;
    };
    let total = search.trials.len();
    let page_count = model.search_page_count(id).unwrap_or(1);
    let page = pages.entry(id.to_owned()).or_default();
    *page = (*page).min(page_count - 1);
    ui.collapsing(format!("Retained search metrics — {total} trials"), |ui| {
        ui.label(pareto_summary(&search.pareto));
        ui.horizontal(|ui| {
            if ui
                .add_enabled(*page > 0, egui::Button::new("Previous trials"))
                .clicked()
            {
                *page -= 1;
            }
            if ui
                .add_enabled(*page + 1 < page_count, egui::Button::new("Next trials"))
                .clicked()
            {
                *page += 1;
            }
            ui.label(format!(
                "Page {} of {page_count} · at most {SEARCH_PAGE_SIZE} rows",
                *page + 1
            ));
        });
        let selected_page = *page;
        let rows = model.search_page(id, selected_page).unwrap_or_default();
        let start = selected_page * SEARCH_PAGE_SIZE;
        egui::Grid::new(format!("walk-forward-search-{id}"))
            .striped(true)
            .show(ui, |ui| {
                for heading in [
                    "Trial",
                    "Net P&L",
                    "Drawdown",
                    "Turnover",
                    "Trades",
                    "Feasible",
                    "Pareto",
                    "Parameters",
                    "Result",
                ] {
                    ui.strong(heading);
                }
                ui.end_row();
                for (index, trial) in rows.iter().enumerate() {
                    let global_index = start + index;
                    ui.label(global_index.to_string());
                    if let Some(metrics) = trial.metrics {
                        ui.label(crate::number_format::amount(metrics.net_pnl));
                        ui.label(crate::number_format::amount(metrics.drawdown));
                        ui.label(crate::number_format::amount(metrics.turnover));
                        ui.label(metrics.trade_count.to_string());
                    } else {
                        for _ in 0..4 {
                            ui.label("—");
                        }
                    }
                    ui.label(if trial.feasible { "yes" } else { "no" });
                    ui.label(if search.pareto.contains(&global_index) {
                        "yes"
                    } else {
                        "no"
                    });
                    ui.monospace(format_parameters(&trial.parameters));
                    ui.monospace(short_id(&trial.result_id));
                    ui.end_row();
                }
            });
    });
}

fn pareto_summary(pareto: &[usize]) -> String {
    if pareto.is_empty() {
        return "Pareto frontier: none".into();
    }
    const MAX_SHOWN: usize = 16;
    let shown: Vec<String> = pareto
        .iter()
        .take(MAX_SHOWN)
        .map(|index| format!("#{index}"))
        .collect();
    if pareto.len() > MAX_SHOWN {
        format!(
            "Pareto frontier ({} trials): {}, …",
            pareto.len(),
            shown.join(", ")
        )
    } else {
        format!(
            "Pareto frontier ({} trials): {}",
            pareto.len(),
            shown.join(", ")
        )
    }
}

fn format_parameters(parameters: &BTreeMap<String, rust_decimal::Decimal>) -> String {
    if parameters.is_empty() {
        return "—".into();
    }
    parameters
        .iter()
        .map(|(key, value)| format!("{key}={}", crate::number_format::amount(*value)))
        .collect::<Vec<_>>()
        .join(", ")
}

fn short_id(id: &str) -> String {
    if id.is_empty() {
        "—".into()
    } else {
        id.chars().take(12).collect()
    }
}

fn verdict(value: Verdict) -> &'static str {
    match value {
        Verdict::Accepted => "Accepted",
        Verdict::Rejected => "Rejected",
        Verdict::NotEvaluated => "Not evaluated",
    }
}

fn verdict_color(palette: &crate::theme::Palette, value: Verdict) -> egui::Color32 {
    match value {
        Verdict::Accepted => palette.good,
        Verdict::Rejected => palette.danger,
        Verdict::NotEvaluated => palette.muted,
    }
}

fn show_case(
    ui: &mut egui::Ui,
    model: &ValidationReportModel,
    pages: &mut BTreeMap<String, usize>,
    case: &apexes_optimize::walk_forward::CaseResult,
) {
    ui.label(format!("Case: {} — {}", case.name, verdict(case.verdict)));
    if let Some(id) = &case.result {
        ui.monospace(format!("Exact result receipt: {id}"));
        show_search(ui, model, pages, id);
    } else {
        ui.label("No result receipt was produced.");
    }
}

impl eframe::App for ValidationReportApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        crate::theme::page(ui, |ui| {
            egui::ScrollArea::vertical().show(ui, |ui| {
                self.show(ui);
            });
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_optimize::walk_forward::{CaseResult, FoldResult, Selection};

    #[test]
    fn retained_trial_metrics_are_paginated_to_a_bounded_viewport() {
        use apexes_optimize::constrained::{Metrics, SearchReceipt, TrialRecord};
        use rust_decimal::Decimal;
        let receipt = ValidationReceipt {
            plan_id: "plan".into(),
            folds: vec![],
            final_selection: Selection {
                training_result: "search".into(),
                parameters: None,
            },
            frozen_selection_id: "frozen".into(),
            holdout: CaseResult {
                name: "holdout".into(),
                result: None,
                verdict: Verdict::NotEvaluated,
            },
            stress: vec![],
            verdict: Verdict::NotEvaluated,
        };
        let mut model = ValidationReportModel::from_verified("validation".into(), receipt);
        model.searches.insert(
            "search".into(),
            SearchReceipt {
                plan_id: "search-plan".into(),
                trials: (0..250)
                    .map(|index| TrialRecord {
                        parameters: BTreeMap::new(),
                        result_id: format!("trial-{index}"),
                        metrics: Some(Metrics {
                            net_pnl: Decimal::from(index),
                            drawdown: Decimal::ZERO,
                            turnover: Decimal::ONE,
                            trade_count: index as u64,
                        }),
                        feasible: true,
                    })
                    .collect(),
                pareto: vec![],
            },
        );
        assert_eq!(model.search_page("search", 0).unwrap().len(), 100);
        assert_eq!(model.search_page("search", 1).unwrap().len(), 100);
        assert_eq!(model.search_page("search", 2).unwrap().len(), 50);
        assert!(model.search_page("search", 3).is_none());
        assert_eq!(model.search_page_count("search"), Some(3));
    }

    #[test]
    fn loader_rejects_unverified_or_wrongly_typed_walk_forward_receipts() {
        use apexes_research::{Artifact, ArtifactKind, ResearchStore};
        use std::collections::BTreeMap;

        let root = std::env::temp_dir().join(format!("apexes-wf-report-{}", uuid::Uuid::new_v4()));
        let store = ResearchStore::new(&root).unwrap();
        let wrong_name = Artifact::new(
            ArtifactKind::Result,
            "ordinary-result",
            "1",
            BTreeMap::new(),
            b"{}".to_vec(),
        )
        .unwrap();
        let id = store.put(&wrong_name).unwrap();
        assert!(ValidationReportModel::load(&store, &id).is_err());
        let malformed = Artifact::new(
            ArtifactKind::Result,
            "walk-forward-result",
            "1",
            BTreeMap::new(),
            b"{}".to_vec(),
        )
        .unwrap();
        let id = store.put(&malformed).unwrap();
        assert!(ValidationReportModel::load(&store, &id).is_err());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn renders_all_walk_forward_stages_without_promoting_verdicts() {
        let receipt = ValidationReceipt {
            plan_id: "plan-id".into(),
            folds: vec![FoldResult {
                selection: Selection {
                    training_result: "training-id".into(),
                    parameters: None,
                },
                forward: CaseResult {
                    name: "forward".into(),
                    result: None,
                    verdict: Verdict::NotEvaluated,
                },
            }],
            final_selection: Selection {
                training_result: "final-training".into(),
                parameters: None,
            },
            frozen_selection_id: "frozen-id".into(),
            holdout: CaseResult {
                name: "holdout".into(),
                result: None,
                verdict: Verdict::NotEvaluated,
            },
            stress: vec![CaseResult {
                name: "high-cost".into(),
                result: Some("stress-id".into()),
                verdict: Verdict::Rejected,
            }],
            verdict: Verdict::Rejected,
        };
        let model = ValidationReportModel::from_verified("validation-id".into(), receipt);
        let mut harness =
            egui_kittest::Harness::builder().build_eframe(|_cc| ValidationReportApp::new(model));
        harness.step();
    }

    #[test]
    fn formats_pareto_frontier_parameters_and_renders_themes() {
        use apexes_optimize::constrained::{Metrics, SearchReceipt, TrialRecord};
        use egui_kittest::kittest::Queryable;
        use rust_decimal_macros::dec;

        assert_eq!(pareto_summary(&[]), "Pareto frontier: none");
        assert_eq!(
            pareto_summary(&[0, 3]),
            "Pareto frontier (2 trials): #0, #3"
        );
        assert!(pareto_summary(&(0..20).collect::<Vec<_>>()).ends_with(", …"));

        let mut params = BTreeMap::new();
        params.insert("fast".into(), dec!(5.00000000));
        params.insert("slow".into(), dec!(20.50000000));
        assert_eq!(format_parameters(&params), "fast=5, slow=20.5");
        assert_eq!(format_parameters(&BTreeMap::new()), "—");
        assert_eq!(short_id(""), "—");
        assert_eq!(short_id("0123456789abcdef"), "0123456789ab");

        for visuals in [egui::Visuals::light(), egui::Visuals::dark()] {
            let receipt = ValidationReceipt {
                plan_id: "plan-id".into(),
                folds: vec![],
                final_selection: Selection {
                    training_result: "search-id".into(),
                    parameters: Some(params.clone()),
                },
                frozen_selection_id: "frozen-id".into(),
                holdout: CaseResult {
                    name: "holdout".into(),
                    result: None,
                    verdict: Verdict::Accepted,
                },
                stress: vec![],
                verdict: Verdict::Accepted,
            };
            let mut model = ValidationReportModel::from_verified("validation-id".into(), receipt);
            model.searches.insert(
                "search-id".into(),
                SearchReceipt {
                    plan_id: "search-plan".into(),
                    trials: vec![TrialRecord {
                        parameters: params.clone(),
                        result_id: "abcdef0123456789".into(),
                        metrics: Some(Metrics {
                            net_pnl: dec!(12.34000000),
                            drawdown: dec!(0.05000000),
                            turnover: dec!(3.00000000),
                            trade_count: 4,
                        }),
                        feasible: true,
                    }],
                    pareto: vec![0],
                },
            );
            let mut harness = egui_kittest::Harness::builder().build_eframe(move |cc| {
                cc.egui_ctx.set_visuals(visuals.clone());
                ValidationReportApp::new(model)
            });
            harness.step();
            assert!(
                harness
                    .query_all_by_label_contains("Accepted")
                    .next()
                    .is_some()
            );
        }
    }
}
