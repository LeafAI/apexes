use std::collections::BTreeMap;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

pub type Parameters = BTreeMap<String, Decimal>;

/// Deliberately bounded exhaustive search; no randomized or implicit axes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParameterGrid {
    pub axes: BTreeMap<String, Vec<Decimal>>,
    pub max_trials: usize,
}

impl ParameterGrid {
    pub fn combinations(&self) -> Result<Vec<Parameters>, String> {
        if self.axes.is_empty()
            || self.axes.len() > 32
            || !(1..=4096).contains(&self.max_trials)
        {
            return Err("invalid grid bounds".into());
        }
        let mut count = 1usize;
        for (name, values) in &self.axes {
            if name.is_empty()
                || name.len() > 128
                || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                || values.is_empty()
            {
                return Err("invalid parameter axis".into());
            }
            count = count
                .checked_mul(values.len())
                .filter(|count| *count <= self.max_trials)
                .ok_or("grid exceeds trial budget")?;
            let mut unique = values.clone();
            unique.sort();
            unique.dedup();
            if unique.len() != values.len() {
                return Err("duplicate parameter value".into());
            }
        }
        let mut combinations = vec![Parameters::new()];
        for (name, values) in &self.axes {
            let mut values = values.clone();
            values.sort();
            let mut next = Vec::with_capacity(combinations.len() * values.len());
            for existing in &combinations {
                for value in &values {
                    let mut params = existing.clone();
                    params.insert(name.clone(), value.normalize());
                    next.push(params);
                }
            }
            combinations = next;
        }
        Ok(combinations)
    }
}

/// All currency-valued metrics must share the same quote unit across trials.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Metrics {
    pub net_pnl: Decimal,
    pub drawdown: Decimal,
    pub turnover: Decimal,
    pub trade_count: u64,
}

impl Metrics {
    pub(super) fn valid(self) -> bool {
        self.drawdown >= Decimal::ZERO && self.turnover >= Decimal::ZERO
    }

    fn dominates(self, other: Self) -> bool {
        self.net_pnl >= other.net_pnl
            && self.drawdown <= other.drawdown
            && self.turnover <= other.turnover
            && (self.net_pnl > other.net_pnl
                || self.drawdown < other.drawdown
                || self.turnover < other.turnover)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Constraints {
    pub max_drawdown: Decimal,
    pub max_turnover: Decimal,
    pub min_trades: u64,
}

impl Constraints {
    pub(super) fn validate(self) -> Result<(), String> {
        if self.max_drawdown < Decimal::ZERO || self.max_turnover < Decimal::ZERO {
            return Err("negative constraint".into());
        }
        Ok(())
    }

    pub fn accepts(self, metrics: Metrics) -> bool {
        metrics.valid()
            && metrics.drawdown <= self.max_drawdown
            && metrics.turnover <= self.max_turnover
            && metrics.trade_count >= self.min_trades
    }
}

/// Return original trial indexes, in canonical trial order. Equal objective
/// vectors are retained, not arbitrarily collapsed to a single winner.
pub fn pareto_front(metrics: &[Option<Metrics>], constraints: Constraints) -> Vec<usize> {
    metrics
        .iter()
        .enumerate()
        .filter_map(|(i, metric)| {
            let metric = (*metric).filter(|m| constraints.accepts(*m))?;
            let dominated = metrics
                .iter()
                .flatten()
                .any(|other| constraints.accepts(*other) && other.dominates(metric));
            (!dominated).then_some(i)
        })
        .collect()
}
