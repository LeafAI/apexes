use apexes_core::{Side, Venue};
use apexes_research::{Experiment, ResearchStore};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde::Deserialize;

const MAX_OUTPUT: usize = 16 * 1024 * 1024;
const MAX_POINTS: usize = 100_000;
const MAX_TRADES: usize = 100_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReportError {
    Evidence,
    UnsupportedOutput,
    InvalidSeries,
    IncompatibleComparison,
}

impl std::fmt::Display for ReportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Evidence => "Cannot verify the selected receipt and inputs",
            Self::UnsupportedOutput => "Unsupported or oversized backtest report output",
            Self::InvalidSeries => "Invalid equity or trade series",
            Self::IncompatibleComparison => "Comparison requires distinct receipts, identical dataset, runtime, seed and equity timestamps",
        })
    }
}

impl std::error::Error for ReportError {}

/// Economic fields are also present on retained deterministic reports
/// that omit random order and fill IDs. Never manufacture identities.
#[derive(Debug, Clone, Deserialize)]
pub struct TradeRow {
    pub filled_at: DateTime<Utc>,
    pub symbol: String,
    pub venue: Venue,
    pub side: Side,
    pub price: Decimal,
    pub quantity: Decimal,
    pub fee: Decimal,
    pub fee_currency: Option<String>,
}

#[derive(Deserialize)]
struct ReportOutput {
    overall: apexes_backtest::report::SerializablePerformanceSummary,
    equity_curve: Vec<(DateTime<Utc>, Decimal)>,
    trades: Vec<TradeRow>,
}

#[derive(Debug, Clone)]
pub struct ReportModel {
    id: String,
    experiment: Experiment,
    equity: Vec<(DateTime<Utc>, Decimal)>,
    drawdown: Vec<Decimal>,
    returns: Vec<Decimal>,
    trades: Vec<TradeRow>,
    reported_max_drawdown: Decimal,
}

impl ReportModel {
    pub fn load(store: &ResearchStore, id: &str) -> Result<Self, ReportError> {
        let receipt = store
            .inspect_result(id)
            .map_err(|_| ReportError::Evidence)?;
        if receipt.output().len() > MAX_OUTPUT {
            return Err(ReportError::UnsupportedOutput);
        }
        let report: ReportOutput =
            serde_json::from_slice(receipt.output()).map_err(|_| ReportError::UnsupportedOutput)?;
        if report.equity_curve.is_empty()
            || report.equity_curve.len() > MAX_POINTS
            || report.trades.len() > MAX_TRADES
            || report.equity_curve.windows(2).any(|w| w[0].0 > w[1].0)
            || report
                .trades
                .windows(2)
                .any(|w| w[0].filled_at > w[1].filled_at)
            || report.trades.iter().any(|t| {
                t.price <= Decimal::ZERO
                    || t.quantity <= Decimal::ZERO
                    || t.symbol.is_empty()
                    || t.symbol.len() > 128
                    || t.symbol.chars().any(char::is_control)
                    || t.fee_currency.as_ref().is_some_and(|c| {
                        c.is_empty() || c.len() > 128 || c.chars().any(char::is_control)
                    })
            })
        {
            return Err(ReportError::InvalidSeries);
        }
        let initial = report.equity_curve[0].1;
        if initial <= Decimal::ZERO {
            return Err(ReportError::InvalidSeries);
        }
        let mut peak = initial;
        let mut drawdown = Vec::with_capacity(report.equity_curve.len());
        let mut returns = Vec::with_capacity(report.equity_curve.len());
        for &(_, equity) in &report.equity_curve {
            peak = peak.max(equity);
            let ratio = |base: Decimal| {
                equity
                    .checked_sub(base)
                    .and_then(|delta| delta.checked_div(base))
                    .and_then(|ratio| ratio.checked_mul(Decimal::ONE_HUNDRED))
                    .ok_or(ReportError::InvalidSeries)
            };
            drawdown.push(ratio(peak)?);
            returns.push(ratio(initial)?);
        }
        Ok(Self {
            id: id.into(),
            experiment: receipt.experiment().clone(),
            equity: report.equity_curve,
            drawdown,
            returns,
            trades: report.trades,
            reported_max_drawdown: report.overall.max_drawdown,
        })
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn experiment(&self) -> &Experiment {
        &self.experiment
    }

    pub fn equity(&self) -> &[(DateTime<Utc>, Decimal)] {
        &self.equity
    }

    pub fn drawdown(&self) -> &[Decimal] {
        &self.drawdown
    }

    pub fn returns(&self) -> &[Decimal] {
        &self.returns
    }

    pub fn trades(&self) -> &[TradeRow] {
        &self.trades
    }

    pub fn reported_max_drawdown(&self) -> Decimal {
        self.reported_max_drawdown
    }

    pub fn compare(&self, other: &Self) -> Result<(), ReportError> {
        if self.id == other.id
            || self.experiment.dataset() != other.experiment.dataset()
            || self.experiment.runtime() != other.experiment.runtime()
            || self.experiment.seed() != other.experiment.seed()
            || !self
                .equity
                .iter()
                .map(|x| x.0)
                .eq(other.equity.iter().map(|x| x.0))
        {
            return Err(ReportError::IncompatibleComparison);
        }
        Ok(())
    }

    /// Relative seconds avoid large epoch coordinates. Only the plot
    /// converts to f64; exact decimal values remain available in the table.
    pub(super) fn points(&self, values: impl Iterator<Item = Decimal>) -> Vec<[f64; 2]> {
        let start = self.equity[0].0;
        self.equity
            .iter()
            .zip(values)
            .map(|((at, _), value)| {
                [
                    ((at.timestamp() - start.timestamp()) as f64)
                        + (f64::from(at.timestamp_subsec_nanos())
                            - f64::from(start.timestamp_subsec_nanos()))
                            / 1e9,
                    value.to_f64().expect("decimal fits in finite f64"),
                ]
            })
            .collect()
    }
}
