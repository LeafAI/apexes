use apexes_backtest::{
    benchmark::BenchmarkEvidence, portfolio_benchmark::PortfolioBenchmarkEvidence,
};
use apexes_core::{Side, Venue};
use apexes_research::{Experiment, ResearchStore};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::Instant;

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

// A missing field is legacy; a present null or partial pair is not.
fn present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
struct ReportOutput {
    #[serde(default, deserialize_with = "present")]
    producer: Option<String>,
    #[serde(default, deserialize_with = "present")]
    schema_version: Option<u32>,
    #[serde(default)]
    benchmark: Option<BenchmarkEvidence>,
    #[serde(default)]
    portfolio_benchmark: Option<PortfolioBenchmarkEvidence>,
    overall: apexes_backtest::report::SerializablePerformanceSummary,
    equity_curve: Vec<(DateTime<Utc>, Decimal)>,
    trades: Vec<TradeRow>,
}

/// Fees are kept in their native recorded currencies. Unknown currencies
/// are counted, never summed into an assumed asset or quote currency.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FillAttribution {
    pub fills: usize,
    pub buys: usize,
    pub sells: usize,
    pub native_fees: BTreeMap<String, Decimal>,
    pub unknown_fee_currency: usize,
}

impl FillAttribution {
    pub fn summarize<'a>(trades: impl Iterator<Item = &'a TradeRow>) -> Result<Self, ReportError> {
        let mut summary = Self {
            fills: 0,
            buys: 0,
            sells: 0,
            native_fees: BTreeMap::new(),
            unknown_fee_currency: 0,
        };
        for trade in trades {
            summary.fills += 1;
            match trade.side {
                Side::Buy => summary.buys += 1,
                Side::Sell => summary.sells += 1,
            }
            if let Some(asset) = &trade.fee_currency {
                let total = summary.native_fees.entry(asset.clone()).or_default();
                *total = total
                    .checked_add(trade.fee)
                    .ok_or(ReportError::InvalidSeries)?;
            } else {
                summary.unknown_fee_currency += 1;
            }
        }
        Ok(summary)
    }
}

/// Inclusive UTC range selected from exact equity sample indices.
/// Equal timestamps are intentionally included together, without inventing
/// a chronological relation between independent equity and fill arrays.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FillWindow {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
}

impl FillWindow {
    pub fn contains(&self, at: DateTime<Utc>) -> bool {
        at >= self.start && at <= self.end
    }
}

/// Timings and exact shape counts for one read-only report load.
///
/// `receipt_verification_nanos` includes reading, hashing and validating the
/// result artifact plus every typed experiment input. `output_decode_nanos`
/// measures only decoding the retained backtest JSON. The final phase includes
/// schema admission, series validation and derived equity projections. These
/// durations are observations of this invocation; they are not a disk-cache
/// classification or a production latency guarantee.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReportLoadProfile {
    pub receipt_verification_nanos: u64,
    pub output_decode_nanos: u64,
    pub validation_projection_nanos: u64,
    pub total_nanos: u64,
    pub output_bytes: usize,
    pub equity_samples: usize,
    pub fill_rows: usize,
}

#[derive(Debug, Clone)]
pub struct ReportModel {
    id: String,
    experiment: Experiment,
    producer_schema: String,
    equity: Vec<(DateTime<Utc>, Decimal)>,
    drawdown: Vec<Decimal>,
    returns: Vec<Decimal>,
    trades: Vec<TradeRow>,
    overall: apexes_backtest::report::SerializablePerformanceSummary,
    benchmark: Option<BenchmarkEvidence>,
    portfolio_benchmark: Option<PortfolioBenchmarkEvidence>,
}

fn elapsed_nanos(started: Option<Instant>) -> u64 {
    started
        .map(|started| u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX))
        .unwrap_or_default()
}

impl ReportModel {
    /// Load one exact retained result and measure the three main read stages.
    /// This API is read-only and never invokes an experiment executor.
    pub fn load_with_profile(
        store: &ResearchStore,
        id: &str,
    ) -> Result<(Self, ReportLoadProfile), ReportError> {
        let (model, profile) = Self::load_inner(store, id, true)?;
        Ok((model, profile.expect("profile requested")))
    }

    /// Backwards-compatible, unprofiled entry point used by the viewer worker.
    /// It does not create timers or collect measurement data.
    pub fn load(store: &ResearchStore, id: &str) -> Result<Self, ReportError> {
        Self::load_inner(store, id, false).map(|(model, _)| model)
    }

    fn load_inner(
        store: &ResearchStore,
        id: &str,
        measure: bool,
    ) -> Result<(Self, Option<ReportLoadProfile>), ReportError> {
        let total_started = measure.then(Instant::now);

        let verification_started = measure.then(Instant::now);
        let receipt = store
            .inspect_result(id)
            .map_err(|_| ReportError::Evidence)?;
        let receipt_verification_nanos = elapsed_nanos(verification_started);
        let output_bytes = receipt.output().len();
        if output_bytes > MAX_OUTPUT {
            return Err(ReportError::UnsupportedOutput);
        }

        let decode_started = measure.then(Instant::now);
        let report: ReportOutput =
            serde_json::from_slice(receipt.output()).map_err(|_| ReportError::UnsupportedOutput)?;
        let output_decode_nanos = elapsed_nanos(decode_started);
        let equity_samples = report.equity_curve.len();
        let fill_rows = report.trades.len();

        let projection_started = measure.then(Instant::now);
        let producer_schema = match (report.producer.as_deref(), report.schema_version) {
            (None, None) => "legacy unversioned (compatibility)".into(),
            (Some(producer), Some(version))
                if producer == apexes_backtest::report::REPORT_PRODUCER
                    && version == apexes_backtest::report::REPORT_SCHEMA_VERSION =>
            {
                format!("{producer} v{version}")
            }
            _ => return Err(ReportError::UnsupportedOutput),
        };
        if report.equity_curve.is_empty()
            || equity_samples > MAX_POINTS
            || fill_rows > MAX_TRADES
            || report.equity_curve.windows(2).any(|w| w[0].0 > w[1].0)
            || report
                .trades
                .windows(2)
                .any(|w| w[0].filled_at > w[1].filled_at)
            || report.trades.iter().any(|t| {
                t.price <= Decimal::ZERO
                    || t.quantity <= Decimal::ZERO
                    || t.symbol.trim().is_empty()
                    || t.symbol.len() > 128
                    || t.symbol.chars().any(char::is_control)
                    || t.fee_currency.as_ref().is_some_and(|c| {
                        c.trim().is_empty() || c.len() > 128 || c.chars().any(char::is_control)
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
        let mut drawdown = Vec::with_capacity(equity_samples);
        let mut returns = Vec::with_capacity(equity_samples);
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
        let model = Self {
            id: id.into(),
            experiment: receipt.experiment().clone(),
            producer_schema,
            equity: report.equity_curve,
            drawdown,
            returns,
            trades: report.trades,
            overall: report.overall,
            benchmark: report.benchmark,
            portfolio_benchmark: report.portfolio_benchmark,
        };
        let profile = total_started.map(|total_started| ReportLoadProfile {
            receipt_verification_nanos,
            output_decode_nanos,
            validation_projection_nanos: elapsed_nanos(projection_started),
            total_nanos: elapsed_nanos(Some(total_started)),
            output_bytes,
            equity_samples,
            fill_rows,
        });
        Ok((model, profile))
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn producer_schema(&self) -> &str {
        &self.producer_schema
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
        self.overall.max_drawdown
    }

    pub fn overall(&self) -> &apexes_backtest::report::SerializablePerformanceSummary {
        &self.overall
    }

    pub fn benchmark(&self) -> Option<&BenchmarkEvidence> {
        self.benchmark.as_ref()
    }

    pub fn portfolio_benchmark(&self) -> Option<&PortfolioBenchmarkEvidence> {
        self.portfolio_benchmark.as_ref()
    }

    pub fn sample_window(&self, first: usize, last: usize) -> Option<FillWindow> {
        if first > last {
            return None;
        }
        Some(FillWindow {
            start: self.equity.get(first)?.0,
            end: self.equity.get(last)?.0,
        })
    }

    /// Borrow the matching chronological fill slice without allocating a
    /// filtered copy or scanning all preceding observations.
    pub fn fills_in_window(&self, window: FillWindow) -> &[TradeRow] {
        if window.start > window.end {
            return &[];
        }
        let first = self.trades.partition_point(|t| t.filled_at < window.start);
        let end = self.trades.partition_point(|t| t.filled_at <= window.end);
        &self.trades[first..end]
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_research::{Artifact, ArtifactKind};
    use serde_json::json;
    use uuid::Uuid;

    fn store_report(store: &ResearchStore, symbol: &str, fee_currency: Option<&str>) -> String {
        let retain = |kind, name: &str| {
            store
                .put(
                    &Artifact::new(kind, name, "1", BTreeMap::new(), name.as_bytes().to_vec())
                        .unwrap(),
                )
                .unwrap()
        };
        let experiment = Experiment::new(
            retain(ArtifactKind::Strategy, "s"),
            retain(ArtifactKind::Dataset, "d"),
            retain(ArtifactKind::Hypothesis, "h"),
            retain(ArtifactKind::Configuration, "c"),
            "runtime",
            1,
        )
        .unwrap();
        store
            .run(&experiment, |_| {
                Ok(serde_json::to_vec(&json!({
                    "producer": apexes_backtest::report::REPORT_PRODUCER,
                    "schema_version": apexes_backtest::report::REPORT_SCHEMA_VERSION,
                    "overall": {
                        "total_pnl": "1", "sharpe": "0", "sortino": "0", "calmar": "0",
                        "max_drawdown": "0", "win_rate": "1", "profit_factor": "1",
                        "turnover": "1", "trade_count": 1
                    },
                    "equity_curve": [
                        ["2026-01-01T00:00:00Z", "100"],
                        ["2026-01-01T00:01:00Z", "101"]
                    ],
                    "trades": [{
                        "filled_at": "2026-01-01T00:01:00Z",
                        "symbol": symbol,
                        "venue": "Binance",
                        "side": "Buy",
                        "price": "100",
                        "quantity": "0.01",
                        "fee": "0.001",
                        "fee_currency": fee_currency
                    }]
                }))
                .unwrap())
            })
            .unwrap()
    }

    #[test]
    fn whitespace_only_symbol_or_fee_currency_is_refused() {
        let root = std::env::temp_dir().join(format!("apexes-report-model-{}", Uuid::new_v4()));
        let store = ResearchStore::new(&root).unwrap();
        let bad_symbol = store_report(&store, "   ", Some("USDT"));
        assert_eq!(
            ReportModel::load(&store, &bad_symbol).unwrap_err(),
            ReportError::InvalidSeries
        );
        let bad_fee_currency = store_report(&store, "BTCUSDT", Some(" \t "));
        assert_eq!(
            ReportModel::load(&store, &bad_fee_currency).unwrap_err(),
            ReportError::InvalidSeries
        );
        let _ = std::fs::remove_dir_all(&root);
    }
}
