//! Explicit, bounded observation of a single admitted IEX subscription.
//! This is normalized trade evidence, not raw wire capture or an attestation
//! of source completeness. No implicit reconnect or trading operations.

mod reconnect;
pub use reconnect::{MAX_EPOCHS, ReconnectConfig, ReconnectReport, observe_reconnect};

use super::{AlpacaIexProvider, FeedFailure, Scope, StartupTrace, TradeStream, scope};
use apexes_core::{AssetClass, Instrument, MarketType, TradeEvent, Venue};
use chrono::{DateTime, Utc};
use futures::StreamExt;
use rust_decimal::Decimal;
use serde::Serialize;
use std::{
    collections::BTreeMap,
    io::{self, Write},
    time::Duration,
};
use tokio::time::{Instant, sleep_until};

pub const MAX_SECONDS: u64 = 600;
pub const MAX_TRADES: usize = 10_000;
pub const MAX_REPORT_BYTES: usize = 8 * 1024 * 1024;
const MAX_SCOPE_TEXT: usize = 1024;

pub struct ObservationConfig {
    instruments: Vec<Instrument>,
    selected: Scope,
    seconds: u64,
    max_trades: usize,
}

impl ObservationConfig {
    /// Explicit listing venue per symbol. Tick/lot placeholders are used
    /// only to satisfy the ingestion adapter, never for order routing.
    pub fn new(spec: &str, seconds: u64, max_trades: usize) -> Result<Self, FeedFailure> {
        if !(1..=MAX_SECONDS).contains(&seconds)
            || !(1..=MAX_TRADES).contains(&max_trades)
            || spec.len() > MAX_SCOPE_TEXT
        {
            return Err(FeedFailure::Scope);
        }
        let mut instruments = Vec::new();
        for part in spec.split(',') {
            let (venue, symbol) = part.split_once(':').ok_or(FeedFailure::Scope)?;
            let venue = match venue {
                "NASDAQ" => Venue::Nasdaq,
                "NYSE" => Venue::Nyse,
                _ => return Err(FeedFailure::Scope),
            };
            instruments.push(
                Instrument::new(
                    symbol,
                    MarketType::UsEquity,
                    venue,
                    AssetClass::Equity,
                    None,
                    Some("USD".into()),
                    Decimal::new(1, 2),
                    Decimal::ONE,
                    Decimal::ONE,
                )
                .map_err(|_| FeedFailure::Scope)?,
            );
        }
        let selected = scope(&instruments)?;
        Ok(Self {
            instruments,
            selected,
            seconds,
            max_trades,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
enum Stop {
    DurationLimit,
    CountLimit,
    AdmissionFailure { failure: FeedFailure },
    StreamFailure { failure: FeedFailure },
    UnexpectedEof,
}

#[derive(Serialize)]
struct SelectedSymbol {
    listing_venue: Venue,
    count: usize,
    first_source_time: Option<DateTime<Utc>>,
    last_source_time: Option<DateTime<Utc>>,
    min_source_time: Option<DateTime<Utc>>,
    max_source_time: Option<DateTime<Utc>>,
    source_time_regressions: usize,
}

impl SelectedSymbol {
    fn new(listing_venue: Venue) -> Self {
        Self {
            listing_venue,
            count: 0,
            first_source_time: None,
            last_source_time: None,
            min_source_time: None,
            max_source_time: None,
            source_time_regressions: 0,
        }
    }

    fn record(&mut self, trade: &TradeEvent) -> Result<(), FeedFailure> {
        if trade.venue != self.listing_venue {
            return Err(FeedFailure::Scope);
        }
        let t = trade.timestamp;
        self.source_time_regressions +=
            usize::from(self.last_source_time.is_some_and(|last| t < last));
        self.first_source_time.get_or_insert(t);
        self.last_source_time = Some(t);
        self.min_source_time = Some(self.min_source_time.map_or(t, |old| old.min(t)));
        self.max_source_time = Some(self.max_source_time.map_or(t, |old| old.max(t)));
        self.count += 1;
        Ok(())
    }
}

#[derive(Serialize)]
struct ObservedTrade {
    ordinal: usize,
    /// Elapsed since successful subscription admission, not exchange latency.
    observed_elapsed_ns: u64,
    trade: TradeEvent,
}

#[derive(Serialize)]
pub struct ObservationReport {
    schema_version: u8,
    kind: &'static str,
    feed: &'static str,
    source_exchange: &'static str,
    scope: BTreeMap<String, SelectedSymbol>,
    requested_seconds: u64,
    requested_max_trades: usize,
    subscription_started_at: DateTime<Utc>,
    subscription_elapsed_ns: u64,
    observation_started_at: Option<DateTime<Utc>>,
    observation_elapsed_ns: u64,
    ended_at: DateTime<Utc>,
    stop: Stop,
    observed_all_symbols: bool,
    count: usize,
    trades: Vec<ObservedTrade>,
    raw_wire_retained: bool,
    source_completeness_verified: bool,
    continuity_verified: bool,
    independent_provenance_verified: bool,
    deployment_authorized: bool,
}

fn nanos(duration: Duration) -> u64 {
    duration.as_nanos().try_into().unwrap_or(u64::MAX)
}

impl ObservationReport {
    fn new(config: &ObservationConfig, started: DateTime<Utc>) -> Self {
        Self {
            schema_version: 1,
            kind: "alpaca_iex_normalized_observation",
            feed: "iex",
            source_exchange: "V",
            scope: config
                .selected
                .iter()
                .map(|(symbol, venue)| (symbol.clone(), SelectedSymbol::new(*venue)))
                .collect(),
            requested_seconds: config.seconds,
            requested_max_trades: config.max_trades,
            subscription_started_at: started,
            subscription_elapsed_ns: 0,
            observation_started_at: None,
            observation_elapsed_ns: 0,
            ended_at: started,
            stop: Stop::UnexpectedEof,
            observed_all_symbols: false,
            count: 0,
            trades: Vec::new(),
            raw_wire_retained: false,
            source_completeness_verified: false,
            continuity_verified: false,
            independent_provenance_verified: false,
            deployment_authorized: false,
        }
    }

    fn finish(&mut self, stop: Stop) {
        self.stop = stop;
        self.ended_at = Utc::now();
        self.count = self.trades.len();
        self.observed_all_symbols = self.scope.values().all(|symbol| symbol.count > 0);
    }

    /// Success means only that the selected bounded window ended normally
    /// and each selected symbol appeared. It is not source qualification.
    pub fn completed(&self) -> bool {
        self.observed_all_symbols && matches!(self.stop, Stop::DurationLimit | Stop::CountLimit)
    }

    /// Return complete JSON plus LF within a fixed byte budget before any
    /// stdout write. Consumers must still check process exit status.
    pub fn encode(&self) -> io::Result<Vec<u8>> {
        let mut output = BoundedReport(Vec::new());
        serde_json::to_writer(&mut output, self)
            .map_err(|_| io::Error::other("observation report encoding refused"))?;
        output.0.push(b'\n');
        Ok(output.0)
    }
}

struct BoundedReport(Vec<u8>);

impl Write for BoundedReport {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > (MAX_REPORT_BYTES - 1).saturating_sub(self.0.len()) {
            return Err(io::Error::other("observation report exceeds byte budget"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Retain one attempt, including a redacted admission failure. The existing
/// provider's startup retries are bounded; no retries occur after admission.
pub async fn observe(
    provider: &AlpacaIexProvider,
    config: &ObservationConfig,
) -> ObservationReport {
    observe_with_startup_trace(provider, config).await.0
}

/// Retain the unchanged observation report and a separate startup trace
/// from the very same admission call, including a failed admission.
pub async fn observe_with_startup_trace(
    provider: &AlpacaIexProvider,
    config: &ObservationConfig,
) -> (ObservationReport, StartupTrace) {
    let wall = Utc::now();
    let started = Instant::now();
    let (stream, trace) = provider
        .subscribe_trades_with_startup_trace(&config.instruments)
        .await;
    (finish_attempt(config, wall, started, stream).await, trace)
}

async fn finish_attempt(
    config: &ObservationConfig,
    wall: DateTime<Utc>,
    started: Instant,
    stream: Result<TradeStream, FeedFailure>,
) -> ObservationReport {
    let mut report = ObservationReport::new(config, wall);
    report.subscription_elapsed_ns = nanos(started.elapsed());
    let mut stream = match stream {
        Ok(stream) => stream,
        Err(failure) => {
            report.finish(Stop::AdmissionFailure { failure });
            return report;
        }
    };
    let admitted = Instant::now();
    report.observation_started_at = Some(Utc::now());
    let deadline = admitted + Duration::from_secs(config.seconds);
    let stop = loop {
        // Give the time bound priority even if the stream is always ready.
        let item = tokio::select! {
            biased;
            _ = sleep_until(deadline) => break Stop::DurationLimit,
            item = stream.next() => item,
        };
        match item {
            Some(Ok(trade)) => {
                let result = report
                    .scope
                    .get_mut(&trade.symbol)
                    .ok_or(FeedFailure::Scope)
                    .and_then(|symbol| symbol.record(&trade));
                if let Err(failure) = result {
                    break Stop::StreamFailure { failure };
                }
                report.trades.push(ObservedTrade {
                    ordinal: report.trades.len() + 1,
                    observed_elapsed_ns: nanos(admitted.elapsed()),
                    trade,
                });
                if report.trades.len() == config.max_trades {
                    break Stop::CountLimit;
                }
            }
            Some(Err(failure)) => break Stop::StreamFailure { failure },
            None => break Stop::UnexpectedEof,
        }
    };
    // Drop the subscription even on an observation limit. Any buffered
    // unselected suffix is not retained or represented as a complete feed.
    drop(stream);
    report.observation_elapsed_ns = nanos(admitted.elapsed());
    report.finish(stop);
    report
}

#[cfg(test)]
mod tests;
