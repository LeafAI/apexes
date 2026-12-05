//! Explicit finite reconnect experiment, not a continuous market stream.
use super::*;
use std::future::Future;

pub const MAX_EPOCHS: usize = 4;
const RECONNECT_DELAY: Duration = Duration::from_secs(2);

/// Aggregate observation bounds apply across the entire selected campaign,
/// not just one epoch. Each admission has the existing bounded startup budget.
pub struct ReconnectConfig {
    observation: ObservationConfig,
    max_epochs: usize,
}

impl ReconnectConfig {
    pub fn new(observation: ObservationConfig, max_epochs: usize) -> Result<Self, FeedFailure> {
        if !(2..=MAX_EPOCHS).contains(&max_epochs)
            || observation.seconds * max_epochs as u64 > MAX_SECONDS
            || observation.max_trades * max_epochs > MAX_TRADES
        {
            return Err(FeedFailure::Scope);
        }
        Ok(Self {
            observation,
            max_epochs,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum CampaignStop {
    WindowEnded,
    AdmissionRefused,
    NonretryableStreamFailure,
    EpochLimit,
}

#[derive(Serialize)]
struct Epoch {
    ordinal: usize,
    started_elapsed_ns: u64,
    ended_elapsed_ns: u64,
    next_delay_seconds: Option<u64>,
    startup: StartupTrace,
    observation: ObservationReport,
}

#[derive(Serialize)]
pub struct ReconnectReport {
    schema_version: u8,
    kind: &'static str,
    max_epochs: usize,
    max_connections_per_admission: usize,
    reconnect_delay_seconds: u64,
    started_at: DateTime<Utc>,
    ended_at: DateTime<Utc>,
    elapsed_ns: u64,
    stop: CampaignStop,
    observed_readmissions: usize,
    epochs: Vec<Epoch>,
    continuity_verified: bool,
    source_completeness_verified: bool,
    independent_provenance_verified: bool,
    deployment_authorized: bool,
}

impl ReconnectReport {
    /// A completed experiment requires a fresh admission following a transient
    /// stream failure and a normal final observation of every selected symbol.
    /// This is not a gap-free recovery or proof of service availability.
    pub fn completed(&self) -> bool {
        self.stop == CampaignStop::WindowEnded
            && self.observed_readmissions > 0
            && self
                .epochs
                .last()
                .is_some_and(|epoch| epoch.observation.completed())
    }

    pub fn encode(&self) -> io::Result<Vec<u8>> {
        let mut output = BoundedReport(Vec::new());
        serde_json::to_writer(&mut output, self)
            .map_err(|_| io::Error::other("reconnect report encoding refused"))?;
        output.0.push(b'\n');
        Ok(output.0)
    }
}

/// Opt-in only. Do not concatenate epochs or pass them off as a continuous
/// stream. The provider's ordinary subscription and observation APIs retain
/// their existing behavior. The provider gate is released between epochs.
pub async fn observe_reconnect(
    provider: &AlpacaIexProvider,
    config: &ReconnectConfig,
) -> ReconnectReport {
    campaign(config, || {
        observe_with_startup_trace(provider, &config.observation)
    })
    .await
}

async fn campaign<F, Fut>(config: &ReconnectConfig, mut observe_epoch: F) -> ReconnectReport
where
    F: FnMut() -> Fut,
    Fut: Future<Output = (ObservationReport, StartupTrace)>,
{
    let origin = Instant::now();
    let started_at = Utc::now();
    let mut epochs = Vec::with_capacity(config.max_epochs);
    let mut observed_readmissions = 0;
    let stop = loop {
        let ordinal = epochs.len() + 1;
        let started_elapsed_ns = nanos(origin.elapsed());
        let (observation, startup) = observe_epoch().await;
        let ended_elapsed_ns = nanos(origin.elapsed());
        if ordinal > 1 && startup.admitted() {
            observed_readmissions += 1;
        }
        let terminal = match observation.stop {
            Stop::DurationLimit | Stop::CountLimit => Some(CampaignStop::WindowEnded),
            Stop::AdmissionFailure { .. } => Some(CampaignStop::AdmissionRefused),
            Stop::StreamFailure { failure } if failure.retryable_startup() => {
                (ordinal == config.max_epochs).then_some(CampaignStop::EpochLimit)
            }
            // A provider's admitted stream emits a typed terminal failure
            // before EOF. Unexpected EOF is not a classified transient event.
            Stop::StreamFailure { .. } | Stop::UnexpectedEof => {
                Some(CampaignStop::NonretryableStreamFailure)
            }
        };
        epochs.push(Epoch {
            ordinal,
            started_elapsed_ns,
            ended_elapsed_ns,
            next_delay_seconds: terminal.is_none().then_some(RECONNECT_DELAY.as_secs()),
            startup,
            observation,
        });
        if let Some(stop) = terminal {
            break stop;
        }
        tokio::time::sleep(RECONNECT_DELAY).await;
    };
    ReconnectReport {
        schema_version: 1,
        kind: "alpaca_iex_reconnect_observation",
        max_epochs: config.max_epochs,
        max_connections_per_admission: super::super::RETRY_DELAYS.len() + 1,
        reconnect_delay_seconds: RECONNECT_DELAY.as_secs(),
        started_at,
        ended_at: Utc::now(),
        elapsed_ns: nanos(origin.elapsed()),
        stop,
        observed_readmissions,
        epochs,
        continuity_verified: false,
        source_completeness_verified: false,
        independent_provenance_verified: false,
        deployment_authorized: false,
    }
}

#[cfg(test)]
mod tests;
