//! Fixed-size, credential-free diagnostics for one completed startup call.
use super::{FeedFailure, HANDSHAKE, RETRY_DELAYS};
use serde::Serialize;
use std::time::Duration;

/// Last entered handshake phase. A timeout or failure in a phase does not
/// prove that the remote service received, accepted or rejected a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StartupPhase {
    Connect,
    Greeting,
    Authentication,
    Subscription,
}

/// A single attempted connection, relative to the same monotonic origin.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct StartupAttempt {
    ordinal: usize,
    phase: StartupPhase,
    started_elapsed_ns: u64,
    ended_elapsed_ns: u64,
    failure: Option<FeedFailure>,
    retry_delay_seconds: Option<u64>,
}

impl StartupAttempt {
    pub fn ordinal(&self) -> usize {
        self.ordinal
    }

    pub fn phase(&self) -> StartupPhase {
        self.phase
    }

    pub fn started_elapsed_ns(&self) -> u64 {
        self.started_elapsed_ns
    }

    pub fn ended_elapsed_ns(&self) -> u64 {
        self.ended_elapsed_ns
    }

    /// None means this attempt completed subscription admission.
    pub fn failure(&self) -> Option<FeedFailure> {
        self.failure
    }

    /// Configured delay before the next attempt, not measured sleep time.
    pub fn retry_delay_seconds(&self) -> Option<u64> {
        self.retry_delay_seconds
    }
}

/// Returned with either success or failure of a completed startup call.
/// Empty attempts with Scope or Busy mean no connection was attempted.
/// This is local adapter evidence, not independent service attestation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct StartupTrace {
    schema_version: u8,
    kind: &'static str,
    handshake_timeout_seconds: u64,
    configured_retry_delays_seconds: [u64; RETRY_DELAYS.len()],
    elapsed_ns: u64,
    attempts: Vec<StartupAttempt>,
    terminal_failure: Option<FeedFailure>,
    admitted: bool,
    source_completeness_verified: bool,
    continuity_verified: bool,
    independent_execution_verified: bool,
    deployment_authorized: bool,
}

fn nanos(duration: Duration) -> u64 {
    duration.as_nanos().try_into().unwrap_or(u64::MAX)
}

impl StartupTrace {
    pub(super) fn new() -> Self {
        Self {
            schema_version: 1,
            kind: "alpaca_iex_startup_trace",
            handshake_timeout_seconds: HANDSHAKE.as_secs(),
            configured_retry_delays_seconds: RETRY_DELAYS,
            elapsed_ns: 0,
            attempts: Vec::with_capacity(RETRY_DELAYS.len() + 1),
            terminal_failure: None,
            admitted: false,
            source_completeness_verified: false,
            continuity_verified: false,
            independent_execution_verified: false,
            deployment_authorized: false,
        }
    }

    pub(super) fn record(
        &mut self,
        phase: StartupPhase,
        started: Duration,
        ended: Duration,
        failure: Option<FeedFailure>,
        retry_delay_seconds: Option<u64>,
    ) {
        self.attempts.push(StartupAttempt {
            ordinal: self.attempts.len() + 1,
            phase,
            started_elapsed_ns: nanos(started),
            ended_elapsed_ns: nanos(ended),
            failure,
            retry_delay_seconds,
        });
    }

    pub(super) fn finish(&mut self, elapsed: Duration, failure: Option<FeedFailure>) {
        self.elapsed_ns = nanos(elapsed);
        self.terminal_failure = failure;
        self.admitted = failure.is_none();
    }

    pub fn elapsed_ns(&self) -> u64 {
        self.elapsed_ns
    }

    pub fn attempts(&self) -> &[StartupAttempt] {
        &self.attempts
    }

    pub fn terminal_failure(&self) -> Option<FeedFailure> {
        self.terminal_failure
    }

    pub fn admitted(&self) -> bool {
        self.admitted
    }
}
