//! Feature 1.1.2: opt-in bounded finalized polling and transport recovery.
//! No background task, endpoint switching, or downstream side effects.
use crate::{FinalizedTradeJournal, FinalizedV3EventBatch, V3TradePoller};
use apexes_core::MarketEvent;
use std::time::Duration;

pub(crate) enum PollError {
    Transient(String),
    Fatal(String),
}

impl PollError {
    pub(crate) fn message(self) -> String {
        match self {
            Self::Transient(message) | Self::Fatal(message) => message,
        }
    }
}

impl From<String> for PollError {
    fn from(message: String) -> Self {
        Self::Fatal(message)
    }
}

impl From<&str> for PollError {
    fn from(message: &str) -> Self {
        Self::Fatal(message.into())
    }
}

/// Explicit session budget. One cycle is one successfully validated poll,
/// including an empty poll. The caller may cancel by dropping the future.
#[derive(Debug, Clone, Copy)]
pub struct JournalPollingConfig {
    pub max_blocks: u64,
    pub max_cycles: u16,
    pub max_consecutive_retries: u8,
    pub idle_delay: Duration,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
}

impl JournalPollingConfig {
    fn validate(self) -> Result<(), String> {
        let valid_delay = |d| (Duration::from_millis(1)..=Duration::from_secs(60)).contains(&d);
        if !(1..=8).contains(&self.max_blocks)
            || !(1..=1024).contains(&self.max_cycles)
            || self.max_consecutive_retries > 8
            || !valid_delay(self.idle_delay)
            || !valid_delay(self.initial_backoff)
            || !valid_delay(self.max_backoff)
            || self.initial_backoff > self.max_backoff
        {
            return Err("invalid journal polling budget".into());
        }
        Ok(())
    }
}

pub(crate) async fn run_journal(
    poller: &V3TradePoller,
    journal: &mut FinalizedTradeJournal,
    config: JournalPollingConfig,
) -> Result<(), String> {
    config.validate()?;
    journal.recover()?;
    let mut completed = 0;
    let mut retries = 0;
    let mut backoff = config.initial_backoff;
    while completed < config.max_cycles {
        let batch = match poller.poll_inner(journal.anchor(), config.max_blocks).await {
            Ok(batch) => batch,
            Err(PollError::Transient(message)) if retries >= config.max_consecutive_retries => {
                return Err(format!("journal polling retry budget exhausted: {message}"));
            }
            Err(PollError::Transient(_)) => {
                retries += 1;
                tokio::time::sleep(backoff).await;
                backoff = backoff.saturating_mul(2).min(config.max_backoff);
                continue;
            }
            Err(PollError::Fatal(message)) => return Err(message),
        };
        let caught_up = batch.next_anchor().block_number == batch.finalized_tip.block_number;
        if !batch.headers.is_empty() {
            journal.accept(&FinalizedV3EventBatch {
                anchor: batch.anchor,
                finalized_tip: batch.finalized_tip,
                headers: batch.headers,
                events: batch.trades.into_iter().map(MarketEvent::Trade).collect(),
            })?;
        }
        completed += 1;
        retries = 0;
        backoff = config.initial_backoff;
        if caught_up && completed < config.max_cycles {
            tokio::time::sleep(config.idle_delay).await;
        }
    }
    Ok(())
}
