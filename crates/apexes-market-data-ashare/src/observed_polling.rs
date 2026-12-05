//! Feature 1.2.1: opt-in single-instrument observation polling.
//! A quote snapshot without bid/ask or trade size is not a MarketEvent.
use crate::{
    EastmoneyMarketDataProvider, EastmoneyObservedQuote,
    eastmoney_provider::{QuoteRequestError, validate_scope},
};
use apexes_core::Venue;
use chrono::{DateTime, TimeDelta, Utc};
use futures::stream::{self, BoxStream, StreamExt};
use std::time::Duration;
use tokio::time::Instant;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuotePollOutcome {
    Updated(EastmoneyObservedQuote),
    Unchanged,
    NotDue(Duration),
}

/// Local classification of a completed failed observation attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuoteAttemptFailure {
    Transient,
    Fatal,
}

/// Whether the finite stream will make another logical fetch if polled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuoteAttemptDisposition {
    Continue,
    Retry,
    AttemptLimit,
    RetryLimit,
    Fatal,
}

/// One completed logical fetch, including suppressed duplicates and failures.
/// No error response body, URL or arbitrary upstream diagnostic is retained.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuoteAttemptOutcome {
    Updated(EastmoneyObservedQuote),
    Unchanged,
    Failed(QuoteAttemptFailure),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuoteAttempt {
    pub ordinal: u16,
    /// Monotonic offsets from construction of this finite stream.
    pub started_elapsed: Duration,
    pub ended_elapsed: Duration,
    pub outcome: QuoteAttemptOutcome,
    pub disposition: QuoteAttemptDisposition,
    pub consecutive_transient_failures: u8,
    pub remaining_attempts: u16,
}

// Keep the legacy error string internal; the new API exposes only the
// fixed failure class. Both APIs consume the same bounded state machine.
struct InternalAttempt {
    record: QuoteAttempt,
    legacy_error: Option<String>,
}

/// Caller-owned, in-memory polling state. Not a durable checkpoint,
/// trade stream, exchange heartbeat or proof of market availability.
pub struct EastmoneyQuotePoller {
    provider: EastmoneyMarketDataProvider,
    code: String,
    venue: Venue,
    interval: Duration,
    max_age: TimeDelta,
    next_attempt: Instant,
    last: Option<EastmoneyObservedQuote>,
}

/// Record the end of an attempt on normal completion or cancellation.
/// Dropping an in-flight caller-owned poll must not permit a burst.
struct AttemptDeadline<'a> {
    next: &'a mut Instant,
    interval: Duration,
}

impl Drop for AttemptDeadline<'_> {
    fn drop(&mut self) {
        *self.next = Instant::now() + self.interval;
    }
}

impl EastmoneyQuotePoller {
    /// Minimum 1 second between requests, maximum configured interval 5
    /// minutes. Source age must be explicitly bounded to 1..=86400 seconds.
    pub fn new(
        provider: EastmoneyMarketDataProvider,
        code: String,
        venue: Venue,
        interval: Duration,
        max_age_seconds: i64,
    ) -> Result<Self, String> {
        validate_scope(&code, venue)?;
        if !(Duration::from_secs(1)..=Duration::from_secs(300)).contains(&interval)
            || !(1..=86400).contains(&max_age_seconds)
        {
            return Err("invalid quote polling interval or maximum source age".into());
        }
        Ok(Self {
            provider,
            code,
            venue,
            interval,
            max_age: TimeDelta::seconds(max_age_seconds),
            next_attempt: Instant::now(),
            last: None,
        })
    }

    /// No hidden retry or network call before the monotonic deadline.
    /// Throttle failures as well as successes. A failed observation
    /// does not update the last accepted quote.
    pub async fn poll(&mut self) -> Result<QuotePollOutcome, String> {
        self.poll_typed()
            .await
            .map_err(QuoteRequestError::into_message)
    }

    async fn poll_typed(&mut self) -> Result<QuotePollOutcome, QuoteRequestError> {
        let now = Instant::now();
        if now < self.next_attempt {
            return Ok(QuotePollOutcome::NotDue(self.next_attempt - now));
        }
        let result = {
            let _deadline = AttemptDeadline {
                next: &mut self.next_attempt,
                interval: self.interval,
            };
            self.provider
                .fetch_observed_quote_typed(&self.code, self.venue)
                .await
        };
        self.accept_at(result?, Utc::now())
            .map_err(QuoteRequestError::Fatal)
    }

    /// Finite, pull-driven stream of source-observed snapshots. No spawned task,
    /// queue or invented market events. Every logical fetch attempt consumes the budget;
    /// identical observations are suppressed. Transient request failures retry
    /// at the existing monotonic interval, but invalid data and exhausted retries
    /// end the stream with an explicit error. Dropping it cancels further polls.
    pub fn into_observation_stream(
        self,
        max_attempts: u16,
        max_consecutive_retries: u8,
    ) -> Result<BoxStream<'static, Result<EastmoneyObservedQuote, String>>, String> {
        Ok(self
            .attempt_stream(max_attempts, max_consecutive_retries)?
            .filter_map(|attempt| async move {
                match attempt.record.outcome {
                    QuoteAttemptOutcome::Updated(quote) => Some(Ok(quote)),
                    QuoteAttemptOutcome::Unchanged => None,
                    QuoteAttemptOutcome::Failed(_) => {
                        let message = attempt.legacy_error.expect("failed attempt has error");
                        if attempt.record.disposition == QuoteAttemptDisposition::Retry {
                            tracing::warn!(
                                attempt = attempt.record.consecutive_transient_failures,
                                reason = %message,
                                "retrying Eastmoney observation"
                            );
                            None
                        } else {
                            Some(Err(message))
                        }
                    }
                }
            })
            .fuse()
            .boxed())
    }

    /// Observe every completed logical fetch in receipt order, including
    /// exact duplicates, retryable errors and terminal failures. The
    /// disposition states the local continuation policy, not that the next
    /// attempt occurred. No task is spawned; dropping the stream stops it.
    /// NotDue waits do not consume a record or a fetch budget.
    pub fn into_attempt_stream(
        self,
        max_attempts: u16,
        max_consecutive_retries: u8,
    ) -> Result<BoxStream<'static, QuoteAttempt>, String> {
        Ok(self
            .attempt_stream(max_attempts, max_consecutive_retries)?
            .map(|attempt| attempt.record)
            .fuse()
            .boxed())
    }

    fn attempt_stream(
        self,
        max_attempts: u16,
        max_consecutive_retries: u8,
    ) -> Result<BoxStream<'static, InternalAttempt>, String> {
        if !(1..=1024).contains(&max_attempts) || max_consecutive_retries > 8 {
            return Err("invalid quote observation stream budget".into());
        }
        let origin = Instant::now();
        Ok(stream::unfold(
            (self, max_attempts, 0u8, false),
            move |(mut poller, remaining, mut retries, terminal)| async move {
                if remaining == 0 || terminal {
                    return None;
                }
                let (started_elapsed, result) = loop {
                    let started = origin.elapsed();
                    match poller.poll_typed().await {
                        Ok(QuotePollOutcome::NotDue(delay)) => tokio::time::sleep(delay).await,
                        result => break (started, result),
                    }
                };
                let ended_elapsed = origin.elapsed();
                let ordinal = max_attempts - remaining + 1;
                let remaining = remaining - 1;
                let success_disposition = if remaining == 0 {
                    QuoteAttemptDisposition::AttemptLimit
                } else {
                    QuoteAttemptDisposition::Continue
                };
                let (outcome, disposition, legacy_error) = match result {
                    Ok(QuotePollOutcome::Updated(quote)) => {
                        retries = 0;
                        (
                            QuoteAttemptOutcome::Updated(quote),
                            success_disposition,
                            None,
                        )
                    }
                    Ok(QuotePollOutcome::Unchanged) => {
                        retries = 0;
                        (QuoteAttemptOutcome::Unchanged, success_disposition, None)
                    }
                    Ok(QuotePollOutcome::NotDue(_)) => unreachable!("wait handled above"),
                    Err(QuoteRequestError::Transient(message)) => {
                        // Count the failed attempt even when it exhausts the
                        // configured retry budget. At most nine failures.
                        retries += 1;
                        let disposition = if remaining == 0 {
                            QuoteAttemptDisposition::AttemptLimit
                        } else if retries > max_consecutive_retries {
                            QuoteAttemptDisposition::RetryLimit
                        } else {
                            QuoteAttemptDisposition::Retry
                        };
                        (
                            QuoteAttemptOutcome::Failed(QuoteAttemptFailure::Transient),
                            disposition,
                            Some(message),
                        )
                    }
                    Err(QuoteRequestError::Fatal(message)) => (
                        QuoteAttemptOutcome::Failed(QuoteAttemptFailure::Fatal),
                        QuoteAttemptDisposition::Fatal,
                        Some(message),
                    ),
                };
                let terminal = !matches!(
                    disposition,
                    QuoteAttemptDisposition::Continue | QuoteAttemptDisposition::Retry
                );
                let record = QuoteAttempt {
                    ordinal,
                    started_elapsed,
                    ended_elapsed,
                    outcome,
                    disposition,
                    consecutive_transient_failures: retries,
                    remaining_attempts: remaining,
                };
                Some((
                    InternalAttempt {
                        record,
                        legacy_error,
                    },
                    (poller, remaining, retries, terminal),
                ))
            },
        )
        .fuse()
        .boxed())
    }

    fn accept_at(
        &mut self,
        quote: EastmoneyObservedQuote,
        now: DateTime<Utc>,
    ) -> Result<QuotePollOutcome, String> {
        let age = now.signed_duration_since(quote.source_timestamp);
        if age > self.max_age || age < TimeDelta::seconds(-5) {
            return Err("quote source timestamp outside allowed age".into());
        }
        if let Some(last) = &self.last {
            if quote.source_timestamp < last.source_timestamp {
                return Err("quote source timestamp regressed".into());
            }
            if quote.source_timestamp == last.source_timestamp {
                return if quote == *last {
                    Ok(QuotePollOutcome::Unchanged)
                } else {
                    Err("different quote at identical source timestamp".into())
                };
            }
        }
        self.last = Some(quote.clone());
        Ok(QuotePollOutcome::Updated(quote))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{EastmoneyConfig, parse_observed_quote};
    use serde_json::Value;

    fn poller() -> EastmoneyQuotePoller {
        EastmoneyQuotePoller::new(
            EastmoneyMarketDataProvider::new(EastmoneyConfig {
                base_url: "http://127.0.0.1:1".into(),
            }),
            "000001".into(),
            Venue::Szse,
            Duration::from_secs(1),
            60,
        )
        .unwrap()
    }

    #[test]
    fn source_age_duplicate_and_regression_do_not_advance() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/eastmoney-szse-observed.json"
        ))
        .unwrap();
        let original =
            parse_observed_quote("000001", Venue::Szse, &fixture["response"].to_string()).unwrap();
        let mut p = poller();
        let now = original.source_timestamp + TimeDelta::seconds(30);
        assert!(
            p.accept_at(original.clone(), now + TimeDelta::seconds(31))
                .is_err()
        );
        assert!(
            p.accept_at(original.clone(), now - TimeDelta::seconds(36))
                .is_err()
        );
        assert!(matches!(
            p.accept_at(original.clone(), now).unwrap(),
            QuotePollOutcome::Updated(_)
        ));
        assert_eq!(
            p.accept_at(original.clone(), now).unwrap(),
            QuotePollOutcome::Unchanged
        );
        let mut changed = original.clone();
        changed.quote.latest_price += rust_decimal::Decimal::new(1, 2);
        assert!(p.accept_at(changed, now).is_err());
        let mut earlier = original.clone();
        earlier.source_timestamp -= TimeDelta::seconds(1);
        assert!(p.accept_at(earlier, now).is_err());
        assert_eq!(p.last.as_ref(), Some(&original));
        let mut later = original;
        later.source_timestamp += TimeDelta::seconds(1);
        assert!(matches!(
            p.accept_at(later, now).unwrap(),
            QuotePollOutcome::Updated(_)
        ));
    }
}
