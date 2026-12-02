//! Independent no-data timer wake primitive. Historical replay should drive
//! TimerSchedule::advance explicitly, not sleep on the host clock.
//! This does not dispatch callbacks or change the unified event loop.

use apexes_strategy::timer::{TimerError, TimerSchedule};
use chrono::{DateTime, Utc};
use std::time::Duration;

const MAX_SLEEP: Duration = Duration::from_millis(250);

/// Wait until the selected deadline is actually available on the supplied
/// observation clock. No queue mutation occurs, including on cancellation.
/// Return None for an empty schedule; a regressing sample fails closed.
pub async fn wait_for_timer(
    schedule: &TimerSchedule,
    mut now: impl FnMut() -> DateTime<Utc>,
) -> Result<Option<DateTime<Utc>>, TimerError> {
    wait_for_timer_checked(schedule, || Ok(now())).await
}

/// Allow a caller to validate each clock sample, including samples from a
/// wait that is subsequently cancelled. No schedule mutation is performed.
pub(crate) async fn wait_for_timer_checked(
    schedule: &TimerSchedule,
    mut now: impl FnMut() -> Result<DateTime<Utc>, TimerError>,
) -> Result<Option<DateTime<Utc>>, TimerError> {
    let Some(deadline) = schedule.next_deadline() else {
        return Ok(None);
    };
    let mut previous = schedule.watermark();
    loop {
        let observed = now()?;
        if observed < previous {
            return Err(TimerError::Regression);
        }
        previous = observed;
        if observed >= deadline {
            return Ok(Some(observed));
        }
        let delay = (deadline - observed)
            .to_std()
            .map_err(|_| TimerError::Deadline)?;
        tokio::time::sleep(delay.min(MAX_SLEEP)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeDelta;
    use tokio::time::Instant;

    fn at(second: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(second, 0).unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn no_market_data_needed_and_cancelled_wait_does_not_consume_timer() {
        let mut schedule = TimerSchedule::new(at(0), 2).unwrap();
        let id = schedule.schedule(at(3)).unwrap();
        let start = Instant::now();
        let now = || at(0) + TimeDelta::from_std(start.elapsed()).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(1), wait_for_timer(&schedule, now))
                .await
                .is_err()
        );
        assert_eq!(schedule.next_deadline(), Some(at(3)));
        let wake = wait_for_timer(&schedule, now).await.unwrap().unwrap();
        assert_eq!(wake, at(3));
        assert_eq!(start.elapsed(), Duration::from_secs(3));
        assert_eq!(schedule.advance(wake).unwrap()[0].id, id);
        assert_eq!(wait_for_timer(&schedule, now).await.unwrap(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn wall_clock_regression_fails_without_consuming_timer() {
        let mut schedule = TimerSchedule::new(at(0), 1).unwrap();
        schedule.schedule(at(10)).unwrap();
        let mut samples = [at(2), at(1)].into_iter();
        assert_eq!(
            wait_for_timer(&schedule, || samples.next().unwrap()).await,
            Err(TimerError::Regression)
        );
        assert_eq!(schedule.watermark(), at(0));
        assert_eq!(schedule.next_deadline(), Some(at(10)));
    }
}
