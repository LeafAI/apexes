//! Opt-in notification-only strategy timer dispatch. No synthetic market
//! event, trade, price or execution is created by a timer observation.

use apexes_core::ApexesError;
use apexes_strategy::{
    Strategy,
    timer::{TimerError, TimerObservation, TimerSchedule},
};
use chrono::{DateTime, Utc};

const MAX_TIMERS: usize = 1024;

pub(crate) fn timer_error(error: TimerError) -> ApexesError {
    ApexesError::InvalidBacktestConfig {
        reason: format!("strategy timer refused: {error}"),
    }
}

pub(crate) fn initialize(
    strategy: &mut impl Strategy,
    capacity: usize,
    now: DateTime<Utc>,
) -> Result<TimerSchedule, ApexesError> {
    if capacity > MAX_TIMERS {
        return Err(timer_error(TimerError::Capacity));
    }
    let mut schedule = TimerSchedule::new(now, capacity).map_err(timer_error)?;
    strategy
        .initialize_timers(&mut schedule.registration())
        .map_err(timer_error)?;
    Ok(schedule)
}

/// Due callbacks precede a market event observed at the same instant.
/// Advance the entire due batch before callbacks, so already-due timers
/// cannot be cancelled or reordered from within an earlier callback.
pub(crate) fn dispatch_due(
    strategy: &mut impl Strategy,
    schedule: &mut TimerSchedule,
    now: DateTime<Utc>,
) -> Result<Vec<TimerObservation>, ApexesError> {
    let due = schedule.advance(now).map_err(timer_error)?;
    for &observation in &due {
        strategy
            .on_timer(observation, &mut schedule.registration())
            .map_err(timer_error)?;
    }
    Ok(due)
}
