//! Conservative elapsed-time bounds shared by the two live wallet caches.
//! These are local evidence clocks, never exchange publication timestamps.
use chrono::{DateTime, TimeDelta, Utc};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug)]
pub(crate) struct Stamp {
    pub(crate) wall: DateTime<Utc>,
    pub(crate) mono: Instant,
}

impl Stamp {
    pub(crate) fn now() -> Self {
        Self {
            wall: Utc::now(),
            mono: Instant::now(),
        }
    }

    pub(crate) fn age(self, earlier: Self) -> Option<Duration> {
        Some(
            (self.wall - earlier.wall)
                .to_std()
                .ok()?
                .max(self.mono.checked_duration_since(earlier.mono)?),
        )
    }
}

#[derive(Default)]
pub(crate) struct WalletClock {
    raw: Option<Stamp>,
    effective: Option<DateTime<Utc>>,
    recovery_after: Option<DateTime<Utc>>,
}

impl WalletClock {
    /// The projected clock cannot be reset by a new request or a new scope.
    /// Reject either clock regressing and retain the last accepted boundary.
    pub(crate) fn advance(&mut self, now: Stamp) -> Option<DateTime<Utc>> {
        let next = match (self.raw, self.effective) {
            (Some(last), Some(previous)) => {
                let projected = now.age(last).and_then(|_| {
                    now.mono
                        .checked_duration_since(last.mono)
                        .and_then(|elapsed| TimeDelta::from_std(elapsed).ok())
                        .and_then(|elapsed| previous.checked_add_signed(elapsed))
                });
                let Some(projected) = projected else {
                    self.recovery_after = Some(previous);
                    return None;
                };
                now.wall.max(projected)
            }
            _ => now.wall,
        };
        self.raw = Some(now);
        self.effective = Some(next);
        Some(next)
    }

    pub(crate) fn permits_request(&self, requested: DateTime<Utc>) -> bool {
        self.recovery_after
            .is_none_or(|boundary| requested > boundary)
    }
}

/// Measure from the earliest local refresh start, including time spent
/// acquiring the OMS request handle. The effective UTC clock also captures
/// a wall jump followed by a stall and cannot restart at a newer receipt.
pub(crate) fn within_budget(
    now: Stamp,
    effective: DateTime<Utc>,
    started: Stamp,
    limit: Duration,
) -> bool {
    now.age(started).is_some_and(|age| age <= limit)
        && (effective - started.wall)
            .to_std()
            .is_ok_and(|age| age <= limit)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn origin() -> Stamp {
        Stamp {
            wall: DateTime::from_timestamp(1_800_000_000, 0).unwrap(),
            mono: Instant::now(),
        }
    }

    fn sample(t: Stamp, wall: i64, mono: u64) -> Stamp {
        Stamp {
            wall: t.wall + TimeDelta::seconds(wall),
            mono: t.mono + Duration::from_secs(mono),
        }
    }

    #[test]
    fn projection_survives_a_forward_jump_then_stall_and_clock_catchup() {
        let t = origin();
        let mut clock = WalletClock::default();
        for (wall, mono, expected) in [
            (0, 0, 0),
            (20, 1, 20),
            (20, 11, 30),
            (21, 12, 31),
            (40, 13, 40),
            (40, 14, 41),
        ] {
            assert_eq!(
                clock.advance(sample(t, wall, mono)),
                Some(t.wall + TimeDelta::seconds(expected))
            );
        }
    }

    #[test]
    fn repeated_regressions_preserve_high_watermark_until_strictly_newer_request() {
        let t = origin();
        let mut clock = WalletClock::default();
        clock.advance(t).unwrap();
        let effective = clock.advance(sample(t, 1, 15)).unwrap();
        assert_eq!(effective, t.wall + TimeDelta::seconds(15));
        for bad in [sample(t, 0, 16), sample(t, 2, 14), sample(t, 0, 15)] {
            assert_eq!(clock.advance(bad), None);
            assert!(!clock.permits_request(effective));
            assert!(!clock.permits_request(bad.wall));
        }
        let recovered = sample(t, 16, 17);
        assert!(clock.advance(recovered).is_some());
        assert!(clock.permits_request(recovered.wall));
        assert!(!clock.permits_request(effective));
    }

    #[test]
    fn projection_overflow_fails_closed_and_does_not_wrap() {
        let t = Stamp {
            wall: DateTime::<Utc>::MAX_UTC,
            mono: Instant::now(),
        };
        let mut clock = WalletClock::default();
        assert_eq!(clock.advance(t), Some(t.wall));
        assert_eq!(
            clock.advance(Stamp {
                mono: t.mono + Duration::from_nanos(1),
                ..t
            }),
            None
        );
        assert!(!clock.permits_request(t.wall));
    }

    #[test]
    fn budget_requires_both_raw_and_projected_time_at_exact_boundary() {
        let t = origin();
        let limit = Duration::from_secs(30);
        let effective = t.wall + TimeDelta::seconds(30);
        let now = sample(t, 5, 10);
        assert!(within_budget(now, effective, t, limit));
        assert!(!within_budget(
            now,
            effective + TimeDelta::nanoseconds(1),
            t,
            limit
        ));
        assert!(!within_budget(sample(t, 31, 10), effective, t, limit));
        assert!(!within_budget(sample(t, 5, 31), effective, t, limit));
        assert!(!within_budget(sample(t, -1, 10), effective, t, limit));
    }
}
