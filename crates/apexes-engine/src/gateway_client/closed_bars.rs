//! Per-subscription closed-bar admission for guarded gateway consumers.
//! Bars are immutable completed UTC buckets, not developing candles.
use apexes_core::{Bar, BarInterval, MarketEvent, Venue};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;
use std::collections::HashMap;

// At most 64 instruments are supported by the terminal subscriber. Keep
// a larger but finite budget for managed sessions; never silently evict
// watermarks (eviction would permit replay of a previously accepted bar).
const MAX_KEYS: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ClosedBarError {
    Shape,
    Future,
    Replayed,
    Capacity,
}

impl ClosedBarError {
    pub(super) fn reason(self) -> &'static str {
        match self {
            Self::Shape => "market data gateway sent invalid closed bar",
            Self::Future => "market data gateway sent not-yet-closed bar",
            Self::Replayed => "market data gateway sent duplicate or regressing closed bar",
            Self::Capacity => "market data gateway closed bar scope capacity exceeded",
        }
    }
}

fn interval_seconds(interval: BarInterval) -> i64 {
    match interval {
        BarInterval::OneSecond => 1,
        BarInterval::OneMinute => 60,
        BarInterval::FiveMinutes => 300,
        BarInterval::FifteenMinutes => 900,
        BarInterval::OneHour => 3600,
        BarInterval::OneDay => 86400,
    }
}

fn validate_shape(bar: &Bar) -> Result<(), ClosedBarError> {
    let seconds = interval_seconds(bar.interval);
    if bar.symbol.is_empty()
        || bar.symbol.len() > 128
        || bar.open_time.timestamp_subsec_nanos() != 0
        || bar.open_time.timestamp().rem_euclid(seconds) != 0
        || bar
            .open_time
            .checked_add_signed(TimeDelta::seconds(seconds))
            != Some(bar.close_time)
        || bar.low <= Decimal::ZERO
        || bar.low > bar.high
        || !(bar.low..=bar.high).contains(&bar.open)
        || !(bar.low..=bar.high).contains(&bar.close)
        || bar.volume < Decimal::ZERO
    {
        return Err(ClosedBarError::Shape);
    }
    Ok(())
}

#[derive(Default)]
pub(super) struct ClosedBarAdmission {
    latest: HashMap<(Venue, String, BarInterval), DateTime<Utc>>,
}

impl ClosedBarAdmission {
    /// Admit only a complete causal bar; ordinary market events do not
    /// advance the per-interval cursor. Missing buckets are not synthesized
    /// or treated as a gap: a quiet interval may contain no trades.
    pub(super) fn observe(
        &mut self,
        event: &MarketEvent,
        now: DateTime<Utc>,
    ) -> Result<(), ClosedBarError> {
        let MarketEvent::Bar(bar) = event else {
            return Ok(());
        };
        validate_shape(bar)?;
        if bar.close_time > now {
            return Err(ClosedBarError::Future);
        }
        let key = (bar.venue, bar.symbol.clone(), bar.interval);
        if let Some(previous) = self.latest.get_mut(&key) {
            // Identical duplicates and changed payloads for the same close
            // are both ambiguous observations. Neither becomes a callback.
            if bar.open_time < *previous {
                return Err(ClosedBarError::Replayed);
            }
            *previous = bar.close_time;
        } else {
            if self.latest.len() >= MAX_KEYS {
                return Err(ClosedBarError::Capacity);
            }
            self.latest.insert(key, bar.close_time);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn at(seconds: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(seconds, 0).unwrap()
    }

    fn bar(symbol: &str, interval: BarInterval, open: i64) -> Bar {
        Bar {
            symbol: symbol.into(),
            venue: Venue::Binance,
            interval,
            open_time: at(open),
            close_time: at(open + interval_seconds(interval)),
            open: dec!(100),
            high: dec!(105),
            low: dec!(99),
            close: dec!(103),
            volume: dec!(2),
        }
    }

    fn observe(
        gate: &mut ClosedBarAdmission,
        bar: Bar,
        now: DateTime<Utc>,
    ) -> Result<(), ClosedBarError> {
        gate.observe(&MarketEvent::Bar(bar), now)
    }

    #[test]
    fn all_intervals_require_exact_utc_buckets_and_causal_close() {
        for interval in [
            BarInterval::OneSecond,
            BarInterval::OneMinute,
            BarInterval::FiveMinutes,
            BarInterval::FifteenMinutes,
            BarInterval::OneHour,
            BarInterval::OneDay,
        ] {
            let mut gate = ClosedBarAdmission::default();
            let value = bar("BTCUSDT", interval, 0);
            let close = value.close_time;
            assert_eq!(
                observe(&mut gate, value.clone(), close - TimeDelta::nanoseconds(1)),
                Err(ClosedBarError::Future)
            );
            assert!(gate.latest.is_empty());
            assert_eq!(observe(&mut gate, value.clone(), close), Ok(()));
            assert_eq!(
                observe(&mut gate, value, close),
                Err(ClosedBarError::Replayed)
            );
        }
    }

    #[test]
    fn malformed_buckets_and_fractional_edges_do_not_poison_cursor() {
        let mut gate = ClosedBarAdmission::default();
        let valid = bar("BTCUSDT", BarInterval::OneMinute, 60);
        let mut invalid = valid.clone();
        invalid.open_time += TimeDelta::seconds(1);
        invalid.close_time += TimeDelta::seconds(1);
        assert_eq!(
            observe(&mut gate, invalid, at(300)),
            Err(ClosedBarError::Shape)
        );
        let mut invalid = valid.clone();
        invalid.close_time -= TimeDelta::milliseconds(1);
        assert_eq!(
            observe(&mut gate, invalid, at(300)),
            Err(ClosedBarError::Shape)
        );
        let mut invalid = valid.clone();
        invalid.open_time += TimeDelta::nanoseconds(1);
        invalid.close_time += TimeDelta::nanoseconds(1);
        assert_eq!(
            observe(&mut gate, invalid, at(300)),
            Err(ClosedBarError::Shape)
        );
        let mut invalid = valid.clone();
        invalid.close_time = invalid.open_time;
        assert_eq!(
            observe(&mut gate, invalid, at(300)),
            Err(ClosedBarError::Shape)
        );
        assert!(gate.latest.is_empty());
        assert_eq!(observe(&mut gate, valid, at(300)), Ok(()));
    }

    #[test]
    fn invalid_ohlcv_and_scope_refuse_without_state_change() {
        let valid = bar("BTCUSDT", BarInterval::OneMinute, 0);
        for invalid in [
            Bar {
                low: dec!(0),
                ..valid.clone()
            },
            Bar {
                high: dec!(98),
                ..valid.clone()
            },
            Bar {
                open: dec!(106),
                ..valid.clone()
            },
            Bar {
                close: dec!(98),
                ..valid.clone()
            },
            Bar {
                volume: dec!(-1),
                ..valid.clone()
            },
            Bar {
                symbol: String::new(),
                ..valid.clone()
            },
            Bar {
                symbol: "x".repeat(129),
                ..valid.clone()
            },
        ] {
            let mut gate = ClosedBarAdmission::default();
            assert_eq!(
                observe(&mut gate, invalid, at(120)),
                Err(ClosedBarError::Shape)
            );
            assert!(gate.latest.is_empty());
        }
        let mut gate = ClosedBarAdmission::default();
        assert_eq!(
            observe(
                &mut gate,
                Bar {
                    volume: Decimal::ZERO,
                    ..valid
                },
                at(120)
            ),
            Ok(())
        );
    }

    #[test]
    fn duplicate_conflict_and_regression_do_not_move_latest() {
        let mut gate = ClosedBarAdmission::default();
        let original = bar("BTCUSDT", BarInterval::OneMinute, 120);
        assert_eq!(observe(&mut gate, original.clone(), at(240)), Ok(()));
        let conflict = Bar {
            close: dec!(104),
            ..original.clone()
        };
        assert_eq!(
            observe(&mut gate, conflict, at(240)),
            Err(ClosedBarError::Replayed)
        );
        assert_eq!(
            observe(&mut gate, original, at(240)),
            Err(ClosedBarError::Replayed)
        );
        assert_eq!(
            observe(
                &mut gate,
                bar("BTCUSDT", BarInterval::OneMinute, 60),
                at(240)
            ),
            Err(ClosedBarError::Replayed)
        );
        assert_eq!(
            observe(
                &mut gate,
                bar("BTCUSDT", BarInterval::OneMinute, 180),
                at(240)
            ),
            Ok(())
        );
    }

    #[test]
    fn quiet_gaps_and_independent_symbol_interval_venue_do_not_share_watermarks() {
        let mut gate = ClosedBarAdmission::default();
        let late = bar("BTCUSDT", BarInterval::OneMinute, 600);
        assert_eq!(observe(&mut gate, late, at(900)), Ok(()));
        let other = bar("ETHUSDT", BarInterval::OneMinute, 0);
        assert_eq!(observe(&mut gate, other, at(900)), Ok(()));
        let other_interval = bar("BTCUSDT", BarInterval::FiveMinutes, 0);
        assert_eq!(observe(&mut gate, other_interval, at(900)), Ok(()));
        let next = bar("BTCUSDT", BarInterval::OneMinute, 1200);
        assert_eq!(observe(&mut gate, next, at(1260)), Ok(()));
        let foreign = Bar {
            venue: Venue::Okx,
            ..bar("BTCUSDT", BarInterval::OneMinute, 0)
        };
        assert_eq!(observe(&mut gate, foreign, at(1260)), Ok(()));
        assert_eq!(gate.latest.len(), 4);
    }

    #[test]
    fn capacity_is_bounded_without_watermark_eviction() {
        let mut gate = ClosedBarAdmission::default();
        for n in 0..MAX_KEYS {
            assert_eq!(
                observe(
                    &mut gate,
                    bar(&format!("SYM{n}"), BarInterval::OneMinute, 0),
                    at(120)
                ),
                Ok(())
            );
        }
        assert_eq!(
            observe(&mut gate, bar("EXTRA", BarInterval::OneMinute, 0), at(120)),
            Err(ClosedBarError::Capacity)
        );
        assert_eq!(
            observe(&mut gate, bar("SYM0", BarInterval::OneMinute, 0), at(120)),
            Err(ClosedBarError::Replayed)
        );
        assert_eq!(
            observe(&mut gate, bar("SYM0", BarInterval::OneMinute, 60), at(120)),
            Ok(())
        );
        assert_eq!(gate.latest.len(), MAX_KEYS);
    }
}
