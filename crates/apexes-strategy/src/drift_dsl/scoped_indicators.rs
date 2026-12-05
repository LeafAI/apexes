//! F04.01: named native indicator instances in a callback's instrument scope.
use super::indicators::{
    bollinger_output_to_drift_value, error_object, macd_output_to_drift_value,
    optional_decimal_field, require_number, require_positive_usize,
};
use apexes_indicators::{Atr, AtrInput, Bollinger, Ema, Indicator, Macd, RollingStdDev, Rsi, Sma};
use drift_script::DriftValue;
use rust_decimal::Decimal;

use crate::checkpoint::CheckpointError;
use apexes_indicators::checkpoint::{
    AtrState, BollingerState, EmaState, MAX_PERIOD, MAX_ROLLING_PERIOD, MacdState, RsiState,
    SmaState, StddevState,
};
pub(super) const MAX_INDICATORS: usize = 16;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Sma,
    Ema,
    Rsi,
    Stddev,
    Macd,
    Bollinger,
    Atr,
}

impl Kind {
    pub(super) const ALL: [Self; 7] = [
        Self::Sma,
        Self::Ema,
        Self::Rsi,
        Self::Stddev,
        Self::Macd,
        Self::Bollinger,
        Self::Atr,
    ];

    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Sma => "sma",
            Self::Ema => "ema",
            Self::Rsi => "rsi",
            Self::Stddev => "stddev",
            Self::Macd => "macd",
            Self::Bollinger => "bollinger",
            Self::Atr => "atr",
        }
    }

    pub(super) fn parse(self, args: &[DriftValue]) -> Result<(Spec, Input), DriftValue> {
        let name = self.name();
        let maximum = match self {
            Self::Sma | Self::Stddev => MAX_ROLLING_PERIOD,
            _ => MAX_PERIOD,
        };
        let period = |index| {
            let value = require_positive_usize(args, index, name)?;
            if value > maximum {
                return Err(error_object(format!(
                    "scoped indicator period exceeds {maximum}"
                )));
            }
            Ok(value)
        };
        let p = period(1)?;
        let expected = match self {
            Self::Macd => 5,
            Self::Bollinger => 4,
            _ => 3,
        };
        if args.len() != expected {
            return Err(error_object(format!(
                "{name}: expected {expected} arguments"
            )));
        }
        let spec = match self {
            Self::Macd => Spec::Macd(p, period(2)?, period(3)?),
            Self::Bollinger => {
                let width = require_number(args, 2, name)?;
                if width < Decimal::ZERO || width > Decimal::from(100) {
                    return Err(error_object(
                        "bollinger deviations must be in 0..=100".into(),
                    ));
                }
                Spec::Bollinger(p, width)
            }
            _ => Spec::Single(self, p),
        };
        let input = if self == Self::Atr {
            let bar = &args[2];
            let field = |key| optional_decimal_field(bar, key, name).map_err(error_object);
            let high = field("high")?;
            let low = field("low")?;
            let close = field("close")?;
            if low <= Decimal::ZERO
                || high < low
                || close < low
                || close > high
                || high > Decimal::from(1_000_000_000_000u64)
            {
                return Err(error_object("atr: invalid or out-of-range OHLC".into()));
            }
            Input::Bar(AtrInput { high, low, close })
        } else {
            let price = require_number(args, expected - 1, name)?;
            if price <= Decimal::ZERO || price > Decimal::from(1_000_000_000_000u64) {
                return Err(error_object(
                    "scoped indicator price must be positive and at most 1e12".into(),
                ));
            }
            Input::Price(price)
        };
        Ok((spec, input))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Spec {
    Single(Kind, usize),
    Macd(usize, usize, usize),
    Bollinger(usize, Decimal),
}
pub(super) enum Input {
    Price(Decimal),
    Bar(AtrInput),
}

#[derive(Clone)]
enum NativeIndicator {
    Sma(Sma),
    Ema(Ema),
    Rsi(Rsi),
    Stddev(RollingStdDev),
    Macd(Macd),
    Bollinger(Bollinger),
    Atr(Atr),
}

#[derive(Clone)]
pub(super) struct Instance {
    spec: Spec,
    native: NativeIndicator,
}

fn number(value: Option<Decimal>) -> DriftValue {
    value.map_or(DriftValue::Null, |n| {
        DriftValue::Number(n.try_into().unwrap_or(f64::NAN))
    })
}

impl Instance {
    pub(super) fn new(spec: Spec) -> Result<Self, DriftValue> {
        let native = match spec {
            Spec::Single(Kind::Sma, p) => NativeIndicator::Sma(Sma::new(p)),
            Spec::Single(Kind::Ema, p) => NativeIndicator::Ema(Ema::new(p)),
            Spec::Single(Kind::Rsi, p) => NativeIndicator::Rsi(Rsi::new(p)),
            Spec::Single(Kind::Stddev, p) => NativeIndicator::Stddev(RollingStdDev::new(p)),
            Spec::Single(Kind::Atr, p) => NativeIndicator::Atr(Atr::new(p)),
            Spec::Macd(f, s, g) => NativeIndicator::Macd(Macd::new(f, s, g)),
            Spec::Bollinger(p, d) => NativeIndicator::Bollinger(Bollinger::new(p, d)),
            _ => {
                return Err(error_object(
                    "invalid scoped indicator specification".into(),
                ));
            }
        };
        Ok(Self { spec, native })
    }

    pub(super) fn update(&mut self, spec: Spec, input: Input) -> Result<DriftValue, DriftValue> {
        if self.spec != spec {
            return Err(error_object(
                "scoped indicator name already has a different configuration".into(),
            ));
        }
        Ok(match (&mut self.native, input) {
            (NativeIndicator::Sma(i), Input::Price(p)) => number(i.update(p)),
            (NativeIndicator::Ema(i), Input::Price(p)) => number(i.update(p)),
            (NativeIndicator::Rsi(i), Input::Price(p)) => number(i.update(p)),
            (NativeIndicator::Stddev(i), Input::Price(p)) => number(i.update(p)),
            (NativeIndicator::Macd(i), Input::Price(p)) => i
                .update(p)
                .map_or(DriftValue::Null, macd_output_to_drift_value),
            (NativeIndicator::Bollinger(i), Input::Price(p)) => i
                .update(p)
                .map_or(DriftValue::Null, bollinger_output_to_drift_value),
            (NativeIndicator::Atr(i), Input::Bar(b)) => number(i.update(b)),
            _ => return Err(error_object("scoped indicator input mismatch".into())),
        })
    }
}

/// Schema-1 state stores native accumulators, not a truncated replay history.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub(super) enum InstanceCheckpoint {
    Sma {
        period: usize,
        state: SmaState,
    },
    Ema {
        period: usize,
        state: EmaState,
    },
    Rsi {
        period: usize,
        state: RsiState,
    },
    Stddev {
        period: usize,
        state: StddevState,
    },
    Atr {
        period: usize,
        state: AtrState,
    },
    Macd {
        fast: usize,
        slow: usize,
        signal: usize,
        state: MacdState,
    },
    Bollinger {
        period: usize,
        width: Decimal,
        state: BollingerState,
    },
}

impl Instance {
    pub(super) fn checkpoint(&self) -> Result<InstanceCheckpoint, CheckpointError> {
        use InstanceCheckpoint as C;
        let checkpoint = match (&self.native, self.spec) {
            (NativeIndicator::Sma(i), Spec::Single(Kind::Sma, period)) => C::Sma {
                period,
                state: SmaState::capture(i),
            },
            (NativeIndicator::Ema(i), Spec::Single(Kind::Ema, period)) => C::Ema {
                period,
                state: EmaState::capture(i),
            },
            (NativeIndicator::Rsi(i), Spec::Single(Kind::Rsi, period)) => C::Rsi {
                period,
                state: RsiState::capture(i),
            },
            (NativeIndicator::Stddev(i), Spec::Single(Kind::Stddev, period)) => C::Stddev {
                period,
                state: StddevState::capture(i),
            },
            (NativeIndicator::Atr(i), Spec::Single(Kind::Atr, period)) => C::Atr {
                period,
                state: AtrState::capture(i),
            },
            (NativeIndicator::Macd(i), Spec::Macd(fast, slow, signal)) => C::Macd {
                fast,
                slow,
                signal,
                state: MacdState::capture(i),
            },
            (NativeIndicator::Bollinger(i), Spec::Bollinger(period, width)) => C::Bollinger {
                period,
                width,
                state: BollingerState::capture(i),
            },
            _ => return Err(CheckpointError::Payload),
        };
        // Do not publish a snapshot that the validated native restore
        // contract would refuse (including excessive accumulated drift).
        checkpoint.clone().restore()?;
        Ok(checkpoint)
    }
}

impl InstanceCheckpoint {
    pub(super) fn restore(self) -> Result<Instance, CheckpointError> {
        use InstanceCheckpoint as C;
        let (spec, native) = match self {
            C::Sma { period, state } => (
                Spec::Single(Kind::Sma, period),
                state.restore(period).map(NativeIndicator::Sma),
            ),
            C::Ema { period, state } => (
                Spec::Single(Kind::Ema, period),
                state.restore(period).map(NativeIndicator::Ema),
            ),
            C::Rsi { period, state } => (
                Spec::Single(Kind::Rsi, period),
                state.restore(period).map(NativeIndicator::Rsi),
            ),
            C::Stddev { period, state } => (
                Spec::Single(Kind::Stddev, period),
                state.restore(period).map(NativeIndicator::Stddev),
            ),
            C::Atr { period, state } => (
                Spec::Single(Kind::Atr, period),
                state.restore(period).map(NativeIndicator::Atr),
            ),
            C::Macd {
                fast,
                slow,
                signal,
                state,
            } => (
                Spec::Macd(fast, slow, signal),
                state.restore(fast, slow, signal).map(NativeIndicator::Macd),
            ),
            C::Bollinger {
                period,
                width,
                state,
            } => (
                Spec::Bollinger(period, width),
                state.restore(period, width).map(NativeIndicator::Bollinger),
            ),
        };
        Ok(Instance {
            spec,
            native: native.map_err(|_| CheckpointError::Payload)?,
        })
    }
}

#[cfg(test)]
mod period_tests {
    use super::*;

    fn args(kind: Kind, p: usize) -> Vec<DriftValue> {
        let mut args = vec![DriftValue::Null, DriftValue::Number(p as f64)];
        match kind {
            Kind::Macd => {
                args.push(DriftValue::Number(30.0));
                args.push(DriftValue::Number(9.0));
            }
            Kind::Bollinger => args.push(DriftValue::Number(2.0)),
            _ => {}
        }
        args.push(DriftValue::Number(100.0));
        args
    }

    #[test]
    fn rolling_period_admission_and_native_restore_agree() {
        for kind in [Kind::Sma, Kind::Stddev] {
            for p in [MAX_PERIOD, MAX_PERIOD + 1, MAX_ROLLING_PERIOD] {
                let Ok((spec, input)) = kind.parse(&args(kind, p)) else {
                    panic!("rolling period rejected");
                };
                let Ok(mut native) = Instance::new(spec) else {
                    panic!("rolling instance rejected");
                };
                assert!(matches!(native.update(spec, input), Ok(DriftValue::Null)));
                assert!(native.checkpoint().unwrap().restore().is_ok());
            }
            assert!(kind.parse(&args(kind, MAX_ROLLING_PERIOD + 1)).is_err());
        }
    }

    #[test]
    fn unrelated_indicators_keep_existing_period_bound() {
        for kind in [Kind::Ema, Kind::Rsi, Kind::Atr, Kind::Macd, Kind::Bollinger] {
            assert!(kind.parse(&args(kind, MAX_PERIOD + 1)).is_err());
        }
        for index in [2, 3] {
            let mut a = args(Kind::Macd, 10);
            a[index] = DriftValue::Number((MAX_PERIOD + 1) as f64);
            assert!(Kind::Macd.parse(&a).is_err());
        }
    }
}
