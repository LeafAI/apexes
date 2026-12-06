//! F04.05: deterministic scoped state serialization. All floats are encoded
//! as their finite IEEE-754 bits, not via a potentially lossy JSON number.
use super::super::scoped_indicators::InstanceCheckpoint;
use super::*;
use crate::checkpoint::CheckpointError;
use crate::event_time::TimeCheckpoint;
use apexes_core::{Instrument, Venue};
use serde::{Deserialize, Serialize};

type Result<T> = std::result::Result<T, CheckpointError>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::drift_dsl) struct InstrumentKey {
    venue: Venue,
    symbol: String,
}

impl InstrumentKey {
    pub(in crate::drift_dsl) fn from_instruments(instruments: &[Instrument]) -> Result<Vec<Self>> {
        if instruments.is_empty() || instruments.len() > MAX_SYMBOLS {
            return Err(CheckpointError::Identity);
        }
        let mut keys = instruments
            .iter()
            .map(|i| Self {
                venue: i.venue,
                symbol: i.symbol.clone(),
            })
            .collect::<Vec<_>>();
        keys.sort_by_key(Self::sort_key);
        if keys.iter().any(|k| !k.valid()) || keys.windows(2).any(|w| w[0] == w[1]) {
            return Err(CheckpointError::Identity);
        }
        Ok(keys)
    }
    pub(in crate::drift_dsl) fn matches(&self, event: &MarketEvent) -> bool {
        self.venue == event.venue() && self.symbol == event.symbol()
    }
    fn sort_key(&self) -> (String, String) {
        (format!("{:?}", self.venue), self.symbol.clone())
    }
    fn valid(&self) -> bool {
        !self.symbol.is_empty() && self.symbol.len() <= MAX_NAME_BYTES
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", deny_unknown_fields)]
enum Value {
    Number(u64),
    Bool(bool),
    Null,
    String(String),
    Array(Vec<u64>),
}

impl Value {
    fn capture(value: &DriftValue) -> Result<Self> {
        if !valid_value(value) {
            return Err(CheckpointError::Payload);
        }
        Ok(match value {
            DriftValue::Number(n) => Self::Number(n.to_bits()),
            DriftValue::Bool(b) => Self::Bool(*b),
            DriftValue::Null => Self::Null,
            DriftValue::String(s) => Self::String(s.as_str().to_owned()),
            DriftValue::Array(values) => Self::Array(
                values
                    .iter()
                    .map(|v| match v {
                        DriftValue::Number(n) => Ok(n.to_bits()),
                        _ => Err(CheckpointError::Payload),
                    })
                    .collect::<Result<_>>()?,
            ),
            _ => return Err(CheckpointError::Payload),
        })
    }
    fn restore(self) -> Result<DriftValue> {
        let value = match self {
            Self::Number(bits) => DriftValue::Number(f64::from_bits(bits)),
            Self::Bool(b) => DriftValue::Bool(b),
            Self::Null => DriftValue::Null,
            Self::String(s) => DriftValue::String(Arc::new(s)),
            Self::Array(bits) => DriftValue::Array(
                bits.into_iter()
                    .map(|n| DriftValue::Number(f64::from_bits(n)))
                    .collect(),
            ),
        };
        if !valid_value(&value) {
            return Err(CheckpointError::Payload);
        }
        Ok(value)
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    instrument: InstrumentKey,
    values: Vec<(String, Value)>,
    indicators: Vec<(String, InstanceCheckpoint)>,
    time: TimeCheckpoint,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::drift_dsl) struct ScriptCheckpoint {
    entries: Vec<Entry>,
}

fn capture_entry(key: &(Venue, String), state: &InstrumentState) -> Result<Entry> {
    let instrument = InstrumentKey {
        venue: key.0,
        symbol: key.1.clone(),
    };
    if !instrument.valid() {
        return Err(CheckpointError::Identity);
    }
    if state.values.len() > MAX_KEYS
        || state.indicators.len() > MAX_INDICATORS
        || state
            .values
            .keys()
            .chain(state.indicators.keys())
            .any(|key| !valid_name(key))
        || (state.values.is_empty() && state.indicators.is_empty() && state.time.is_empty())
    {
        return Err(CheckpointError::Payload);
    }
    let mut values = state
        .values
        .iter()
        .map(|(k, v)| Ok((k.clone(), Value::capture(v)?)))
        .collect::<Result<Vec<_>>>()?;
    values.sort_by(|a, b| a.0.cmp(&b.0));
    let mut indicators = state
        .indicators
        .iter()
        .map(|(k, v)| Ok((k.clone(), v.checkpoint()?)))
        .collect::<Result<Vec<_>>>()?;
    indicators.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(Entry {
        instrument,
        values,
        indicators,
        time: state.time.checked_checkpoint()?,
    })
}

impl ScriptCheckpoint {
    pub(in crate::drift_dsl) fn empty() -> Self {
        Self { entries: vec![] }
    }
}

impl ScriptState {
    pub(super) fn entry_size(
        key: &(Venue, String),
        state: &InstrumentState,
        limit: usize,
    ) -> Result<usize> {
        super::super::checkpoint_budget::encoded_len(&capture_entry(key, state)?, limit)
    }

    /// Account for exact array separators and entry replacement without
    /// serializing unchanged native rolling windows again.
    pub(in crate::drift_dsl) fn checkpoint_size_after(
        &self,
        replacement: Option<(&(Venue, String), usize)>,
        limit: usize,
    ) -> Result<usize> {
        let mut size =
            super::super::checkpoint_budget::encoded_len(&ScriptCheckpoint::empty(), limit)?;
        let mut count = 0usize;
        let mut add = |bytes: usize| -> Result<()> {
            size = size
                .checked_add(bytes)
                .and_then(|n| n.checked_add(usize::from(count != 0)))
                .filter(|n| *n <= limit)
                .ok_or(CheckpointError::TooLarge)?;
            count += 1;
            Ok(())
        };
        for (key, state) in self.0.entries() {
            if replacement.is_some_and(|(candidate, _)| candidate == key) {
                continue;
            }
            let bytes = match state.checkpoint_entry_bytes {
                Some(bytes) => bytes,
                None => Self::entry_size(key, state, limit)?,
            };
            add(bytes)?;
        }
        if let Some((_, bytes)) = replacement {
            add(bytes)?;
        }
        Ok(size)
    }

    /// Rebuild derived runtime sizes after a verified schema-v2 restore.
    pub(in crate::drift_dsl) fn cache_checkpoint_sizes(&mut self) -> Result<()> {
        let sizes = self
            .0
            .entries()
            .map(|(key, state)| {
                Ok((
                    key.clone(),
                    Self::entry_size(key, state, crate::checkpoint::MAX_PAYLOAD_BYTES)?,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        for (key, size) in sizes {
            self.0
                .get_checkpoint_mut(&key)
                .ok_or(CheckpointError::Payload)?
                .checkpoint_entry_bytes = Some(size);
        }
        Ok(())
    }

    pub(in crate::drift_dsl) fn checkpoint(&self) -> Result<ScriptCheckpoint> {
        let mut entries = self
            .0
            .entries()
            .map(|(key, value)| capture_entry(key, value))
            .collect::<Result<Vec<_>>>()?;
        entries.sort_by_key(|entry| entry.instrument.sort_key());
        Ok(ScriptCheckpoint { entries })
    }
}

fn valid_name(name: &str) -> bool {
    !name.is_empty() && name.len() <= MAX_NAME_BYTES
}

fn restore_map<V, T>(
    entries: Vec<(String, V)>,
    limit: usize,
    restore: impl Fn(V) -> Result<T>,
) -> Result<HashMap<String, T>> {
    if entries.len() > limit || !entries.windows(2).all(|w| w[0].0 < w[1].0) {
        return Err(CheckpointError::Payload);
    }
    let mut map = HashMap::new();
    for (key, value) in entries {
        if !valid_name(&key) || map.contains_key(&key) {
            return Err(CheckpointError::Payload);
        }
        map.insert(key, restore(value)?);
    }
    Ok(map)
}

impl ScriptCheckpoint {
    pub(in crate::drift_dsl) fn restore(
        self,
        scope: &[InstrumentKey],
        through: DateTime<Utc>,
    ) -> Result<ScriptState> {
        if scope.is_empty()
            || scope.len() > MAX_SYMBOLS
            || scope.iter().any(|key| !key.valid())
            || scope
                .iter()
                .enumerate()
                .any(|(index, key)| scope[..index].contains(key))
        {
            return Err(CheckpointError::Identity);
        }
        if self.entries.len() > MAX_SYMBOLS
            || !self
                .entries
                .windows(2)
                .all(|w| w[0].instrument.sort_key() < w[1].instrument.sort_key())
        {
            return Err(CheckpointError::Payload);
        }
        let mut state = ScriptState::default();
        for entry in self.entries {
            if !entry.instrument.valid() || !scope.contains(&entry.instrument) {
                return Err(CheckpointError::Identity);
            }
            let instrument = (entry.instrument.venue, entry.instrument.symbol);
            let restored = InstrumentState {
                values: restore_map(entry.values, MAX_KEYS, Value::restore)?,
                indicators: restore_map(
                    entry.indicators,
                    MAX_INDICATORS,
                    InstanceCheckpoint::restore,
                )?,
                time: entry.time.restore(through)?,
                checkpoint_entry_bytes: None,
            };
            // A clean callback never creates an entry. An empty entry would
            // otherwise consume capacity without any committed observation.
            if restored.values.is_empty()
                && restored.indicators.is_empty()
                && restored.time.is_empty()
            {
                return Err(CheckpointError::Payload);
            }
            state
                .0
                .insert_checkpoint(instrument, restored)
                .map_err(|_| CheckpointError::Payload)?;
        }
        Ok(state)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{Bar, BarInterval, TradeEvent};
    use rust_decimal::Decimal;

    fn time(ms: i64) -> DateTime<Utc> {
        DateTime::from_timestamp_millis(ms).unwrap()
    }

    fn key(venue: Venue, symbol: &str) -> InstrumentKey {
        InstrumentKey {
            venue,
            symbol: symbol.into(),
        }
    }

    fn event(key: &InstrumentKey, ms: i64) -> MarketEvent {
        MarketEvent::Trade(TradeEvent {
            venue: key.venue,
            symbol: key.symbol.clone(),
            price: Decimal::ONE,
            quantity: Decimal::ONE,
            side: None,
            trade_id: None,
            timestamp: time(ms),
        })
    }

    fn advance(state: &mut ScriptState, key: &InstrumentKey, ms: i64, price: f64) {
        let event = event(key, ms);
        let stage = state.begin(&event, false);
        let mut lock = stage.0.lock().unwrap();
        lock.state
            .values
            .insert("number".into(), DriftValue::Number(-0.0));
        lock.state.values.insert(
            "string".into(),
            DriftValue::String(Arc::new("state".into())),
        );
        lock.state
            .values
            .insert("bool".into(), DriftValue::Bool(true));
        lock.state.values.insert("null".into(), DriftValue::Null);
        lock.state.values.insert(
            "array".into(),
            DriftValue::Array(vec![
                DriftValue::Number(f64::from_bits(1)),
                DriftValue::Number(price),
            ]),
        );
        lock.state
            .time
            .try_cooldown(
                TimeObservation::new(&event, time(ms)).unwrap(),
                "entry",
                1000,
            )
            .unwrap();
        for kind in Kind::ALL {
            let mut args = vec![
                DriftValue::String(Arc::new(kind.name().into())),
                DriftValue::Number(3.0),
            ];
            if kind == Kind::Macd {
                args.extend([DriftValue::Number(5.0), DriftValue::Number(2.0)]);
            } else if kind == Kind::Bollinger {
                args.push(DriftValue::Number(2.0));
            }
            if kind == Kind::Atr {
                args.push(DriftValue::Object(HashMap::from([
                    ("high".into(), DriftValue::Number(price + 1.0)),
                    ("low".into(), DriftValue::Number(price - 1.0)),
                    ("close".into(), DriftValue::Number(price)),
                ])));
            } else {
                args.push(DriftValue::Number(price));
            }
            lock.update_indicator(kind, &args).unwrap();
        }
        lock.dirty = true;
        drop(lock);
        assert!(state.finish(&event, stage, true));
    }

    fn payload(state: &ScriptState) -> String {
        serde_json::to_string(&state.checkpoint().unwrap()).unwrap()
    }

    #[test]
    fn every_indicator_and_value_round_trips_before_and_after_warmup() {
        let keys = [
            key(Venue::Binance, "BTCUSDT"),
            key(Venue::Binance, "ETHUSDT"),
            key(Venue::Okx, "BTCUSDT"),
        ];
        for cut in [0, 1, 2, 3, 5, 9, 50] {
            let mut original = ScriptState::default();
            for i in 0..cut {
                for (j, key) in keys.iter().enumerate() {
                    advance(
                        &mut original,
                        key,
                        i * 100,
                        10.0 + j as f64 * 100.0 + ((i * 13) % 23) as f64 / 7.0,
                    );
                }
            }
            let before = payload(&original);
            let mut restored = serde_json::from_str::<ScriptCheckpoint>(&before)
                .unwrap()
                .restore(&keys, time(cut * 100))
                .unwrap();
            assert_eq!(payload(&restored), before);
            for i in cut..cut + 12 {
                for (j, key) in keys.iter().enumerate() {
                    let price = 10.0 + j as f64 * 100.0 + ((i * 13) % 23) as f64 / 7.0;
                    advance(&mut original, key, i * 100, price);
                    advance(&mut restored, key, i * 100, price);
                }
                assert_eq!(
                    payload(&original),
                    payload(&restored),
                    "cut={cut}, step={i}"
                );
            }
        }
    }

    #[test]
    fn closed_bar_and_elapsed_gate_survive_and_reject_future_boundary() {
        let key = key(Venue::Binance, "BTCUSDT");
        let bar = MarketEvent::Bar(Bar {
            venue: key.venue,
            symbol: key.symbol.clone(),
            open: Decimal::ONE,
            high: Decimal::ONE,
            low: Decimal::ONE,
            close: Decimal::ONE,
            volume: Decimal::ONE,
            interval: BarInterval::OneSecond,
            open_time: time(0),
            close_time: time(1000),
        });
        let mut original = ScriptState::default();
        let stage = original.begin(&bar, true);
        let obs = TimeObservation::new(&bar, time(1000));
        {
            let mut stage = stage.0.lock().unwrap();
            assert!(stage.apply_time(obs, TimeOperation::Bar, &[]).unwrap());
            assert!(
                stage
                    .state
                    .time
                    .try_cooldown(obs.unwrap(), "entry", 1000)
                    .unwrap()
            );
        }
        assert!(original.finish(&bar, stage, true));
        let checkpoint = original.checkpoint().unwrap();
        assert!(
            checkpoint
                .clone()
                .restore(std::slice::from_ref(&key), time(999))
                .is_err()
        );
        let mut restored = checkpoint
            .restore(std::slice::from_ref(&key), time(1000))
            .unwrap();
        let stage = restored.begin(&bar, true);
        {
            let mut stage = stage.0.lock().unwrap();
            assert!(!stage.apply_time(obs, TimeOperation::Bar, &[]).unwrap());
            assert!(
                !stage
                    .state
                    .time
                    .try_cooldown(obs.unwrap(), "entry", 1000)
                    .unwrap()
            );
            let next = event(&key, 2000);
            assert!(
                stage
                    .state
                    .time
                    .try_cooldown(
                        TimeObservation::new(&next, time(2000)).unwrap(),
                        "entry",
                        1000
                    )
                    .unwrap()
            );
        }
        assert!(restored.finish(&bar, stage, true));
    }

    #[test]
    fn empty_instrument_entries_are_refused_but_empty_sessions_are_valid() {
        let key = key(Venue::Binance, "BTCUSDT");
        let scope = std::slice::from_ref(&key);
        let empty = ScriptState::default();
        let checkpoint = empty.checkpoint().unwrap();
        assert_eq!(
            payload(&checkpoint.restore(scope, time(1000)).unwrap()),
            payload(&empty)
        );
        let forged = ScriptCheckpoint {
            entries: vec![Entry {
                instrument: key.clone(),
                values: vec![],
                indicators: vec![],
                time: TimeState::default().checkpoint(),
            }],
        };
        assert!(matches!(
            forged.restore(scope, time(1000)),
            Err(CheckpointError::Payload)
        ));
    }

    #[test]
    fn capture_refuses_internal_state_that_cannot_be_restored() {
        let key = key(Venue::Binance, "BTCUSDT");
        let event = event(&key, 1000);
        let mut state = ScriptState::default();
        assert!(state.0.insert(&event, InstrumentState::default()).is_ok());
        assert!(matches!(state.checkpoint(), Err(CheckpointError::Payload)));
        let value = DriftValue::Number(1.0);
        for invalid in [
            HashMap::from([(String::new(), value.clone())]),
            HashMap::from([("x".repeat(MAX_NAME_BYTES + 1), value.clone())]),
            (0..=MAX_KEYS)
                .map(|i| (format!("key{i}"), value.clone()))
                .collect(),
            HashMap::from([("value".into(), DriftValue::Number(f64::INFINITY))]),
        ] {
            let internal = InstrumentState {
                values: invalid,
                ..Default::default()
            };
            assert!(state.0.insert(&event, internal).is_ok());
            assert!(matches!(state.checkpoint(), Err(CheckpointError::Payload)));
        }
        let mut invalid = ScriptState::default();
        let internal = InstrumentState {
            values: HashMap::from([("ok".into(), value)]),
            ..Default::default()
        };
        assert!(
            invalid
                .0
                .insert_checkpoint((Venue::Okx, String::new()), internal)
                .is_ok()
        );
        assert!(matches!(
            invalid.checkpoint(),
            Err(CheckpointError::Identity)
        ));
    }

    #[test]
    fn invalid_universe_is_rejected_even_for_empty_checkpoint() {
        let valid = key(Venue::Binance, "BTCUSDT");
        let empty_symbol = key(Venue::Binance, "");
        let long_symbol = key(Venue::Okx, &"X".repeat(MAX_NAME_BYTES + 1));
        let too_many = (0..=MAX_SYMBOLS)
            .map(|i| key(Venue::Binance, &format!("S{i}")))
            .collect::<Vec<_>>();
        let checkpoint = ScriptState::default().checkpoint().unwrap();
        for scope in [
            vec![],
            vec![valid.clone(), valid.clone()],
            vec![valid.clone(), empty_symbol],
            vec![valid.clone(), long_symbol],
            too_many,
        ] {
            assert!(matches!(
                checkpoint.clone().restore(&scope, time(1000)),
                Err(CheckpointError::Identity)
            ));
        }
        assert!(checkpoint.restore(&[valid], time(1000)).is_ok());
    }

    #[test]
    fn maximum_universe_preserves_venue_distinction() {
        let mut scope = (0..MAX_SYMBOLS - 1)
            .map(|i| key(Venue::Binance, &format!("S{i}")))
            .collect::<Vec<_>>();
        scope.push(key(Venue::Okx, "S0"));
        let mut original = ScriptState::default();
        for (index, instrument) in scope.iter().enumerate() {
            let event = event(instrument, 1000);
            let stage = original.begin(&event, true);
            {
                let mut guard = stage.0.lock().unwrap();
                guard
                    .state
                    .values
                    .insert("index".into(), DriftValue::Number(index as f64));
                guard.dirty = true;
            }
            assert!(original.finish(&event, stage, true));
        }
        let checkpoint = original.checkpoint().unwrap();
        assert_eq!(checkpoint.entries.len(), MAX_SYMBOLS);
        scope.reverse();
        let mut restored = checkpoint.restore(&scope, time(1000)).unwrap();
        assert_eq!(payload(&restored), payload(&original));
        let extra = event(&key(Venue::Binance, "overflow"), 1000);
        let stage = restored.begin(&extra, true);
        assert!(!stage.0.lock().unwrap().writable);
        assert!(restored.finish(&extra, stage, true));
        assert_eq!(payload(&restored), payload(&original));
    }

    #[test]
    fn null_only_state_is_not_an_empty_entry() {
        let key = key(Venue::Binance, "BTCUSDT");
        let mut original = ScriptState::default();
        let event = event(&key, 1000);
        let stage = original.begin(&event, true);
        {
            let mut guard = stage.0.lock().unwrap();
            guard.state.values.insert("null".into(), DriftValue::Null);
            guard.dirty = true;
        }
        assert!(original.finish(&event, stage, true));
        let restored = original
            .checkpoint()
            .unwrap()
            .restore(&[key], time(1000))
            .unwrap();
        assert_eq!(payload(&restored), payload(&original));
    }

    #[test]
    fn checkpoint_value_boundaries_round_trip_without_precision_loss() {
        let scope = key(Venue::Binance, "BTCUSDT");
        let event = event(&scope, 1000);
        let mut state = ScriptState::default();
        let stage = state.begin(&event, false);
        {
            let mut guard = stage.0.lock().unwrap();
            guard.state.values = HashMap::from([
                ("negative_zero".into(), DriftValue::Number(-0.0)),
                ("subnormal".into(), DriftValue::Number(f64::from_bits(1))),
                ("largest".into(), DriftValue::Number(f64::MAX)),
                (
                    "text".into(),
                    DriftValue::String(Arc::new("é".repeat(MAX_STRING_BYTES / 2))),
                ),
                (
                    "array".into(),
                    DriftValue::Array(vec![DriftValue::Number(-0.0); MAX_ARRAY_LEN]),
                ),
                ("x".repeat(MAX_NAME_BYTES), DriftValue::Bool(false)),
            ]);
            guard.dirty = true;
        }
        assert!(state.finish(&event, stage, true));
        let encoded = payload(&state);
        let restored = serde_json::from_str::<ScriptCheckpoint>(&encoded)
            .unwrap()
            .restore(&[scope], time(1000))
            .unwrap();
        assert_eq!(payload(&restored), encoded);
        let stage = restored.begin(&event, true);
        let guard = stage.0.lock().unwrap();
        for (name, expected) in [
            ("negative_zero", (-0.0f64).to_bits()),
            ("subnormal", 1),
            ("largest", f64::MAX.to_bits()),
        ] {
            let DriftValue::Number(number) = guard.state.values[name] else {
                panic!("expected number")
            };
            assert_eq!(number.to_bits(), expected);
        }
        assert!(
            matches!(&guard.state.values["array"], DriftValue::Array(values) if values.len() == MAX_ARRAY_LEN && values.iter().all(|v| matches!(v, DriftValue::Number(n) if n.to_bits() == (-0.0f64).to_bits())))
        );
    }

    #[test]
    fn checkpoint_bytes_are_independent_of_instrument_insertion_order() {
        let keys = [
            key(Venue::Binance, "BTCUSDT"),
            key(Venue::Okx, "BTCUSDT"),
            key(Venue::Binance, "ETHUSDT"),
        ];
        let mut forward = ScriptState::default();
        let mut reverse = ScriptState::default();
        for step in 1..=4 {
            for (index, instrument) in keys.iter().enumerate() {
                advance(&mut forward, instrument, step * 1000, 20.0 + index as f64);
            }
            for (index, instrument) in keys.iter().enumerate().rev() {
                advance(&mut reverse, instrument, step * 1000, 20.0 + index as f64);
            }
            assert_eq!(payload(&forward), payload(&reverse));
        }
        let mut forged = forward.checkpoint().unwrap();
        forged.entries.reverse();
        assert!(matches!(
            forged.restore(&keys, time(4000)),
            Err(CheckpointError::Payload)
        ));
    }

    #[test]
    fn serialized_value_limits_are_checked_before_admission() {
        let scope = key(Venue::Binance, "BTCUSDT");
        let mut state = ScriptState::default();
        advance(&mut state, &scope, 1000, 20.0);
        let original = state.checkpoint().unwrap();
        for value in [
            Value::Number(f64::INFINITY.to_bits()),
            Value::Number(f64::NEG_INFINITY.to_bits()),
            Value::String("é".repeat(MAX_STRING_BYTES / 2 + 1)),
            Value::Array(vec![0; MAX_ARRAY_LEN + 1]),
            Value::Array(vec![f64::NAN.to_bits()]),
        ] {
            let mut forged = original.clone();
            forged.entries[0].values[0].1 = value;
            assert!(matches!(
                forged.restore(std::slice::from_ref(&scope), time(1000)),
                Err(CheckpointError::Payload)
            ));
        }
        for name in [String::new(), "é".repeat(MAX_NAME_BYTES / 2 + 1)] {
            let mut forged = original.clone();
            forged.entries[0].values[0].0 = name;
            assert!(matches!(
                forged.restore(std::slice::from_ref(&scope), time(1000)),
                Err(CheckpointError::Payload)
            ));
        }
        let mut forged = original.clone();
        forged.entries[0].values = (0..=MAX_KEYS)
            .map(|i| (format!("key{i:02}"), Value::Bool(true)))
            .collect();
        assert!(matches!(
            forged.restore(std::slice::from_ref(&scope), time(1000)),
            Err(CheckpointError::Payload)
        ));
        let mut forged = original.clone();
        let indicator = forged.entries[0].indicators[0].1.clone();
        forged.entries[0].indicators = (0..=MAX_INDICATORS)
            .map(|i| (format!("key{i:02}"), indicator.clone()))
            .collect();
        assert!(matches!(
            forged.restore(std::slice::from_ref(&scope), time(1000)),
            Err(CheckpointError::Payload)
        ));
        let mut forged = original;
        forged.entries[0].indicators.reverse();
        assert!(matches!(
            forged.restore(&[scope], time(1000)),
            Err(CheckpointError::Payload)
        ));
    }

    #[test]
    fn invalid_scope_duplicate_keys_invalid_values_and_indicators_are_refused() {
        let key = key(Venue::Binance, "BTCUSDT");
        let mut original = ScriptState::default();
        advance(&mut original, &key, 1000, 20.0);
        let checkpoint = original.checkpoint().unwrap();
        let scope = std::slice::from_ref(&key);
        assert!(checkpoint.clone().restore(&[], time(1000)).is_err());
        let mut duplicate = checkpoint.clone();
        duplicate.entries.push(duplicate.entries[0].clone());
        assert!(duplicate.restore(scope, time(1000)).is_err());
        let mut invalid = checkpoint.clone();
        invalid.entries[0].values[0].1 = Value::Number(f64::NAN.to_bits());
        assert!(invalid.restore(scope, time(1000)).is_err());
        let mut duplicate = checkpoint.clone();
        let value = duplicate.entries[0].values[0].clone();
        duplicate.entries[0].values.push(value);
        assert!(duplicate.restore(scope, time(1000)).is_err());
        let mut invalid = serde_json::to_value(checkpoint).unwrap();
        // ATR is alphabetically first. Its configured period must agree
        // with the validated native state and cannot be zero.
        invalid["entries"][0]["indicators"][0][1]["period"] = 0.into();
        assert!(
            serde_json::from_value::<ScriptCheckpoint>(invalid)
                .unwrap()
                .restore(scope, time(1000))
                .is_err()
        );
    }
}
