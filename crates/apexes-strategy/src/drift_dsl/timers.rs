//! Explicit, notification-only Drift timer hooks for fresh session runners.
//! Named operations are validated before a bounded atomic schedule commit.
//! A failed callback poisons this instance; no checkpoint/recovery is claimed.
use crate::error::StrategyError;
use crate::timer::{
    MAX_EVIDENCE_TIMERS, PendingTimer, TimerError, TimerObservation, TimerRegistration,
};
use chrono::{Duration, SecondsFormat};
use drift_script::{DriftValue, Interpreter};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

const CAPACITY: &str = "apexes_timer_capacity";
const MAX_DELAY_MS: u64 = 7 * 24 * 60 * 60 * 1000;

pub(super) struct DriftTimers {
    capacity: usize,
    start: DriftValue,
    timer: DriftValue,
    market: Option<DriftValue>,
    named: BTreeMap<String, PendingTimer>,
    initialized: bool,
    failed: bool,
}

fn text(value: impl Into<String>) -> DriftValue {
    DriftValue::String(Arc::new(value.into()))
}

fn timestamp(value: chrono::DateTime<chrono::Utc>) -> DriftValue {
    text(value.to_rfc3339_opts(SecondsFormat::Nanos, true))
}

fn integer(value: &DriftValue, max: u64) -> Option<u64> {
    match value {
        DriftValue::Number(value)
            if value.is_finite()
                && *value >= 1.0
                && *value <= max as f64
                && value.fract() == 0.0 =>
        {
            Some(*value as u64)
        }
        _ => None,
    }
}

fn callable(value: &DriftValue) -> bool {
    matches!(value, DriftValue::Function(function) if !function.async_)
}

fn name(value: Option<&DriftValue>) -> Result<String, TimerError> {
    let Some(DriftValue::String(value)) = value else {
        return Err(TimerError::Callback);
    };
    if value.is_empty()
        || value.len() > 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    {
        return Err(TimerError::Callback);
    }
    Ok(value.as_str().to_owned())
}

enum Operation {
    Register(String, u64),
    Cancel(String),
}

fn operations(value: DriftValue) -> Result<Vec<Operation>, TimerError> {
    let DriftValue::Array(values) = value else {
        return Err(TimerError::Callback);
    };
    if values.len() > MAX_EVIDENCE_TIMERS {
        return Err(TimerError::Capacity);
    }
    let mut seen = BTreeSet::new();
    let mut operations = Vec::with_capacity(values.len());
    for value in values {
        let DriftValue::Object(fields) = value else {
            return Err(TimerError::Callback);
        };
        let name = name(fields.get("name"))?;
        if fields.len() != 2 || !seen.insert(name.clone()) {
            return Err(TimerError::Callback);
        }
        match (fields.get("after_ms"), fields.get("cancel")) {
            (Some(delay), None) => operations.push(Operation::Register(
                name,
                integer(delay, MAX_DELAY_MS).ok_or(TimerError::Deadline)?,
            )),
            (None, Some(DriftValue::Bool(true))) => operations.push(Operation::Cancel(name)),
            _ => return Err(TimerError::Callback),
        }
    }
    Ok(operations)
}

impl DriftTimers {
    pub(super) fn discover(
        interpreter: &Interpreter,
        checkpointed: bool,
    ) -> Result<Option<Self>, StrategyError> {
        let env = interpreter.env();
        let Some(capacity) = env.get(CAPACITY) else {
            return Ok(None);
        };
        let invalid = || StrategyError::TimerContract;
        let capacity = integer(&capacity, MAX_EVIDENCE_TIMERS as u64).ok_or_else(invalid)? as usize;
        // Timer-to-name state is session local. Do not admit a checkpoint
        // constructor until the complete strategy/schedule recovery is defined.
        if checkpointed {
            return Err(invalid());
        }
        let start = env
            .get("on_timer_start")
            .filter(callable)
            .ok_or_else(invalid)?;
        let timer = env.get("on_timer").filter(callable).ok_or_else(invalid)?;
        let market = env.get("on_timer_market");
        if market.as_ref().is_some_and(|value| !callable(value))
            || [
                "on_market_event",
                "on_order_outcome",
                "on_fill",
                "on_order_terminal",
                "on_parent_outcome",
            ]
            .iter()
            .any(|name| env.get(name).is_some_and(|value| !callable(&value)))
        {
            return Err(invalid());
        }
        Ok(Some(Self {
            capacity,
            start,
            timer,
            market,
            named: BTreeMap::new(),
            initialized: false,
            failed: false,
        }))
    }

    pub(super) fn capacity(&self) -> usize {
        self.capacity
    }

    pub(super) fn usable(&self) -> bool {
        self.initialized && !self.failed
    }

    fn context(
        &self,
        schedule: &TimerRegistration<'_>,
        due_batch: bool,
    ) -> Result<DriftValue, TimerError> {
        let snapshot = schedule.snapshot()?;
        if snapshot.capacity != self.capacity {
            return Err(TimerError::Snapshot);
        }
        let mut pending = Vec::with_capacity(snapshot.pending.len());
        for entry in &snapshot.pending {
            let (name, _) = self
                .named
                .iter()
                .find(|(_, selected)| *selected == entry)
                .ok_or(TimerError::Snapshot)?;
            pending.push(DriftValue::Object(HashMap::from([
                ("name".into(), text(name.clone())),
                ("id".into(), text(entry.id.get().to_string())),
                ("deadline".into(), timestamp(entry.deadline)),
            ])));
        }
        for selected in self.named.values() {
            if !snapshot.pending.contains(selected)
                && (!due_batch || selected.deadline > snapshot.watermark)
            {
                return Err(TimerError::Snapshot);
            }
        }
        Ok(DriftValue::Object(HashMap::from([
            ("now".into(), timestamp(snapshot.watermark)),
            ("capacity".into(), DriftValue::Number(self.capacity as f64)),
            ("pending".into(), DriftValue::Array(pending)),
        ])))
    }

    fn invoke(
        &mut self,
        interpreter: &mut Interpreter,
        callback: DriftValue,
        args: Vec<DriftValue>,
        schedule: &mut TimerRegistration<'_>,
    ) -> Result<(), TimerError> {
        let value = tokio::runtime::Handle::current()
            .block_on(interpreter.call(callback, args))
            .map_err(|_| TimerError::Callback)?;
        let operations = operations(value)?;
        let mut named = self.named.clone();
        schedule.transaction(|candidate| {
            for operation in operations {
                match operation {
                    Operation::Register(name, delay) => {
                        if named.contains_key(&name) {
                            return Err(TimerError::Callback);
                        }
                        let deadline = candidate
                            .watermark()
                            .checked_add_signed(Duration::milliseconds(delay as i64))
                            .ok_or(TimerError::Deadline)?;
                        let id = candidate.schedule(deadline)?;
                        named.insert(name, PendingTimer { deadline, id });
                    }
                    Operation::Cancel(name) => {
                        let entry = named.remove(&name).ok_or(TimerError::Callback)?;
                        if !candidate.cancel(entry.id) {
                            // All due entries are removed by the runner before
                            // the first callback; a due sibling cannot be cancelled.
                            return Err(TimerError::Callback);
                        }
                    }
                }
            }
            Ok(())
        })?;
        self.named = named;
        Ok(())
    }

    fn finish(&mut self, result: Result<(), TimerError>) -> Result<(), TimerError> {
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    pub(super) fn initialize(
        &mut self,
        interpreter: &mut Interpreter,
        schedule: &mut TimerRegistration<'_>,
    ) -> Result<(), TimerError> {
        let result = (|| {
            if self.initialized || self.failed || schedule.snapshot()?.last_id != 0 {
                return Err(TimerError::Callback);
            }
            let context = self.context(schedule, false)?;
            self.invoke(interpreter, self.start.clone(), vec![context], schedule)?;
            self.initialized = true;
            Ok(())
        })();
        self.finish(result)
    }

    pub(super) fn update(
        &mut self,
        interpreter: &mut Interpreter,
        event: &apexes_core::MarketEvent,
        schedule: &mut TimerRegistration<'_>,
    ) -> Result<(), TimerError> {
        let result = (|| {
            if !self.usable() {
                return Err(TimerError::Callback);
            }
            let context = self.context(schedule, false)?;
            if let Some(callback) = self.market.clone() {
                let event = super::convert::market_event_to_drift_value(event);
                self.invoke(interpreter, callback, vec![event, context], schedule)?;
            }
            Ok(())
        })();
        self.finish(result)
    }

    pub(super) fn observe(
        &mut self,
        interpreter: &mut Interpreter,
        observation: TimerObservation,
        schedule: &mut TimerRegistration<'_>,
    ) -> Result<(), TimerError> {
        let result = (|| {
            if !self.usable()
                || observation.observed_at != schedule.watermark()
                || observation.scheduled_at > observation.observed_at
                || schedule
                    .snapshot()?
                    .pending
                    .iter()
                    .any(|entry| entry.id == observation.id)
            {
                return Err(TimerError::Callback);
            }
            let (name, _) = self
                .named
                .iter()
                .find(|(_, entry)| {
                    entry.id == observation.id && entry.deadline == observation.scheduled_at
                })
                .ok_or(TimerError::Callback)?;
            let name = name.clone();
            self.named.remove(&name);
            let context = self.context(schedule, true)?;
            let event = DriftValue::Object(HashMap::from([
                ("name".into(), text(name)),
                ("id".into(), text(observation.id.get().to_string())),
                ("scheduled_at".into(), timestamp(observation.scheduled_at)),
                ("observed_at".into(), timestamp(observation.observed_at)),
            ]));
            self.invoke(
                interpreter,
                self.timer.clone(),
                vec![event, context],
                schedule,
            )
        })();
        self.finish(result)
    }
}
