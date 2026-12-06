//! Bounded persistence for explicitly exported mutable Drift globals.
//!
//! Only primitive values, finite numbers, arrays and plain objects are
//! supported. Functions, closures, promises, regexes and `undefined` are
//! rejected rather than silently omitted.
use drift_script::{DriftValue, Interpreter};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;

use crate::checkpoint::CheckpointError;

type Result<T> = std::result::Result<T, CheckpointError>;

const MAX_GLOBALS: usize = 32;
const MAX_NAME_BYTES: usize = 64;
const MAX_STRING_BYTES: usize = 1024;
const MAX_OBJECT_KEY_BYTES: usize = 128;
const MAX_CONTAINER_ITEMS: usize = 256;
const MAX_VALUE_DEPTH: usize = 16;
const MAX_VALUE_NODES: usize = 4096;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", deny_unknown_fields)]
enum GlobalValue {
    Number(u64),
    Bool(bool),
    Null,
    String(String),
    Array(Vec<GlobalValue>),
    Object(Vec<(String, GlobalValue)>),
}

impl GlobalValue {
    fn capture(value: &DriftValue, depth: usize, budget: &mut usize) -> Result<Self> {
        if depth > MAX_VALUE_DEPTH || *budget == 0 {
            return Err(CheckpointError::Payload);
        }
        *budget -= 1;
        match value {
            DriftValue::Number(number) if number.is_finite() => Ok(Self::Number(number.to_bits())),
            DriftValue::Bool(value) => Ok(Self::Bool(*value)),
            DriftValue::Null => Ok(Self::Null),
            DriftValue::String(value) if value.len() <= MAX_STRING_BYTES => {
                Ok(Self::String(value.as_str().to_owned()))
            }
            DriftValue::Array(values) if values.len() <= MAX_CONTAINER_ITEMS => {
                let values = values
                    .iter()
                    .map(|value| Self::capture(value, depth + 1, budget))
                    .collect::<Result<Vec<_>>>()?;
                Ok(Self::Array(values))
            }
            DriftValue::Object(values) if values.len() <= MAX_CONTAINER_ITEMS => {
                let mut values = values
                    .iter()
                    .map(|(key, value)| {
                        if key.is_empty()
                            || key.len() > MAX_OBJECT_KEY_BYTES
                            || key.chars().any(char::is_control)
                        {
                            return Err(CheckpointError::Payload);
                        }
                        Ok((key.clone(), Self::capture(value, depth + 1, budget)?))
                    })
                    .collect::<Result<Vec<_>>>()?;
                values.sort_by(|left, right| left.0.cmp(&right.0));
                Ok(Self::Object(values))
            }
            _ => Err(CheckpointError::Payload),
        }
    }

    fn restore(self, depth: usize, budget: &mut usize) -> Result<DriftValue> {
        if depth > MAX_VALUE_DEPTH || *budget == 0 {
            return Err(CheckpointError::Payload);
        }
        *budget -= 1;
        match self {
            Self::Number(bits) => {
                let number = f64::from_bits(bits);
                if !number.is_finite() {
                    return Err(CheckpointError::Payload);
                }
                Ok(DriftValue::Number(number))
            }
            Self::Bool(value) => Ok(DriftValue::Bool(value)),
            Self::Null => Ok(DriftValue::Null),
            Self::String(value) if value.len() <= MAX_STRING_BYTES => {
                Ok(DriftValue::String(Arc::new(value)))
            }
            Self::Array(values) if values.len() <= MAX_CONTAINER_ITEMS => Ok(DriftValue::Array(
                values
                    .into_iter()
                    .map(|value| value.restore(depth + 1, budget))
                    .collect::<Result<Vec<_>>>()?,
            )),
            Self::Object(values) if values.len() <= MAX_CONTAINER_ITEMS => {
                if !values.windows(2).all(|pair| pair[0].0 < pair[1].0) {
                    return Err(CheckpointError::Payload);
                }
                let mut restored = HashMap::with_capacity(values.len());
                for (key, value) in values {
                    if key.is_empty()
                        || key.len() > MAX_OBJECT_KEY_BYTES
                        || key.chars().any(char::is_control)
                    {
                        return Err(CheckpointError::Payload);
                    }
                    restored.insert(key, value.restore(depth + 1, budget)?);
                }
                Ok(DriftValue::Object(restored))
            }
            _ => Err(CheckpointError::Payload),
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct GlobalCheckpoint {
    entries: Vec<(String, GlobalValue)>,
}

impl GlobalCheckpoint {
    pub(super) fn validate_names(names: &[String]) -> Result<()> {
        if names.len() > MAX_GLOBALS
            || !names.iter().all(|name| {
                !name.is_empty()
                    && name.len() <= MAX_NAME_BYTES
                    && !name.chars().any(char::is_control)
            })
            || !names.windows(2).all(|pair| pair[0] < pair[1])
        {
            return Err(CheckpointError::Identity);
        }
        Ok(())
    }

    pub(super) fn capture(interpreter: &Interpreter, names: &[String]) -> Result<Self> {
        Self::validate_names(names)?;
        let environment = interpreter.env();
        let mut budget = MAX_VALUE_NODES;
        let entries = names
            .iter()
            .map(|name| {
                let value = environment.get(name).ok_or(CheckpointError::Payload)?;
                Ok((name.clone(), GlobalValue::capture(&value, 0, &mut budget)?))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self { entries })
    }

    /// Validate the complete payload and each target binding before applying
    /// any value. Used for an isolated checkpoint candidate or for restoring
    /// an already admitted image after an unsuccessful callback.
    pub(super) fn restore(self, interpreter: &Interpreter, names: &[String]) -> Result<()> {
        Self::validate_names(names)?;
        if self.entries.len() != names.len()
            || !self
                .entries
                .iter()
                .zip(names)
                .all(|((entry, _), expected)| entry == expected)
        {
            return Err(CheckpointError::Identity);
        }
        let mut budget = MAX_VALUE_NODES;
        let restored = self
            .entries
            .into_iter()
            .map(|(name, value)| Ok((name, value.restore(0, &mut budget)?)))
            .collect::<Result<Vec<_>>>()?;
        let environment = interpreter.env();
        for (name, _) in &restored {
            let current = environment.get(name).ok_or(CheckpointError::Identity)?;
            if !environment.set(name, current) {
                return Err(CheckpointError::Identity);
            }
        }
        for (name, value) in restored {
            if !environment.set(&name, value) {
                return Err(CheckpointError::Identity);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn restored(value: &DriftValue) -> Result<DriftValue> {
        let mut budget = MAX_VALUE_NODES;
        GlobalValue::capture(value, 0, &mut budget)?.restore(0, &mut budget)
    }

    #[test]
    fn nested_plain_values_round_trip_with_exact_number_bits() {
        let value = DriftValue::Object(HashMap::from([
            ("number".into(), DriftValue::Number(-0.0)),
            (
                "nested".into(),
                DriftValue::Array(vec![
                    DriftValue::Bool(true),
                    DriftValue::Null,
                    DriftValue::String(Arc::new("value".into())),
                ]),
            ),
        ]));
        let restored = restored(&value).unwrap();
        let DriftValue::Object(object) = restored else {
            panic!("expected object");
        };
        let Some(DriftValue::Number(number)) = object.get("number") else {
            panic!("expected number");
        };
        assert_eq!(number.to_bits(), (-0.0_f64).to_bits());
        let Some(DriftValue::Array(nested)) = object.get("nested") else {
            panic!("expected nested array");
        };
        assert!(matches!(
            nested.as_slice(),
            [
                DriftValue::Bool(true),
                DriftValue::Null,
                DriftValue::String(_)
            ]
        ));
    }

    #[test]
    fn unsupported_values_and_non_finite_numbers_fail_closed() {
        for value in [
            DriftValue::Undefined,
            DriftValue::Number(f64::NAN),
            DriftValue::Number(f64::INFINITY),
            DriftValue::Regex {
                pattern: "x".into(),
                flags: String::new(),
            },
        ] {
            let mut budget = MAX_VALUE_NODES;
            assert_eq!(
                GlobalValue::capture(&value, 0, &mut budget).unwrap_err(),
                CheckpointError::Payload
            );
        }
    }

    #[test]
    fn nested_depth_and_node_budgets_are_enforced() {
        let mut value = DriftValue::Null;
        for _ in 0..=MAX_VALUE_DEPTH {
            value = DriftValue::Array(vec![value]);
        }
        let mut budget = MAX_VALUE_NODES;
        assert_eq!(
            GlobalValue::capture(&value, 0, &mut budget).unwrap_err(),
            CheckpointError::Payload
        );

        let value = DriftValue::Array(vec![DriftValue::Bool(true); MAX_VALUE_NODES]);
        let mut budget = MAX_VALUE_NODES;
        assert_eq!(
            GlobalValue::capture(&value, 0, &mut budget).unwrap_err(),
            CheckpointError::Payload
        );
    }

    #[test]
    fn global_names_must_be_bounded_sorted_and_unique() {
        // Explicit V2 may declare no exported mutable globals. The legacy
        // global-required constructor still refuses that inventory.
        assert!(GlobalCheckpoint::validate_names(&[]).is_ok());
        assert_eq!(
            GlobalCheckpoint::validate_names(&["b".into(), "a".into()]),
            Err(CheckpointError::Identity)
        );
        assert_eq!(
            GlobalCheckpoint::validate_names(&["a".into(), "a".into()]),
            Err(CheckpointError::Identity)
        );
        assert!(GlobalCheckpoint::validate_names(&["a".into(), "b".into()]).is_ok());
    }
}
