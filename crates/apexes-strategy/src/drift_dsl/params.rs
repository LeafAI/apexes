//! `param(name, default)` binding exposed to Drift Script strategy
//! scripts, letting a script declare a tunable parameter and read either
//! a caller-supplied override or its own literal default in one call:
//! `let sma_period = param("sma_period", 20);`. Unlike `indicators.*`/
//! `signals.*` (which are the same for every construction of a
//! `DriftScriptStrategy`), the [`ParamStore`] this function consults is
//! supplied per-construction via
//! [`crate::drift_dsl::DriftScriptStrategy::from_file_with_params`], so
//! the exact same script can be re-run with different parameter values
//! across many backtests (the `apexes-optimize` crate's primary use
//! case), AND is mutable/shared so a caller can hot-update a value via
//! [`ParamStore::set`] between ticks (see this module's doc on
//! `register_to` for the top-level-vs-inside-`on_market_event` caveat
//! that determines whether a given `param(...)` call site actually
//! observes such an update).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use drift_script::{DriftValue, Interpreter, NativeFn};
use rust_decimal::Decimal;

/// Shared, mutable store backing both the `param(name, default)` Drift
/// Script binding AND `DriftScriptStrategy::current_params`/`set_param`.
/// `Mutex` (not `RwLock`) -- per-tick lock hold times are microsecond-scale
/// map lookups/inserts, never held across an `.await`, and `set_param`
/// writes are rare (operator-driven) relative to `param()`'s own per-tick
/// reads -- a plain `Mutex` avoids `RwLock`'s extra complexity for a
/// workload that doesn't need reader/writer differentiation at this
/// scale.
pub struct ParamStore {
    /// Values explicitly set (initial overrides and `set` calls). These
    /// always win over a script's literal default.
    values: Mutex<HashMap<String, Decimal>>,
    /// Parameters a script has declared by calling `param(name, default)`,
    /// with the default it passed. Kept apart from `values` so declaring a
    /// parameter never counts as setting it: a later `set` starts from a
    /// clean slate. Exists so `snapshot` can list parameters the operator
    /// has not touched yet -- without it a live-tuning console would show
    /// an empty table until something had already been changed.
    declared: Mutex<Declarations>,
}

#[derive(Default)]
struct Declarations {
    committed: HashMap<String, Decimal>,
    // Only the explicit synchronous schema-v2 callback boundary uses staging.
    pending: Option<HashMap<String, Decimal>>,
}

/// A single admission scope. Dropping without commit discards declarations.
/// Explicit operator overrides are not part of this transaction.
pub(super) struct ParamAdmission {
    store: Arc<ParamStore>,
    committed: bool,
}

impl ParamAdmission {
    pub(super) fn commit(mut self) {
        let mut declarations = self
            .store
            .declared
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let pending = declarations
            .pending
            .take()
            .expect("active parameter admission");
        for (name, default) in pending {
            declarations.committed.entry(name).or_insert(default);
        }
        self.committed = true;
    }
}

impl Drop for ParamAdmission {
    fn drop(&mut self) {
        if !self.committed {
            self.store
                .declared
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pending = None;
        }
    }
}

#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ParamCheckpoint {
    values: Vec<(String, Decimal)>,
    declared: Vec<(String, Decimal)>,
}

impl ParamCheckpoint {
    fn map(
        entries: &[(String, Decimal)],
    ) -> Result<HashMap<String, Decimal>, crate::checkpoint::CheckpointError> {
        let map: HashMap<_, _> = entries.iter().cloned().collect();
        if map.len() != entries.len() || !entries.windows(2).all(|w| w[0].0 < w[1].0) {
            return Err(crate::checkpoint::CheckpointError::Payload);
        }
        Ok(map)
    }
}

impl ParamStore {
    pub(super) fn begin_admission(
        self: &Arc<Self>,
    ) -> Result<ParamAdmission, crate::checkpoint::CheckpointError> {
        use crate::checkpoint::CheckpointError::Payload;
        let mut declarations = self.declared.lock().map_err(|_| Payload)?;
        if declarations.pending.is_some() {
            return Err(Payload);
        }
        declarations.pending = Some(HashMap::new());
        Ok(ParamAdmission {
            store: Arc::clone(self),
            committed: false,
        })
    }

    pub(super) fn checkpoint(&self) -> Result<ParamCheckpoint, crate::checkpoint::CheckpointError> {
        self.checkpoint_candidate(false, None)
    }

    /// The exact parameter image that would be visible after admission.
    /// Ordinary capture still refuses an active transaction.
    pub(super) fn checkpoint_candidate(
        &self,
        include_pending: bool,
        override_value: Option<(&str, Decimal)>,
    ) -> Result<ParamCheckpoint, crate::checkpoint::CheckpointError> {
        use crate::checkpoint::CheckpointError::Payload;
        let declared = self.declared.lock().map_err(|_| Payload)?;
        if declared.pending.is_some() && !include_pending {
            return Err(Payload);
        }
        let values = self.values.lock().map_err(|_| Payload)?;
        let mut declarations = declared.committed.clone();
        if let Some(pending) = &declared.pending {
            for (name, default) in pending {
                declarations.entry(name.clone()).or_insert(*default);
            }
        }
        let mut values = values.clone();
        if let Some((name, value)) = override_value {
            values.insert(name.to_owned(), value);
        }
        let sorted = |map: HashMap<String, Decimal>| {
            let mut entries: Vec<_> = map.into_iter().collect();
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            entries
        };
        Ok(ParamCheckpoint {
            values: sorted(values),
            declared: sorted(declarations),
        })
    }

    pub(super) fn restore_checkpoint(
        &self,
        state: ParamCheckpoint,
        initial: &ParamCheckpoint,
    ) -> Result<(), crate::checkpoint::CheckpointError> {
        use crate::checkpoint::CheckpointError::Payload;
        let values = ParamCheckpoint::map(&state.values)?;
        let declared = ParamCheckpoint::map(&state.declared)?;
        if initial.values.iter().any(|(k, _)| !values.contains_key(k))
            || initial
                .declared
                .iter()
                .any(|(k, v)| declared.get(k) != Some(v))
        {
            return Err(Payload);
        }
        let mut current_declared = self.declared.lock().map_err(|_| Payload)?;
        if current_declared.pending.is_some() {
            return Err(Payload);
        }
        let mut current_values = self.values.lock().map_err(|_| Payload)?;
        current_declared.committed = declared;
        *current_values = values;
        Ok(())
    }

    pub fn new(initial_overrides: HashMap<String, Decimal>) -> Self {
        Self {
            values: Mutex::new(initial_overrides),
            declared: Mutex::new(Declarations::default()),
        }
    }

    /// Returns the stored value for `name` if present, otherwise
    /// `default` (without inserting `default` into the store -- a
    /// subsequent `set` for `name` starts from a clean slate, not from
    /// whatever various call sites' literal defaults happened to be).
    pub fn get_or_default(&self, name: &str, default: Decimal) -> Decimal {
        {
            let mut declared = match self.declared.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            if !declared.committed.contains_key(name) {
                if let Some(pending) = &mut declared.pending {
                    pending.entry(name.to_string()).or_insert(default);
                } else {
                    declared.committed.insert(name.to_string(), default);
                }
            }
        }
        let values = match self.values.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        values.get(name).copied().unwrap_or(default)
    }

    /// Hot-updates (or inserts) a single parameter value.
    pub fn set(&self, name: String, value: Decimal) {
        let mut values = match self.values.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        values.insert(name, value);
    }

    /// A point-in-time copy of every parameter's *effective* value: each
    /// declared parameter at its default, overridden by any value set since.
    /// Parameters set without ever being declared are included too.
    pub fn snapshot(&self) -> HashMap<String, Decimal> {
        let mut effective = match self.declared.lock() {
            Ok(guard) => guard.committed.clone(),
            Err(poisoned) => poisoned.into_inner().committed.clone(),
        };
        let values = match self.values.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        effective.extend(values.iter().map(|(k, v)| (k.clone(), *v)));
        effective
    }
}

/// Installs the `param` global function into `interp`'s environment,
/// reading from `store` on every call. This is unchanged from before in
/// one crucial respect: a script's TOP-LEVEL `param(...)` call reads the
/// store's value AT THAT MOMENT ONLY, since top-level statements execute
/// exactly once at script-load time (see
/// `DriftScriptStrategy::from_file_inner`) -- this is what makes the
/// top-level pattern NOT hot-reloadable, a real and deliberate
/// authoring-convention distinction from calling `param(...)` inside
/// `on_market_event`, which re-invokes this native function (and
/// therefore re-reads `store`) on every tick.
pub fn register_to(interp: &Interpreter, store: Arc<ParamStore>) {
    let param_fn: NativeFn = Arc::new(move |args| {
        let store = Arc::clone(&store);
        Box::pin(async move {
            const FN: &str = "param";
            let name = match args.first() {
                Some(DriftValue::String(s)) => s.as_str().to_string(),
                Some(other) => {
                    return error_object(format!(
                        "{FN}: first argument (name) must be a string, got {}",
                        other.type_name()
                    ));
                }
                None => return error_object(format!("{FN}: missing argument \"name\"")),
            };
            let default = match args.get(1) {
                Some(DriftValue::Number(n)) => *n,
                Some(other) => {
                    return error_object(format!(
                        "{FN}: second argument (default) must be a number, got {}",
                        other.type_name()
                    ));
                }
                None => return error_object(format!("{FN}: missing argument \"default\"")),
            };
            let default_decimal: Decimal = default.try_into().unwrap_or(Decimal::ZERO);

            let value = store.get_or_default(&name, default_decimal);
            DriftValue::Number(value.try_into().unwrap_or(default))
        })
    });
    interp
        .env()
        .define_const("param".to_string(), DriftValue::NativeFunction(param_fn));
}

fn error_object(message: String) -> DriftValue {
    let mut map = HashMap::new();
    map.insert("error".to_string(), DriftValue::String(Arc::new(message)));
    DriftValue::Object(map)
}

#[cfg(test)]
mod tests {
    use super::*;
    use drift_script::ScriptParser;

    fn call(f: &NativeFn, args: Vec<DriftValue>) -> DriftValue {
        futures::executor::block_on(f(args))
    }

    /// Extracts the registered `param` `NativeFn` back out of the
    /// interpreter's environment, for direct unit testing without
    /// parsing a whole script.
    fn get_param_fn(interp: &Interpreter) -> NativeFn {
        match interp.env().get("param") {
            Some(DriftValue::NativeFunction(f)) => f,
            other => panic!("expected param to be registered as a NativeFunction, got {other:?}"),
        }
    }

    #[test]
    fn returns_override_value_when_present() {
        let interp = Interpreter::new();
        let mut overrides = HashMap::new();
        overrides.insert("sma_period".to_string(), rust_decimal_macros::dec!(30));
        register_to(&interp, Arc::new(ParamStore::new(overrides)));

        let f = get_param_fn(&interp);
        let result = call(
            &f,
            vec![
                DriftValue::String(Arc::new("sma_period".to_string())),
                DriftValue::Number(20.0),
            ],
        );
        assert!(matches!(result, DriftValue::Number(n) if n == 30.0));
    }

    #[test]
    fn returns_default_when_override_absent() {
        let interp = Interpreter::new();
        register_to(&interp, Arc::new(ParamStore::new(HashMap::new())));

        let f = get_param_fn(&interp);
        let result = call(
            &f,
            vec![
                DriftValue::String(Arc::new("sma_period".to_string())),
                DriftValue::Number(20.0),
            ],
        );
        assert!(matches!(result, DriftValue::Number(n) if n == 20.0));
    }

    #[test]
    fn rejects_non_string_name() {
        let interp = Interpreter::new();
        register_to(&interp, Arc::new(ParamStore::new(HashMap::new())));

        let f = get_param_fn(&interp);
        let result = call(&f, vec![DriftValue::Number(1.0), DriftValue::Number(20.0)]);
        assert!(matches!(result, DriftValue::Object(obj) if obj.contains_key("error")));
    }

    #[test]
    fn rejects_non_number_default() {
        let interp = Interpreter::new();
        register_to(&interp, Arc::new(ParamStore::new(HashMap::new())));

        let f = get_param_fn(&interp);
        let result = call(
            &f,
            vec![
                DriftValue::String(Arc::new("sma_period".to_string())),
                DriftValue::String(Arc::new("20".to_string())),
            ],
        );
        assert!(matches!(result, DriftValue::Object(obj) if obj.contains_key("error")));
    }

    #[tokio::test]
    async fn works_end_to_end_via_a_real_script() {
        let mut interp = Interpreter::new();
        let mut overrides = HashMap::new();
        overrides.insert("threshold".to_string(), rust_decimal_macros::dec!(0.5));
        register_to(&interp, Arc::new(ParamStore::new(overrides)));

        let stmts = ScriptParser::new()
            .parse("let threshold = param(\"threshold\", 0.2);")
            .unwrap();
        interp.evaluate(&stmts).await.unwrap();

        let value = interp.env().get("threshold").unwrap();
        assert!(matches!(value, DriftValue::Number(n) if n == 0.5));
    }

    #[tokio::test]
    async fn set_after_top_level_call_is_not_observed_by_the_already_bound_let() {
        // Proves the ParamStore itself has no opinion about "top-level
        // vs. inside a function" -- the non-hot-reload behavior of the
        // top-level pattern comes entirely from the fact that a `let`
        // binding captures the DriftValue returned by that one call,
        // and nothing re-invokes `param(...)` afterwards. This is a
        // narrower, store-level companion to the full end-to-end proof
        // in `drift_script_strategy.rs`.
        let mut interp = Interpreter::new();
        let store = Arc::new(ParamStore::new(HashMap::new()));
        register_to(&interp, Arc::clone(&store));

        let stmts = ScriptParser::new()
            .parse("let x = param(\"x\", 1);")
            .unwrap();
        interp.evaluate(&stmts).await.unwrap();

        store.set("x".to_string(), rust_decimal_macros::dec!(99));

        let value = interp.env().get("x").unwrap();
        assert!(matches!(value, DriftValue::Number(n) if n == 1.0));
    }

    #[test]
    fn snapshot_lists_declared_params_at_their_defaults_before_any_set() {
        let store = ParamStore::new(HashMap::new());
        assert!(store.snapshot().is_empty(), "nothing declared yet");
        store.get_or_default("quantity", rust_decimal_macros::dec!(0.001));
        assert_eq!(
            store.snapshot().get("quantity"),
            Some(&rust_decimal_macros::dec!(0.001))
        );
    }

    #[test]
    fn a_set_value_overrides_the_declared_default_in_the_snapshot() {
        let store = ParamStore::new(HashMap::new());
        store.get_or_default("quantity", rust_decimal_macros::dec!(0.001));
        store.set("quantity".to_string(), rust_decimal_macros::dec!(0.5));
        assert_eq!(
            store.snapshot().get("quantity"),
            Some(&rust_decimal_macros::dec!(0.5))
        );
        // Re-declaring with the same default must not undo the set value.
        let value = store.get_or_default("quantity", rust_decimal_macros::dec!(0.001));
        assert_eq!(value, rust_decimal_macros::dec!(0.5));
    }

    #[test]
    fn declaring_a_param_does_not_count_as_setting_it() {
        let store = ParamStore::new(HashMap::new());
        store.get_or_default("x", rust_decimal_macros::dec!(1));
        // A different default at another call site still resolves to that
        // call site's own default, because nothing was ever set.
        assert_eq!(
            store.get_or_default("x", rust_decimal_macros::dec!(2)),
            rust_decimal_macros::dec!(2)
        );
    }

    #[test]
    fn params_set_but_never_declared_are_still_listed() {
        let store = ParamStore::new(HashMap::new());
        store.set("late".to_string(), rust_decimal_macros::dec!(7));
        assert_eq!(
            store.snapshot().get("late"),
            Some(&rust_decimal_macros::dec!(7))
        );
    }

    #[test]
    fn admission_is_invisible_until_commit_and_retains_first_declared_default() {
        let store = Arc::new(ParamStore::new(HashMap::new()));
        let guard = store.begin_admission().unwrap();
        assert_eq!(store.get_or_default("x", Decimal::ONE), Decimal::ONE);
        assert_eq!(store.get_or_default("x", Decimal::TWO), Decimal::TWO);
        assert!(store.snapshot().is_empty());
        assert!(store.checkpoint().is_err());
        assert!(store.begin_admission().is_err());
        guard.commit();
        assert_eq!(store.snapshot()["x"], Decimal::ONE);
        assert!(store.checkpoint().is_ok());
    }

    #[test]
    fn dropping_admission_removes_only_staged_declarations() {
        let store = Arc::new(ParamStore::new(HashMap::from([(
            "override".into(),
            Decimal::TEN,
        )])));
        store.get_or_default("initial", Decimal::ONE);
        let before = store.checkpoint().unwrap();
        {
            let _guard = store.begin_admission().unwrap();
            assert_eq!(store.get_or_default("override", Decimal::ONE), Decimal::TEN);
            store.get_or_default("initial", Decimal::TWO);
            store.get_or_default("new", Decimal::TWO);
        }
        assert!(store.checkpoint().unwrap() == before);
        let guard = store.begin_admission().unwrap();
        store.get_or_default("new", Decimal::ONE);
        guard.commit();
        assert_eq!(store.snapshot()["new"], Decimal::ONE);
    }

    #[test]
    fn operator_override_writes_are_not_staged_or_rolled_back() {
        let store = Arc::new(ParamStore::new(HashMap::new()));
        let guard = store.begin_admission().unwrap();
        store.get_or_default("x", Decimal::ONE);
        store.set("x".into(), Decimal::TEN);
        assert_eq!(store.get_or_default("x", Decimal::TWO), Decimal::TEN);
        drop(guard);
        let checkpoint = store.checkpoint().unwrap();
        assert!(checkpoint.declared.is_empty());
        assert_eq!(checkpoint.values, vec![("x".into(), Decimal::TEN)]);
    }

    #[test]
    fn restore_refuses_active_admission_without_modifying_either_map() {
        let store = Arc::new(ParamStore::new(HashMap::new()));
        store.get_or_default("old", Decimal::ONE);
        let initial = store.checkpoint().unwrap();
        let guard = store.begin_admission().unwrap();
        store.get_or_default("new", Decimal::TWO);
        assert!(store.restore_checkpoint(initial.clone(), &initial).is_err());
        guard.commit();
        assert_eq!(store.snapshot()["new"], Decimal::TWO);
        store.restore_checkpoint(initial.clone(), &initial).unwrap();
        assert!(store.checkpoint().unwrap() == initial);
    }

    #[test]
    fn independent_stores_never_share_pending_declarations() {
        let a = Arc::new(ParamStore::new(HashMap::new()));
        let b = Arc::new(ParamStore::new(HashMap::new()));
        let a_guard = a.begin_admission().unwrap();
        let b_guard = b.begin_admission().unwrap();
        a.get_or_default("x", Decimal::ONE);
        b.get_or_default("x", Decimal::TWO);
        a_guard.commit();
        drop(b_guard);
        assert_eq!(a.snapshot()["x"], Decimal::ONE);
        assert!(b.snapshot().is_empty());
    }
}
