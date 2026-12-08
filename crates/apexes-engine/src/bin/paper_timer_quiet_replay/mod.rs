//! Verify the original selected bytes and optionally regenerate an exact
//! quiet-only timer schedule. Market callbacks require the real historical
//! paper ledger/context; this path never substitutes an empty context.
use super::{invalid, read_pin};
use crate::paper_timer_common::Config;
use apexes_backtest::timer_observations::{CapturedPendingTimers, qualify_pending_timer_replay};
use apexes_core::{ApexesError, Venue};
use apexes_strategy::drift_dsl::DriftScriptStrategy;
use std::{io, path::PathBuf};

pub(crate) fn verify(
    config: &Option<PathBuf>,
    source: &Option<PathBuf>,
    config_pin: &str,
    source_pin: &str,
    scope: &[(Venue, String)],
    capture: &CapturedPendingTimers,
    qualify: bool,
) -> io::Result<(bool, bool)> {
    let (config, source) = match (config, source, qualify) {
        (None, None, false) => return Ok((false, false)),
        (Some(config), Some(source), _) => (config, source),
        _ => return Err(invalid("complete selected inputs required")),
    };
    let config: Config = serde_json::from_slice(&read_pin(config, config_pin, 128 * 1024)?)
        .map_err(io::Error::other)?;
    config.validate()?;
    if config.scope() != scope {
        return Err(invalid(
            "original configuration differs from retained scope",
        ));
    }
    let source =
        String::from_utf8(read_pin(source, source_pin, 1024 * 1024)?).map_err(io::Error::other)?;
    if !qualify {
        return Ok((true, false));
    }
    // Check the whole transcript before constructing a strategy, so
    // mixed market captures cannot accidentally run arbitrary callbacks.
    if capture
        .capture
        .turns
        .iter()
        .any(|turn| turn.market.is_some())
    {
        return Err(invalid(
            "quiet timer replay requires a market-free transcript",
        ));
    }
    let runtime = tokio::runtime::Runtime::new()?;
    let _entered = runtime.enter();
    let mut strategy =
        DriftScriptStrategy::from_verified_source(&source, source_pin).map_err(io::Error::other)?;
    qualify_pending_timer_replay(
        &capture.receipt,
        &capture.capture,
        scope,
        &capture.pending,
        &mut strategy,
        |_, _, _| {
            Err(ApexesError::InvalidBacktestConfig {
                reason: "quiet timer replay cannot execute market callbacks".into(),
            })
        },
    )
    .map_err(io::Error::other)?;
    Ok((true, true))
}
