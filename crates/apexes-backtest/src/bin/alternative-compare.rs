//! Offline comparison of the four compiled alternative research candidates.
use apexes_backtest::alternative_comparison::{AlternativeComparisonPlan, compiled_sources};
use apexes_core::MarketEvent;
use std::{
    error::Error,
    fs::File,
    io::{self, Read, Write},
};

fn read_bounded<T: serde::de::DeserializeOwned>(
    path: &std::ffi::OsStr,
    max: usize,
) -> Result<T, Box<dyn Error>> {
    let mut bytes = Vec::new();
    File::open(path)?
        .take(max as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > max {
        return Err("comparison input exceeds capacity".into());
    }
    Ok(serde_json::from_slice(&bytes)?)
}

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let mut value = match args.first().and_then(|a| a.to_str()) {
        Some("sources") if args.len() == 1 => serde_json::to_value(compiled_sources())?,
        Some("compare") | Some("compare-with-receipts") if args.len() == 3 => {
            let plan: AlternativeComparisonPlan = read_bounded(&args[1], 4 * 1024 * 1024)?;
            let events: Vec<MarketEvent> = read_bounded(&args[2], 128 * 1024 * 1024)?;
            if args[0] == "compare-with-receipts" {
                serde_json::to_value(plan.compare_with_receipts(&events)?)?
            } else {
                serde_json::to_value(plan.compare(&events)?)?
            }
        }
        _ => return Err("usage: alternative-compare sources | compare <selected-plan.json> <ordered-events.json> | compare-with-receipts <selected-plan-with-coverage.json> <ordered-events.json>".into()),
    };
    value.sort_all_objects();
    let mut out = io::stdout().lock();
    serde_json::to_writer_pretty(&mut out, &value)?;
    writeln!(out)?;
    Ok(())
}
