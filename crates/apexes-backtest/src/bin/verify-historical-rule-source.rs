use apexes_backtest::{
    historical_rule_evidence::{HistoricalRuleEvidence, HistoricalRuleSelection},
    historical_rule_source::{
        MAX_ARCHIVE_DECLARATION_BYTES, MAX_EXCHANGE_INFO_BYTES, verify_archived_spot_rules,
    },
};
use std::{
    error::Error,
    fs::File,
    io::{self, Read, Write},
    path::Path,
};

fn read(path: &Path, limit: usize) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut bytes = Vec::new();
    File::open(path)?
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.is_empty() || bytes.len() > limit {
        return Err("input outside capacity".into());
    }
    Ok(bytes)
}

fn run() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let [selected, rule_pin, declaration, archive_pin, response] = args.as_slice() else {
        return Err("expected selection, rule pin, declaration, archive pin, response".into());
    };
    let selection: HistoricalRuleSelection = serde_json::from_slice(&read(
        Path::new(selected),
        HistoricalRuleEvidence::MAX_DURABLE_BYTES + 1024,
    )?)?;
    let review = verify_archived_spot_rules(
        &selection,
        rule_pin.to_str().ok_or("invalid rule pin")?,
        &read(Path::new(declaration), MAX_ARCHIVE_DECLARATION_BYTES)?,
        archive_pin.to_str().ok_or("invalid archive pin")?,
        &read(Path::new(response), MAX_EXCHANGE_INFO_BYTES)?,
    )?;
    let raw = serde_json::to_vec_pretty(&review)?;
    let mut out = io::stdout().lock();
    out.write_all(&raw)?;
    writeln!(out)?;
    Ok(())
}

fn main() {
    if run().is_err() {
        eprintln!("Historical Spot rule source review refused");
        std::process::exit(1);
    }
}
