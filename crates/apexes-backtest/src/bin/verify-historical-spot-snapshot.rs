//! Offline review of an exact selected archived Binance Spot rule observation.
use apexes_backtest::historical_rule_source::snapshot::{
    MAX_CDX_BYTES, MAX_SNAPSHOT_BODY, MAX_SNAPSHOT_SELECTION, verify_wayback_spot_snapshot,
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
    let [selection, pin, index, response] = args.as_slice() else {
        return Err("expected selection, selection SHA-256, CDX index, raw response".into());
    };
    let result = verify_wayback_spot_snapshot(
        &read(Path::new(selection), MAX_SNAPSHOT_SELECTION)?,
        pin.to_str().ok_or("invalid selection pin")?,
        &read(Path::new(index), MAX_CDX_BYTES)?,
        &read(Path::new(response), MAX_SNAPSHOT_BODY)?,
    )?;
    let mut output = io::stdout().lock();
    output.write_all(&serde_json::to_vec_pretty(&result)?)?;
    writeln!(output)?;
    Ok(())
}

fn main() {
    if run().is_err() {
        eprintln!("Historical Spot snapshot review refused");
        std::process::exit(1);
    }
}
