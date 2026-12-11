//! Offline V7 replay. No environment credentials or network operations.
use apexes_strategy::demo_momentum::{ReplayInput, replay};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{Read, Write},
    path::Path,
    process::ExitCode,
};

const MAX_BYTES: u64 = 32 * 1024 * 1024;
fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.len() != 2 {
        return Err("expected selected replay JSON path and SHA-256".into());
    }
    let path = Path::new(&args[0]);
    let selected = args[1].to_str().ok_or("invalid selected digest")?;
    let metadata = std::fs::symlink_metadata(path)?;
    if !metadata.is_file() || metadata.len() == 0 || metadata.len() > MAX_BYTES {
        return Err("invalid replay input file".into());
    }
    let mut bytes = Vec::new();
    File::open(path)?
        .take(MAX_BYTES + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 != metadata.len() || format!("{:x}", Sha256::digest(&bytes)) != selected {
        return Err("selected replay input changed".into());
    }
    let input: ReplayInput = serde_json::from_slice(&bytes)?;
    let report = replay(&input)?;
    let mut out = std::io::stdout().lock();
    serde_json::to_writer_pretty(&mut out, &report)?;
    writeln!(out)?;
    Ok(())
}
fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("demo momentum replay refused: {e}");
            ExitCode::FAILURE
        }
    }
}
