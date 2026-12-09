//! Offline report only: no service calls or mutations.
use apexes_oms::account_capital::{CapitalJournalEvidence, JournalSelection};
use std::{
    error::Error,
    fs::File,
    io::{self, Read, Write},
    path::Path,
};

fn selection(path: &Path) -> Result<JournalSelection, Box<dyn Error>> {
    let mut bytes = Vec::new();
    File::open(path)?.take(4097).read_to_end(&mut bytes)?;
    if bytes.len() > 4096 {
        return Err("selection exceeds capacity".into());
    }
    let selected: JournalSelection = serde_json::from_slice(&bytes)?;
    selected.validate()?;
    Ok(selected)
}

fn run() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args_os()
        .skip(1)
        .map(std::path::PathBuf::from)
        .collect();
    let [prior_path, prior_evidence, current_path, current_evidence] = args.as_slice() else {
        return Err("expected two selected journal/evidence pairs".into());
    };
    let prior = selection(prior_path)?;
    let current = selection(current_path)?;
    if prior.account != current.account || prior.sequence > current.sequence {
        return Err("invalid interval selection".into());
    }
    let before = CapitalJournalEvidence::decode(File::open(prior_evidence)?, &prior)?;
    let after = CapitalJournalEvidence::decode(File::open(current_evidence)?, &current)?;
    let report = after.verify_interval(&current, &before, &prior)?;
    // Serialize completely before stdout publication; no success bytes on refusal.
    let raw = serde_json::to_vec_pretty(&report)?;
    let mut out = io::stdout().lock();
    out.write_all(&raw)?;
    writeln!(out)?;
    Ok(())
}

fn main() {
    if run().is_err() {
        eprintln!("Capital journal interval verification refused");
        std::process::exit(1);
    }
}
