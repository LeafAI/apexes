//! Offline verification only. No connection to account or exchange services.
use apexes_oms::account_capital::{CapitalJournalEvidence, JournalSelection};
use std::{
    error::Error,
    fs::File,
    io::{self, Read, Write},
};

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.len() != 2 {
        return Err(
            "usage: verify-post-trade-evidence <selected-journal.json> <evidence.json>".into(),
        );
    }
    let mut bytes = Vec::new();
    File::open(&args[0])?.take(4097).read_to_end(&mut bytes)?;
    if bytes.len() > 4096 {
        return Err("journal selection exceeds capacity".into());
    }
    let selected: JournalSelection = serde_json::from_slice(&bytes)?;
    let evidence = CapitalJournalEvidence::decode(File::open(&args[1])?, &selected)?;
    let report = evidence.verify(&selected)?;
    let mut out = io::stdout().lock();
    serde_json::to_writer_pretty(&mut out, &report)?;
    writeln!(out)?;
    Ok(())
}
