//! Offline selected capital execution inventory; no network or account actions.
use apexes_oms::account_capital::{CapitalJournalEvidence, JournalSelection};
use std::{
    error::Error,
    fs::File,
    io::{self, Read, Write},
    path::PathBuf,
};

const MAX_OUTPUT_BYTES: usize = 64 * 1024 * 1024;

#[derive(Default)]
struct BoundedOutput(Vec<u8>);
impl Write for BoundedOutput {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_OUTPUT_BYTES.saturating_sub(self.0.len()) {
            return Err(io::Error::other("inventory output exceeds capacity"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn run() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).map(PathBuf::from).collect();
    let [selection_path, evidence_path] = args.as_slice() else {
        return Err("expected selection and evidence".into());
    };
    let mut raw = Vec::new();
    File::open(selection_path)?
        .take(4097)
        .read_to_end(&mut raw)?;
    if raw.len() > 4096 {
        return Err("selection exceeds capacity".into());
    }
    let selection: JournalSelection = serde_json::from_slice(&raw)?;
    let evidence = CapitalJournalEvidence::decode(File::open(evidence_path)?, &selection)?;
    let inventory = evidence.verify_execution_inventory(&selection)?;
    let mut output = BoundedOutput::default();
    serde_json::to_writer(&mut output, &inventory)?;
    writeln!(output)?;
    io::stdout().lock().write_all(&output.0)?;
    Ok(())
}
fn main() {
    if run().is_err() {
        eprintln!("Capital execution inventory verification refused");
        std::process::exit(1);
    }
}
