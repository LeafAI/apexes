//! Read-only CLI. The independent selection binds all archive and export
//! digests; the receipt records only the selected observation coverage.
use apexes_backtest::{
    historical_dataset::DatasetManifest,
    historical_rule_coverage::{
        CoverageSlice, MAX_EVENT_BYTES, RuleCoverageSelection, verify_rule_coverage,
    },
    historical_rule_evidence::{HistoricalRuleEvidence, HistoricalRuleSelection},
    historical_rule_source::{
        MAX_ARCHIVE_DECLARATION_BYTES, MAX_EXCHANGE_INFO_BYTES, VerifiedHistoricalRuleArchive,
    },
};
use sha2::{Digest, Sha256};
use std::{
    error::Error,
    fs::File,
    io::{self, Read, Write},
    path::Path,
};

const MAX_SELECTION: usize = 64 * 1024;

fn read(path: &Path, limit: usize) -> Result<Vec<u8>, Box<dyn Error>> {
    let metadata = std::fs::symlink_metadata(path)?;
    if !metadata.is_file() || metadata.len() == 0 || metadata.len() > limit as u64 {
        return Err("expected bounded regular input".into());
    }
    let mut bytes = Vec::new();
    File::open(path)?
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 != metadata.len() {
        return Err("input changed while reading".into());
    }
    Ok(bytes)
}

fn pin(bytes: &[u8], expected: &str) -> Result<(), Box<dyn Error>> {
    if format!("{:x}", Sha256::digest(bytes)) != expected {
        return Err("input digest mismatch".into());
    }
    Ok(())
}

fn run() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let [selection, selection_pin, manifest, events, archives] = args.as_slice() else {
        return Err(
            "expected selection, selection SHA-256, manifest, events, archive directory".into(),
        );
    };
    let raw = read(Path::new(selection), MAX_SELECTION)?;
    pin(&raw, selection_pin.to_str().ok_or("invalid selection pin")?)?;
    let selected: RuleCoverageSelection = serde_json::from_slice(&raw)?;
    selected.validate()?;
    let manifest = DatasetManifest::decode_selected_manifest(
        &read(
            Path::new(manifest),
            DatasetManifest::MAX_SELECTED_MANIFEST_BYTES,
        )?,
        &selected.manifest_sha256,
    )?;
    let raw = read(Path::new(events), MAX_EVENT_BYTES)?;
    let events = raw;
    let mut inputs = Vec::new();
    for (i, pins) in selected.slices.iter().enumerate() {
        let root = Path::new(archives).join(format!("{i:03}"));
        let selection: HistoricalRuleSelection = serde_json::from_slice(&read(
            &root.join("selection.json"),
            HistoricalRuleEvidence::MAX_DURABLE_BYTES + 1024,
        )?)?;
        let proof = VerifiedHistoricalRuleArchive::verify(
            &selection,
            &pins.rule_sha256,
            &read(
                &root.join("declaration.json"),
                MAX_ARCHIVE_DECLARATION_BYTES,
            )?,
            &pins.declaration_sha256,
            &read(&root.join("response.json"), MAX_EXCHANGE_INFO_BYTES)?,
            &pins.response_sha256,
        )?;
        inputs.push((selection, proof));
    }
    let slices: Vec<_> = inputs
        .iter()
        .map(|(selection, archive)| CoverageSlice { selection, archive })
        .collect();
    let result = verify_rule_coverage(&selected, &manifest, &events, &slices)?;
    let mut output = io::stdout().lock();
    serde_json::to_writer_pretty(&mut output, &result)?;
    writeln!(output)?;
    Ok(())
}

fn main() {
    if run().is_err() {
        eprintln!("Historical Spot rule observation coverage refused");
        std::process::exit(1);
    }
}
