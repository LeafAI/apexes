//! Offline, read-only selected historical dataset comparison.
use apexes_backtest::historical_dataset::DatasetManifest;
use apexes_research::ResearchStore;
use apexes_strategy_registry::promotion::{
    MAX_DATASET_REVIEW_SELECTION_BYTES, PromotionError, review_selected_datasets,
};
use std::{
    fs::{File, symlink_metadata},
    io::{Read, Write},
    path::Path,
};

fn read(path: &Path, max: usize) -> Result<Vec<u8>, PromotionError> {
    let refused =
        || PromotionError::Invalid("selected evidence file unavailable or oversized".into());
    let metadata = symlink_metadata(path).map_err(|_| refused())?;
    if !metadata.is_file() || metadata.len() == 0 || metadata.len() > max as u64 {
        return Err(refused());
    }
    let mut bytes = Vec::new();
    File::open(path)
        .map_err(|_| refused())?
        .take(max as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| refused())?;
    if bytes.len() > max || bytes.len() as u64 != metadata.len() {
        return Err(refused());
    }
    Ok(bytes)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.len() != 4 {
        return Err("usage: verify-promotion-datasets <store> <selection.json> <selection-sha256> <manifest-directory>".into());
    }
    let selection = read(Path::new(&args[1]), MAX_DATASET_REVIEW_SELECTION_BYTES)?;
    let pin = args[2].to_str().ok_or("invalid selection digest")?;
    let root = Path::new(&args[3]);
    if !symlink_metadata(root)?.is_dir() {
        return Err("manifest directory must be an existing directory".into());
    }
    let store = ResearchStore::open(&args[0])?;
    let report = review_selected_datasets(&store, &selection, pin, |sha| {
        read(
            &root.join(format!("{sha}.json")),
            DatasetManifest::MAX_SELECTED_MANIFEST_BYTES,
        )
    })?;
    let mut out = std::io::stdout().lock();
    serde_json::to_writer_pretty(&mut out, &report)?;
    writeln!(out)?;
    Ok(())
}
