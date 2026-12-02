//! Explicitly selected local historical evidence; no network or execution access.
use apexes_backtest::{
    historical_dataset::DatasetManifest,
    historical_rule_evidence::{HistoricalRuleEvidence, HistoricalRuleSelection},
};
use apexes_engine::launch_config::{EvidenceFileSelection, LaunchConfig, SessionMode};
use std::io::Read;

pub(crate) struct PreparedEvidence {
    pub manifest: DatasetManifest,
    pub rules: Option<HistoricalRuleSelection>,
}

fn read_selected(file: &EvidenceFileSelection, limit: usize) -> Result<Vec<u8>, String> {
    let metadata = std::fs::symlink_metadata(&file.path)
        .map_err(|_| "cannot inspect selected evidence file")?;
    if !metadata.is_file() || metadata.len() > limit as u64 {
        return Err("selected evidence must be a bounded regular file".into());
    }
    let input =
        std::fs::File::open(&file.path).map_err(|_| "cannot open selected evidence file")?;
    if !input
        .metadata()
        .map_err(|_| "cannot inspect opened evidence file")?
        .is_file()
    {
        return Err("selected evidence must be a regular file".into());
    }
    let mut bytes = Vec::new();
    input
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "cannot read selected evidence file")?;
    if bytes.len() > limit {
        return Err("selected evidence exceeds capacity".into());
    }
    Ok(bytes)
}

pub(crate) fn prepare(config: &LaunchConfig) -> Result<Option<PreparedEvidence>, String> {
    let Some(selected) = &config.historical_evidence else {
        return Ok(None);
    };
    config.validate().map_err(|e| e.to_string())?;
    let SessionMode::Backtest { date_range, .. } = &config.mode else {
        return Err("historical evidence requires Backtest mode".into());
    };
    let manifest = DatasetManifest::decode_selected_manifest(
        &read_selected(
            &selected.manifest,
            DatasetManifest::MAX_SELECTED_MANIFEST_BYTES,
        )?,
        &selected.manifest.expected_sha256,
    )?;
    manifest.verify_scope(&config.instruments, date_range)?;
    let rules = selected
        .rules
        .as_ref()
        .map(|file| {
            let execution = config
                .simulated_execution
                .as_ref()
                .ok_or("missing selected execution policy")?;
            HistoricalRuleSelection::decode_selected(
                &read_selected(file, HistoricalRuleEvidence::MAX_DURABLE_BYTES)?,
                &file.expected_sha256,
                &config.instruments,
                execution,
            )
        })
        .transpose()?;
    Ok(Some(PreparedEvidence { manifest, rules }))
}
