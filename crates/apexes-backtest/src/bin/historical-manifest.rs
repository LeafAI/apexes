//! Local, read-only historical export sealing and verification.
use apexes_backtest::historical_dataset::{
    DatasetDefinition, DatasetManifest, migrate_observation_dataset, seal_dataset,
    seal_observation_dataset,
};
use apexes_core::MarketEvent;
use std::{
    io::{self, BufReader, Read, Write},
    path::Path,
};

fn read<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T, Box<dyn std::error::Error>> {
    Ok(serde_json::from_reader(BufReader::new(
        std::fs::File::open(path)?,
    ))?)
}

fn read_bounded(path: &Path, maximum: usize) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(maximum as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > maximum {
        return Err(io::Error::other("capture replay input exceeds capacity"));
    }
    Ok(bytes)
}

fn read_selected(path: &Path) -> io::Result<Vec<u8>> {
    let metadata = std::fs::symlink_metadata(path)?;
    if !metadata.is_file() || metadata.len() > DatasetManifest::MAX_SELECTED_MANIFEST_BYTES as u64 {
        return Err(io::Error::other(
            "selected manifest must be a bounded regular file",
        ));
    }
    read_bounded(path, DatasetManifest::MAX_SELECTED_MANIFEST_BYTES)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.first().is_some_and(|arg| arg == "compare-selected") {
        if args.len() != 5 {
            return Err("usage: historical-manifest compare-selected <baseline.json> <baseline-digest> <candidate.json> <candidate-digest>".into());
        }
        let baseline_sha = args[2].to_str().ok_or("baseline digest must be UTF-8")?;
        let candidate_sha = args[4].to_str().ok_or("candidate digest must be UTF-8")?;
        let baseline = read_selected(Path::new(&args[1]))?;
        let candidate = read_selected(Path::new(&args[3]))?;
        let result = apexes_backtest::historical_dataset::compare_selected_manifests(
            &baseline,
            baseline_sha,
            &candidate,
            candidate_sha,
        )
        .map_err(io::Error::other)?;
        let mut out = io::stdout().lock();
        serde_json::to_writer_pretty(&mut out, &result)?;
        writeln!(out)?;
        return Ok(());
    }
    if args
        .first()
        .is_some_and(|arg| arg == "qualify-collector-repeatability")
    {
        use apexes_backtest::collector_replay::{
            CaptureReplaySelection, MAX_CAPTURE_REPLAY_BUNDLE_BYTES,
            MAX_CAPTURE_REPLAY_INSTRUMENT_BYTES, MAX_CAPTURE_REPLAY_SELECTION_BYTES,
            qualify_capture_repeatability,
        };
        if args.len() != 4 {
            return Err("usage: historical-manifest qualify-collector-repeatability <selection.json> <qualified.json> <instrument.json>".into());
        }
        let selection: CaptureReplaySelection = serde_json::from_slice(&read_bounded(
            Path::new(&args[1]),
            MAX_CAPTURE_REPLAY_SELECTION_BYTES,
        )?)?;
        selection.validate().map_err(io::Error::other)?;
        let bundle = read_bounded(Path::new(&args[2]), MAX_CAPTURE_REPLAY_BUNDLE_BYTES)?;
        let instrument = read_bounded(Path::new(&args[3]), MAX_CAPTURE_REPLAY_INSTRUMENT_BYTES)?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let receipt = runtime
            .block_on(qualify_capture_repeatability(
                selection,
                &bundle,
                &instrument,
            ))
            .map_err(io::Error::other)?;
        let mut out = io::stdout().lock();
        serde_json::to_writer_pretty(&mut out, &receipt)?;
        writeln!(out)?;
        return Ok(());
    }
    if args.first().is_some_and(|arg| arg == "qualify-collector") {
        if args.len() != 2 {
            return Err("usage: historical-manifest qualify-collector <journal.jsonl> (APEXES_CAPTURE_CLICKHOUSE_URL required)".into());
        }
        let url = std::env::var("APEXES_CAPTURE_CLICKHOUSE_URL")?;
        let mut raw = String::new();
        std::fs::File::open(Path::new(&args[1]))?
            .take(apexes_backtest::collector_receipts::MAX_JOURNAL_BYTES as u64 + 1)
            .read_to_string(&mut raw)?;
        let reader = apexes_storage::raw_depth_store::RawDepthReader::new(&url);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let result = runtime
            .block_on(apexes_backtest::collector_receipts::qualify_recorded_run(
                &raw, &reader,
            ))
            .map_err(io::Error::other)?;
        let mut out = io::stdout().lock();
        serde_json::to_writer_pretty(&mut out, &result)?;
        writeln!(out)?;
        return Ok(());
    }
    if args.first().is_some_and(|arg| arg == "fingerprint-replay") {
        if args.len() != 2 {
            return Err(
                "usage: historical-manifest fingerprint-replay <backtest-report.json>".into(),
            );
        }
        let report = read(Path::new(&args[1]))?;
        let mut out = io::stdout().lock();
        writeln!(
            out,
            "{}",
            apexes_backtest::replay_identity::canonical_report_sha256(&report)?
        )?;
        return Ok(());
    }
    if args
        .first()
        .is_some_and(|arg| arg == "verify-collector-replay")
    {
        if args.len() != 3 {
            return Err("usage: historical-manifest verify-collector-replay <qualified.json> <instrument.json>".into());
        }
        let bundle = read(Path::new(&args[1]))?;
        let instrument = read(Path::new(&args[2]))?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let result = runtime
            .block_on(apexes_backtest::collector_replay::verify_capture_replay(
                bundle, instrument,
            ))
            .map_err(io::Error::other)?;
        let mut out = io::stdout().lock();
        serde_json::to_writer_pretty(&mut out, &result)?;
        writeln!(out)?;
        return Ok(());
    }
    if args.len() != 3
        && !(args.len() == 4
            && (args[0] == "verify-coverage"
                || args[0] == "normalize"
                || args[0] == "verify-ranges"
                || args[0] == "build-ranges"
                || args[0] == "migrate-observation"))
    {
        return Err("usage: historical-manifest seal <definition.json> <events.json> | seal-observation <definition.json> <ordered-events.json> | migrate-observation <v1-manifest.json> <v1-events.json> <new-version> | verify <manifest.json> <events.json> | verify-coverage <manifest.json> <events.json> <coverage.json> | normalize <definition.json> <events.json> <identity-policy.json> | verify-ranges <manifest.json> <events.json> <ranges.json> | build-ranges <manifest.json> <events.json> <contracts.json> | reconcile-collector <journal.jsonl> <batches.json> | qualify-collector <journal.jsonl> | verify-collector-replay <qualified.json> <instrument.json> | qualify-collector-repeatability <selection.json> <qualified.json> <instrument.json> | fingerprint-replay <backtest-report.json>".into());
    }
    if args[0] == "reconcile-collector" && args.len() == 3 {
        let journal = std::fs::read_to_string(Path::new(&args[1]))?;
        let batches: Vec<apexes_storage::raw_depth_store::RawDepthBatch> =
            read(Path::new(&args[2]))?;
        let result = apexes_backtest::collector_receipts::reconcile(&journal, &batches)
            .map_err(io::Error::other)?;
        let mut out = io::stdout().lock();
        serde_json::to_writer_pretty(&mut out, &result)?;
        writeln!(out)?;
        return Ok(());
    }
    let events: Vec<MarketEvent> = read(Path::new(&args[2]))?;
    let mut out = io::stdout().lock();
    match args[0].to_str() {
        Some("seal") => {
            let definition: DatasetDefinition = read(Path::new(&args[1]))?;
            serde_json::to_writer_pretty(
                &mut out,
                &seal_dataset(definition, &events).map_err(io::Error::other)?,
            )?;
        }
        Some("seal-observation") => {
            let definition: DatasetDefinition = read(Path::new(&args[1]))?;
            let manifest =
                seal_observation_dataset(definition, &events).map_err(io::Error::other)?;
            serde_json::to_writer_pretty(&mut out, &manifest)?;
        }
        Some("migrate-observation") if args.len() == 4 => {
            let manifest: DatasetManifest = read(Path::new(&args[1]))?;
            let new_version = args[3].to_str().ok_or("new version must be UTF-8")?;
            let export = migrate_observation_dataset(&manifest, &events, new_version)
                .map_err(io::Error::other)?;
            serde_json::to_writer_pretty(&mut out, &export)?;
        }
        Some("verify") => {
            let manifest: DatasetManifest = read(Path::new(&args[1]))?;
            serde_json::to_writer_pretty(
                &mut out,
                &manifest.verify(&events).map_err(io::Error::other)?,
            )?;
        }
        Some("verify-coverage") if args.len() == 4 => {
            let manifest: DatasetManifest = read(Path::new(&args[1]))?;
            let coverage: apexes_backtest::source_coverage::SourceCoverage =
                read(Path::new(&args[3]))?;
            let verified = coverage
                .verify_dataset(&manifest, &events)
                .map_err(io::Error::other)?;
            serde_json::to_writer_pretty(&mut out, &verified)?;
        }
        Some("normalize") if args.len() == 4 => {
            let definition: DatasetDefinition = read(Path::new(&args[1]))?;
            let policy: apexes_backtest::source_identity::IdentityPolicy =
                read(Path::new(&args[3]))?;
            let result =
                apexes_backtest::source_identity::normalize_dataset(definition, policy, &events)
                    .map_err(io::Error::other)?;
            serde_json::to_writer_pretty(&mut out, &result)?;
        }
        Some("build-ranges") if args.len() == 4 => {
            let manifest: DatasetManifest = read(Path::new(&args[1]))?;
            let contracts: Vec<apexes_backtest::depth_ranges::NativeRangeContract> =
                read(Path::new(&args[3]))?;
            let evidence = apexes_backtest::depth_ranges::build_native_evidence(
                &manifest, &events, &contracts,
            )
            .map_err(io::Error::other)?;
            serde_json::to_writer_pretty(&mut out, &evidence)?;
        }
        Some("verify-ranges") if args.len() == 4 => {
            let manifest: DatasetManifest = read(Path::new(&args[1]))?;
            let evidence: apexes_backtest::depth_ranges::DepthRangeEvidence =
                read(Path::new(&args[3]))?;
            let verified = evidence
                .verify_dataset(&manifest, &events)
                .map_err(io::Error::other)?;
            serde_json::to_writer_pretty(&mut out, &verified)?;
        }
        _ => {
            return Err(
                "expected seal, verify, verify-coverage, normalize, verify-ranges, build-ranges or reconcile-collector"
                    .into(),
            );
        }
    }
    writeln!(out)?;
    Ok(())
}
