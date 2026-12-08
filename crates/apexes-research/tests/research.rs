use apexes_research::{Artifact, ArtifactKind, Experiment, ResearchError, ResearchStore};
use std::collections::BTreeMap;

fn artifact(kind: ArtifactKind, content: &[u8]) -> Artifact {
    Artifact::new(kind, "fixture", "1", BTreeMap::new(), content.to_vec()).unwrap()
}

fn store() -> (ResearchStore, std::path::PathBuf) {
    let root = std::env::temp_dir().join(format!("apexes-research-{}", uuid::Uuid::new_v4()));
    (ResearchStore::new(&root).unwrap(), root)
}

fn inputs(store: &ResearchStore) -> Experiment {
    let strategy = store
        .put(&artifact(ArtifactKind::Strategy, b"buy"))
        .unwrap();
    let dataset = store
        .put(&artifact(ArtifactKind::Dataset, b"1,2,3"))
        .unwrap();
    let hypothesis = store
        .put(&artifact(ArtifactKind::Hypothesis, b"momentum"))
        .unwrap();
    let configuration = store
        .put(&artifact(ArtifactKind::Configuration, b"fee=0.001"))
        .unwrap();
    Experiment::new(
        strategy,
        dataset,
        hypothesis,
        configuration,
        "engine@revision;lock@sha256",
        42,
    )
    .unwrap()
}

#[test]
fn artifacts_round_trip_and_every_change_creates_a_new_identity() {
    let (store, root) = store();
    let original = artifact(ArtifactKind::Strategy, b"buy");
    let id = store.put(&original).unwrap();
    assert_eq!(store.put(&original).unwrap(), id);
    assert_eq!(store.get(&id).unwrap(), original);
    for changed in [
        artifact(ArtifactKind::Strategy, b"sell"),
        artifact(ArtifactKind::Dataset, b"buy"),
        Artifact::new(
            ArtifactKind::Strategy,
            "fixture",
            "2",
            BTreeMap::new(),
            b"buy".to_vec(),
        )
        .unwrap(),
        Artifact::new(
            ArtifactKind::Strategy,
            "fixture",
            "1",
            BTreeMap::from([("source".into(), "other".into())]),
            b"buy".to_vec(),
        )
        .unwrap(),
    ] {
        assert_ne!(store.put(&changed).unwrap(), id);
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn metadata_order_does_not_change_identity() {
    let a = Artifact::new(
        ArtifactKind::Dataset,
        "data",
        "1",
        BTreeMap::from([("b".into(), "2".into()), ("a".into(), "1".into())]),
        vec![1],
    )
    .unwrap();
    let b = Artifact::new(
        ArtifactKind::Dataset,
        "data",
        "1",
        BTreeMap::from([("a".into(), "1".into()), ("b".into(), "2".into())]),
        vec![1],
    )
    .unwrap();
    assert_eq!(a.id().unwrap(), b.id().unwrap());
}

#[test]
fn experiment_replay_resolves_exact_inputs_and_detects_divergence() {
    let (store, root) = store();
    let experiment = inputs(&store);
    let run = store
        .run(&experiment, |resolved| {
            assert_eq!(resolved.strategy.content(), b"buy");
            assert_eq!(resolved.dataset.content(), b"1,2,3");
            assert_eq!(resolved.hypothesis.content(), b"momentum");
            assert_eq!(resolved.configuration.content(), b"fee=0.001");
            assert_eq!(resolved.seed, 42);
            Ok(b"net_pnl=1.25".to_vec())
        })
        .unwrap();
    assert_eq!(store.get(&run).unwrap().kind(), ArtifactKind::Result);
    store
        .verify(&run, |_| Ok(b"net_pnl=1.25".to_vec()))
        .unwrap();
    assert!(matches!(
        store.verify(&run, |_| Ok(b"net_pnl=1.24".to_vec())),
        Err(ResearchError::ReplayMismatch)
    ));
    assert_eq!(
        store
            .run(&experiment, |_| Ok(b"net_pnl=1.25".to_vec()))
            .unwrap(),
        run
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn experiment_identity_includes_seed_runtime_and_configuration() {
    let (store, root) = store();
    let original = inputs(&store);
    let base = store.run(&original, |_| Ok(vec![0])).unwrap();
    for (seed, runtime) in [
        (43, "engine@revision;lock@sha256"),
        (42, "different-engine"),
    ] {
        let changed = Experiment::new(
            original.strategy().to_owned(),
            original.dataset().to_owned(),
            original.hypothesis().to_owned(),
            original.configuration().to_owned(),
            runtime,
            seed,
        )
        .unwrap();
        assert_ne!(store.run(&changed, |_| Ok(vec![0])).unwrap(), base);
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn wrong_kind_missing_inputs_and_failed_execution_are_rejected() {
    let (store, root) = store();
    let original = inputs(&store);
    let wrong = Experiment::new(
        original.dataset().to_owned(),
        original.dataset().to_owned(),
        original.hypothesis().to_owned(),
        original.configuration().to_owned(),
        "runtime",
        42,
    )
    .unwrap();
    assert!(matches!(
        store.run(&wrong, |_| panic!("must not execute")),
        Err(ResearchError::WrongKind { .. })
    ));
    let missing = Experiment::new(
        "0".repeat(64),
        original.dataset().to_owned(),
        original.hypothesis().to_owned(),
        original.configuration().to_owned(),
        "runtime",
        42,
    )
    .unwrap();
    assert!(store.run(&missing, |_| panic!("must not execute")).is_err());
    assert!(matches!(
        store.run(&original, |_| Err("backtest failed".into())),
        Err(ResearchError::Execution(_))
    ));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn invalid_ids_and_manifests_are_rejected() {
    let (store, root) = store();
    for id in [
        "../escape",
        "/tmp/file",
        "",
        &"A".repeat(64),
        &"g".repeat(64),
    ] {
        assert!(matches!(store.get(id), Err(ResearchError::Invalid(_))));
    }
    assert!(Artifact::new(ArtifactKind::Strategy, "", "1", BTreeMap::new(), vec![1]).is_err());
    assert!(Artifact::new(ArtifactKind::Strategy, "name", "", BTreeMap::new(), vec![1]).is_err());
    assert!(Artifact::new(ArtifactKind::Strategy, "name", "1", BTreeMap::new(), vec![]).is_err());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn corrupted_artifacts_cannot_be_read_or_silently_overwritten() {
    let (store, root) = store();
    let original = artifact(ArtifactKind::Strategy, b"buy");
    let id = store.put(&original).unwrap();
    std::fs::write(root.join(format!("{id}.json")), b"{}").unwrap();
    assert!(store.get(&id).is_err());
    assert!(store.put(&original).is_err());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn tampering_and_unsupported_schema_are_rejected() {
    let (store, root) = store();
    let original = artifact(ArtifactKind::Strategy, b"buy");
    let id = store.put(&original).unwrap();
    let path = root.join(format!("{id}.json"));
    let value: serde_json::Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let mut tampered = value.clone();
    tampered["name"] = "tampered".into();
    std::fs::write(&path, serde_json::to_vec(&tampered).unwrap()).unwrap();
    assert!(matches!(store.get(&id), Err(ResearchError::Integrity)));
    let mut unsupported = value;
    unsupported["schema_version"] = 99.into();
    std::fs::write(&path, serde_json::to_vec(&unsupported).unwrap()).unwrap();
    assert!(matches!(store.get(&id), Err(ResearchError::Invalid(_))));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn concurrent_publication_is_idempotent_and_leaves_no_temporary_files() {
    let (store, root) = store();
    let original = artifact(ArtifactKind::Dataset, &[0, 255, 128, 1]);
    let ids = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..8)
            .map(|_| scope.spawn(|| store.put(&original).unwrap()))
            .collect();
        workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert!(ids.iter().all(|id| id == &ids[0]));
    assert_eq!(
        ResearchStore::new(&root).unwrap().get(&ids[0]).unwrap(),
        original
    );
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 1);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn configuration_changes_pin_new_results_and_failed_runs_publish_nothing() {
    let (store, root) = store();
    let original = inputs(&store);
    let base = store.run(&original, |_| Ok(vec![0])).unwrap();
    let configuration = store
        .put(&artifact(ArtifactKind::Configuration, b"fee=0.002"))
        .unwrap();
    let changed = Experiment::new(
        original.strategy().to_owned(),
        original.dataset().to_owned(),
        original.hypothesis().to_owned(),
        configuration,
        original.runtime(),
        original.seed(),
    )
    .unwrap();
    assert_ne!(store.run(&changed, |_| Ok(vec![0])).unwrap(), base);
    let before = std::fs::read_dir(&root).unwrap().count();
    assert!(store.run(&original, |_| Ok(vec![])).is_err());
    assert!(store.run(&original, |_| Err("failed".into())).is_err());
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), before);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn deserialization_cannot_bypass_validation_at_the_store_boundary() {
    let (store, root) = store();
    let experiment = inputs(&store);
    let mut manifest = serde_json::to_value(&experiment).unwrap();
    for (field, value) in [
        ("schema_version", serde_json::json!(99)),
        ("strategy", serde_json::json!("../escape")),
        ("runtime", serde_json::json!("")),
    ] {
        manifest[field] = value;
        let invalid: Experiment = serde_json::from_value(manifest.clone()).unwrap();
        assert!(matches!(
            store.run(&invalid, |_| panic!("must not execute")),
            Err(ResearchError::Invalid(_))
        ));
        manifest = serde_json::to_value(&experiment).unwrap();
    }
    let result = store
        .put(&artifact(ArtifactKind::Result, b"not a receipt"))
        .unwrap();
    assert!(
        store
            .verify(&result, |_| panic!("must not execute"))
            .is_err()
    );
    assert!(
        store
            .verify(experiment.strategy(), |_| panic!("must not execute"))
            .is_err()
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn symlink_artifacts_are_not_followed_or_overwritten() {
    let (store, root) = store();
    let original = artifact(ArtifactKind::Dataset, b"private");
    let id = original.id().unwrap();
    let outside = root.with_extension("outside");
    std::fs::write(&outside, b"private").unwrap();
    std::os::unix::fs::symlink(&outside, root.join(format!("{id}.json"))).unwrap();
    assert!(store.get(&id).is_err());
    assert!(store.put(&original).is_err());
    assert_eq!(std::fs::read(&outside).unwrap(), b"private");
    std::fs::remove_file(outside).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn crash_leftovers_do_not_block_new_publication() {
    let (store, root) = store();
    for sequence in 0..1024 {
        std::fs::write(
            root.join(format!(".pending-{}-{sequence}", std::process::id())),
            b"abandoned",
        )
        .unwrap();
    }
    let original = artifact(ArtifactKind::Strategy, b"buy");
    let id = store.put(&original).unwrap();
    assert_eq!(store.get(&id).unwrap(), original);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn schema_one_identity_is_stable() {
    let original = artifact(ArtifactKind::Strategy, b"buy");
    assert_eq!(
        original.id().unwrap(),
        "ccab72795f7964bd5878f514fa48bc73b0792b16332309c54f7723409c0676b8"
    );
    assert_eq!(original.name(), "fixture");
    assert_eq!(original.revision(), "1");
    assert!(original.metadata().is_empty());
}

#[test]
fn text_and_metadata_bounds_are_enforced() {
    for name in [" ".to_owned(), "bad\nname".into(), "x".repeat(257)] {
        assert!(
            Artifact::new(ArtifactKind::Strategy, &name, "1", BTreeMap::new(), vec![1]).is_err()
        );
    }
    for metadata in [
        BTreeMap::from([("".into(), "value".into())]),
        BTreeMap::from([("key".into(), "\t".into())]),
        BTreeMap::from([("key".into(), "v".repeat(4097))]),
        (0..129).map(|i| (i.to_string(), "value".into())).collect(),
    ] {
        assert!(Artifact::new(ArtifactKind::Dataset, "fixture", "1", metadata, vec![1]).is_err());
    }
}

#[test]
fn oversized_files_and_non_directory_roots_fail_without_reading_payload() {
    let (store, root) = store();
    let path = root.join(format!("{}.json", "0".repeat(64)));
    let file = std::fs::File::create(&path).unwrap();
    file.set_len(64 * 1024 * 1024 + 1).unwrap();
    assert!(matches!(
        store.get(&"0".repeat(64)),
        Err(ResearchError::Invalid(_))
    ));
    assert!(ResearchStore::new(&path).is_err());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn inspect_result_requires_complete_typed_inputs_without_execution() {
    let (store, root) = store();
    let experiment = inputs(&store);
    let result = store.run(&experiment, |_| Ok(vec![0, 255])).unwrap();
    let receipt = store.inspect_result(&result).unwrap();
    assert_eq!(receipt.experiment(), &experiment);
    assert_eq!(receipt.output(), &[0, 255]);
    assert!(matches!(
        store.inspect_result(experiment.strategy()),
        Err(ResearchError::WrongKind { .. })
    ));
    std::fs::remove_file(root.join(format!("{}.json", experiment.dataset()))).unwrap();
    assert!(store.inspect_result(&result).is_err());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn copy_result_transfers_only_verified_closure_and_is_idempotent() {
    let (source, source_root) = store();
    let (destination, destination_root) = store();
    let experiment = inputs(&source);
    let result = source.run(&experiment, |_| Ok(vec![7, 9])).unwrap();
    let unrelated = source
        .put(&artifact(ArtifactKind::Strategy, b"unrelated"))
        .unwrap();
    source.copy_result_to(&result, &destination).unwrap();
    source.copy_result_to(&result, &destination).unwrap();
    source.copy_result_to(&result, &source).unwrap();
    assert_eq!(std::fs::read_dir(&destination_root).unwrap().count(), 5);
    assert!(destination.get(&unrelated).is_err());
    std::fs::remove_dir_all(source_root).unwrap();
    let receipt = destination.inspect_result(&result).unwrap();
    assert_eq!(receipt.experiment(), &experiment);
    destination
        .verify(&result, |resolved| {
            assert_eq!(resolved.dataset.content(), b"1,2,3");
            Ok(vec![7, 9])
        })
        .unwrap();
    std::fs::remove_dir_all(destination_root).unwrap();
}

#[test]
fn copy_result_refuses_incomplete_source_before_writing() {
    let (source, source_root) = store();
    let (destination, destination_root) = store();
    let experiment = inputs(&source);
    let result = source.run(&experiment, |_| Ok(vec![7])).unwrap();
    std::fs::remove_file(source_root.join(format!("{}.json", experiment.configuration()))).unwrap();
    assert!(source.copy_result_to(&result, &destination).is_err());
    assert_eq!(std::fs::read_dir(&destination_root).unwrap().count(), 0);
    std::fs::remove_dir_all(source_root).unwrap();
    std::fs::remove_dir_all(destination_root).unwrap();
}

#[test]
fn copy_result_refuses_corrupt_destination_without_publishing_result() {
    let (source, source_root) = store();
    let (destination, destination_root) = store();
    let experiment = inputs(&source);
    let result = source.run(&experiment, |_| Ok(vec![7])).unwrap();
    let corrupt = destination_root.join(format!("{}.json", experiment.dataset()));
    std::fs::write(&corrupt, b"corrupt").unwrap();
    assert!(source.copy_result_to(&result, &destination).is_err());
    assert_eq!(std::fs::read(&corrupt).unwrap(), b"corrupt");
    assert!(!destination_root.join(format!("{result}.json")).exists());
    std::fs::remove_file(corrupt).unwrap();
    source.copy_result_to(&result, &destination).unwrap();
    assert_eq!(destination.inspect_result(&result).unwrap().output(), &[7]);
    std::fs::remove_dir_all(source_root).unwrap();
    std::fs::remove_dir_all(destination_root).unwrap();
}

#[test]
fn portable_closure_round_trip_into_independent_store() {
    use apexes_research::ResearchClosure;
    let (source, source_root) = store();
    let (destination, destination_root) = store();
    let experiment = inputs(&source);
    let result = source.run(&experiment, |_| Ok(vec![0, 255, 7])).unwrap();
    let bundle = ResearchClosure::export(&source, &result).unwrap();
    let bytes = bundle.encode(&result).unwrap();
    assert_eq!(
        bytes,
        ResearchClosure::export(&source, &result)
            .unwrap()
            .encode(&result)
            .unwrap()
    );
    let inspection = bundle.inspect(&result).unwrap();
    assert_eq!(inspection.experiment, experiment);
    assert_eq!(inspection.output_bytes, 3);
    assert_eq!(inspection.output_sha256.len(), 64);
    std::fs::remove_dir_all(source_root).unwrap();
    let decoded = ResearchClosure::decode(bytes.as_slice(), &result).unwrap();
    assert_eq!(decoded.import(&destination, &result).unwrap(), inspection);
    assert_eq!(decoded.import(&destination, &result).unwrap(), inspection);
    assert_eq!(std::fs::read_dir(&destination_root).unwrap().count(), 5);
    destination
        .verify(&result, |resolved| {
            assert_eq!(resolved.dataset.content(), b"1,2,3");
            Ok(vec![0, 255, 7])
        })
        .unwrap();
    std::fs::remove_dir_all(destination_root).unwrap();
}

#[test]
fn portable_closure_rejects_substitutions_and_incomplete_members() {
    use apexes_research::ResearchClosure;
    let (source, root) = store();
    let experiment = inputs(&source);
    let result = source.run(&experiment, |_| Ok(vec![7])).unwrap();
    let bytes = ResearchClosure::export(&source, &result)
        .unwrap()
        .encode(&result)
        .unwrap();
    let original: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let other = source.run(&experiment, |_| Ok(vec![8])).unwrap();
    assert!(ResearchClosure::decode(bytes.as_slice(), &other).is_err());
    for member in [
        "strategy",
        "dataset",
        "hypothesis",
        "configuration",
        "result",
    ] {
        let mut changed = original.clone();
        changed[member]["content"] = serde_json::json!([255]);
        assert!(
            ResearchClosure::decode(serde_json::to_vec(&changed).unwrap().as_slice(), &result)
                .is_err()
        );
        let mut missing = original.clone();
        missing.as_object_mut().unwrap().remove(member);
        assert!(
            ResearchClosure::decode(serde_json::to_vec(&missing).unwrap().as_slice(), &result)
                .is_err()
        );
    }
    let mut swapped = original.clone();
    swapped["dataset"] = original["strategy"].clone();
    assert!(
        ResearchClosure::decode(serde_json::to_vec(&swapped).unwrap().as_slice(), &result).is_err()
    );
    let mut version = original.clone();
    version["schema_version"] = serde_json::json!(2);
    assert!(
        ResearchClosure::decode(serde_json::to_vec(&version).unwrap().as_slice(), &result).is_err()
    );
    let mut extra = original;
    extra["unexpected"] = serde_json::json!(true);
    assert!(
        ResearchClosure::decode(serde_json::to_vec(&extra).unwrap().as_slice(), &result).is_err()
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn portable_import_refuses_corruption_without_publishing_result() {
    use apexes_research::ResearchClosure;
    let (source, source_root) = store();
    let (destination, destination_root) = store();
    let experiment = inputs(&source);
    let result = source.run(&experiment, |_| Ok(vec![7])).unwrap();
    let bundle = ResearchClosure::export(&source, &result).unwrap();
    let wrong = "0".repeat(64);
    assert!(bundle.import(&destination, &wrong).is_err());
    assert_eq!(std::fs::read_dir(&destination_root).unwrap().count(), 0);
    let corrupt = destination_root.join(format!("{}.json", experiment.dataset()));
    std::fs::write(&corrupt, b"corrupt").unwrap();
    assert!(bundle.import(&destination, &result).is_err());
    assert_eq!(std::fs::read(&corrupt).unwrap(), b"corrupt");
    assert!(!destination_root.join(format!("{result}.json")).exists());
    std::fs::remove_file(corrupt).unwrap();
    bundle.import(&destination, &result).unwrap();
    assert_eq!(destination.inspect_result(&result).unwrap().output(), &[7]);
    std::fs::remove_dir_all(source_root).unwrap();
    std::fs::remove_dir_all(destination_root).unwrap();
}

#[test]
fn portable_cli_inspects_and_transfers_exact_selected_result() {
    let (source, root) = store();
    let experiment = inputs(&source);
    let result = source.run(&experiment, |_| Ok(vec![7])).unwrap();
    let bin = env!("CARGO_BIN_EXE_research-artifacts");
    let missing = root.join("missing");
    let refused = std::process::Command::new(bin)
        .arg("export-result")
        .arg(&missing)
        .arg(&result)
        .output()
        .unwrap();
    assert!(!refused.status.success());
    assert!(refused.stdout.is_empty());
    assert!(!missing.exists());
    let export = std::process::Command::new(bin)
        .arg("export-result")
        .arg(&root)
        .arg(&result)
        .output()
        .unwrap();
    assert!(
        export.status.success(),
        "{}",
        String::from_utf8_lossy(&export.stderr)
    );
    let bundle = root.join("bundle.json");
    std::fs::write(&bundle, export.stdout).unwrap();
    let inspect = std::process::Command::new(bin)
        .arg("inspect-bundle")
        .arg(&result)
        .arg(&bundle)
        .output()
        .unwrap();
    assert!(inspect.status.success());
    let destination = root.join("transfer");
    let wrong = std::process::Command::new(bin)
        .arg("import-result")
        .arg(&destination)
        .arg("0".repeat(64))
        .arg(&bundle)
        .output()
        .unwrap();
    assert!(!wrong.status.success());
    assert!(wrong.stdout.is_empty());
    assert!(!destination.exists());
    let imported = std::process::Command::new(bin)
        .arg("import-result")
        .arg(&destination)
        .arg(&result)
        .arg(&bundle)
        .output()
        .unwrap();
    assert!(
        imported.status.success(),
        "{}",
        String::from_utf8_lossy(&imported.stderr)
    );
    assert_eq!(inspect.stdout, imported.stdout);
    let target = ResearchStore::new(destination).unwrap();
    target.verify(&result, |_| Ok(vec![7])).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[derive(Debug)]
struct PinnedExecutor {
    manifest: apexes_research::RuntimeManifest,
    output: Vec<u8>,
    calls: std::sync::atomic::AtomicUsize,
}

impl apexes_research::ResearchExecutor for PinnedExecutor {
    fn runtime_manifest(&self) -> &apexes_research::RuntimeManifest {
        &self.manifest
    }

    fn execute(&self, resolved: &apexes_research::ResolvedExperiment) -> Result<Vec<u8>, String> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if resolved.runtime_manifest.as_ref() != Some(&self.manifest)
            || resolved.runtime_artifact.as_ref().map(Artifact::kind) != Some(ArtifactKind::Runtime)
        {
            return Err("resolved runtime did not match pinned executor".into());
        }
        Ok(self.output.clone())
    }
}

fn runtime_manifest(executable: &[u8], lock: &[u8]) -> apexes_research::RuntimeManifest {
    apexes_research::RuntimeManifest::from_bytes(
        executable,
        lock,
        "rustc 1.99.0",
        "x86_64-unknown-linux-gnu",
        &["parquet".into(), "serde".into()],
    )
    .unwrap()
}

fn pinned_experiment(
    store: &ResearchStore,
    manifest: &apexes_research::RuntimeManifest,
) -> Experiment {
    let runtime = store.put(&manifest.to_artifact().unwrap()).unwrap();
    let strategy = store
        .put(&artifact(ArtifactKind::Strategy, b"buy"))
        .unwrap();
    let dataset = store
        .put(&artifact(ArtifactKind::Dataset, b"prices-v1"))
        .unwrap();
    let hypothesis = store
        .put(&artifact(ArtifactKind::Hypothesis, b"positive-net-edge"))
        .unwrap();
    let configuration = store
        .put(&artifact(
            ArtifactKind::Configuration,
            b"fee=0.001;latency=20ms",
        ))
        .unwrap();
    Experiment::new_with_runtime_artifact(
        strategy,
        dataset,
        hypothesis,
        configuration,
        runtime,
        2026,
    )
    .unwrap()
}

#[test]
fn runtime_manifest_commits_executable_lock_toolchain_target_and_sorted_features() {
    let manifest = runtime_manifest(b"executor-build-a", b"Cargo.lock-v1");
    assert_eq!(manifest.toolchain(), "rustc 1.99.0");
    assert_eq!(manifest.target(), "x86_64-unknown-linux-gnu");
    assert_eq!(manifest.features(), &["parquet", "serde"]);
    assert_ne!(
        manifest.executable_sha256(),
        runtime_manifest(b"executor-build-b", b"Cargo.lock-v1").executable_sha256()
    );
    assert_ne!(
        manifest.dependency_lock_sha256(),
        runtime_manifest(b"executor-build-a", b"Cargo.lock-v2").dependency_lock_sha256()
    );
    let artifact = manifest.to_artifact().unwrap();
    assert_eq!(artifact.kind(), ArtifactKind::Runtime);
    let artifact_id = artifact.id().unwrap();
    assert_ne!(
        artifact_id,
        apexes_research::RuntimeManifest::from_bytes(
            b"executor-build-a",
            b"Cargo.lock-v1",
            "rustc 1.99.1",
            "x86_64-unknown-linux-gnu",
            &["parquet".into(), "serde".into()],
        )
        .unwrap()
        .to_artifact()
        .unwrap()
        .id()
        .unwrap()
    );
    assert_ne!(
        artifact_id,
        apexes_research::RuntimeManifest::from_bytes(
            b"executor-build-a",
            b"Cargo.lock-v1",
            "rustc 1.99.0",
            "aarch64-apple-darwin",
            &["parquet".into(), "serde".into()],
        )
        .unwrap()
        .to_artifact()
        .unwrap()
        .id()
        .unwrap()
    );
    assert_ne!(
        artifact_id,
        apexes_research::RuntimeManifest::from_bytes(
            b"executor-build-a",
            b"Cargo.lock-v1",
            "rustc 1.99.0",
            "x86_64-unknown-linux-gnu",
            &["serde".into()],
        )
        .unwrap()
        .to_artifact()
        .unwrap()
        .id()
        .unwrap()
    );
    assert_eq!(
        apexes_research::RuntimeManifest::from_artifact(&artifact).unwrap(),
        manifest
    );
    assert!(
        apexes_research::RuntimeManifest::from_bytes(
            b"executor",
            b"lock",
            "rustc 1.99.0",
            "x86_64-unknown-linux-gnu",
            &["serde".into(), "serde".into()],
        )
        .is_err()
    );
    assert!(
        apexes_research::RuntimeManifest::from_bytes(
            b"",
            b"lock",
            "rustc 1.99.0",
            "x86_64-unknown-linux-gnu",
            &[],
        )
        .is_err()
    );
}

#[test]
fn pinned_executor_identity_is_checked_before_run_and_replay_callbacks() {
    let (store, root) = store();
    let manifest = runtime_manifest(b"executor-build-a", b"Cargo.lock-v1");
    let experiment = pinned_experiment(&store, &manifest);
    let correct = PinnedExecutor {
        manifest: manifest.clone(),
        output: b"net_pnl=1.25;fees=0.03".to_vec(),
        calls: std::sync::atomic::AtomicUsize::new(0),
    };
    let wrong = PinnedExecutor {
        manifest: runtime_manifest(b"executor-build-b", b"Cargo.lock-v1"),
        output: correct.output.clone(),
        calls: std::sync::atomic::AtomicUsize::new(0),
    };

    assert!(matches!(
        store.run(&experiment, |_| panic!(
            "legacy closure must not bypass pinned runtime"
        )),
        Err(ResearchError::RuntimeIdentityRequired)
    ));
    assert!(matches!(
        store.run_pinned(&experiment, &wrong),
        Err(ResearchError::RuntimeIdentityMismatch)
    ));
    assert_eq!(wrong.calls.load(std::sync::atomic::Ordering::SeqCst), 0);

    let result = store.run_pinned(&experiment, &correct).unwrap();
    assert!(matches!(
        store.verify(&result, |_| panic!(
            "legacy replay must not bypass pinned runtime"
        )),
        Err(ResearchError::RuntimeIdentityRequired)
    ));
    assert!(matches!(
        store.verify_pinned(&result, &wrong),
        Err(ResearchError::RuntimeIdentityMismatch)
    ));
    assert_eq!(wrong.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    store.verify_pinned(&result, &correct).unwrap();
    assert_eq!(correct.calls.load(std::sync::atomic::Ordering::SeqCst), 2);

    let changed_output = PinnedExecutor {
        manifest: manifest.clone(),
        output: b"net_pnl=1.24;fees=0.03".to_vec(),
        calls: std::sync::atomic::AtomicUsize::new(0),
    };
    assert!(matches!(
        store.verify_pinned(&result, &changed_output),
        Err(ResearchError::ReplayMismatch)
    ));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn pinned_runtime_is_part_of_the_portable_closure_and_survives_source_removal() {
    use apexes_research::ResearchClosure;

    let (source, source_root) = store();
    let (destination, destination_root) = store();
    let manifest = runtime_manifest(b"executor-build-a", b"Cargo.lock-v1");
    let experiment = pinned_experiment(&source, &manifest);
    let executor = PinnedExecutor {
        manifest: manifest.clone(),
        output: b"net_pnl=3.5;fees=0.2".to_vec(),
        calls: std::sync::atomic::AtomicUsize::new(0),
    };
    let result = source.run_pinned(&experiment, &executor).unwrap();
    let bytes = ResearchClosure::export(&source, &result)
        .unwrap()
        .encode(&result)
        .unwrap();
    let closure = ResearchClosure::decode(bytes.as_slice(), &result).unwrap();
    let inspection = closure.inspect(&result).unwrap();
    assert_eq!(inspection.schema_version, 2);
    closure.import(&destination, &result).unwrap();

    std::fs::remove_dir_all(source_root).unwrap();
    destination.verify_pinned(&result, &executor).unwrap();
    assert_eq!(
        destination
            .inspect_result(&result)
            .unwrap()
            .experiment()
            .runtime_artifact_id(),
        Some(experiment.runtime())
    );
    std::fs::remove_dir_all(destination_root).unwrap();
}

#[test]
fn pinned_runtime_closure_rejects_wrong_kind_missing_member_and_manifest_tampering() {
    use apexes_research::ResearchClosure;

    let (store, root) = store();
    let manifest = runtime_manifest(b"executor-build-a", b"Cargo.lock-v1");
    let experiment = pinned_experiment(&store, &manifest);
    let executor = PinnedExecutor {
        manifest,
        output: b"result".to_vec(),
        calls: std::sync::atomic::AtomicUsize::new(0),
    };
    let result = store.run_pinned(&experiment, &executor).unwrap();
    let closure = ResearchClosure::export(&store, &result).unwrap();
    let value = serde_json::to_value(&closure).unwrap();

    let mut missing = value.clone();
    missing.as_object_mut().unwrap().remove("runtime");
    assert!(
        ResearchClosure::decode(serde_json::to_vec(&missing).unwrap().as_slice(), &result).is_err()
    );

    let mut changed = value.clone();
    changed["runtime"]["content"] = serde_json::json!([1, 2, 3]);
    assert!(
        ResearchClosure::decode(serde_json::to_vec(&changed).unwrap().as_slice(), &result).is_err()
    );

    let wrong_kind = store
        .put(&artifact(ArtifactKind::Strategy, b"not a runtime manifest"))
        .unwrap();
    let wrong_experiment = Experiment::new_with_runtime_artifact(
        experiment.strategy().to_owned(),
        experiment.dataset().to_owned(),
        experiment.hypothesis().to_owned(),
        experiment.configuration().to_owned(),
        wrong_kind,
        experiment.seed(),
    )
    .unwrap();
    assert!(matches!(
        store.run_pinned(&wrong_experiment, &executor),
        Err(ResearchError::WrongKind {
            expected: ArtifactKind::Runtime,
            ..
        })
    ));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn runtime_manifest_streams_real_files_and_refuses_symlink_inputs() {
    let root =
        std::env::temp_dir().join(format!("apexes-runtime-manifest-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root).unwrap();
    let executable = root.join("executor.bin");
    let lockfile = root.join("Cargo.lock");
    std::fs::write(&executable, b"executor bytes that are hashed as a stream").unwrap();
    std::fs::write(&lockfile, b"[metadata]\nlock-bytes\n").unwrap();
    let features = vec!["parquet".into(), "serde".into()];
    let from_files = apexes_research::RuntimeManifest::from_files(
        &executable,
        &lockfile,
        "rustc 1.99.0",
        "x86_64-unknown-linux-gnu",
        &features,
    )
    .unwrap();
    let from_bytes = apexes_research::RuntimeManifest::from_bytes(
        &std::fs::read(&executable).unwrap(),
        &std::fs::read(&lockfile).unwrap(),
        "rustc 1.99.0",
        "x86_64-unknown-linux-gnu",
        &features,
    )
    .unwrap();
    assert_eq!(from_files, from_bytes);

    #[cfg(unix)]
    {
        let link = root.join("executor-link");
        std::os::unix::fs::symlink(&executable, &link).unwrap();
        assert!(
            apexes_research::RuntimeManifest::from_files(
                &link,
                &lockfile,
                "rustc 1.99.0",
                "x86_64-unknown-linux-gnu",
                &features,
            )
            .is_err()
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn copy_result_transfers_pinned_runtime_and_replays_after_source_removal() {
    let (source, source_root) = store();
    let (destination, destination_root) = store();
    let manifest = runtime_manifest(b"executor-build-a", b"Cargo.lock-v1");
    let experiment = pinned_experiment(&source, &manifest);
    let executor = PinnedExecutor {
        manifest,
        output: b"net_pnl=2.5".to_vec(),
        calls: std::sync::atomic::AtomicUsize::new(0),
    };
    let result = source.run_pinned(&experiment, &executor).unwrap();
    source.copy_result_to(&result, &destination).unwrap();
    std::fs::remove_dir_all(source_root).unwrap();
    destination.verify_pinned(&result, &executor).unwrap();
    std::fs::remove_dir_all(destination_root).unwrap();
}

// Generate a real compact result without relying on an implementation-only
// constructor or bypassing the public store/replay path.
#[test]
#[ignore = "large retained artifact; run explicitly on a host with storage capacity"]
fn compact_result_preserves_pinned_replay_and_portable_closure() {
    use apexes_research::ResearchClosure;
    use sha2::{Digest, Sha256};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Cleanup(std::path::PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let (source, source_root) = store();
    let source_cleanup = Cleanup(source_root);
    let (destination, destination_root) = store();
    let _destination_cleanup = Cleanup(destination_root);
    let manifest = runtime_manifest(b"executor-compact", b"Cargo.lock-compact");
    let experiment = pinned_experiment(&source, &manifest);
    // All bytes have three decimal digits. Legacy nested serialization
    // exceeds 64 MiB, but the compact envelope fits the same limit.
    let mut output = vec![255; 6 * 1024 * 1024];
    output[0] = 0;
    output[1] = 1;
    let executor = PinnedExecutor {
        manifest: manifest.clone(),
        output: output.clone(),
        calls: AtomicUsize::new(0),
    };
    let result = source.run_pinned(&experiment, &executor).unwrap();
    let artifact = source.get(&result).unwrap();
    assert_eq!(artifact.revision(), "2");
    assert_eq!(artifact.name(), "experiment-result");
    assert_eq!(artifact.id().unwrap(), result);
    assert!(
        std::fs::metadata(source_cleanup.0.join(format!("{result}.json")))
            .unwrap()
            .len()
            < 64 * 1024 * 1024
    );
    let receipt = source.inspect_result(&result).unwrap();
    assert_eq!(receipt.experiment(), &experiment);
    assert_eq!(receipt.output(), &output);
    let wrong = PinnedExecutor {
        manifest: runtime_manifest(b"other-build", b"Cargo.lock-compact"),
        output: output.clone(),
        calls: AtomicUsize::new(0),
    };
    assert!(matches!(
        source.verify_pinned(&result, &wrong),
        Err(ResearchError::RuntimeIdentityMismatch)
    ));
    assert_eq!(wrong.calls.load(Ordering::SeqCst), 0);
    assert!(matches!(
        source.verify(&result, |_| panic!("legacy replay forbidden")),
        Err(ResearchError::RuntimeIdentityRequired)
    ));
    let closure = ResearchClosure::export(&source, &result).unwrap();
    let wire = closure.encode(&result).unwrap();
    let decoded = ResearchClosure::decode(wire.as_slice(), &result).unwrap();
    let inspection = decoded.import(&destination, &result).unwrap();
    assert_eq!(inspection.output_bytes, output.len());
    assert_eq!(
        inspection.output_sha256,
        format!("{:x}", Sha256::digest(&output))
    );
    assert_eq!(inspection.result_id, result);
    assert_eq!(inspection.schema_version, 2);
    assert_eq!(destination.get(&result).unwrap(), artifact);
    // Transfer retains the exact identity even after removal of the source.
    drop(source);
    drop(source_cleanup);
    destination.verify_pinned(&result, &executor).unwrap();
    *output.last_mut().unwrap() = 0;
    let changed = PinnedExecutor {
        manifest,
        output,
        calls: AtomicUsize::new(0),
    };
    assert!(matches!(
        destination.verify_pinned(&result, &changed),
        Err(ResearchError::ReplayMismatch)
    ));
}

#[test]
fn unsupported_result_revision_never_invokes_executor() {
    let (store, root) = store();
    let experiment = inputs(&store);
    let valid = store
        .run(&experiment, |_| Ok(b"small result".to_vec()))
        .unwrap();
    let original = store.get(&valid).unwrap();
    assert_eq!(original.revision(), "1");
    for revision in ["2", "3", "unknown"] {
        let bad = Artifact::new(
            ArtifactKind::Result,
            "experiment-result",
            revision,
            BTreeMap::new(),
            original.content().to_vec(),
        )
        .unwrap();
        let id = store.put(&bad).unwrap();
        assert!(store.inspect_result(&id).is_err());
        assert!(
            store
                .verify(&id, |_| panic!("invalid receipt must not execute"))
                .is_err()
        );
        assert!(apexes_research::ResearchClosure::export(&store, &id).is_err());
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn streaming_publication_matches_legacy_canonical_bytes_and_id() {
    use sha2::{Digest, Sha256};
    let (store, root) = store();
    let payload: Vec<u8> = (0..=255).cycle().take(250_001).collect();
    let artifact = Artifact::new(
        ArtifactKind::Dataset,
        "source-测试",
        "1",
        BTreeMap::from([("description".into(), "escaped \"value\" \\".into())]),
        payload,
    )
    .unwrap();
    let expected = serde_json::to_vec(&artifact).unwrap();
    let id = format!("{:x}", Sha256::digest(&expected));
    assert_eq!(store.put(&artifact).unwrap(), id);
    let path = root.join(format!("{id}.json"));
    assert_eq!(std::fs::read(&path).unwrap(), expected);
    assert_eq!(store.get(&id).unwrap(), artifact);
    assert_eq!(store.put(&artifact).unwrap(), id);
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 1);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn historical_noncanonical_file_uses_canonical_identity_not_raw_file_digest() {
    use sha2::{Digest, Sha256};
    let (store, root) = store();
    let artifact = artifact(ArtifactKind::Dataset, b"historical artifact");
    let canonical = serde_json::to_vec(&artifact).unwrap();
    let id = format!("{:x}", Sha256::digest(&canonical));
    let pretty = serde_json::to_vec_pretty(&artifact).unwrap();
    let raw_id = format!("{:x}", Sha256::digest(&pretty));
    assert_ne!(id, raw_id);
    std::fs::write(root.join(format!("{id}.json")), &pretty).unwrap();
    assert_eq!(store.get(&id).unwrap(), artifact);
    assert_eq!(store.put(&artifact).unwrap(), id);
    // Existing legacy files are not rewritten on idempotent publication.
    assert_eq!(
        std::fs::read(root.join(format!("{id}.json"))).unwrap(),
        pretty
    );
    std::fs::write(root.join(format!("{raw_id}.json")), &pretty).unwrap();
    assert!(matches!(store.get(&raw_id), Err(ResearchError::Integrity)));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn streaming_concurrent_publishers_agree_on_exact_bytes() {
    use sha2::{Digest, Sha256};
    use std::sync::{Arc, Barrier};
    let (store, root) = store();
    let artifact = Arc::new(artifact(
        ArtifactKind::Dataset,
        &(0..=255).cycle().take(300_000).collect::<Vec<_>>(),
    ));
    let expected = serde_json::to_vec(artifact.as_ref()).unwrap();
    let id = format!("{:x}", Sha256::digest(&expected));
    let barrier = Arc::new(Barrier::new(6));
    std::thread::scope(|scope| {
        let tasks = (0..6)
            .map(|_| {
                let store = &store;
                let artifact = Arc::clone(&artifact);
                let barrier = Arc::clone(&barrier);
                scope.spawn(move || {
                    barrier.wait();
                    store.put(&artifact).unwrap()
                })
            })
            .collect::<Vec<_>>();
        for task in tasks {
            assert_eq!(task.join().unwrap(), id);
        }
    });
    assert_eq!(
        std::fs::read(root.join(format!("{id}.json"))).unwrap(),
        expected
    );
    assert_eq!(store.get(&id).unwrap(), *artifact);
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 1);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn oversized_publication_leaves_no_pending_or_destination_file() {
    let (store, root) = store();
    let artifact = Artifact::new(
        ArtifactKind::Dataset,
        "oversize",
        "1",
        BTreeMap::new(),
        vec![255; 16 * 1024 * 1024 + 1],
    )
    .unwrap();
    assert!(matches!(
        store.put(&artifact),
        Err(ResearchError::Invalid(_))
    ));
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn streaming_collision_refusal_never_replaces_existing_corrupt_file() {
    let (store, root) = store();
    let artifact = artifact(ArtifactKind::Dataset, &vec![255; 100_000]);
    let id = artifact.id().unwrap();
    let path = root.join(format!("{id}.json"));
    std::fs::write(&path, b"corrupted existing artifact").unwrap();
    assert!(store.put(&artifact).is_err());
    assert_eq!(std::fs::read(path).unwrap(), b"corrupted existing artifact");
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 1);
    std::fs::remove_dir_all(root).unwrap();
}

// The independent oracle is the historical serde representation and its
// SHA-256 identity, not the fast parser's own canonicality judgement.
mod canonical_read_qualification {
    use super::*;
    use sha2::{Digest, Sha256};

    struct Fixture {
        store: ResearchStore,
        root: std::path::PathBuf,
    }

    impl Fixture {
        fn new() -> Self {
            let (store, root) = store();
            Self { store, root }
        }

        fn write(&self, id: &str, bytes: &[u8]) {
            std::fs::write(self.root.join(format!("{id}.json")), bytes).unwrap();
        }

        fn assert_noncanonical(&self, original: &Artifact, wire: &[u8]) {
            let canonical = original.id().unwrap();
            let raw = digest(wire);
            assert_ne!(canonical, raw);
            self.write(&canonical, wire);
            assert_eq!(self.store.get(&canonical).unwrap(), *original);
            self.write(&raw, wire);
            assert!(matches!(
                self.store.get(&raw),
                Err(ResearchError::Integrity)
            ));
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    fn digest(bytes: &[u8]) -> String {
        format!("{:x}", Sha256::digest(bytes))
    }

    fn rich_artifact(kind: ArtifactKind, bytes: Vec<u8>) -> Artifact {
        Artifact::new(
            kind,
            r#"name-"content":[-\\-测试"#,
            r#"rev-"output":["#,
            BTreeMap::from([
                ("content".into(), r#"escaped "content":[255]}"#.into()),
                ("日本語".into(), r#"quote: " slash: \ /"#.into()),
                ("a".into(), "non-ASCII-🦀".into()),
            ]),
            bytes,
        )
        .unwrap()
    }

    #[test]
    fn canonical_store_identity_matches_independent_serde_for_all_kinds() {
        let fixture = Fixture::new();
        for kind in [
            ArtifactKind::Strategy,
            ArtifactKind::Dataset,
            ArtifactKind::Hypothesis,
            ArtifactKind::Configuration,
            ArtifactKind::Runtime,
            ArtifactKind::Result,
        ] {
            for bytes in [
                vec![0],
                vec![255],
                vec![0, 9, 10, 99, 100, 255],
                (0..=255).cycle().take(8193).collect(),
            ] {
                let item = rich_artifact(kind, bytes);
                let wire = serde_json::to_vec(&item).unwrap();
                let selected = digest(&wire);
                assert_eq!(item.id().unwrap(), selected);
                fixture.write(&selected, &wire);
                assert_eq!(fixture.store.get(&selected).unwrap(), item);
                assert_eq!(fixture.store.put(&item).unwrap(), selected);
            }
        }
    }

    #[test]
    fn historical_pretty_reordered_and_escaped_files_keep_canonical_identity() {
        let fixture = Fixture::new();
        let item = rich_artifact(ArtifactKind::Dataset, (0..=255).collect());
        fixture.assert_noncanonical(&item, &serde_json::to_vec_pretty(&item).unwrap());
        // serde_json::Value sorts keys rather than using the struct field order.
        let value = serde_json::to_value(&item).unwrap();
        fixture.assert_noncanonical(&item, &serde_json::to_vec(&value).unwrap());
        let canonical = serde_json::to_string(&item).unwrap();
        for alternate in [
            canonical.replace("测试", r"\u6d4b\u8bd5"),
            format!(" \n{canonical}\t\r\n"),
            canonical.replace(r#""content":["#, r#""content": ["#),
            canonical.replace("[0,1,2,3,", "[0, 1, 2, 3,"),
        ] {
            fixture.assert_noncanonical(&item, alternate.as_bytes());
        }
    }

    #[test]
    fn canonical_mutation_never_matches_previous_receipt() {
        let fixture = Fixture::new();
        let original = rich_artifact(ArtifactKind::Dataset, vec![9, 10, 99, 100, 255]);
        let selected = original.id().unwrap();
        let value = serde_json::to_value(&original).unwrap();
        for (field, replacement) in [
            ("name", serde_json::json!("different")),
            ("revision", serde_json::json!("different")),
            ("kind", serde_json::json!("strategy")),
            ("metadata", serde_json::json!({"a":"changed"})),
            ("content", serde_json::json!([9, 10, 99, 100, 254])),
            ("content", serde_json::json!([9, 10, 99, 100])),
        ] {
            let mut changed = value.clone();
            changed[field] = replacement;
            let changed: Artifact = serde_json::from_value(changed).unwrap();
            let wire = serde_json::to_vec(&changed).unwrap();
            fixture.write(&selected, &wire);
            assert!(matches!(
                fixture.store.get(&selected),
                Err(ResearchError::Integrity)
            ));
            let new_id = digest(&wire);
            fixture.write(&new_id, &wire);
            assert_eq!(fixture.store.get(&new_id).unwrap(), changed);
        }
    }

    #[test]
    fn invalid_artifact_cannot_be_selected_even_by_its_own_raw_hash() {
        let fixture = Fixture::new();
        let item = artifact(ArtifactKind::Dataset, &[0, 255]);
        let canonical = serde_json::to_string(&item).unwrap();
        let original_id = item.id().unwrap();
        let malformed = [
            canonical.replace("[0,255]", "[00,255]"),
            canonical.replace("[0,255]", "[0,256]"),
            canonical.replace("[0,255]", "[0,255,]"),
            canonical.replace("[0,255]", "[0,255.0]"),
            canonical.replace("[0,255]", "[0,255e0]"),
            canonical.replace("[0,255]", "[]"),
            canonical.replace("[0,255]", "[0,null]"),
            canonical.replace("[0,255]", "[0,[255]]"),
            canonical.replace(r#""schema_version":1"#, r#""schema_version":2"#),
            canonical.replace(r#""name":"fixture""#, r#""name":"""#),
            canonical.replace(r#""revision":"1""#, r#""revision":"""#),
            canonical.replace(r#""metadata":{}"#, r#""metadata":{"":"value"}"#),
            canonical.replace(r#""content":["#, r#""unknown":1,"content":["#),
            canonical.replace(r#""content":["#, r#""content":[1],"content":["#),
            canonical.replace(
                r#""name":"fixture""#,
                r#""name":"fixture","name":"fixture""#,
            ),
            [canonical.as_str(), "{}"].concat(),
            canonical[..canonical.len() - 1].into(),
        ];
        for wire in malformed {
            for selected in [original_id.clone(), digest(wire.as_bytes())] {
                fixture.write(&selected, wire.as_bytes());
                assert!(fixture.store.get(&selected).is_err(), "{wire}");
            }
        }
    }

    fn retained_legacy_result(
        fixture: &Fixture,
        experiment: &Experiment,
        output: &[u8],
    ) -> (String, Artifact) {
        let id = fixture
            .store
            .run(experiment, |_| Ok(output.to_vec()))
            .unwrap();
        let result = fixture.store.get(&id).unwrap();
        assert_eq!(result.revision(), "1");
        (id, result)
    }

    #[test]
    fn legacy_receipt_exact_output_and_inputs_are_still_required() {
        let fixture = Fixture::new();
        let experiment = inputs(&fixture.store);
        let output: Vec<u8> = (0..=255).cycle().take(100_001).collect();
        let (id, result) = retained_legacy_result(&fixture, &experiment, &output);
        let receipt = fixture.store.inspect_result(&id).unwrap();
        assert_eq!(receipt.experiment(), &experiment);
        assert_eq!(receipt.output(), output);
        // The fast result decoder must not bypass typed input closure checks.
        fixture.write(experiment.dataset(), b"{}");
        assert!(fixture.store.inspect_result(&id).is_err());
        assert_eq!(fixture.store.get(&id).unwrap(), result);
    }

    #[test]
    fn noncanonical_legacy_envelopes_keep_historical_semantics() {
        let fixture = Fixture::new();
        let experiment = inputs(&fixture.store);
        let output = vec![0, 9, 10, 99, 100, 255];
        let (_, original) = retained_legacy_result(&fixture, &experiment, &output);
        let value: serde_json::Value = serde_json::from_slice(original.content()).unwrap();
        let canonical = std::str::from_utf8(original.content()).unwrap();
        for bytes in [
            serde_json::to_vec_pretty(&value).unwrap(),
            serde_json::to_vec(&value).unwrap(),
            canonical
                .replace("[0,9,10,99,100,255]", "[0, 9, 10, 99, 100, 255]")
                .into_bytes(),
        ] {
            let variant = Artifact::new(
                ArtifactKind::Result,
                original.name(),
                "1",
                original.metadata().clone(),
                bytes,
            )
            .unwrap();
            let id = fixture.store.put(&variant).unwrap();
            let receipt = fixture.store.inspect_result(&id).unwrap();
            assert_eq!(receipt.experiment(), &experiment);
            assert_eq!(receipt.output(), output);
        }
    }

    #[test]
    fn invalid_legacy_receipts_are_refused_after_outer_identity_passes() {
        let fixture = Fixture::new();
        let experiment = inputs(&fixture.store);
        let (_, original) = retained_legacy_result(&fixture, &experiment, &[0, 255]);
        let canonical = std::str::from_utf8(original.content()).unwrap();
        for wire in [
            canonical.replace("[0,255]", "[]"),
            canonical.replace("[0,255]", "[0,256]"),
            canonical.replace("[0,255]", "[0,0255]"),
            canonical.replace("[0,255]", "[0,255,]"),
            canonical.replace(r#""output":["#, r#""output":[1],"output":["#),
            canonical.replace(r#""output":["#, r#""unknown":1,"output":["#),
            canonical.replace(r#""schema_version":1"#, r#""schema_version":99"#),
            canonical.replace(experiment.dataset(), &"x".repeat(64)),
            [canonical, "{}"].concat(),
        ] {
            let variant = Artifact::new(
                ArtifactKind::Result,
                original.name(),
                "1",
                original.metadata().clone(),
                wire.into_bytes(),
            )
            .unwrap();
            let id = fixture.store.put(&variant).unwrap();
            assert_eq!(fixture.store.get(&id).unwrap(), variant);
            assert!(fixture.store.inspect_result(&id).is_err());
        }
    }

    #[test]
    #[ignore = "large compact receipt capacity qualification"]
    fn compact_receipt_large_output_is_still_verified_and_readable() {
        let fixture = Fixture::new();
        let experiment = inputs(&fixture.store);
        // More than 64 MiB in the legacy double-encoded representation,
        // but within the original compact artifact ceiling.
        let output = vec![255; 6 * 1024 * 1024];
        let id = fixture
            .store
            .run(&experiment, |_| Ok(output.clone()))
            .unwrap();
        let item = fixture.store.get(&id).unwrap();
        assert_eq!(item.revision(), "2");
        let receipt = fixture.store.inspect_result(&id).unwrap();
        assert_eq!(receipt.experiment(), &experiment);
        assert_eq!(receipt.output(), output);
        assert!(fixture.store.inspect_result(&"a".repeat(64)).is_err());
    }
}
