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

impl PreparedEvidence {
    pub(crate) fn register(
        self,
        registry: &apexes_core::registry::Registry,
    ) -> Result<(), apexes_core::registry::RegistryError> {
        registry.register::<_, ()>((), self.manifest)?;
        if let Some(rules) = self.rules {
            registry.register::<_, ()>((), rules)?;
        }
        Ok(())
    }
}

fn read_selected(file: &EvidenceFileSelection, limit: usize) -> Result<Vec<u8>, String> {
    use rustix::fs::{Mode, OFlags};
    // Validate the opened descriptor, not a prior pathname observation.
    // NONBLOCK prevents an unexpected FIFO from hanging engine startup.
    let fd = rustix::fs::open(
        &file.path,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|_| "cannot open selected evidence file")?;
    read_opened_evidence(std::fs::File::from(fd), limit)
}

fn read_opened_evidence(input: std::fs::File, limit: usize) -> Result<Vec<u8>, String> {
    let metadata = input
        .metadata()
        .map_err(|_| "cannot inspect opened evidence file")?;
    if !metadata.is_file() || metadata.len() > limit as u64 {
        return Err("selected evidence must be a bounded regular file".into());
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::sample_launch_config;
    use apexes_backtest::{
        SimulatedExecution,
        historical_dataset::{DatasetDefinition, DatasetStream, StreamKind, seal_dataset},
    };
    use apexes_core::{MarketEvent, SymbolRules, TradeEvent, Venue};
    use apexes_engine::launch_config::HistoricalEvidenceSelection;
    use chrono::{NaiveDate, TimeDelta, TimeZone, Utc};
    use rust_decimal_macros::dec;
    use std::collections::BTreeMap;

    #[tokio::test]
    async fn prepares_independent_manifest_and_rules_without_network_and_refuses_alteration() {
        let dir = tempfile::tempdir().unwrap();
        let start = NaiveDate::from_ymd_opt(2026, 1, 1).unwrap();
        let end = start.succ_opt().unwrap();
        let mut config = sample_launch_config(SessionMode::Backtest {
            date_range: start..end,
            clickhouse_url: "unused".into(),
        });
        config.instruments.truncate(1);
        let at = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        let event = MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            price: dec!(100),
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp: at,
        });
        let manifest = seal_dataset(
            DatasetDefinition {
                dataset_id: "engine-fixture".into(),
                version: "v1".into(),
                source_id: "synthetic".into(),
                start_day: start,
                end_day_exclusive: end,
                streams: vec![DatasetStream {
                    venue: Venue::Binance,
                    symbol: "BTCUSDT".into(),
                    kind: StreamKind::Trade,
                }],
            },
            std::slice::from_ref(&event),
        )
        .unwrap();
        let execution = SimulatedExecution::BoundedSpotIoc {
            rules: BTreeMap::from([(
                "BTCUSDT".into(),
                SymbolRules {
                    quantity_step: dec!(0.0001),
                    min_quantity: dec!(0.0001),
                    max_quantity: dec!(100),
                    price_tick: dec!(0.01),
                    min_notional: dec!(5),
                },
            )]),
            max_reference_age_ms: 1000,
        };
        let evidence = HistoricalRuleEvidence {
            source_id: "synthetic".into(),
            published_at: at,
            effective_from: at,
            effective_until_exclusive: at + TimeDelta::days(1),
            execution: execution.clone(),
        };
        config.simulated_execution = Some(execution.clone());
        let manifest_bytes = manifest.encode_selected_manifest().unwrap();
        let rule_bytes = evidence
            .encode_durable(&config.instruments, &execution)
            .unwrap();
        let manifest_path = dir.path().join("manifest.json");
        let rule_path = dir.path().join("rules.json");
        std::fs::write(&manifest_path, &manifest_bytes).unwrap();
        std::fs::write(&rule_path, &rule_bytes).unwrap();
        let selection = HistoricalEvidenceSelection {
            manifest: EvidenceFileSelection {
                path: manifest_path.clone(),
                expected_sha256: manifest.selected_manifest_sha256().unwrap(),
            },
            rules: Some(EvidenceFileSelection {
                path: rule_path.clone(),
                expected_sha256: evidence
                    .selected_sha256(&config.instruments, &execution)
                    .unwrap(),
            }),
        };
        config.historical_evidence = Some(selection.clone());
        let prepared = prepare(&config).unwrap().unwrap();
        assert_eq!(prepared.manifest, manifest);
        assert_eq!(prepared.rules.unwrap().evidence, evidence);
        assert!(
            prepared
                .manifest
                .verify(std::slice::from_ref(&event))
                .is_ok()
        );
        // Use the same registry insertion path as engine launch and the actual
        // offline runner. The selected evidence must survive in the report.
        let registry = apexes_core::registry::Registry::new();
        prepare(&config)
            .unwrap()
            .unwrap()
            .register(&registry)
            .unwrap();
        registry.register::<_, ()>((), execution.clone()).unwrap();
        struct Probe(std::sync::Arc<std::sync::atomic::AtomicUsize>);
        impl apexes_strategy::Strategy for Probe {
            fn on_market_event(
                &mut self,
                _: &MarketEvent,
                _: &apexes_strategy::StrategyContext,
            ) -> Vec<apexes_strategy::OrderIntent> {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Vec::new()
            }
        }
        let backtest = || apexes_backtest::BacktestConfig {
            instruments: config.instruments.clone(),
            date_range: start..end,
            initial_balances: config.initial_balances.clone(),
            cost_model: config.cost_model(),
            speed: apexes_backtest::ReplaySpeed::AsFastAsPossible,
            queue_position_factor: dec!(0),
            risk_free_return: dec!(0),
            margin_tiers: config.margin_tiers.clone(),
            market_condition_config: None,
            control: None,
        };
        let callbacks = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let report = apexes_backtest::run_backtest(
            backtest(),
            &registry,
            apexes_backtest::InMemoryMarketDataSource::new(vec![event.clone()]),
            Probe(callbacks.clone()),
        )
        .await
        .unwrap();
        assert_eq!(callbacks.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(report.historical_dataset.unwrap().manifest, manifest);
        assert_eq!(report.historical_rule_selection.unwrap().evidence, evidence);
        let mut changed = event.clone();
        if let MarketEvent::Trade(t) = &mut changed {
            t.price = dec!(101);
        }
        assert!(
            apexes_backtest::run_backtest(
                backtest(),
                &registry,
                apexes_backtest::InMemoryMarketDataSource::new(vec![changed]),
                Probe(callbacks.clone())
            )
            .await
            .is_err()
        );
        assert_eq!(callbacks.load(std::sync::atomic::Ordering::SeqCst), 1);
        let mut manifest_only = config.clone();
        manifest_only.historical_evidence.as_mut().unwrap().rules = None;
        let manifest_registry = apexes_core::registry::Registry::new();
        prepare(&manifest_only)
            .unwrap()
            .unwrap()
            .register(&manifest_registry)
            .unwrap();
        manifest_registry
            .register::<_, ()>((), execution.clone())
            .unwrap();
        let manifest_callbacks = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let report = apexes_backtest::run_backtest(
            backtest(),
            &manifest_registry,
            apexes_backtest::InMemoryMarketDataSource::new(vec![event.clone()]),
            Probe(manifest_callbacks.clone()),
        )
        .await
        .unwrap();
        assert_eq!(
            manifest_callbacks.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        assert_eq!(report.historical_dataset.unwrap().manifest, manifest);
        assert!(report.historical_rule_selection.is_none());
        // A new commitment for a structurally valid rule file does not
        // establish coverage of the selected observation timeline.
        let mut later_rules = evidence.clone();
        later_rules.effective_from = at + TimeDelta::seconds(1);
        std::fs::write(
            &rule_path,
            later_rules
                .encode_durable(&config.instruments, &execution)
                .unwrap(),
        )
        .unwrap();
        let mut later_config = config.clone();
        later_config
            .historical_evidence
            .as_mut()
            .unwrap()
            .rules
            .as_mut()
            .unwrap()
            .expected_sha256 = later_rules
            .selected_sha256(&config.instruments, &execution)
            .unwrap();
        let later_registry = apexes_core::registry::Registry::new();
        prepare(&later_config)
            .unwrap()
            .unwrap()
            .register(&later_registry)
            .unwrap();
        later_registry
            .register::<_, ()>((), execution.clone())
            .unwrap();
        assert!(
            apexes_backtest::run_backtest(
                backtest(),
                &later_registry,
                apexes_backtest::InMemoryMarketDataSource::new(vec![event]),
                Probe(callbacks.clone())
            )
            .await
            .is_err()
        );
        assert_eq!(callbacks.load(std::sync::atomic::Ordering::SeqCst), 1);
        std::fs::write(&rule_path, b"{}").unwrap();
        assert!(prepare(&config).is_err());
        std::fs::write(&rule_path, &rule_bytes).unwrap();
        config
            .historical_evidence
            .as_mut()
            .unwrap()
            .manifest
            .expected_sha256 = "0".repeat(64);
        assert!(prepare(&config).is_err());
        config.historical_evidence = Some(selection);
        config.historical_evidence.as_mut().unwrap().manifest.path = dir.path().to_owned();
        assert!(prepare(&config).is_err());
        config.historical_evidence = None;
        assert!(prepare(&config).unwrap().is_none());
    }
    #[test]
    fn opened_evidence_is_bound_to_descriptor_not_replaced_path() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("evidence.json");
        let old_path = dir.path().join("old.json");
        std::fs::write(&path, b"old").unwrap();
        let input = std::fs::File::open(&path).unwrap();
        std::fs::rename(&path, &old_path).unwrap();
        std::fs::write(&path, b"new").unwrap();
        assert_eq!(read_opened_evidence(input, 3).unwrap(), b"old");
        let input = std::fs::File::open(&old_path).unwrap();
        std::fs::write(&old_path, b"oversized").unwrap();
        assert!(read_opened_evidence(input, 3).is_err());
    }

    #[test]
    fn selected_evidence_rejects_fifo_without_a_writer_and_unix_socket() {
        let dir = tempfile::tempdir().unwrap();
        let fifo = dir.path().join("fifo");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&fifo)
                .status()
                .unwrap()
                .success()
        );
        let mut selected = EvidenceFileSelection {
            path: fifo,
            expected_sha256: "a".repeat(64),
        };
        assert!(read_selected(&selected, 4).is_err());
        selected.path = dir.path().join("socket");
        let _listener = std::os::unix::net::UnixListener::bind(&selected.path).unwrap();
        assert!(read_selected(&selected, 4).is_err());
    }

    #[test]
    fn selected_file_read_enforces_exact_byte_limit_and_regular_file_type() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("evidence.json");
        let mut selected = EvidenceFileSelection {
            path: path.clone(),
            expected_sha256: "a".repeat(64),
        };
        std::fs::write(&path, b"1234").unwrap();
        assert_eq!(read_selected(&selected, 4).unwrap(), b"1234");
        assert!(read_selected(&selected, 3).is_err());
        selected.path = dir.path().to_owned();
        assert!(read_selected(&selected, 4).is_err());
        selected.path = dir.path().join("absent");
        assert!(read_selected(&selected, 4).is_err());
        #[cfg(unix)]
        {
            selected.path = dir.path().join("link");
            std::os::unix::fs::symlink(&path, &selected.path).unwrap();
            assert!(read_selected(&selected, 4).is_err());
        }
    }
}
