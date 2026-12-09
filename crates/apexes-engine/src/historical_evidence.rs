//! Explicitly selected local historical evidence; no network or execution access.
use apexes_backtest::{
    historical_dataset::DatasetManifest,
    historical_rule_evidence::{HistoricalRuleEvidence, HistoricalRuleSelection},
    historical_rule_source::{
        MAX_ARCHIVE_DECLARATION_BYTES, MAX_EXCHANGE_INFO_BYTES, VerifiedHistoricalRuleArchive,
    },
};
use apexes_engine::launch_config::{EvidenceFileSelection, LaunchConfig, SessionMode};

pub(crate) struct PreparedEvidence {
    pub manifest: DatasetManifest,
    pub rules: Option<HistoricalRuleSelection>,
    pub archive: Option<VerifiedHistoricalRuleArchive>,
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
        if let Some(archive) = self.archive {
            registry.register::<_, ()>((), archive)?;
        }
        Ok(())
    }
}

fn read_selected(file: &EvidenceFileSelection, limit: usize) -> Result<Vec<u8>, String> {
    apexes_engine::evidence_input::read_bounded_regular(&file.path, limit)
        .map_err(|_| "cannot read bounded selected evidence file".into())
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
    let archive = selected
        .rule_archive
        .as_ref()
        .map(|archive| {
            let rules = rules.as_ref().ok_or("missing selected historical rules")?;
            VerifiedHistoricalRuleArchive::verify(
                rules,
                &rules.expected_sha256,
                &read_selected(&archive.declaration, MAX_ARCHIVE_DECLARATION_BYTES)?,
                &archive.declaration.expected_sha256,
                &read_selected(&archive.response, MAX_EXCHANGE_INFO_BYTES)?,
                &archive.response.expected_sha256,
            )
        })
        .transpose()?;
    Ok(Some(PreparedEvidence {
        manifest,
        rules,
        archive,
    }))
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
            instrument_scope: None,
            source_id: "synthetic".into(),
            published_at: at,
            effective_from: at,
            effective_until_exclusive: at + TimeDelta::days(1),
            execution: execution.clone(),
        };
        config.instruments[0].lot_size = dec!(0.0001);
        config.instruments[0].base_currency = Some("BTC".into());
        config.instruments[0].quote_currency = Some("USDT".into());
        config.instruments[0].tick_size = dec!(0.01);
        let evidence = evidence.bind_instrument_scope(&config.instruments).unwrap();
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
            rule_archive: None,
        };
        config.historical_evidence = Some(selection.clone());
        let prepared = prepare(&config).unwrap().unwrap();
        assert_eq!(prepared.manifest, manifest);
        assert_eq!(prepared.rules.unwrap().evidence, evidence);
        let mut altered_scope = config.clone();
        altered_scope.instruments[0].tick_size = dec!(0.02);
        assert!(prepare(&altered_scope).is_err());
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
        struct Probe(
            std::sync::Arc<std::sync::atomic::AtomicUsize>,
            Option<String>,
        );
        impl apexes_strategy::Strategy for Probe {
            fn on_market_event(
                &mut self,
                event: &MarketEvent,
                ctx: &apexes_strategy::StrategyContext,
            ) -> Vec<apexes_strategy::OrderIntent> {
                let archive = ctx
                    .market_for_event(event)
                    .and_then(|market| market.historical_rules())
                    .and_then(|rules| rules.archive.as_ref());
                assert_eq!(
                    archive.map(|archive| archive.response_sha256.as_str()),
                    self.1.as_deref(),
                );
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
            Probe(callbacks.clone(), None),
        )
        .await
        .unwrap();
        assert_eq!(callbacks.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(report.historical_dataset.unwrap().manifest, manifest);
        assert_eq!(report.historical_rule_selection.unwrap().evidence, evidence);
        assert!(report.historical_rule_archive.is_none());

        // A complete independently pinned original archive must actually
        // gate the runner, appear in its callback, and survive report readback.
        use apexes_backtest::historical_rule_source::ArchivedSpotRuleSource;
        use apexes_engine::launch_config::HistoricalRuleArchiveSelection;
        use sha2::{Digest, Sha256};
        let digest = |raw: &[u8]| format!("{:x}", Sha256::digest(raw));
        let response = serde_json::json!({"symbols":[{
            "symbol":"BTCUSDT","status":"TRADING","baseAsset":"BTC","quoteAsset":"USDT",
            "isSpotTradingAllowed":true,"orderTypes":["LIMIT"],
            "filters":[
                {"filterType":"LOT_SIZE","stepSize":"0.0001","minQty":"0.0001","maxQty":"100"},
                {"filterType":"PRICE_FILTER","tickSize":"0.01"},
                {"filterType":"MIN_NOTIONAL","minNotional":"5"}
            ]
        }]});
        let response_bytes = serde_json::to_vec(&response).unwrap();
        let response_pin = digest(&response_bytes);
        let declaration = ArchivedSpotRuleSource {
            schema_version: 1,
            kind: "binance_spot_archived_exchange_info".into(),
            network: "mainnet".into(),
            endpoint: "/api/v3/exchangeInfo".into(),
            source_id: evidence.source_id.clone(),
            captured_at: at,
            declared_published_at: evidence.published_at,
            declared_effective_from: evidence.effective_from,
            declared_effective_until_exclusive: evidence.effective_until_exclusive,
            historical_rule_sha256: selection.rules.as_ref().unwrap().expected_sha256.clone(),
            response_sha256: response_pin.clone(),
        };
        let declaration_bytes = serde_json::to_vec(&declaration).unwrap();
        let declaration_path = dir.path().join("archive-declaration.json");
        let response_path = dir.path().join("exchange-info.json");
        std::fs::write(&declaration_path, &declaration_bytes).unwrap();
        std::fs::write(&response_path, &response_bytes).unwrap();
        let mut archive_config = config.clone();
        archive_config
            .historical_evidence
            .as_mut()
            .unwrap()
            .rule_archive = Some(HistoricalRuleArchiveSelection {
            declaration: EvidenceFileSelection {
                path: declaration_path.clone(),
                expected_sha256: digest(&declaration_bytes),
            },
            response: EvidenceFileSelection {
                path: response_path.clone(),
                expected_sha256: response_pin.clone(),
            },
        });
        let prepared = prepare(&archive_config).unwrap().unwrap();
        let archive = prepared.archive.clone().unwrap();
        let selected_rules = prepared.rules.clone().unwrap();
        assert!(archive.matches_selection(&selected_rules));
        let archive_registry = apexes_core::registry::Registry::new();
        prepared.register(&archive_registry).unwrap();
        archive_registry
            .register::<_, ()>((), execution.clone())
            .unwrap();
        let archive_callbacks = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let archived_report = apexes_backtest::run_backtest(
            backtest(),
            &archive_registry,
            apexes_backtest::InMemoryMarketDataSource::new(vec![event.clone()]),
            Probe(archive_callbacks.clone(), Some(response_pin.clone())),
        )
        .await
        .unwrap();
        assert_eq!(
            archive_callbacks.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        assert_eq!(
            archived_report.historical_rule_archive.as_ref(),
            Some(archive.review())
        );
        assert!(!archive.review().independent_external_source_authenticated);
        assert!(!archive.review().effective_interval_continuity_verified);
        let report_pin =
            apexes_backtest::replay_identity::canonical_report_sha256(&archived_report).unwrap();
        archive
            .verify_selected_report(
                &archived_report,
                &report_pin,
                &manifest,
                &config.instruments,
                &(start..end),
                std::slice::from_ref(&event),
            )
            .unwrap();
        let raw = serde_json::to_vec(&archived_report).unwrap();
        let roundtrip: apexes_backtest::BacktestReport = serde_json::from_slice(&raw).unwrap();
        archive
            .verify_selected_report(
                &roundtrip,
                &report_pin,
                &manifest,
                &config.instruments,
                &(start..end),
                std::slice::from_ref(&event),
            )
            .unwrap();
        // Re-pinning an edited report does not replace the original archive
        // comparison. Removal, changed response identity and promoted source
        // claims are refused independently of the report digest.
        for mutation in 0..3 {
            let mut edited = roundtrip.clone();
            match mutation {
                0 => edited.historical_rule_archive = None,
                1 => {
                    edited
                        .historical_rule_archive
                        .as_mut()
                        .unwrap()
                        .response_sha256 = "f".repeat(64)
                }
                _ => {
                    edited
                        .historical_rule_archive
                        .as_mut()
                        .unwrap()
                        .independent_external_source_authenticated = true
                }
            }
            let pin = apexes_backtest::replay_identity::canonical_report_sha256(&edited).unwrap();
            assert!(
                archive
                    .verify_selected_report(
                        &edited,
                        &pin,
                        &manifest,
                        &config.instruments,
                        &(start..end),
                        std::slice::from_ref(&event)
                    )
                    .is_err()
            );
        }
        // A registered process-local proof must bind the exact rule selection,
        // not merely the same symbol and policy. Refuse before any callback.
        for altered in [
            None,
            Some({
                let mut changed = selected_rules.clone();
                changed.evidence.source_id = "another selected archive".into();
                changed.expected_sha256 = changed
                    .evidence
                    .selected_sha256(&config.instruments, &execution)
                    .unwrap();
                changed
            }),
        ] {
            let mismatched = apexes_core::registry::Registry::new();
            mismatched.register::<_, ()>((), manifest.clone()).unwrap();
            mismatched.register::<_, ()>((), execution.clone()).unwrap();
            mismatched.register::<_, ()>((), archive.clone()).unwrap();
            if let Some(altered) = altered {
                mismatched.register::<_, ()>((), altered).unwrap();
            }
            assert!(
                apexes_backtest::run_backtest(
                    backtest(),
                    &mismatched,
                    apexes_backtest::InMemoryMarketDataSource::new(vec![event.clone()]),
                    Probe(archive_callbacks.clone(), None),
                )
                .await
                .is_err()
            );
        }
        assert_eq!(
            archive_callbacks.load(std::sync::atomic::Ordering::SeqCst),
            1
        );

        // Archive selection is mandatory when present: no silent fallback,
        // even when the local rule commitment still matches.
        let mut invalid = archive_config.clone();
        invalid.historical_evidence.as_mut().unwrap().rules = None;
        assert!(prepare(&invalid).is_err());
        let mut invalid = archive_config.clone();
        invalid
            .historical_evidence
            .as_mut()
            .unwrap()
            .rule_archive
            .as_mut()
            .unwrap()
            .response
            .expected_sha256 = "0".repeat(64);
        assert!(prepare(&invalid).is_err());
        std::fs::write(&response_path, b"{}").unwrap();
        assert!(prepare(&archive_config).is_err());
        std::fs::write(&response_path, &response_bytes).unwrap();
        // A different exact response with a fresh pin still fails unless
        // the independently selected declaration committed to those bytes.
        let mut changed_response = response.clone();
        changed_response["symbols"][0]["filters"][0]["stepSize"] = serde_json::json!("0.001");
        let changed_raw = serde_json::to_vec(&changed_response).unwrap();
        std::fs::write(&response_path, &changed_raw).unwrap();
        let mut invalid = archive_config.clone();
        invalid
            .historical_evidence
            .as_mut()
            .unwrap()
            .rule_archive
            .as_mut()
            .unwrap()
            .response
            .expected_sha256 = digest(&changed_raw);
        assert!(prepare(&invalid).is_err());
        std::fs::write(&response_path, &response_bytes).unwrap();
        // Even a repinned internally consistent declaration+response cannot
        // replace the selected rule values.
        std::fs::write(&response_path, &changed_raw).unwrap();
        let mut changed_declaration = declaration.clone();
        changed_declaration.response_sha256 = digest(&changed_raw);
        let changed_decl_raw = serde_json::to_vec(&changed_declaration).unwrap();
        std::fs::write(&declaration_path, &changed_decl_raw).unwrap();
        let selected_archive = invalid
            .historical_evidence
            .as_mut()
            .unwrap()
            .rule_archive
            .as_mut()
            .unwrap();
        selected_archive.declaration.expected_sha256 = digest(&changed_decl_raw);
        assert!(prepare(&invalid).is_err());
        std::fs::write(&response_path, &response_bytes).unwrap();
        std::fs::write(&declaration_path, &declaration_bytes).unwrap();
        assert!(prepare(&archive_config).is_ok());

        let mut changed = event.clone();
        if let MarketEvent::Trade(t) = &mut changed {
            t.price = dec!(101);
        }
        assert!(
            apexes_backtest::run_backtest(
                backtest(),
                &registry,
                apexes_backtest::InMemoryMarketDataSource::new(vec![changed]),
                Probe(callbacks.clone(), None)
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
            Probe(manifest_callbacks.clone(), None),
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
                Probe(callbacks.clone(), None)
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
