//! Explicit, finite capture companion; does not change the WebSocket gateway.
#[cfg(unix)]
mod unix {
    use apexes_market_data::BinanceMarketDataProvider;
    use apexes_market_data_gateway::jetstream_capture::{CaptureConfig, capture};
    use apexes_message_bus::{
        durable::DurableScope,
        jetstream::JetStreamPublisher,
        outbox::{ProducerOutbox, ReconcileFailure, RetainedPublication},
    };
    use clap::Parser;
    use serde_json::{Value, json};
    use std::{num::NonZeroU64, path::PathBuf, time::Duration};

    #[derive(Parser)]
    #[command(about = "Finite Binance Spot capture to durable JetStream")]
    struct Cli {
        #[arg(long)]
        config: PathBuf,
        /// Explicitly initialize a fresh producer namespace; never recover missing state.
        #[arg(long, conflicts_with = "retry_pending")]
        create: bool,
        /// Authorize retry of exact bytes after an ambiguous previous attempt.
        #[arg(long)]
        retry_pending: bool,
        /// Inspect one independently selected broker stream sequence, then
        /// clear exact matching attempted bytes. Never capture or republish.
        #[arg(long, requires = "confirm_producer_sequence", conflicts_with_all = ["create", "retry_pending"])]
        reconcile_retained: Option<NonZeroU64>,
        /// Independently selected original pending producer high-water mark.
        /// This is not a broker stream sequence.
        #[arg(long, requires = "reconcile_retained")]
        confirm_producer_sequence: Option<NonZeroU64>,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    struct RetainedSelection {
        stream_sequence: NonZeroU64,
        producer_sequence: NonZeroU64,
    }

    impl Cli {
        fn retained_selection(&self) -> Option<RetainedSelection> {
            self.reconcile_retained
                .zip(self.confirm_producer_sequence)
                .map(|(stream_sequence, producer_sequence)| RetainedSelection {
                    stream_sequence,
                    producer_sequence,
                })
        }
    }

    fn verify_local_selection(
        outbox: &ProducerOutbox,
        selection: RetainedSelection,
    ) -> Result<(), String> {
        if outbox.high_water()? != selection.producer_sequence.get() {
            return Err("selected producer sequence differs from original outbox".into());
        }
        if outbox.pending()?.is_none() || !outbox.pending_attempted()? {
            return Err("reconciliation requires an existing attempted pending event".into());
        }
        Ok(())
    }

    async fn publisher(
        config: &CaptureConfig,
        scope: &DurableScope,
    ) -> Result<JetStreamPublisher, String> {
        let client =
            apexes_message_bus::connection::ConnectionConfig::from_env("APEXES_CAPTURE_NATS")?
                .connect()
                .await?;
        let context = async_nats::jetstream::new(client.clone());
        let stream =
            tokio::time::timeout(Duration::from_secs(10), context.get_stream(scope.stream()))
                .await
                .map_err(|_| "NATS stream lookup deadline elapsed")?
                .map_err(|_| "NATS stream lookup failed")?;
        let broker = &stream.cached_info().config;
        use async_nats::jetstream::stream::{DiscardPolicy, RetentionPolicy, StorageType};
        if broker.subjects != vec![scope.subject()]
            || broker.storage != StorageType::File
            || broker.retention != RetentionPolicy::Limits
            || broker.discard != DiscardPolicy::New
            || broker.no_ack
            || broker.max_messages <= 0
            || broker.max_bytes <= 0
            || broker.max_age.is_zero()
            || broker.max_message_size < apexes_message_bus::durable::MAX_EVENT_BYTES as i32
            || broker.duplicate_window.is_zero()
        {
            return Err("incompatible pre-provisioned capture stream".into());
        }
        JetStreamPublisher::new(
            client,
            Duration::from_secs(config.publish_timeout_seconds.into()),
        )
    }

    fn receipt(
        selection: RetainedSelection,
        observed: Option<&RetainedPublication>,
        outcome: &str,
        cleanup_confirmed: bool,
    ) -> Value {
        json!({
            "version": "apexes-jetstream-capture-retained-reconciliation-v1",
            "outcome": outcome,
            "selected_producer_sequence": selection.producer_sequence.get(),
            "selected_stream_sequence": selection.stream_sequence.get(),
            "retained_observation": observed.map(|e| json!({
                "producer_sequence": e.producer_sequence,
                "stream": e.stream,
                "stream_sequence": e.stream_sequence,
                "message_id": e.message_id,
            })),
            "pending_cleanup_confirmed": cleanup_confirmed,
            "capture_started": false,
            "publish_attempted": false,
            "consumer_ack_attempted": false,
            "historical_uniqueness_verified": false,
            "future_retention_verified": false,
            "application_effects_verified": false,
            "automatic_restart_authorized": false,
        })
    }

    async fn reconcile_only(
        config: &CaptureConfig,
        scope: DurableScope,
        selection: RetainedSelection,
    ) -> Result<u8, String> {
        // Reopen and lock the original outbox before any connection. Never
        // initialize missing state, even if the broker retains matching bytes.
        let mut outbox = ProducerOutbox::open(&config.outbox_dir, scope.clone())?;
        verify_local_selection(&outbox, selection)?;
        let publisher = publisher(config, &scope).await?;
        let (evidence, code) = match outbox
            .reconcile_pending_retained(&publisher, selection.stream_sequence.get())
            .await
        {
            Ok(observed) => (
                receipt(
                    selection,
                    Some(&observed),
                    "retained_cleanup_confirmed",
                    true,
                ),
                0,
            ),
            Err(ReconcileFailure::Refused(reason)) => {
                eprintln!("JetStream reconciliation refused: {reason}");
                (receipt(selection, None, "refused", false), 2)
            }
            Err(ReconcileFailure::Unverified(reason)) => {
                eprintln!("JetStream reconciliation unverified: {reason}");
                (receipt(selection, None, "unverified", false), 1)
            }
            Err(ReconcileFailure::CleanupUncertain { observed, reason }) => {
                eprintln!(
                    "JetStream reconciliation cleanup uncertain; reopen original outbox: {reason}"
                );
                (
                    receipt(selection, Some(&observed), "cleanup_uncertain", false),
                    3,
                )
            }
        };
        // The operator must explicitly invoke another process for capture or
        // retry. Even a successful reconciliation cannot subscribe or publish.
        println!("{evidence}");
        Ok(code)
    }

    pub async fn run() -> Result<u8, String> {
        let cli = Cli::parse();
        let config = CaptureConfig::load(&cli.config)?;
        let scope = config.scope()?;
        if let Some(selection) = cli.retained_selection() {
            return reconcile_only(&config, scope, selection).await;
        }
        let publisher = publisher(&config, &scope).await?;
        let mut outbox = if cli.create {
            ProducerOutbox::create(&config.outbox_dir, scope)?
        } else {
            ProducerOutbox::open(&config.outbox_dir, scope)?
        };
        let provider = BinanceMarketDataProvider::for_network(config.network);
        let count = capture(
            &config,
            &provider,
            &mut outbox,
            &publisher,
            cli.retry_pending,
        )
        .await?;
        println!(
            "captured {count} new events; producer sequence {}",
            outbox.high_water()?
        );
        Ok(0)
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn retained_selection_requires_both_positive_independent_coordinates() {
            let base = ["capture", "--config", "/tmp/config.json"];
            for args in [
                vec!["--reconcile-retained", "1"],
                vec!["--confirm-producer-sequence", "1"],
                vec![
                    "--reconcile-retained",
                    "0",
                    "--confirm-producer-sequence",
                    "1",
                ],
                vec![
                    "--reconcile-retained",
                    "1",
                    "--confirm-producer-sequence",
                    "0",
                ],
                vec![
                    "--reconcile-retained",
                    "18446744073709551616",
                    "--confirm-producer-sequence",
                    "1",
                ],
            ] {
                assert!(Cli::try_parse_from(base.into_iter().chain(args)).is_err());
            }
            let cli = Cli::try_parse_from(base.into_iter().chain([
                "--reconcile-retained",
                "9",
                "--confirm-producer-sequence",
                "2",
            ]))
            .unwrap();
            let selection = cli.retained_selection().unwrap();
            assert_eq!(selection.stream_sequence.get(), 9);
            assert_eq!(selection.producer_sequence.get(), 2);
        }

        #[test]
        fn retained_selection_conflicts_with_every_capture_mutation_mode() {
            for other in ["--create", "--retry-pending"] {
                assert!(
                    Cli::try_parse_from([
                        "capture",
                        "--config",
                        "/tmp/config.json",
                        "--reconcile-retained",
                        "9",
                        "--confirm-producer-sequence",
                        "2",
                        other,
                    ])
                    .is_err()
                );
            }
            for args in [vec![], vec!["--create"], vec!["--retry-pending"]] {
                let cli = Cli::try_parse_from(
                    ["capture", "--config", "/tmp/config.json"]
                        .into_iter()
                        .chain(args),
                )
                .unwrap();
                assert!(cli.retained_selection().is_none());
            }
        }

        #[test]
        fn receipt_distinguishes_observation_and_cleanup_without_authority() {
            let selection = RetainedSelection {
                stream_sequence: NonZeroU64::new(9).unwrap(),
                producer_sequence: NonZeroU64::new(2).unwrap(),
            };
            let observed = RetainedPublication {
                producer_sequence: 2,
                stream: "stream".into(),
                stream_sequence: 9,
                message_id: "producer:2".into(),
            };
            for (outcome, evidence, cleanup) in [
                ("retained_cleanup_confirmed", Some(&observed), true),
                ("cleanup_uncertain", Some(&observed), false),
                ("unverified", None, false),
                ("refused", None, false),
            ] {
                let value = receipt(selection, evidence, outcome, cleanup);
                assert_eq!(value["outcome"], outcome);
                assert_eq!(value["pending_cleanup_confirmed"], cleanup);
                assert_eq!(value["retained_observation"].is_null(), evidence.is_none());
                for flag in [
                    "capture_started",
                    "publish_attempted",
                    "consumer_ack_attempted",
                    "historical_uniqueness_verified",
                    "future_retention_verified",
                    "application_effects_verified",
                    "automatic_restart_authorized",
                ] {
                    assert_eq!(value[flag], false, "{flag}");
                }
            }
        }
    }
}

#[cfg(unix)]
#[tokio::main]
async fn main() -> std::process::ExitCode {
    match unix::run().await {
        Ok(code) => std::process::ExitCode::from(code),
        Err(error) => {
            eprintln!("JetStream capture stopped: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("JetStream capture requires Unix-local durable storage");
    std::process::ExitCode::FAILURE
}
