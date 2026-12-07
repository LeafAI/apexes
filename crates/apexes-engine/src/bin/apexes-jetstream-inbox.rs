//! Finite broker-to-local-inbox capture. Never executes trading effects.
#[cfg(unix)]
mod unix {
    use apexes_engine::jetstream_inbox::{InboxSelection, capture, connect};
    use clap::Parser;
    use std::{path::PathBuf, time::Duration};

    #[derive(Parser)]
    #[command(about = "Finite durable JetStream consumer inbox capture")]
    struct Cli {
        #[arg(long)]
        config: PathBuf,
        /// Initialize a new empty inbox; omitted means open existing only.
        #[arg(long, conflicts_with_all = ["inspect_policy", "inspect_prefix", "inspect_ack_floor", "inspect_retained_prefix"])]
        create: bool,
        /// Read-only policy observation. Does not open or create an inbox,
        /// pull a delivery, ACK, or alter the selected broker configuration.
        #[arg(long, conflicts_with_all = ["max_deliveries", "inspect_prefix", "inspect_ack_floor", "inspect_retained_prefix"])]
        inspect_policy: bool,
        /// Inspect an existing committed local prefix; never connects to NATS.
        #[arg(long, conflicts_with_all = ["max_deliveries", "timeout_seconds"])]
        inspect_prefix: bool,
        #[arg(long, requires = "inspect_prefix", required_if_eq("inspect_prefix", "true"), value_parser = clap::value_parser!(u16).range(1..=1024))]
        checkpoint_count: Option<u16>,
        /// Read-only broker ACK-floor correlation with an independently
        /// pinned local inbox. Requires scoped retained message read access.
        #[arg(long, conflicts_with_all = ["max_deliveries", "inspect_prefix", "checkpoint_count"])]
        inspect_ack_floor: bool,
        /// Read-only comparison of independently selected local prefix
        /// against retained broker messages, without pulling or ACKing.
        #[arg(long, conflicts_with_all = ["max_deliveries", "inspect_prefix", "inspect_ack_floor", "checkpoint_count"])]
        inspect_retained_prefix: bool,
        /// Maximum broker deliveries (including redeliveries).
        #[arg(long, required_unless_present_any = ["inspect_policy", "inspect_prefix", "inspect_ack_floor", "inspect_retained_prefix"], value_parser = clap::value_parser!(u16).range(1..=1024))]
        max_deliveries: Option<u16>,
        #[arg(long, required_unless_present = "inspect_prefix", value_parser = clap::value_parser!(u16).range(2..=30))]
        timeout_seconds: Option<u16>,
    }

    pub async fn run() -> Result<(), String> {
        let cli = Cli::parse();
        let config = InboxSelection::load(&cli.config)?;
        if cli.inspect_prefix {
            let count = cli
                .checkpoint_count
                .ok_or("explicit checkpoint count required")?;
            let observation = config.inspect_prefix(count)?;
            println!(
                "{}",
                serde_json::json!({
                    "version": "apexes-inbox-prefix-observation-v1",
                    "stream": config.stream, "producer": config.producer,
                    "symbol": config.symbol, "durable": config.durable,
                    "network": config.network.to_string(),
                    "policy_sha256": config.policy_sha256,
                    "checkpoint": observation.checkpoint,
                    "committed_high_water": observation.committed_high_water,
                    "staging_present": observation.staging_present,
                    "prior_checkpoint_matched": config.prefix_checkpoint.is_some(),
                    "local_observation_only": true,
                    "broker_provenance_verified": false,
                    "broker_ack_state_verified": false,
                    "staging_removed": false,
                    "journal_mutated": false,
                    "pull_attempted": false, "ack_attempted": false,
                })
            );
            return Ok(());
        }
        let timeout = Duration::from_secs(
            cli.timeout_seconds
                .ok_or("explicit broker timeout required")?
                .into(),
        );
        if cli.inspect_retained_prefix {
            let audit = config.open_ack_floor_audit()?;
            let consumer = config.bind_consumer(connect().await?, timeout).await?;
            let observation = audit.observe_retained_prefix(consumer).await?;
            println!(
                "{}",
                serde_json::json!({
                    "version": "apexes-inbox-retained-prefix-observation-v1",
                    "network": config.network.to_string(), "symbol": config.symbol,
                    "stream": config.stream, "producer": config.producer, "durable": config.durable,
                    "observation": observation,
                    "point_in_time_only": true,
                    "broker_provenance_verified": false,
                    "complete_ack_history_verified": false,
                    "complete_stream_history_verified": false,
                    "distributed_ownership_verified": false,
                    "durable_ack_survival_verified": false,
                    "resume_authorized": false, "cleanup_authorized": false,
                    "journal_mutated": false, "staging_removed": false,
                    "pull_attempted": false, "ack_attempted": false,
                })
            );
            return Ok(());
        }
        if cli.inspect_ack_floor {
            let audit = config.open_ack_floor_audit()?;
            let consumer = config.bind_consumer(connect().await?, timeout).await?;
            let observation = audit.observe(consumer).await?;
            println!(
                "{}",
                serde_json::json!({
                    "version": "apexes-inbox-ack-floor-observation-v1",
                    "network": config.network.to_string(), "symbol": config.symbol,
                    "stream": config.stream, "producer": config.producer, "durable": config.durable,
                    "observation": observation,
                    "point_in_time_only": true,
                    "broker_provenance_verified": false,
                    "complete_ack_history_verified": false,
                    "distributed_ownership_verified": false,
                    "durable_ack_survival_verified": false,
                    "resume_authorized": false, "cleanup_authorized": false,
                    "journal_mutated": false, "staging_removed": false,
                    "pull_attempted": false, "ack_attempted": false,
                })
            );
            return Ok(());
        }
        if cli.inspect_policy {
            let consumer = config.bind_consumer(connect().await?, timeout).await?;
            let policy_sha256 = consumer.observe_policy_sha256().await?;
            println!(
                "{}",
                serde_json::json!({
                    "version": "apexes-jetstream-consumer-policy-observation-v1",
                    "policy_sha256": policy_sha256,
                    "stream": config.stream,
                    "producer": config.producer,
                    "symbol": config.symbol,
                    "durable": config.durable,
                    "network": config.network.to_string(),
                    "independent_selection_matched": config.policy_sha256.is_some(),
                    "point_in_time_only": true,
                    "broker_provenance_verified": false,
                    "distributed_ownership_verified": false,
                    "journal_opened": false,
                    "pull_attempted": false,
                    "ack_attempted": false,
                })
            );
            return Ok(());
        }
        let max_deliveries = cli
            .max_deliveries
            .ok_or("explicit delivery bound required")?;
        // Lock existing local state before connecting. A newly created
        // journal must not appear if the independently selected pin refuses.
        let mut existing = if cli.create {
            config.validate_creation()?;
            None
        } else {
            Some(config.open()?)
        };
        let mut consumer = config.bind_consumer(connect().await?, timeout).await?;
        let mut inbox = match existing.take() {
            Some(inbox) => inbox,
            None => config.create()?,
        };
        let delivered = capture(&mut inbox, &mut consumer, max_deliveries).await?;
        println!(
            "acknowledged {delivered} deliveries; durable producer prefix {}",
            inbox.high_water()?
        );
        Ok(())
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        fn parse(extra: &[&str]) -> Result<Cli, clap::Error> {
            Cli::try_parse_from(
                [
                    "inbox",
                    "--config",
                    "selection.json",
                    "--timeout-seconds",
                    "3",
                ]
                .into_iter()
                .chain(extra.iter().copied()),
            )
        }

        #[test]
        fn policy_observation_requires_no_capture_or_creation_flags() {
            let cli = parse(&["--inspect-policy"]).unwrap();
            assert!(cli.inspect_policy);
            assert!(!cli.create);
            assert!(cli.max_deliveries.is_none());
            for args in [
                vec!["--inspect-policy", "--create"],
                vec!["--inspect-policy", "--max-deliveries", "1"],
                vec!["--inspect-policy", "--inspect-policy"],
            ] {
                assert!(parse(&args).is_err());
            }
        }

        #[test]
        fn local_checkpoint_observation_has_no_broker_or_capture_options() {
            let parse_local = |extra: &[&str]| {
                Cli::try_parse_from(
                    ["inbox", "--config", "selection.json"]
                        .into_iter()
                        .chain(extra.iter().copied()),
                )
            };
            let cli = parse_local(&["--inspect-prefix", "--checkpoint-count", "1"]).unwrap();
            assert!(cli.inspect_prefix);
            assert_eq!(cli.checkpoint_count, Some(1));
            assert!(cli.timeout_seconds.is_none());
            for extra in [
                vec!["--inspect-prefix"],
                vec!["--checkpoint-count", "1"],
                vec!["--inspect-prefix", "--checkpoint-count", "0"],
                vec!["--inspect-prefix", "--checkpoint-count", "1025"],
                vec![
                    "--inspect-prefix",
                    "--checkpoint-count",
                    "1",
                    "--timeout-seconds",
                    "3",
                ],
                vec!["--inspect-prefix", "--checkpoint-count", "1", "--create"],
                vec![
                    "--inspect-prefix",
                    "--checkpoint-count",
                    "1",
                    "--max-deliveries",
                    "1",
                ],
                vec![
                    "--inspect-prefix",
                    "--checkpoint-count",
                    "1",
                    "--inspect-policy",
                ],
            ] {
                assert!(parse_local(&extra).is_err(), "{extra:?}");
            }
        }

        #[test]
        fn ack_floor_observation_requires_broker_timeout_and_no_mutation_flags() {
            let cli = parse(&["--inspect-ack-floor"]).unwrap();
            assert!(cli.inspect_ack_floor);
            assert!(!cli.create);
            assert!(cli.max_deliveries.is_none());
            for args in [
                vec!["--inspect-ack-floor", "--create"],
                vec!["--inspect-ack-floor", "--max-deliveries", "1"],
                vec!["--inspect-ack-floor", "--inspect-policy"],
                vec![
                    "--inspect-ack-floor",
                    "--inspect-prefix",
                    "--checkpoint-count",
                    "1",
                ],
                vec!["--inspect-ack-floor", "--checkpoint-count", "1"],
                vec!["--inspect-ack-floor", "--inspect-ack-floor"],
            ] {
                assert!(parse(&args).is_err(), "{args:?}");
            }
            assert!(
                Cli::try_parse_from(["inbox", "--config", "selection.json", "--inspect-ack-floor"])
                    .is_err()
            );
        }

        #[test]
        fn retained_prefix_observation_cannot_be_combined_with_any_other_action() {
            let cli = parse(&["--inspect-retained-prefix"]).unwrap();
            assert!(cli.inspect_retained_prefix);
            assert!(!cli.create);
            assert!(cli.max_deliveries.is_none());
            for args in [
                vec!["--inspect-retained-prefix", "--create"],
                vec!["--inspect-retained-prefix", "--max-deliveries", "1"],
                vec!["--inspect-retained-prefix", "--inspect-policy"],
                vec![
                    "--inspect-retained-prefix",
                    "--inspect-prefix",
                    "--checkpoint-count",
                    "1",
                ],
                vec!["--inspect-retained-prefix", "--inspect-ack-floor"],
                vec!["--inspect-retained-prefix", "--checkpoint-count", "1"],
                vec!["--inspect-retained-prefix", "--inspect-retained-prefix"],
            ] {
                assert!(parse(&args).is_err(), "{args:?}");
            }
            assert!(
                Cli::try_parse_from([
                    "inbox",
                    "--config",
                    "selection.json",
                    "--inspect-retained-prefix"
                ])
                .is_err()
            );
        }

        #[test]
        fn capture_still_requires_explicit_bounded_delivery_count() {
            assert!(parse(&[]).is_err());
            assert!(parse(&["--create"]).is_err());
            let cli = parse(&["--create", "--max-deliveries", "1"]).unwrap();
            assert!(cli.create);
            assert!(!cli.inspect_policy);
            assert_eq!(cli.max_deliveries, Some(1));
            assert_eq!(
                parse(&["--max-deliveries", "1024"]).unwrap().max_deliveries,
                Some(1024)
            );
            for count in ["0", "1025", "-1"] {
                assert!(parse(&["--max-deliveries", count]).is_err());
            }
        }
    }
}

#[cfg(unix)]
#[tokio::main]
async fn main() -> std::process::ExitCode {
    match unix::run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("JetStream inbox capture stopped: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("JetStream inbox capture requires Unix-local durable storage");
    std::process::ExitCode::FAILURE
}
