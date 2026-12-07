//! Finite broker-to-local-inbox capture. Never executes trading effects.
#[cfg(unix)]
mod unix {
    use apexes_engine::jetstream_inbox::{InboxSelection, capture, connect};
    use apexes_message_bus::inbox::ConsumerInbox;
    use clap::Parser;
    use std::{path::PathBuf, time::Duration};

    #[derive(Parser)]
    #[command(about = "Finite durable JetStream consumer inbox capture")]
    struct Cli {
        #[arg(long)]
        config: PathBuf,
        /// Initialize a new empty inbox; omitted means open existing only.
        #[arg(long, conflicts_with = "inspect_policy")]
        create: bool,
        /// Read-only policy observation. Does not open or create an inbox,
        /// pull a delivery, ACK, or alter the selected broker configuration.
        #[arg(long, conflicts_with = "max_deliveries")]
        inspect_policy: bool,
        /// Maximum broker deliveries (including redeliveries).
        #[arg(long, required_unless_present = "inspect_policy", value_parser = clap::value_parser!(u16).range(1..=1024))]
        max_deliveries: Option<u16>,
        #[arg(long, value_parser = clap::value_parser!(u16).range(2..=30))]
        timeout_seconds: u16,
    }

    pub async fn run() -> Result<(), String> {
        let cli = Cli::parse();
        let config = InboxSelection::load(&cli.config)?;
        let timeout = Duration::from_secs(cli.timeout_seconds.into());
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
            None
        } else {
            Some(config.open()?)
        };
        let mut consumer = config.bind_consumer(connect().await?, timeout).await?;
        let mut inbox = match existing.take() {
            Some(inbox) => inbox,
            None => {
                ConsumerInbox::create(&config.inbox_dir, config.scope()?, config.durable.clone())?
            }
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
