//! Finite broker-to-local-inbox capture. Never executes trading effects.
#[cfg(unix)]
mod unix {
    use apexes_engine::jetstream_inbox::{InboxSelection, capture, connect};
    use apexes_message_bus::{inbox::ConsumerInbox, jetstream_consumer::JetStreamConsumer};
    use clap::Parser;
    use std::{path::PathBuf, time::Duration};

    #[derive(Parser)]
    #[command(about = "Finite durable JetStream consumer inbox capture")]
    struct Cli {
        #[arg(long)]
        config: PathBuf,
        /// Initialize a new empty inbox; omitted means open existing only.
        #[arg(long)]
        create: bool,
        /// Maximum broker deliveries (including redeliveries).
        #[arg(long, value_parser = clap::value_parser!(u16).range(1..=1024))]
        max_deliveries: u16,
        #[arg(long, value_parser = clap::value_parser!(u16).range(2..=30))]
        timeout_seconds: u16,
    }

    pub async fn run() -> Result<(), String> {
        let cli = Cli::parse();
        let config = InboxSelection::load(&cli.config)?;
        let mut consumer = JetStreamConsumer::bind_guarded(
            connect().await?,
            config.scope()?,
            config.durable.clone(),
            Duration::from_secs(cli.timeout_seconds.into()),
        )
        .await?;
        let mut inbox = if cli.create {
            ConsumerInbox::create(&config.inbox_dir, config.scope()?, config.durable.clone())?
        } else {
            config.open()?
        };
        let delivered = capture(&mut inbox, &mut consumer, cli.max_deliveries).await?;
        println!(
            "acknowledged {delivered} deliveries; durable producer prefix {}",
            inbox.high_water()?
        );
        Ok(())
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
