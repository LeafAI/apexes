//! Explicit, finite capture companion; does not change the WebSocket gateway.
#[cfg(unix)]
mod unix {
    use apexes_market_data::BinanceMarketDataProvider;
    use apexes_market_data_gateway::jetstream_capture::{CaptureConfig, capture};
    use apexes_message_bus::{jetstream::JetStreamPublisher, outbox::ProducerOutbox};
    use clap::Parser;
    use std::{path::PathBuf, time::Duration};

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
    }

    pub async fn run() -> Result<(), String> {
        let cli = Cli::parse();
        let config = CaptureConfig::load(&cli.config)?;
        let client = apexes_message_bus::connection::ConnectionConfig::from_env(
            "APEXES_CAPTURE_NATS_URL",
            "APEXES_CAPTURE_NATS_TOKEN",
            "APEXES_CAPTURE_NATS_CA",
        )?
        .connect()
        .await?;
        let scope = config.scope()?;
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
        let publisher = JetStreamPublisher::new(
            client,
            Duration::from_secs(config.publish_timeout_seconds.into()),
        )?;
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
        Ok(())
    }
}

#[cfg(unix)]
#[tokio::main]
async fn main() -> std::process::ExitCode {
    match unix::run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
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
