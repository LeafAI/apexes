use apexes_engine::promotion_ingress::{PromotionAccess, build_promotion_app, read_launch};
use clap::Parser;
use std::{net::SocketAddr, path::PathBuf};

#[derive(Parser)]
struct Args {
    /// Trusted local launch configuration; never supplied by HTTP clients.
    #[arg(long)]
    launch: PathBuf,
    /// Actual intended apexes-engine binary, not this control binary.
    #[arg(long)]
    engine: PathBuf,
    /// Loopback only. Use an independently authenticated tunnel for remote access.
    #[arg(long, default_value = "127.0.0.1:8765")]
    bind: SocketAddr,
    #[arg(long, required = true)]
    approver: Vec<String>,
    #[arg(long, required = true)]
    activator: Vec<String>,
}

#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("promotion control refused: {error}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), &'static str> {
    let args = Args::parse();
    if !args.bind.ip().is_loopback() {
        return Err("loopback bind required");
    }
    let spec = zeroize::Zeroizing::new(
        std::env::var("APEXES_PROMOTION_TOKENS")
            .map_err(|_| "named promotion credentials required")?,
    );
    let access = PromotionAccess::new(&spec, args.approver, args.activator)?;
    drop(spec);
    let launch = read_launch(&args.launch)?;
    let app = build_promotion_app(access, launch, args.engine).await?;
    let listener = tokio::net::TcpListener::bind(args.bind)
        .await
        .map_err(|_| "listener unavailable")?;
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
        .map_err(|_| "promotion listener failed")
}
