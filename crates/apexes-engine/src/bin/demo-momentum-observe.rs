//! Public-only diagnostic of the native V7 causal bridge.
//! No exchange credentials, account state, or order path.
use apexes_engine::{futures_demo_market::public_momentum_prices, futures_demo_momentum::evaluate};
use apexes_market_data::futures_demo_history::DemoMarkHistoryReader;
use std::{io::Write, process::ExitCode};

#[tokio::main]
async fn main() -> ExitCode {
    if std::env::args_os().len() != 1 {
        eprintln!("demo-momentum-observe takes no arguments");
        return ExitCode::FAILURE;
    }
    let result = async {
        let history = DemoMarkHistoryReader::new()?.bootstrap().await?;
        let frame = public_momentum_prices(history.observed_at_ms()).await?;
        let report = evaluate(&history, frame)?;
        Ok::<_, Box<dyn std::error::Error>>(report)
    }
    .await;
    match result {
        Ok(report) => {
            let mut out = std::io::stdout().lock();
            if serde_json::to_writer_pretty(&mut out, &report).is_err() || writeln!(out).is_err() {
                return ExitCode::FAILURE;
            }
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
