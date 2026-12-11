//! Public-only read-only qualification of V7 mark history.
//! Does not access account endpoints or start a strategy.
use apexes_market_data::futures_demo_history::DemoMarkHistoryReader;
use std::{io::Write, process::ExitCode};

#[tokio::main]
async fn main() -> ExitCode {
    if std::env::args_os().len() != 1 {
        eprintln!("demo-mark-history takes no arguments");
        return ExitCode::FAILURE;
    }
    let result = async {
        let history = DemoMarkHistoryReader::new()?.bootstrap().await?;
        Ok::<_, apexes_market_data::futures_demo_history::HistoryError>(history)
    }
    .await;
    match result {
        Ok(history) => {
            let mut out = std::io::stdout().lock();
            if serde_json::to_writer(&mut out, &history).is_err() || writeln!(out).is_err() {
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
