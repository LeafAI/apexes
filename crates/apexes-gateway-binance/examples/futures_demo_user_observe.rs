//! Read-only private USD-M demo observation; no order or account mutation
//! other than establishing/renewing the exchange's listen-key lease.

use apexes_core::MarginMode;
use apexes_gateway_binance::futures_demo_user_stream::{
    BinanceFuturesDemoUserStream, DemoPrivateEvent,
};

async fn run() -> Result<(), String> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.as_slice() == ["--help"] {
        println!("Usage: futures_demo_user_observe SYMBOL isolated|cross");
        println!("Reads only APEXES_FUTURES_DEMO_API_KEY from the environment.");
        println!("No order submission, no mainnet fallback. Stop to release the socket.");
        return Ok(());
    }
    let [symbol, mode] = args.as_slice() else {
        return Err("expected SYMBOL isolated|cross".into());
    };
    let mode = match mode.as_str() {
        "isolated" => MarginMode::Isolated,
        "cross" => MarginMode::Cross,
        _ => return Err("invalid margin mode".into()),
    };
    let key = std::env::var("APEXES_FUTURES_DEMO_API_KEY").map_err(|_| "missing demo API key")?;
    let mut stream = BinanceFuturesDemoUserStream::connect(&key, symbol, mode)
        .await
        .map_err(|e| e.to_string())?;
    drop(key);
    println!("Demo private observation boundary opened; account readiness is not established.");
    loop {
        let observation = stream.next_observation().await.map_err(|e| e.to_string())?;
        let kind = match observation.event {
            DemoPrivateEvent::Account(_) => "account delta",
            DemoPrivateEvent::Order(_) => "order observation",
            DemoPrivateEvent::TradeHint { .. } => "trade hint",
        };
        // No account balances, private order IDs or raw exchange payloads
        // in this example's output.
        println!(
            "{} at {} (transaction {})",
            kind, observation.event_ms, observation.transaction_ms
        );
    }
}

#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("Futures demo observation stopped: {error}");
        std::process::exit(1);
    }
}
