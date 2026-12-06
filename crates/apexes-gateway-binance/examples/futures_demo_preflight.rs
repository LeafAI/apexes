//! Explicit, read-only flat-account preflight for USD-M Futures Demo.
//! No existing Spot/mainnet credential names are consulted.

use apexes_core::MarginMode;
use apexes_gateway_binance::futures_demo_account::{BinanceFuturesDemoAccount, DemoStartupPolicy};
use rust_decimal::Decimal;

async fn run() -> Result<(), String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.as_slice() == ["--help"] {
        println!("Usage: futures_demo_preflight SYMBOL LEVERAGE isolated|cross MIN_AVAILABLE_USDT");
        println!("Reads APEXES_FUTURES_DEMO_API_KEY and APEXES_FUTURES_DEMO_API_SECRET.");
        println!(
            "Only checks flat startup inventory. Does not launch a strategy or submit orders."
        );
        return Ok(());
    }
    let [symbol, leverage, margin, minimum] = args.as_slice() else {
        return Err("expected SYMBOL LEVERAGE isolated|cross MIN_AVAILABLE_USDT".into());
    };
    let leverage = leverage.parse::<u8>().map_err(|_| "invalid leverage")?;
    let margin_mode = match margin.as_str() {
        "isolated" => MarginMode::Isolated,
        "cross" => MarginMode::Cross,
        _ => return Err("invalid margin mode".into()),
    };
    let minimum = Decimal::from_str_exact(minimum).map_err(|_| "invalid minimum collateral")?;
    let policy = DemoStartupPolicy::new(symbol, leverage, margin_mode, minimum)
        .map_err(|err| err.to_string())?;
    let key = std::env::var("APEXES_FUTURES_DEMO_API_KEY").map_err(|_| "missing demo API key")?;
    let secret =
        std::env::var("APEXES_FUTURES_DEMO_API_SECRET").map_err(|_| "missing demo API secret")?;
    let client = BinanceFuturesDemoAccount::new(key, secret).map_err(|err| err.to_string())?;
    let observation = client
        .observe_flat_start(&policy)
        .await
        .map_err(|err| err.to_string())?;
    println!(
        "Futures demo flat inventory observed for {}",
        observation.symbol
    );
    println!("Wallet USDT: {}", observation.wallet_usdt);
    println!("Available USDT: {}", observation.available_usdt);
    println!("Leverage: {}", observation.leverage);
    println!("Margin mode: {:?}", observation.margin_mode);
    println!(
        "Exchange max notional: {}",
        observation.exchange_max_notional
    );
    let instrument = observation
        .symbol_rules
        .instrument()
        .map_err(|err| err.to_string())?;
    println!("Price tick: {}", instrument.tick_size);
    println!("Limit quantity step: {}", instrument.lot_size);
    println!(
        "Market quantity step: {}",
        observation.symbol_rules.market_quantity_step()
    );
    println!(
        "Minimum notional: {}",
        observation.symbol_rules.minimum_notional()
    );
    println!("Read-only observation; strategy/order authorization not established.");
    Ok(())
}

#[tokio::main]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("Futures demo preflight refused: {err}");
        std::process::exit(1);
    }
}
