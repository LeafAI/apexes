//! Read-only operator inspection of the canonical Futures demo journal.
//! No Binance connection, owner transition, order mutation or resume.
use apexes_core::MarginMode;
use apexes_oms::{
    ConnectedDatabaseIdentity,
    futures_demo_ownership::{FuturesDemoOwner, recovery::inspect_futures_demo_recovery},
};
use rust_decimal::Decimal;
use serde_json::json;

const HELP: &str = "Usage: inspect-futures-demo-recovery.sh CREDENTIAL_SHA256 CONFIGURATION_SHA256 DATABASE_SHA256 SYMBOL LEVERAGE isolated|cross MIN_AVAILABLE_USDT\nReads only APEXES_FUTURES_DEMO_DATABASE_URL for database access. Use the independently pinned credential, complete owner configuration and runtime database digests. Output contains private order identities and journal quantities; protect it. No exchange connection, recovery transition or trading authorization.";

struct Options {
    owner: FuturesDemoOwner,
    database: ConnectedDatabaseIdentity,
}

fn options(args: &[String]) -> Result<Options, &'static str> {
    let [
        credential,
        config,
        database,
        symbol,
        leverage,
        mode,
        minimum,
    ] = args
    else {
        return Err("expected seven explicit owner/database arguments");
    };
    let leverage = leverage.parse::<u8>().map_err(|_| "invalid leverage")?;
    let mode = match mode.as_str() {
        "isolated" => MarginMode::Isolated,
        "cross" => MarginMode::Cross,
        _ => return Err("invalid margin mode"),
    };
    let minimum = Decimal::from_str_exact(minimum).map_err(|_| "invalid minimum collateral")?;
    let owner = FuturesDemoOwner::new(credential, config, symbol, leverage, mode, minimum)
        .map_err(|_| "invalid owner identity or scope")?;
    let database = ConnectedDatabaseIdentity::from_sha256(database.clone())
        .map_err(|_| "invalid database identity")?;
    Ok(Options { owner, database })
}

async fn run() -> Result<(), String> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.as_slice() == ["--help"] {
        println!("{HELP}");
        return Ok(());
    }
    let selected = options(&args).map_err(str::to_owned)?;
    let url = std::env::var("APEXES_FUTURES_DEMO_DATABASE_URL")
        .map_err(|_| "missing dedicated demo database URL")?;
    let evidence = inspect_futures_demo_recovery(&url, &selected.database, &selected.owner)
        .await
        .map_err(|e| e.to_string())?;
    let orders=evidence.orders.iter().map(|e|json!({
        "client_order_id":e.order.id.0,"exchange_order_id":e.order.exchange_order_id,
        "status":format!("{:?}",e.order.status),"submission":format!("{:?}",e.submission),
        "side":format!("{:?}",e.order.side),"quantity":e.order.quantity.to_string(),
        "filled_quantity":e.order.filled_quantity.to_string(),"reduce_only":e.order.reduce_only,
        "fill_count":e.fills.len(),
    })).collect::<Vec<_>>();
    let report = json!({
        "schema_version":"apexes.futures-demo-recovery-evidence.v1",
        "phase":format!("{:?}",evidence.phase),"epoch":evidence.epoch,"session_id":evidence.session_id,
        "signed_quantity":evidence.signed_quantity.to_string(),
        "realized_pnl_usdt":evidence.realized_pnl_usdt.to_string(),"fees_usdt":evidence.fees_usdt.to_string(),
        "pending_order":evidence.pending_order.map(|id|id.0),"orders":orders,
        "startup_baseline":evidence.startup_baseline.as_ref().map(|b|json!({
            "wallet_usdt":b.wallet_usdt.to_string(),"available_usdt":b.available_usdt.to_string(),
            "observed_at_ms":b.observed_at_ms,
        })),
        "exchange_verified":false,"resume_authorized":false,
        "owner_marker_changed":false,
    });
    println!(
        "{}",
        serde_json::to_string_pretty(&report).map_err(|_| "report encoding failed")?
    );
    Ok(())
}

#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("Futures demo recovery inspection refused: {error}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn args() -> Vec<String> {
        vec![
            "a".repeat(64),
            "b".repeat(64),
            "c".repeat(64),
            "BTCUSDT".into(),
            "2".into(),
            "isolated".into(),
            "100.00".into(),
        ]
    }
    #[test]
    fn exact_explicit_owner_identity_and_database_pin() {
        let a = options(&args()).unwrap();
        assert_eq!(a.database.sha256(), "c".repeat(64));
        assert_eq!(
            a.owner.schema_name(),
            format!("apexes_futures_demo_{}", "a".repeat(40))
        );
    }
    #[test]
    fn malformed_or_implicit_identity_is_refused() {
        for (index, value) in [
            (0, "KEY"),
            (1, ""),
            (2, "auto"),
            (3, "BTCUSD"),
            (4, "6"),
            (5, "hedge"),
            (6, "0"),
        ] {
            let mut a = args();
            a[index] = value.into();
            assert!(options(&a).is_err(), "{index}");
        }
        assert!(options(&args()[..6]).is_err());
        let mut a = args();
        a.push("--execute".into());
        assert!(options(&a).is_err());
    }
}
