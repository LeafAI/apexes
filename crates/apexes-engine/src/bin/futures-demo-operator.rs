//! Explicit source-pinned Binance USD-M demo operator.
//! Execution requires independent product/owner/runtime/exact-plan confirmation and bounds.
use apexes_engine::futures_demo_plan::FuturesDemoPlan;
use apexes_gateway_binance::futures_demo_account::{
    BinanceFuturesDemoAccount, dispatch::DemoDispatchSession,
};
use apexes_oms::{
    OrderStore,
    futures_demo_ownership::{FuturesDemoOwnershipLease, provision_futures_demo_owner_with_oms},
};
use clap::{Parser, Subcommand, ValueEnum};
use serde_json::json;
use std::{path::PathBuf, process::ExitCode};

#[path = "futures_demo_operator/execute.rs"]
mod execute;

const RUNTIME_URL: &str = "APEXES_FUTURES_DEMO_DATABASE_URL";
const MIGRATION_URL: &str = "APEXES_FUTURES_DEMO_MIGRATION_DATABASE_URL";
const KEY: &str = "APEXES_FUTURES_DEMO_API_KEY";
const SECRET: &str = "APEXES_FUTURES_DEMO_API_SECRET";

#[derive(Parser)]
#[command(
    about = "Explicit Binance USD-M demo planning, startup qualification and bounded execution; no mainnet or automatic recovery"
)]
struct Cli {
    #[command(subcommand)]
    action: Action,
}
#[derive(Clone, Copy, ValueEnum)]
enum Database {
    Migration,
    Runtime,
}
#[derive(Subcommand)]
enum Action {
    /// Offline exact source and configuration validation.
    Plan { config: PathBuf },
    /// Observe a role-bound DB fingerprint; independently verify it before use.
    InspectDb { database: Database },
    /// Provision a new empty canonical schema using the migration principal.
    Provision { config: PathBuf },
    /// Claim and verify flat startup, then finish a never-armed read-only session.
    Observe { config: PathBuf },
    /// Validate exact plan and execution selection offline, without credentials or ownership.
    PrepareExecute(execute::ExecuteArgs),
    /// Inspect the selected runtime claim prerequisites without a durable claim or venue access.
    CheckRuntime(execute::ExecuteArgs),
    /// Explicit bounded strategy execution on the isolated demo product.
    Execute(execute::ExecuteArgs),
}

fn required(name: &'static str) -> Result<String, String> {
    std::env::var(name)
        .ok()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| format!("missing {name}"))
}
async fn plan(config: &std::path::Path) -> Result<FuturesDemoPlan, String> {
    FuturesDemoPlan::load(config)
        .await
        .map_err(|e| e.to_string())
}
fn report_text(value: &serde_json::Value) -> Result<String, String> {
    let mut text = serde_json::to_string_pretty(value).map_err(|_| "report encoding failed")?;
    text.push('\n');
    Ok(text)
}
fn print(value: serde_json::Value) -> Result<(), String> {
    print!("{}", report_text(&value)?);
    Ok(())
}

async fn run(action: Action) -> Result<u8, String> {
    match action {
        Action::Plan { config } => {
            let selected = plan(&config).await?;
            print(serde_json::to_value(&selected.summary).map_err(|_| "report encoding failed")?)
        }
        Action::InspectDb { database } => {
            let name = match database {
                Database::Migration => MIGRATION_URL,
                Database::Runtime => RUNTIME_URL,
            };
            let url = required(name)?;
            let identity = OrderStore::inspect_connected_database(&url)
                .await
                .map_err(|_| "database identity inspection refused")?;
            print(
                json!({"database_sha256":identity.sha256(),"source":name,"independent_verification_required":true}),
            )
        }
        Action::Provision { config } => {
            let selected = plan(&config).await?;
            let url = required(MIGRATION_URL)?;
            provision_futures_demo_owner_with_oms(
                &url,
                &selected.migration_database,
                &selected.owner,
            )
            .await
            .map_err(|e| e.to_string())?;
            print(
                json!({"schema":selected.summary.schema,"owner_sha256":selected.summary.owner_sha256,
                "provisioned":true,"runtime_grants_required":true,"strategy_execution_enabled":false}),
            )
        }
        Action::Observe { config } => {
            let selected = plan(&config).await?;
            let url = required(RUNTIME_URL)?;
            let account = BinanceFuturesDemoAccount::new(required(KEY)?, required(SECRET)?)
                .map_err(|e| e.to_string())?;
            selected
                .verify_account(&account)
                .map_err(|e| e.to_string())?;
            let lease = FuturesDemoOwnershipLease::claim_with_oms_baseline_writer(
                &url,
                &selected.runtime_database,
                &selected.owner,
            )
            .await
            .map_err(|e| e.to_string())?;
            let session = DemoDispatchSession::start(
                account,
                selected.policy,
                selected.summary.strategy_sha256.clone(),
                selected.limits,
                lease,
            )
            .await
            .map_err(|e| {
                format!("startup observation refused; inspect original owner marker: {e}")
            })?;
            let snapshot = session.operator_snapshot();
            if snapshot.position_quantity != rust_decimal::Decimal::ZERO
                || snapshot.pending_order.is_some()
                || snapshot.durable_unresolved
            {
                return Err("nonflat or armed startup observation refused".into());
            }
            session.finish_read_only().await.map_err(|e| {
                format!("read-only release refused; inspect original owner marker: {e}")
            })?;
            print(
                json!({"schema":selected.summary.schema,"owner_sha256":selected.summary.owner_sha256,
                "flat_start_verified":true,"read_only_lease_released":true,"strategy_execution_enabled":false}),
            )
        }
        Action::PrepareExecute(args) => return execute::prepare(args).await,
        Action::CheckRuntime(args) => return execute::check_runtime(args).await,
        Action::Execute(args) => return execute::run(args).await,
    }?;
    Ok(0)
}

#[tokio::main]
async fn main() -> ExitCode {
    match run(Cli::parse().action).await {
        Ok(code) => ExitCode::from(code),
        Err(e) => {
            eprintln!("Futures demo operator refused: {e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn nontrading_actions_remain_explicit_and_trade_aliases_are_refused() {
        assert!(Cli::try_parse_from(["futures-demo-operator", "plan", "plan.json"]).is_ok());
        assert!(Cli::try_parse_from(["futures-demo-operator", "inspect-db", "runtime"]).is_ok());
        assert!(Cli::try_parse_from(["futures-demo-operator", "observe", "plan.json"]).is_ok());
        for args in [
            vec!["futures-demo-operator"],
            vec!["futures-demo-operator", "trade", "plan.json"],
            vec!["futures-demo-operator", "execute", "plan.json"],
            vec!["futures-demo-operator", "observe", "plan.json", "--mainnet"],
            vec!["futures-demo-operator", "inspect-db", "spot"],
        ] {
            assert!(Cli::try_parse_from(args).is_err());
        }
    }
}
