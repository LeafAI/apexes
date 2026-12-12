//! Explicit source-pinned Binance USD-M demo operator.
//! Execution requires independent product/owner/runtime/exact-plan confirmation and bounds.
use apexes_core::UsdmEnvironment;
use apexes_engine::futures_demo_plan::FuturesDemoPlan;
use apexes_gateway_binance::futures_demo_account::{
    BinanceFuturesDemoAccount, dispatch::DemoDispatchSession,
};
use apexes_oms::{
    OrderStore,
    futures_demo_ownership::{
        FuturesDemoOwnershipLease, provision_futures_demo_owner_with_oms,
        provision_futures_demo_v7_owner,
    },
};
use clap::{Args, Parser, Subcommand, ValueEnum};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{path::PathBuf, process::ExitCode};

#[path = "futures_demo_operator/execute.rs"]
mod execute;

#[path = "futures_demo_operator/recovery.rs"]
mod recovery;

#[path = "futures_demo_operator/audit.rs"]
mod audit;

#[path = "futures_demo_operator/reconcile.rs"]
mod reconcile;

#[path = "futures_demo_operator/archive.rs"]
mod archive;

#[path = "futures_demo_operator/shadow.rs"]
mod shadow;

#[cfg(test)]
const PRODUCT: &str = "binance-usdm-demo";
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
    InspectDb {
        database: Database,
        /// Explicit target product (binance-usdm-demo or binance-usdm-mainnet).
        #[arg(long, default_value = "binance-usdm-demo")]
        product: String,
    },
    /// Provision a new empty canonical schema using the migration principal.
    Provision(ProvisionArgs),
    /// Provision an empty selected schema with the V7 funding journal.
    ProvisionV7(ProvisionArgs),
    /// Claim and verify flat startup, then finish a never-armed read-only session.
    Observe(PlanConfirmation),
    /// Inspect the original durable owner and journal without exchange access or mutation.
    InspectRecovery(PlanConfirmation),
    /// Explicit authenticated read-only audit of the selected unresolved owner.
    AuditRecovery(audit::AuditArgs),
    /// Explicit bounded authenticated account-wide income audit of the original owner.
    AuditRecoveryIncome(audit::AuditArgs),
    /// Read-only V7 funding-aware account reconciliation of the original owner.
    AuditV7Funding(audit::AuditArgs),
    /// Read-only V7 checkpoint/OMS and authenticated account recovery audit.
    AuditV7Runtime(audit::RuntimeAuditArgs),
    /// Explicit bounded authenticated recent order and trade history audit.
    AuditRecoveryHistory(audit::AuditArgs),
    /// Read-only repeated flat history under the original owner lock.
    AuditRecoveryFlat(audit::AuditArgs),
    /// Write only the independently confirmed original pending terminal journal suffix.
    ReconcileTerminal(reconcile::ReconcileArgs),
    /// Inspect the exact original flat journal archive candidate (migration principal).
    InspectLocalArchive(archive::ArchiveArgs),
    /// Preserve the independently confirmed original local archive only.
    PreserveLocalArchive(archive::PreserveArgs),
    /// Read-only fresh paired flat history with the preserved archive pinned.
    AuditArchivedFlat(archive::ArchivedAuditArgs),
    /// Explicit archive-verified finalization of the original flat demo owner.
    FinalizeArchivedFlat(archive::FinalizeArgs),
    /// Independently inspect the selected finalized archive and original idle epoch.
    InspectFinalizedArchive(archive::FinalizedArgs),
    /// Validate exact plan and execution selection offline, without credentials or ownership.
    PrepareExecute(execute::ExecuteArgs),
    /// Inspect the selected runtime claim prerequisites without a durable claim or venue access.
    CheckRuntime(execute::ExecuteArgs),
    /// Explicit bounded strategy execution on the isolated demo product.
    Execute(execute::ExecuteArgs),
    /// Explicit same-epoch V7 continuation from an exact reconciled checkpoint.
    ResumeV7(execute::ResumeArgs),
    /// Read-only public market shadow mode (no credentials, DB, or orders).
    ShadowV7(shadow::ShadowArgs),
}

/// Common explicit admission for owner-scoped actions.
/// No implicit confirmation from config.
#[derive(Args)]
struct PlanConfirmation {
    config: PathBuf,
    /// Must be the exact product from the independently reviewed plan.
    #[arg(long)]
    confirm_product: String,
    /// Copy the owner digest from the independently reviewed offline plan.
    #[arg(long)]
    confirm_owner_sha256: String,
    /// Copy the independently verified runtime database identity.
    #[arg(long)]
    confirm_runtime_db_sha256: String,
    /// SHA-256 of the independently retained exact plan stdout, including newline.
    #[arg(long)]
    confirm_plan_sha256: String,
}

fn digest(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn plan_digest(plan: &FuturesDemoPlan) -> Result<String, String> {
    let value = serde_json::to_value(&plan.summary).map_err(|_| "report encoding failed")?;
    Ok(format!(
        "{:x}",
        Sha256::digest(report_text(&value)?.as_bytes())
    ))
}

fn kill_switch_triggered(environment: UsdmEnvironment) -> Result<bool, String> {
    let var = environment.env_vars().kill_switch_path;
    match std::env::var_os(var) {
        None => Ok(false),
        Some(path) if path.is_empty() => Ok(false),
        Some(path) => Ok(std::path::Path::new(&path).exists()),
    }
}

impl PlanConfirmation {
    fn validate(&self) -> Result<(), String> {
        if UsdmEnvironment::from_product(&self.confirm_product).is_err()
            || !digest(&self.confirm_owner_sha256)
            || !digest(&self.confirm_runtime_db_sha256)
            || !digest(&self.confirm_plan_sha256)
        {
            return Err(
                "explicit product and canonical owner/runtime/plan digests required".into(),
            );
        }
        Ok(())
    }

    fn verify(&self, selected: &FuturesDemoPlan) -> Result<String, String> {
        let plan_sha256 = plan_digest(selected)?;
        if self.confirm_plan_sha256 != plan_sha256
            || self.confirm_product != selected.summary.product
            || self.confirm_owner_sha256 != selected.summary.owner_sha256
            || self.confirm_owner_sha256
                != selected
                    .owner
                    .digest_for_environment(selected.environment())
            || self.confirm_runtime_db_sha256 != selected.runtime_database.sha256()
            || self.confirm_runtime_db_sha256 != selected.summary.runtime_database_sha256
        {
            return Err("execution confirmation differs from the validated offline plan".into());
        }
        Ok(plan_sha256)
    }

    async fn admit(&self) -> Result<(FuturesDemoPlan, String), String> {
        self.validate()?;
        let selected = plan(&self.config).await?;
        let confirmed = self.verify(&selected)?;
        Ok((selected, confirmed))
    }
}

#[derive(Args)]
struct ProvisionArgs {
    #[command(flatten)]
    selected: PlanConfirmation,
    /// Independently verified migration principal/database identity.
    #[arg(long)]
    confirm_migration_db_sha256: String,
}

impl ProvisionArgs {
    async fn admit(&self) -> Result<(FuturesDemoPlan, String), String> {
        if !digest(&self.confirm_migration_db_sha256) {
            return Err("explicit canonical migration database digest required".into());
        }
        let (selected, confirmed) = self.selected.admit().await?;
        if self.confirm_migration_db_sha256 != selected.summary.migration_database_sha256
            || self.confirm_migration_db_sha256 != selected.migration_database.sha256()
        {
            return Err(
                "provision confirmation differs from the validated migration database".into(),
            );
        }
        Ok((selected, confirmed))
    }
}

/// Different receipt family from an active strategy report. A successful
/// setup/observation never grants release, restart or execution authority.
fn setup_identity(selected: &FuturesDemoPlan, confirmed: &str) -> Value {
    json!({
        "product": selected.summary.product,
        "schema": selected.summary.schema,
        "owner_sha256": selected.summary.owner_sha256,
        "strategy_sha256": selected.summary.strategy_sha256,
        "migration_database_sha256": selected.summary.migration_database_sha256,
        "runtime_database_sha256": selected.summary.runtime_database_sha256,
        "plan_sha256": confirmed,
    })
}

fn provision_report(selected: &FuturesDemoPlan, confirmed: &str) -> Value {
    json!({
        "setup_report_version": "apexes-futures-demo-setup-v1",
        "action": "provision",
        "identity": setup_identity(selected, confirmed),
        "schema": selected.summary.schema,
        "owner_sha256": selected.summary.owner_sha256,
        "provisioned": true,
        "runtime_grants_required": true,
        "strategy_execution_enabled": false,
        "authenticated_demo_qualification_claimed": false,
        "ownership_release_authorized": false,
        "automatic_restart_allowed": false,
    })
}

fn observe_report(selected: &FuturesDemoPlan, confirmed: &str) -> Value {
    json!({
        "setup_report_version": "apexes-futures-demo-setup-v1",
        "action": "observe",
        "identity": setup_identity(selected, confirmed),
        "schema": selected.summary.schema,
        "owner_sha256": selected.summary.owner_sha256,
        "flat_start_verified": true,
        "read_only_lease_released": true,
        "strategy_execution_enabled": false,
        "authenticated_demo_qualification_claimed": false,
        "ownership_release_authorized": false,
        "automatic_restart_allowed": false,
    })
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
        Action::InspectDb { database, product } => {
            let env = UsdmEnvironment::from_product(&product).map_err(|e| e.to_string())?;
            let vars = env.env_vars();
            let name = match database {
                Database::Migration => vars.migration_db_url,
                Database::Runtime => vars.runtime_db_url,
            };
            let url = required(name)?;
            let identity = OrderStore::inspect_connected_database(&url)
                .await
                .map_err(|_| "database identity inspection refused")?;
            print(
                json!({"database_sha256":identity.sha256(),"source":name,"independent_verification_required":true}),
            )
        }
        Action::Provision(args) => {
            let (selected, confirmed) = args.admit().await?;
            if selected.summary.native_v7 {
                return Err("native V7 requires provision-v7".into());
            }
            let url = required(selected.environment().env_vars().migration_db_url)?;
            provision_futures_demo_owner_with_oms(
                &url,
                &selected.migration_database,
                &selected.owner,
            )
            .await
            .map_err(|e| e.to_string())?;
            print(provision_report(&selected, &confirmed))
        }
        Action::ProvisionV7(args) => {
            let (selected, confirmed) = args.admit().await?;
            if !selected.summary.native_v7 {
                return Err("provision-v7 requires a native V7 plan".into());
            }
            let url = required(selected.environment().env_vars().migration_db_url)?;
            provision_futures_demo_v7_owner(&url, &selected.migration_database, &selected.owner)
                .await
                .map_err(|e| e.to_string())?;
            let mut receipt = provision_report(&selected, &confirmed);
            receipt["v7_funding_journal_provisioned"] = json!(true);
            print(receipt)
        }
        Action::Observe(args) => {
            let (selected, confirmed) = args.admit().await?;
            let env = selected.environment();
            let vars = env.env_vars();
            if kill_switch_triggered(env)? {
                return Err(format!("kill switch active for {}", env.product()));
            }
            let url = required(vars.runtime_db_url)?;
            let account = BinanceFuturesDemoAccount::new_for_environment(
                env,
                required(vars.api_key)?,
                required(vars.api_secret)?,
            )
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
            // Capture the reviewed receipt identity before transferring policy and limits.
            // Emit it only after successful read-only lease release.
            let report = observe_report(&selected, &confirmed);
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
            print(report)
        }
        Action::InspectRecovery(args) => return recovery::inspect(args).await,
        Action::AuditRecovery(args) => return audit::run(args, audit::Scope::Known).await,
        Action::AuditRecoveryIncome(args) => return audit::run(args, audit::Scope::Income).await,
        Action::AuditV7Funding(args) => return audit::run(args, audit::Scope::V7Funding).await,
        Action::AuditV7Runtime(args) => return audit::run_v7_runtime(args).await,
        Action::AuditRecoveryHistory(args) => return audit::run(args, audit::Scope::History).await,
        Action::AuditRecoveryFlat(args) => return audit::run(args, audit::Scope::Flat).await,
        Action::ReconcileTerminal(args) => return reconcile::run(args).await,
        Action::InspectLocalArchive(args) => return archive::inspect(args).await,
        Action::PreserveLocalArchive(args) => return archive::preserve(args).await,
        Action::AuditArchivedFlat(args) => return archive::audit(args).await,
        Action::FinalizeArchivedFlat(args) => return archive::finalize(args).await,
        Action::InspectFinalizedArchive(args) => return archive::inspect_finalized(args).await,
        Action::PrepareExecute(args) => return execute::prepare(args).await,
        Action::CheckRuntime(args) => return execute::check_runtime(args).await,
        Action::Execute(args) => return execute::run(args).await,
        Action::ResumeV7(args) => return execute::resume(args).await,
        Action::ShadowV7(args) => return shadow::run(args).await,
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
        assert!(Cli::try_parse_from(["futures-demo-operator", "observe", "plan.json"]).is_err());
        assert!(Cli::try_parse_from(["futures-demo-operator", "provision", "plan.json"]).is_err());
        assert!(
            Cli::try_parse_from(["futures-demo-operator", "inspect-recovery", "plan.json"])
                .is_err()
        );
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
